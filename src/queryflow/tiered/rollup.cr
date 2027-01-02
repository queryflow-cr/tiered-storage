require "sync"
require "arrow-parquet"
require "arrow-vortex"
require "./query_scope"
require "./manifest"

module QueryFlow
  module Tiered
    # Definition of a single downsampling/rollup resolution tier (e.g. 1m, 5m, 1h).
    #
    # ```
    # tier = QueryFlow::Tiered::RollupTier.new(
    #   name: "5m",
    #   interval_ns: QueryFlow::Tiered::RollupConfig::FIVE_MIN_NS,
    #   min_range_ns: 3_i64 * QueryFlow::Tiered::RollupConfig::ONE_DAY_NS,
    # )
    # ```
    struct RollupTier
      # Human-readable tier identifier (e.g. `"1m"`, `"5m"`, `"1h"`).
      getter name : String

      # Bucket alignment interval in nanoseconds.
      getter interval_ns : Int64

      # Minimum query time span in nanoseconds required before selecting this tier.
      getter min_range_ns : Int64

      # Optional retention window in nanoseconds for rollup files in this tier.
      getter retention_ns : Int64?

      # Creates a validated `RollupTier`. Raises `ArgumentError` if `@name` is empty,
      # `@interval_ns <= 0`, or `@min_range_ns < 0`.
      def initialize(
        @name : String,
        @interval_ns : Int64,
        @min_range_ns : Int64,
        @retention_ns : Int64? = nil,
      )
        raise ArgumentError.new("RollupTier name cannot be empty") if @name.empty?
        raise ArgumentError.new("RollupTier interval_ns must be > 0") if @interval_ns <= 0_i64
        raise ArgumentError.new("RollupTier min_range_ns must be >= 0") if @min_range_ns < 0_i64
      end
    end

    # Configuration for automatic metric downsampling / pre-aggregated rollups.
    #
    # ```
    # config = QueryFlow::Tiered::RollupConfig.new(
    #   table_name: "metrics",
    #   cold_root: "observability",
    #   use_vortex: true,
    # )
    # config.tiers.map(&.name) # => ["1m", "5m", "1h"]
    # ```
    struct RollupConfig
      # One minute in nanoseconds (`60_000_000_000`).
      ONE_MINUTE_NS = 60_000_000_000_i64

      # Five minutes in nanoseconds (`300_000_000_000`).
      FIVE_MIN_NS = 300_000_000_000_i64

      # One hour in nanoseconds (`3_600_000_000_000`).
      ONE_HOUR_NS = 3_600_000_000_000_i64

      # One day in nanoseconds (`86_400_000_000_000`).
      ONE_DAY_NS = 86_400_000_000_000_i64

      # Logical table name used in rollup storage paths.
      getter table_name : String

      # Root object-store prefix under which `_rollups/` data is persisted.
      getter cold_root : String

      # Timestamp column name in raw metric batches.
      getter time_column : String

      # Series identifier column name in raw metric batches.
      getter series_column : String

      # Numeric measurement value column name in raw metric batches.
      getter value_column : String

      # Optional tenant identifier column name in raw metric batches.
      getter tenant_column : String?

      # Configured rollup tiers sorted ascending by `RollupTier#interval_ns`.
      getter tiers : Array(RollupTier)

      # Whether rollup cold files are written in Vortex format (`true`) or Parquet (`false`).
      getter use_vortex : Bool

      # Writer options used when persisting Parquet rollup files.
      getter parquet_options : IOFormat::Parquet::WriterOptions

      # Writer options used when persisting Vortex rollup files.
      getter vortex_options : Vortex::WriterOptions

      # Creates a `RollupConfig`, sorting `tiers` (or `default_tiers`) ascending by interval.
      # Raises `ArgumentError` if the resulting tier list is empty.
      def initialize(
        @table_name : String = "metrics",
        @cold_root : String = "",
        @time_column : String = "ts",
        @series_column : String = "series_id",
        @value_column : String = "value",
        @tenant_column : String? = "tenant_id",
        tiers : Array(RollupTier)? = nil,
        @use_vortex : Bool = false,
        @parquet_options : IOFormat::Parquet::WriterOptions = IOFormat::Parquet::WriterOptions.new,
        @vortex_options : Vortex::WriterOptions = Vortex::WriterOptions.new,
      )
        @tiers = (tiers || RollupConfig.default_tiers).sort_by(&.interval_ns)
        raise ArgumentError.new("RollupConfig requires at least one tier") if @tiers.empty?
      end

      # Returns the default 3-tier downsampling ladder: `1m` (>= 6h), `5m` (>= 3d), and `1h` (>= 14d).
      def self.default_tiers : Array(RollupTier)
        [
          RollupTier.new("1m", ONE_MINUTE_NS, min_range_ns: 6_i64 * ONE_HOUR_NS),
          RollupTier.new("5m", FIVE_MIN_NS, min_range_ns: 3_i64 * ONE_DAY_NS),
          RollupTier.new("1h", ONE_HOUR_NS, min_range_ns: 14_i64 * ONE_DAY_NS),
        ]
      end
    end

    # Automatic downsampling & rollup manager that computes pre-aggregated rollup
    # batches `(tenant_id, series_id, bucket_start_ns, min_val, max_val, sum_val,
    # count_val, last_val)` from raw metric batches, persists them as immutable
    # cold files under `_rollups/{interval}/`, and answers 30d/90d/1y range queries
    # directly from the appropriate rollup tier.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # store = IOStore::MemoryObjectStore.new
    # config = QueryFlow::Tiered::RollupConfig.new(table_name: "cpu_metrics")
    # manager = QueryFlow::Tiered::RollupManager.new(store, config)
    #
    # raw_schema = Arrow::Schema.new([
    #   Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("series_id", Arrow::DataType.utf8_view, nullable: false),
    #   Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
    # ])
    # raw = Arrow::RecordBatch.new(raw_schema, [
    #   Arrow::Int64Array.from_values([60_000_000_000_i64, 65_000_000_000_i64], pool: pool),
    #   Arrow::Utf8ViewArray.from_values(["host-1", "host-1"], pool: pool),
    #   Arrow::Float64Array.from_values([0.4, 0.8], pool: pool),
    # ] of Arrow::ColumnArray)
    #
    # manager.ingest_batch(raw, pool)
    # res = manager.query_rollup(0_i64, 120_000_000_000_i64, pool)
    # res.row_count # => 1
    # res.release
    # raw.release
    # ```
    class RollupManager
      # Composite key identifying a single `(tenant_id, series_id, bucket_start_ns)` rollup bucket.
      private record BucketKey, tenant_id : String, series_id : String, bucket_start_ns : Int64

      # Mutable per-bucket accumulator tracking min, max, sum, count, and chronologically last value.
      private class BucketAcc
        # Minimum observed metric value in the bucket.
        property min_val : Float64
        # Maximum observed metric value in the bucket.
        property max_val : Float64
        # Running sum of observed metric values in the bucket.
        property sum_val : Float64
        # Number of samples accumulated in the bucket.
        property count_val : Int64
        # Metric value from the latest sample by `(timestamp, sequence)`.
        property last_val : Float64
        # Timestamp in nanoseconds of the latest sample observed.
        property last_ts : Int64
        # Tie-breaking ingestion sequence number of the latest sample observed.
        property last_seq : Int64

        # Initializes a bucket accumulator from its first sample `(val, ts, seq)`.
        def initialize(val : Float64, ts : Int64, seq : Int64)
          @min_val = val
          @max_val = val
          @sum_val = val
          @count_val = 1_i64
          @last_val = val
          @last_ts = ts
          @last_seq = seq
        end

        # Incorporates an individual raw metric sample `(val, ts, seq)` into this bucket.
        def add(val : Float64, ts : Int64, seq : Int64) : Nil
          @min_val = val if val < @min_val
          @max_val = val if val > @max_val
          @sum_val += val
          @count_val += 1_i64
          if ts > @last_ts || (ts == @last_ts && seq >= @last_seq)
            @last_ts = ts
            @last_seq = seq
            @last_val = val
          end
        end

        # Merges a pre-aggregated partial rollup bucket into this accumulator.
        def merge(min_v : Float64, max_v : Float64, sum_v : Float64, count_v : Int64, last_v : Float64, order_seq : Int64) : Nil
          @min_val = min_v if min_v < @min_val
          @max_val = max_v if max_v > @max_val
          @sum_val += sum_v
          @count_val += count_v
          if order_seq >= @last_seq
            @last_seq = order_seq
            @last_val = last_v
          end
        end
      end

      # Single-batch `RecordBatchStream` adapter used to serialize one rollup batch to Parquet/Vortex.
      private class RollupSingleBatchStream < RecordBatchStream
        # Schema of the yielded rollup batch.
        getter schema : Arrow::Schema
        @batch : Arrow::RecordBatch?
        @watermark_sent = false
        @closed = false

        # Creates a single-batch stream taking ownership of `batch`.
        def initialize(@schema : Arrow::Schema, batch : Arrow::RecordBatch)
          @batch = batch
        end

        # Emits the single batch, followed by `Watermark::MAX`, and finally `EndOfStream`.
        def next_message : StreamMessage
          return EndOfStream.new if @closed
          if b = @batch
            @batch = nil
            return b
          end
          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end
          @closed = true
          EndOfStream.new
        end

        # Closes the stream and releases any unconsumed batch.
        def close : Nil
          return if @closed
          @closed = true
          if b = @batch
            @batch = nil
            b.release
          end
        end
      end

      # Backing object store for rollup data files and manifests.
      getter store : IOStore::ObjectStore

      # Rollup tier and column configuration.
      getter config : RollupConfig

      # Writer node identifier embedded in generated rollup file names.
      getter node_id : String

      # Canonical Arrow schema for all persisted and queried rollup batches.
      getter rollup_schema : Arrow::Schema

      @seq = Atomic(UInt64).new(0_u64)
      @manifest_mutex = Sync::RWLock.new
      @manifests = {} of String => ManifestStore

      # Creates a new `RollupManager` backed by `@store` using `@config`.
      def initialize(
        @store : IOStore::ObjectStore,
        @config : RollupConfig,
        @node_id : String = "local",
      )
        @rollup_schema = RollupManager.build_rollup_schema
      end

      # Builds the canonical 8-column Arrow schema for pre-aggregated rollup batches:
      # `(tenant_id, series_id, bucket_start_ns, min_val, max_val, sum_val, count_val, last_val)`.
      def self.build_rollup_schema : Arrow::Schema
        Arrow::Schema.new([
          Arrow::Field.new("tenant_id", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("series_id", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("bucket_start_ns", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("min_val", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("max_val", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("sum_val", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("count_val", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("last_val", Arrow::DataType.float64, nullable: false),
        ])
      end

      # Returns the object-store directory prefix for `tier_name`'s rollup files.
      def rollup_dir(tier_name : String) : String
        StorePaths.join(@config.cold_root, @config.table_name, "_rollups", tier_name)
      end

      # Returns (lazily creating) the transactional `ManifestStore` for `tier_name`.
      def manifest_store_for(tier_name : String) : ManifestStore
        if existing = @manifest_mutex.read { @manifests[tier_name]? }
          return existing
        end
        @manifest_mutex.write do
          @manifests[tier_name] ||= ManifestStore.new(
            @store,
            StorePaths.join(rollup_dir(tier_name), "_manifest"),
          )
        end
      end

      # Selects the coarsest rollup tier whose `min_range_ns <= time_range_ns`,
      # or `nil` if raw high-resolution data should be queried directly.
      def select_rollup_tier(time_range_ns : Int64) : RollupTier?
        selected : RollupTier? = nil
        @config.tiers.each do |tier|
          if time_range_ns >= tier.min_range_ns
            selected = tier
          end
        end
        selected
      end

      # Computes a pre-aggregated rollup `RecordBatch` for a single `interval_ns`
      # from a raw metric batch. Caller owns and must `#release` the returned batch.
      def compute_rollup_batch(
        raw_batch : Arrow::RecordBatch,
        interval_ns : Int64,
        pool : Arrow::MemoryPool,
        default_tenant_id : String = "default",
      ) : Arrow::RecordBatch
        raise ArgumentError.new("interval_ns must be > 0") if interval_ns <= 0_i64

        schema = raw_batch.schema
        ts_idx = schema.index_of?(@config.time_column) ||
                 raise Error.new("Rollup time column #{@config.time_column.inspect} not found in batch schema")
        series_idx = schema.index_of?(@config.series_column) ||
                     raise Error.new("Rollup series column #{@config.series_column.inspect} not found in batch schema")
        val_idx = schema.index_of?(@config.value_column) ||
                  raise Error.new("Rollup value column #{@config.value_column.inspect} not found in batch schema")
        tenant_idx = @config.tenant_column.try { |tc| schema.index_of?(tc) }

        ts_col = raw_batch[ts_idx]
        series_col = raw_batch[series_idx]
        val_col = raw_batch[val_idx]
        tenant_col = tenant_idx ? raw_batch[tenant_idx] : nil

        sel = raw_batch.selection
        rc = raw_batch.row_count
        accs = Hash(BucketKey, BucketAcc).new

        rc.times do |i|
          phys = sel ? sel[i].to_i32 : i
          next if ts_col.null?(phys) || series_col.null?(phys) || val_col.null?(phys)

          ts = extract_int64(ts_col, phys)
          val = extract_float64(val_col, phys)
          next if ts.nil? || val.nil? || val.nan?

          sid = extract_string(series_col, phys)
          tid = if tc = tenant_col
                  tc.null?(phys) ? default_tenant_id : extract_string(tc, phys)
                else
                  default_tenant_id
                end

          bucket_start = (ts // interval_ns) * interval_ns
          key = BucketKey.new(tid, sid, bucket_start)
          if acc = accs[key]?
            acc.add(val, ts, i.to_i64)
          else
            accs[key] = BucketAcc.new(val, ts, i.to_i64)
          end
        end

        build_batch_from_accs(accs, pool)
      end

      # Computes and persists rollup cold files for every configured tier under
      # `_rollups/{tier.name}/`. Returns a map of `tier_name => persisted_path`.
      def ingest_batch(
        raw_batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
        tenant_id : String = "default",
      ) : Hash(String, String)
        written = {} of String => String
        return written if raw_batch.row_count == 0

        @config.tiers.each do |tier|
          rollup = compute_rollup_batch(raw_batch, tier.interval_ns, pool, default_tenant_id: tenant_id)
          begin
            next if rollup.row_count == 0
            path = persist_rollup_batch(tier, rollup, tenant_id, pool)
            written[tier.name] = path
          ensure
            rollup.release
          end
        end

        written
      end

      # Lists persisted rollup cold files for `tier_name` (optionally filtered by `tenant_id`).
      def list_rollup_files(tier_name : String, tenant_id : String? = nil) : Array(String)
        snap = manifest_store_for(tier_name).load_latest
        return [] of String unless snap
        paths = [] of String
        snap.files.each do |entry|
          next if tenant_id && entry.tenant_id != tenant_id
          paths << entry.path
        end
        paths.sort!
        paths
      end

      # Queries pre-aggregated rollup data across `[start_ns, end_ns]` (inclusive),
      # automatically selecting the appropriate tier for `end_ns - start_ns` unless
      # `tier` is explicitly provided, and merging overlapping buckets across files.
      # Caller owns and must `#release` the returned `RecordBatch`.
      def query_rollup(
        start_ns : Int64,
        end_ns : Int64,
        pool : Arrow::MemoryPool,
        tenant_id : String? = nil,
        series_id : String? = nil,
        tier : RollupTier? = nil,
      ) : Arrow::RecordBatch
        selected = tier || select_rollup_tier(end_ns - start_ns) || @config.tiers.first
        snap = manifest_store_for(selected.name).load_latest
        return build_batch_from_accs({} of BucketKey => BucketAcc, pool) unless snap

        candidates = snap.files.select do |entry|
          next false if tenant_id && entry.tenant_id != tenant_id
          if (fmin = entry.min_time_ns) && (fmax = entry.max_time_ns)
            next false if fmax < start_ns || fmin > end_ns
          end
          true
        end
        candidates.sort_by!(&.path)

        accs = Hash(BucketKey, BucketAcc).new
        ctx = {% if flag?(:execution_context) %}
                TaskContext.new(RuntimeEnv.new(memory_pool: pool, execution_context: TieredTable.shared_flush_execution_context))
              {% else %}
                TaskContext.new(RuntimeEnv.new(memory_pool: pool))
              {% end %}
        order_seq = 0_i64

        candidates.each do |entry|
          stream = begin
            open_rollup_stream(entry.path, ctx)
          rescue IOStore::NotFoundError | File::NotFoundError
            next
          end

          stream.each_batch do |batch|
            begin
              tid_col = batch["tenant_id"].as(Arrow::Utf8ViewArray)
              sid_col = batch["series_id"].as(Arrow::Utf8ViewArray)
              bkt_col = batch["bucket_start_ns"].as(Arrow::Int64Array)
              min_col = batch["min_val"].as(Arrow::Float64Array)
              max_col = batch["max_val"].as(Arrow::Float64Array)
              sum_col = batch["sum_val"].as(Arrow::Float64Array)
              cnt_col = batch["count_val"].as(Arrow::Int64Array)
              lst_col = batch["last_val"].as(Arrow::Float64Array)

              sel = batch.selection
              batch.row_count.times do |i|
                phys = sel ? sel[i].to_i32 : i
                bkt = bkt_col.raw_value(phys)
                next if bkt < start_ns || bkt > end_ns

                tid = String.new(tid_col.raw_bytes(phys))
                next if tenant_id && tid != tenant_id

                sid = String.new(sid_col.raw_bytes(phys))
                next if series_id && sid != series_id

                min_v = min_col.raw_value(phys)
                max_v = max_col.raw_value(phys)
                sum_v = sum_col.raw_value(phys)
                cnt_v = cnt_col.raw_value(phys)
                lst_v = lst_col.raw_value(phys)
                order_seq += 1_i64

                key = BucketKey.new(tid, sid, bkt)
                if acc = accs[key]?
                  acc.merge(min_v, max_v, sum_v, cnt_v, lst_v, order_seq)
                else
                  acc = BucketAcc.new(min_v, bkt, order_seq)
                  acc.max_val = max_v
                  acc.sum_val = sum_v
                  acc.count_val = cnt_v
                  acc.last_val = lst_v
                  accs[key] = acc
                end
              end
            ensure
              batch.release
            end
          end
        end

        build_batch_from_accs(accs, pool)
      end

      # Deletes all rollup files belonging to `tenant_id` across all rollup tiers.
      def delete_tenant(tenant_id : String) : Int32
        deleted_total = 0
        @config.tiers.each do |tier|
          ms = manifest_store_for(tier.name)
          paths = [] of String
          ms.commit do |cur|
            removed = cur.files.select { |f| f.tenant_id == tenant_id }
            next nil if removed.empty?
            removed.each { |e| paths.concat(e.all_object_paths) }
            cur.files.reject! { |f| f.tenant_id == tenant_id }
            cur
          end
          unless paths.empty?
            @store.delete_many(paths)
            deleted_total += paths.size
          end
        end
        deleted_total
      end

      # Serializes and writes a single rollup batch to object storage and commits it to the tier manifest.
      private def persist_rollup_batch(
        tier : RollupTier,
        batch : Arrow::RecordBatch,
        tenant_id : String,
        pool : Arrow::MemoryPool,
      ) : String
        io = IO::Memory.new
        stream = RollupSingleBatchStream.new(@rollup_schema, batch.retain)
        if @config.use_vortex
          Vortex::Writer.write_stream(stream, io, pool, @config.vortex_options)
        else
          IOFormat::Parquet::Writer.write_stream(stream, io, pool, @config.parquet_options)
        end
        cold_bytes = io.to_slice

        bkt_col = batch["bucket_start_ns"].as(Arrow::Int64Array)
        min_t : Int64? = nil
        max_t : Int64? = nil
        batch.row_count.times do |i|
          v = bkt_col.raw_value(i)
          min_t = v if min_t.nil? || v < min_t
          max_t = v if max_t.nil? || v > max_t
        end

        seq = @seq.add(1_u64) + 1_u64
        ext = @config.use_vortex ? ".vortex" : ".parquet"
        path = StorePaths.join(
          rollup_dir(tier.name),
          tenant_id,
          "part-#{@node_id}-#{seq.to_s.rjust(16, '0')}#{ext}",
        )
        @store.put(path, cold_bytes)

        entry = ManifestFileEntry.new(
          path: path,
          tenant_id: tenant_id,
          node_id: @node_id,
          format: @config.use_vortex ? "vortex" : "parquet",
          min_time_ns: min_t,
          max_time_ns: max_t,
          row_count: batch.row_count.to_i64,
          size_bytes: cold_bytes.size.to_i64,
        )
        manifest_store_for(tier.name).commit do |snap|
          snap.files << entry
          snap
        end

        path
      end

      # Opens a Parquet or Vortex `RecordBatchStream` for a persisted rollup cold file.
      private def open_rollup_stream(path : String, ctx : TaskContext) : RecordBatchStream
        if path.ends_with?(".vortex")
          meta = Vortex::Reader.read_metadata(@store, path)
          Vortex::VortexScanExec.new(@store, path, meta, meta.schema, pool: ctx.memory_pool).execute(0, ctx)
        else
          meta = IOFormat::Parquet::Reader.read_metadata(@store, path)
          IOFormat::Parquet::ParquetScanExec.new(@store, path, meta, @rollup_schema).execute(0, ctx)
        end
      end

      # Materializes sorted bucket accumulators into a canonical rollup `Arrow::RecordBatch`.
      private def build_batch_from_accs(
        accs : Hash(BucketKey, BucketAcc),
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        keys = accs.keys
        keys.sort! do |a, b|
          c = a.tenant_id <=> b.tenant_id
          next c if c != 0
          c = a.series_id <=> b.series_id
          next c if c != 0
          a.bucket_start_ns <=> b.bucket_start_ns
        end

        n = keys.size
        tenants = Array(String).new(n)
        series = Array(String).new(n)
        buckets = Array(Int64).new(n)
        mins = Array(Float64).new(n)
        maxs = Array(Float64).new(n)
        sums = Array(Float64).new(n)
        counts = Array(Int64).new(n)
        lasts = Array(Float64).new(n)

        keys.each do |k|
          acc = accs[k]
          tenants << k.tenant_id
          series << k.series_id
          buckets << k.bucket_start_ns
          mins << acc.min_val
          maxs << acc.max_val
          sums << acc.sum_val
          counts << acc.count_val
          lasts << acc.last_val
        end

        cols = [
          Arrow::Utf8ViewArray.from_values(tenants, pool: pool),
          Arrow::Utf8ViewArray.from_values(series, pool: pool),
          Arrow::Int64Array.from_values(buckets, pool: pool),
          Arrow::Float64Array.from_values(mins, pool: pool),
          Arrow::Float64Array.from_values(maxs, pool: pool),
          Arrow::Float64Array.from_values(sums, pool: pool),
          Arrow::Int64Array.from_values(counts, pool: pool),
          Arrow::Float64Array.from_values(lasts, pool: pool),
        ] of Arrow::ColumnArray

        Arrow::RecordBatch.new(@rollup_schema, cols, n, nil)
      end

      # Extracts a non-null integer timestamp value at `row` as `Int64`, or `nil` if unsupported.
      private def extract_int64(col : Arrow::ColumnArray, row : Int32) : Int64?
        case col
        when Arrow::Int64Array  then col.raw_value(row)
        when Arrow::Int32Array  then col.raw_value(row).to_i64
        when Arrow::UInt64Array then col.raw_value(row).to_i64!
        when Arrow::UInt32Array then col.raw_value(row).to_i64
        else                         nil
        end
      end

      # Extracts a non-null numeric value at `row` as `Float64`, or `nil` if unsupported.
      private def extract_float64(col : Arrow::ColumnArray, row : Int32) : Float64?
        case col
        when Arrow::Float64Array then col.raw_value(row)
        when Arrow::Float32Array then col.raw_value(row).to_f64
        when Arrow::Int64Array   then col.raw_value(row).to_f64
        when Arrow::Int32Array   then col.raw_value(row).to_f64
        when Arrow::UInt64Array  then col.raw_value(row).to_f64
        when Arrow::UInt32Array  then col.raw_value(row).to_f64
        else                          nil
        end
      end

      # Extracts a non-null string or integer identifier at `row` as `String`.
      private def extract_string(col : Arrow::ColumnArray, row : Int32) : String
        case col
        when Arrow::Utf8ViewArray then String.new(col.raw_bytes(row))
        when Arrow::Int64Array    then col.raw_value(row).to_s
        when Arrow::UInt64Array   then col.raw_value(row).to_s
        when Arrow::Int32Array    then col.raw_value(row).to_s
        else                           ""
        end
      end
    end
  end
end
