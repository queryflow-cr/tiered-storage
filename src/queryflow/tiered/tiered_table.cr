require "sync"
require "wait_group"
require "queryflow-bloom"
require "arrow-parquet"
require "arrow-vortex"
require "queryflow-search"
require "./query_scope"
require "./lru_cache"
require "./mmap_reader"
require "./manifest"
require "./companion_index"
require "./trace_index"
require "./rollup"
require "./object_wal"
require "./batch_chain"
require "./schema_evolution"

module QueryFlow
  module Tiered
    # On-disk columnar file format for cold-tier files.
    #
    # ```
    # config = QueryFlow::Tiered::TieredConfig.new(
    #   table_name: "traces",
    #   cold_format: QueryFlow::Tiered::ColdFormat::Vortex,
    # )
    # ```
    enum ColdFormat : UInt8
      # Apache Parquet columnar format (`.parquet`).
      Parquet
      # Vortex columnar format (`.vortex`).
      Vortex
    end

    # On-disk directory layout for cold-tier files.
    #
    # ```
    # config = QueryFlow::Tiered::TieredConfig.new(
    #   table_name: "logs",
    #   cold_layout: QueryFlow::Tiered::ColdLayout::HivePartitioned,
    #   hive_prefix: "otel/logs",
    # )
    # ```
    enum ColdLayout : UInt8
      # `{cold_root}/{node_id}/cold/{table_name}/part-{20-digit-seq}.{parquet|vortex}`
      NodePrefixed
      # Swift/Rust Sequins Hive-partitioned layout:
      # `{cold_root}/{hive_prefix}/year=YYYY/month=MM/day=DD/{ts_nanos}-{node_id}-{seq}.{vortex|parquet}`
      HivePartitioned
    end

    # Configuration for a `TieredTable` (hot `BatchChain` + cold Parquet/Vortex +
    # transactional `TableManifest` + co-located Bloom/Trigram `.cidx` + persisted
    # `InvertedIndexSegment` `.fts` skip indexes + multi-tenancy).
    #
    # ```
    # config = QueryFlow::Tiered::TieredConfig.new(
    #   table_name: "logs",
    #   node_id: "node-1",
    #   cold_root: "observability",
    #   time_column: "ts",
    #   bloom_columns: ["trace_id", "service"],
    #   trigram_columns: ["body"],
    #   cold_format: QueryFlow::Tiered::ColdFormat::Vortex,
    # )
    # ```
    struct TieredConfig
      # Logical table name used in cold paths, manifests, and EXPLAIN output.
      getter table_name : String

      # Writer node identifier embedded in cold filenames and WAL watermarks.
      getter node_id : String

      # Root object-store prefix for cold files, manifests, and trace indexes.
      getter cold_root : String

      # Optional timestamp column name (nanoseconds) used for time bounds, Hive partitioning, and retention.
      getter time_column : String?

      # Columns indexed with SBBF Bloom filters in hot nodes and cold `.cidx` sidecars.
      getter bloom_columns : Array(String)

      # Text columns indexed with adaptive `TrigramIndex` skip bitsets in `.cidx` sidecars.
      getter trigram_columns : Array(String)

      # Text columns indexed in persisted BM25 `.fts` `InvertedIndexSegment` sidecars.
      getter fts_columns : Array(String)

      # Row threshold on the hot `BatchChain` that triggers flush eligibility.
      getter hot_max_rows : Int64

      # Estimated memory byte threshold on the hot `BatchChain` that triggers flush eligibility.
      getter hot_max_bytes : Int64

      # Optional maximum age in nanoseconds of the oldest unflushed hot batch before flush eligibility.
      getter hot_max_age_ns : Int64?

      # Whether `#append` automatically spawns a non-blocking flush when hot thresholds are crossed.
      getter? auto_flush : Bool

      # Optional data retention window in nanoseconds for `TieredTable#run_retention`.
      getter retention_ns : Int64?

      # Writer options passed to `IOFormat::Parquet::Writer` when `cold_format` is `ColdFormat::Parquet`.
      getter parquet_options : IOFormat::Parquet::WriterOptions

      # Writer options passed to `Vortex::Writer` when `cold_format` is `ColdFormat::Vortex`.
      getter vortex_options : Vortex::WriterOptions

      # Columnar file format (`ColdFormat::Parquet` or `ColdFormat::Vortex`) for newly flushed cold files.
      getter cold_format : ColdFormat

      # Directory layout (`ColdLayout::NodePrefixed` or `ColdLayout::HivePartitioned`) for cold files.
      getter cold_layout : ColdLayout

      # Optional custom prefix override for `ColdLayout::HivePartitioned` (defaults to `table_name`).
      getter hive_prefix : String?

      # Whether co-located `.cidx` `CompanionIndex` sidecars are written on flush and compaction.
      getter? write_companion_index : Bool

      # Whether co-located `.fts` `InvertedIndexSegment` sidecars are written on flush and compaction.
      getter? write_fts_index : Bool

      # Optional upper bound on distinct indexed FTS terms per `.fts` segment.
      getter fts_max_terms : Int64?

      # Whether cold file tracking uses atomic CAS `TableManifest` snapshots (enabled by default).
      getter? use_manifest : Bool

      # Default tenant identifier used when `tenant_id` is not explicitly supplied (`"default"`).
      getter tenant_id : String

      # Enables per-tenant isolated hot chains, cold prefixes, and manifest namespaces.
      getter? multi_tenant : Bool

      # Target byte size for compacted cold files (default 64 MiB).
      getter target_cold_file_bytes : Int64

      # Time bucket width in nanoseconds used to group cold files during compaction (default 1 hour).
      getter compaction_bucket_ns : Int64

      # Grace period before physically deleting superseded cold files after compaction (default 60s).
      getter compaction_grace_period : Time::Span

      # Maximum number of entries in each bounded LRU metadata/index cache (default 1024).
      getter max_cache_entries : Int32

      # Optional monotonic writer fencing token enforced on manifest CAS commits.
      getter fencing_token : UInt64?

      # Optional column names to sort by before writing cold files (improves zone-map and compression locality).
      getter sort_columns : Array(String)

      # Optional high-cardinality trace ID column indexed in per-day `.tidx` `TraceIndexManager` files.
      getter trace_id_column : String?

      # Local cache TTL for `ManifestStore#load_latest`.
      getter manifest_cache_ttl : Time::Span

      # Number of cold files prefetched ahead during streaming scans.
      getter scan_prefetch : Int32

      # Whether successful flushes automatically persist and truncate the attached `ObjectWal`.
      getter? auto_advance_wal_watermark : Bool

      # Optional point-in-time recovery retention window protecting recent manifest snapshots from GC.
      getter pitr_retention : Time::Span?

      # Target logical row count when coalescing tiny hot batches via `BatchChain#compact_small_batches`.
      getter hot_compact_target_rows : Int32

      # Whether local cold file reads are accelerated with zero-copy `MmapLocalReadStore`.
      getter? enable_mmap : Bool

      # Creates a `TieredConfig` for `TieredTable`.
      def initialize(
        @table_name : String,
        @node_id : String = "local",
        @cold_root : String = "",
        @time_column : String? = nil,
        @bloom_columns : Array(String) = [] of String,
        @trigram_columns : Array(String) = [] of String,
        @hot_max_rows : Int64 = 50_000_i64,
        @retention_ns : Int64? = nil,
        @parquet_options : IOFormat::Parquet::WriterOptions = IOFormat::Parquet::WriterOptions.new,
        @vortex_options : Vortex::WriterOptions = Vortex::WriterOptions.new,
        @cold_format : ColdFormat = ColdFormat::Parquet,
        @cold_layout : ColdLayout = ColdLayout::NodePrefixed,
        @hive_prefix : String? = nil,
        write_companion_index : Bool? = nil,
        fts_columns : Array(String)? = nil,
        @write_fts_index : Bool = true,
        @fts_max_terms : Int64? = 100_000_i64,
        @use_manifest : Bool = true,
        @tenant_id : String = "default",
        @multi_tenant : Bool = false,
        @target_cold_file_bytes : Int64 = 64_i64 * 1024 * 1024,
        @compaction_bucket_ns : Int64 = 3_600_000_000_000_i64,
        @compaction_grace_period : Time::Span = 60.seconds,
        @max_cache_entries : Int32 = 1024,
        @fencing_token : UInt64? = nil,
        @hot_max_bytes : Int64 = 64_i64 * 1024 * 1024,
        @hot_max_age_ns : Int64? = nil,
        @auto_flush : Bool = false,
        @sort_columns : Array(String) = [] of String,
        @trace_id_column : String? = nil,
        @manifest_cache_ttl : Time::Span = ManifestStore::DEFAULT_CACHE_TTL,
        @scan_prefetch : Int32 = 2,
        @auto_advance_wal_watermark : Bool = true,
        @pitr_retention : Time::Span? = nil,
        @hot_compact_target_rows : Int32 = 32_768,
        @enable_mmap : Bool = true,
      )
        # Companion indexes (.cidx) are enabled by default for ALL layouts including Hive!
        @write_companion_index = write_companion_index.nil? ? true : write_companion_index
        @fts_columns = fts_columns || @trigram_columns
      end

      # Returns `@hive_prefix` (or `@table_name` if unset) stripped of leading/trailing `'/'`.
      def effective_hive_prefix : String
        (@hive_prefix || @table_name).strip('/')
      end
    end

    # Internal single-batch stream feeding `Parquet::Writer` / `Vortex::Writer` with
    # deterministic cleanup on early exit or error.
    private class SingleBatchStream < RecordBatchStream
      # Schema of the single yielded batch.
      getter schema : Arrow::Schema
      @batch : Arrow::RecordBatch?
      @watermark_sent = false
      @closed = false

      # Creates a stream taking ownership of `batch`.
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

    # Zero-IO empty cold stream returned when a predicate on a column missing from
    # an older cold file is provably false (all-NULL comparison) for every row.
    private class EmptyColdStream < RecordBatchStream
      # Expected output schema of this empty stream.
      getter schema : Arrow::Schema
      @watermark_sent = false
      @closed = false

      # Creates an empty stream with `@schema`.
      def initialize(@schema : Arrow::Schema)
      end

      # Emits `Watermark::MAX` on the first call and `EndOfStream` thereafter.
      def next_message : StreamMessage
        return EndOfStream.new if @closed
        unless @watermark_sent
          @watermark_sent = true
          return Watermark::MAX
        end
        @closed = true
        EndOfStream.new
      end

      # Marks this stream closed.
      def close : Nil
        @closed = true
      end
    end

    # Schema-adapting wrapper stream that maps a cold file's physical columns by name
    # into the caller's expected projected schema (filling missing columns with nulls,
    # reordering columns, and widening compatible numeric types).
    private class SchemaAdaptStream < RecordBatchStream
      # Target aligned output schema.
      getter schema : Arrow::Schema
      @inner : RecordBatchStream
      @col_map : Array(Int32?)
      @pool : Arrow::MemoryPool
      @preserve_dictionary : Bool
      @closed = false

      # Wraps `@inner` to align every yielded batch to `@schema` using `@col_map`.
      def initialize(
        @schema : Arrow::Schema,
        @inner : RecordBatchStream,
        @col_map : Array(Int32?),
        @pool : Arrow::MemoryPool,
        @preserve_dictionary : Bool = false,
      )
      end

      # Pulls the next message from `@inner`, aligning any `RecordBatch` to `@schema`.
      def next_message : StreamMessage
        return EndOfStream.new if @closed
        msg = @inner.next_message
        case msg
        when Arrow::RecordBatch
          begin
            TieredSchemaEvolution.align_batch(
              msg,
              @schema,
              @pool,
              @col_map,
              preserve_dictionary: @preserve_dictionary,
            )
          ensure
            msg.release
          end
        when EndOfStream
          @closed = true
          msg
        else
          msg
        end
      end

      # Closes this wrapper and its underlying `@inner` stream.
      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end
    end

    # Zero-copy deletion-vector filtering stream that masks out tombstoned
    # file-local row IDs during cold-file scans.
    private class DeletionVectorStream < RecordBatchStream
      # Output schema matching `@inner`.
      getter schema : Arrow::Schema
      @inner : RecordBatchStream
      @deleted_ids : Set(Int64)
      @pool : Arrow::MemoryPool
      @row_offset : Int64 = 0_i64
      @closed = false

      # Wraps `@inner`, filtering out all 0-based file-local row IDs present in `@deleted_ids`.
      def initialize(
        @schema : Arrow::Schema,
        @inner : RecordBatchStream,
        @deleted_ids : Set(Int64),
        @pool : Arrow::MemoryPool,
      )
      end

      # Pulls the next message from `@inner`, masking out tombstoned rows via a `SelectionVector`.
      def next_message : StreamMessage
        return EndOfStream.new if @closed
        loop do
          msg = @inner.next_message
          case msg
          when Arrow::RecordBatch
            rc = msg.row_count
            if rc == 0
              msg.release
              next
            end

            base = @row_offset
            @row_offset += rc.to_i64

            # Fast check: see if any row in [base, base + rc) is deleted
            any_deleted = false
            rc.times do |i|
              if @deleted_ids.includes?(base + i.to_i64)
                any_deleted = true
                break
              end
            end
            return msg unless any_deleted

            keep = [] of UInt32
            orig_sel = msg.selection
            rc.times do |i|
              unless @deleted_ids.includes?(base + i.to_i64)
                phys = orig_sel ? orig_sel[i] : i.to_u32
                keep << phys
              end
            end

            if keep.empty?
              msg.release
              next
            end

            sel = Arrow::SelectionVector.from_indices(keep, pool: @pool)
            begin
              cols = Array(Arrow::ColumnArray).new(msg.column_count) { |ci| msg[ci].retain }
              filtered = Arrow::RecordBatch.new(msg.schema, cols, msg.physical_row_count, sel)
              msg.release
              return filtered
            rescue ex
              sel.release
              msg.release
              raise ex
            end
          when EndOfStream
            @closed = true
            return msg
          else
            return msg
          end
        end
      end

      # Closes this deletion-vector stream and its underlying `@inner` stream.
      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end
    end

    # Generalized Hot/Cold Tiered Storage `TableProvider`.
    #
    # - **Hot tier**: thread-safe `BatchChain` of immutable off-GC `RecordBatch`es.
    # - **Cold tier**: immutable Apache Parquet or Vortex 0.76 (`.vortex`) files in
    #   any `IOStore::ObjectStore`, tracked transactionally via atomic CAS
    #   `TableManifest` (`_manifest/latest.json` + `_manifest/v<N>.json`), with
    #   co-located `.cidx` `CompanionIndex` (Bloom + adaptive Trigram) and persisted
    #   `.fts` `InvertedIndexSegment` sidecars enabled across all layouts.
    # - **Non-blocking write-then-evict flush**: encodes and uploads cold artifacts
    #   and commits the manifest OUTSIDE `@transition_mutex`, holding it only for the
    #   microsecond in-memory atomic swap.
    # - **Time-bucketed streaming compaction**, **fencing tokens**, **grace-period
    #   deletion**, **multi-tenancy**, **GDPR row/predicate/tenant deletes**, and
    #   **bounded thread-safe LRU caches**.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # store = IOStore::MemoryObjectStore.new
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # config = QueryFlow::Tiered::TieredConfig.new(table_name: "logs", cold_root: "logs", time_column: "ts")
    # table = QueryFlow::Tiered::TieredTable.new(schema, store, config)
    #
    # batch = Arrow::RecordBatch.new(schema, [
    #   Arrow::Int64Array.from_values([1_700_000_000_000_000_000_i64], pool: pool),
    #   Arrow::Utf8ViewArray.from_values(["api"], pool: pool),
    # ] of Arrow::ColumnArray)
    # table.append(batch)
    # batch.release
    # table.flush_to_cold(pool)
    # table.release
    # ```
    class TieredTable
      include TableProvider

      # Filename prefix for node-prefixed cold part files (`"part-"`).
      PART_PREFIX = "part-"

      # File extension for Apache Parquet cold files (`".parquet"`).
      PQ_SUFFIX = ".parquet"

      # File extension for Vortex cold files (`".vortex"`).
      VTX_SUFFIX = ".vortex"

      # File extension for co-located `CompanionIndex` sidecars (`".cidx"`).
      CIDX_SUFFIX = ".cidx"

      # File extension for co-located BM25 `InvertedIndexSegment` sidecars (`".fts"`).
      FTS_SUFFIX = ".fts"

      # File extension for external binary deletion-vector sidecars (`".tombstone"`).
      TOMBSTONE_SUFFIX = ".tombstone"

      # Maximum number of tombstoned row IDs stored inline in `ManifestFileEntry#deleted_row_ids`
      # before spilling to an external `.tombstone` sidecar object (`10_000`).
      INLINE_TOMBSTONE_LIMIT = 10_000

      # Current Arrow schema of this tiered table.
      getter schema : Arrow::Schema

      # Underlying object store persisting cold data files, sidecars, and manifests.
      getter store : IOStore::ObjectStore

      # Table configuration controlling flush thresholds, cold format, indexes, and multi-tenancy.
      getter config : TieredConfig

      # Default tenant's hot-tier `BatchChain`.
      getter hot : BatchChain

      # Optional attached `ObjectWal` for crash-safe durability before flush.
      getter wal : ObjectWal?

      # Default `ManifestStore` for single-tenant or default-tenant cold metadata.
      getter manifest_store : ManifestStore

      # Optional per-day `TraceIndexManager` when `TieredConfig#trace_id_column` is set.
      getter trace_index : TraceIndexManager?

      {% if flag?(:execution_context) %}
        @@flush_ctx_mutex = Sync::Mutex.new
        @@flush_exec_ctx = Atomic(Fiber::ExecutionContext::Parallel?).new(nil)

        # Lazily initializes and returns the shared parallel `Fiber::ExecutionContext`
        # used for background cold flushes and parallel Vortex encoding.
        protected def self.shared_flush_execution_context : Fiber::ExecutionContext::Parallel
          if ctx = @@flush_exec_ctx.get
            return ctx
          end
          @@flush_ctx_mutex.synchronize do
            if ctx = @@flush_exec_ctx.get
              return ctx
            end
            workers = Math.min(8, Math.max(2, System.cpu_count.to_i32))
            ctx = Fiber::ExecutionContext::Parallel.new("queryflow-cold-flush", maximum: workers).tap(&.scale_up)
            @@flush_exec_ctx.set(ctx)
            ctx
          end
        end
      {% end %}

      # Builds a `TaskContext` backed by `pool` (and the shared parallel flush execution context when enabled).
      private def background_task_context(pool : Arrow::MemoryPool) : TaskContext
        {% if flag?(:execution_context) %}
          exec_ctx = @config.vortex_options.execution_context || TieredTable.shared_flush_execution_context
          TaskContext.new(RuntimeEnv.new(memory_pool: pool, execution_context: exec_ctx))
        {% else %}
          TaskContext.new(RuntimeEnv.new(memory_pool: pool))
        {% end %}
      end

      @flush_mutex = Sync::Mutex.new
      @transition_mutex = Sync::RWLock.new
      @cache_mutex = Sync::RWLock.new
      @tenant_hot_mutex = Sync::RWLock.new
      @tenant_hot = {} of String => BatchChain
      @tenant_flush_mutexes = {} of String => Sync::Mutex
      @tenant_transition_mutexes = {} of String => Sync::RWLock
      @tenant_auto_flushing = {} of String => Atomic(Bool)
      @tenant_hot_compacting = {} of String => Atomic(Bool)
      @hot_compact_wg = WaitGroup.new
      @hot_compact_inflight = Atomic(Int32).new(0)
      @released = Atomic(Bool).new(false)
      @tenant_manifests_mutex = Sync::RWLock.new
      @tenant_manifests = {} of String => ManifestStore
      @bucket_compact_mutex = Sync::RWLock.new
      @bucket_compact_locks = {} of {String, Int64} => Sync::Mutex
      @part_seq : Atomic(UInt64)
      @cold_files_cache = {} of String? => {Array(String), Time::Instant}
      @cold_files_cache_ttl : Time::Span = 2.seconds
      @vortex_meta_cache : LruCache(String, Vortex::FileMetadata)
      @parquet_meta_cache : LruCache(String, IOFormat::Parquet::FileMetaData)
      @vortex_time_range_cache : LruCache(String, {Int64, Int64}?)
      @cidx_cache : LruCache(String, CompanionIndex?)
      @fts_cache : LruCache(String, Search::InvertedIndexSegment?)
      @cidx_reads_count = Atomic(Int64).new(0_i64)
      @auto_flush_pool : Arrow::MemoryPool?
      @mmap_store : MmapLocalReadStore? = nil
      @hot_bloom_columns : Array(String)

      # Creates a new `TieredTable` backed by `@store` and configured by `@config`.
      def initialize(
        @schema : Arrow::Schema,
        @store : IOStore::ObjectStore,
        @config : TieredConfig,
        @wal : ObjectWal? = nil,
        @auto_flush_pool : Arrow::MemoryPool? = nil,
      )
        hot_blooms = @config.bloom_columns.dup
        if (tc = @config.trace_id_column) && !hot_blooms.includes?(tc)
          hot_blooms << tc
        end
        @hot_bloom_columns = hot_blooms
        @hot = BatchChain.new(@schema, bloom_columns: @hot_bloom_columns)
        @tenant_hot[@config.tenant_id] = @hot
        @tenant_flush_mutexes[@config.tenant_id] = @flush_mutex
        @tenant_transition_mutexes[@config.tenant_id] = @transition_mutex
        @vortex_meta_cache = LruCache(String, Vortex::FileMetadata).new(@config.max_cache_entries)
        @parquet_meta_cache = LruCache(String, IOFormat::Parquet::FileMetaData).new(@config.max_cache_entries)
        @vortex_time_range_cache = LruCache(String, {Int64, Int64}?).new(@config.max_cache_entries)
        @cidx_cache = LruCache(String, CompanionIndex?).new(Math.min(64, @config.max_cache_entries))
        @fts_cache = LruCache(String, Search::InvertedIndexSegment?).new(@config.max_cache_entries)
        if @config.enable_mmap? && @store.is_a?(IOStore::LocalObjectStore)
          @mmap_store = MmapLocalReadStore.new(
            @store.as(IOStore::LocalObjectStore),
            max_entries: Math.min(256, @config.max_cache_entries),
          )
        end
        @manifest_store = ManifestStore.new(@store, manifest_dir, cache_ttl: @config.manifest_cache_ttl)
        if @config.trace_id_column
          @trace_index = TraceIndexManager.new(@store, table_root_dir, max_cache_entries: Math.max(64, @config.max_cache_entries // 4))
        end
        @part_seq = Atomic(UInt64).new(discover_max_part_seq)
      end

      # Opens a scoped `TieredTable`, yields it to the block, and deterministically
      # releases hot batches and mmap caches when the block exits.
      def self.open(
        schema : Arrow::Schema,
        store : IOStore::ObjectStore,
        config : TieredConfig,
        wal : ObjectWal? = nil,
        auto_flush_pool : Arrow::MemoryPool? = nil,
        & : TieredTable -> U
      ) : U forall U
        table = new(schema, store, config, wal: wal, auto_flush_pool: auto_flush_pool)
        begin
          yield table
        ensure
          table.release
        end
      end

      # Returns the object store used for cold file reads (`MmapLocalReadStore` when
      # mmap acceleration is active on a `LocalObjectStore`, otherwise `#store`).
      def cold_read_store : IOStore::ObjectStore
        @mmap_store || @store
      end

      # Returns `true` if zero-copy `mmap` cold file reads are enabled for this table.
      def mmap_enabled? : Bool
        !@mmap_store.nil?
      end

      # Returns the number of currently cached `MmapRegion` entries (`0` if mmap is disabled).
      def mmap_cache_size : Int32
        @mmap_store.try(&.cache.size) || 0
      end

      # Returns the cumulative number of `MmapFileCache` hits (`0` if mmap is disabled).
      def mmap_cache_hits : Int64
        @mmap_store.try(&.cache.hits) || 0_i64
      end

      # Returns the cumulative number of `.cidx` sidecar object-store reads performed.
      def cidx_reads_count : Int64
        @cidx_reads_count.get
      end

      # Resets `#cidx_reads_count` to zero.
      def reset_cidx_reads_count : Nil
        @cidx_reads_count.set(0_i64)
      end

      # Returns the root object-store directory prefix for this table's metadata and indexes.
      def table_root_dir : String
        if @config.cold_layout.hive_partitioned?
          hive_cold_dir
        else
          StorePaths.join(@config.cold_root, @config.table_name)
        end
      end

      # Returns the base object-store directory prefix for `_manifest` snapshots.
      def manifest_dir : String
        StorePaths.join(table_root_dir, "_manifest")
      end

      # Returns the manifest directory prefix for `tenant_id` (isolated under
      # `_manifest/tenants/{tenant_id}` when `multi_tenant?` is enabled).
      def manifest_dir_for(tenant_id : String) : String
        if @config.multi_tenant?
          StorePaths.join(manifest_dir, "tenants", tenant_id)
        else
          manifest_dir
        end
      end

      # Returns the `ManifestStore` for `tenant_id` (creating it lazily in multi-tenant mode).
      def manifest_store_for(tenant_id : String? = nil) : ManifestStore
        return @manifest_store unless @config.multi_tenant?
        tid = tenant_id || @config.tenant_id
        if existing = @tenant_manifests_mutex.read { @tenant_manifests[tid]? }
          return existing
        end
        @tenant_manifests_mutex.write do
          @tenant_manifests[tid] ||= ManifestStore.new(@store, manifest_dir_for(tid), cache_ttl: @config.manifest_cache_ttl)
        end
      end

      # Loads the latest `TableManifest` for `tenant_id`, or `nil` if manifests are
      # disabled or no snapshot has been committed yet.
      def latest_manifest(tenant_id : String? = nil, bypass_cache : Bool = false) : TableManifest?
        return nil unless @config.use_manifest?
        manifest_store_for(tenant_id).load_latest(bypass_cache: bypass_cache)
      end

      # Returns the latest committed manifest `snapshot_id` for `tenant_id`, or `nil` if unavailable.
      protected def latest_manifest_snapshot_id(tenant_id : String? = nil) : UInt64?
        latest_manifest(tenant_id).try(&.snapshot_id)
      end

      # Dynamically evolves this table's schema in-place (e.g. when auto-promoting
      # newly discovered telemetry attributes into first-class Vortex columns).
      # Aligns all hot `BatchChain`s immediately; historical cold Vortex/Parquet
      # files continue to be read lazily via `TieredSchemaEvolution`.
      def evolve_schema!(
        new_schema : Arrow::Schema,
        pool : Arrow::MemoryPool = @auto_flush_pool || Arrow::MemoryPool.default,
      ) : Nil
        @tenant_hot_mutex.write do
          return unless SchemaEvolution.needs_alignment?(@schema, new_schema)
          @tenant_hot.each_value do |chain|
            chain.evolve_schema!(new_schema, pool)
          end
          @schema = new_schema
        end
      end

      # Returns the isolated hot `BatchChain` for `tenant_id`.
      def hot_chain_for(tenant_id : String) : BatchChain
        if existing = @tenant_hot_mutex.read { @tenant_hot[tenant_id]? }
          return existing
        end
        @tenant_hot_mutex.write do
          @tenant_hot[tenant_id] ||= BatchChain.new(@schema, bloom_columns: @hot_bloom_columns)
        end
      end

      # Returns the cumulative number of hot `ChainNode`s pruned during scans for `tenant_id`.
      def hot_nodes_pruned_total(tenant_id : String? = nil) : Int64
        eff_tid = tenant_id || @config.tenant_id
        chain = @tenant_hot_mutex.read { @tenant_hot[eff_tid]? }
        chain ? chain.hot_nodes_pruned_total : 0_i64
      end

      # Resets the hot-node pruning counter for `tenant_id` to zero.
      def reset_hot_nodes_pruned_total(tenant_id : String? = nil) : Nil
        eff_tid = tenant_id || @config.tenant_id
        chain = @tenant_hot_mutex.read { @tenant_hot[eff_tid]? }
        chain.try(&.reset_hot_nodes_pruned_total)
      end

      # Returns all tenant IDs currently holding unflushed hot data.
      def hot_tenant_ids : Array(String)
        @tenant_hot_mutex.read do
          ids = [] of String
          @tenant_hot.each do |tid, chain|
            ids << tid if chain.batch_count > 0
          end
          ids.sort!
          ids
        end
      end

      # Total hot row count for `tenant_id`, or across all tenants when `tenant_id` is nil.
      def hot_row_count(tenant_id : String? = nil) : Int64
        if tid = tenant_id
          chain = @tenant_hot_mutex.read { @tenant_hot[tid]? }
          return chain ? chain.row_count : 0_i64
        end
        chains = @tenant_hot_mutex.read { @tenant_hot.values }
        chains.sum(&.row_count)
      end

      # Total hot batch count for `tenant_id`, or across all tenants when `tenant_id` is nil.
      def hot_batch_count(tenant_id : String? = nil) : Int32
        if tid = tenant_id
          chain = @tenant_hot_mutex.read { @tenant_hot[tid]? }
          return chain ? chain.batch_count : 0
        end
        chains = @tenant_hot_mutex.read { @tenant_hot.values }
        chains.sum(&.batch_count)
      end

      # Discovers all tenant IDs known locally or persisted under `_manifest/tenants/`.
      def discover_all_tenant_ids : Array(String)
        return [@config.tenant_id] unless @config.multi_tenant?
        tenants = Set(String).new
        @tenant_hot_mutex.read do
          @tenant_hot.each_key { |k| tenants << k }
        end
        @tenant_manifests_mutex.read do
          @tenant_manifests.each_key { |k| tenants << k }
        end
        prefix = StorePaths.join(manifest_dir, "tenants") + "/"
        StorePaths.list_recursive(@store, prefix).each do |p|
          rel = p.starts_with?(prefix) ? p[prefix.size..] : p
          if slash = rel.index('/')
            tid = rel[0...slash]
            tenants << tid unless tid.empty?
          end
        end
        tenants.to_a.sort!
      end

      # Returns (lazily creating) the per-tenant flush serialization mutex.
      private def flush_mutex_for(tenant_id : String) : Sync::Mutex
        if existing = @tenant_hot_mutex.read { @tenant_flush_mutexes[tenant_id]? }
          return existing
        end
        @tenant_hot_mutex.write do
          @tenant_flush_mutexes[tenant_id] ||= Sync::Mutex.new
        end
      end

      # Returns (lazily creating) the per-tenant hot-to-cold transition `RWLock`.
      private def transition_mutex_for(tenant_id : String) : Sync::RWLock
        if existing = @tenant_hot_mutex.read { @tenant_transition_mutexes[tenant_id]? }
          return existing
        end
        @tenant_hot_mutex.write do
          @tenant_transition_mutexes[tenant_id] ||= Sync::RWLock.new
        end
      end

      # Returns (lazily creating) the per-tenant atomic in-flight auto-flush guard flag.
      private def auto_flush_flag_for(tenant_id : String) : Atomic(Bool)
        if existing = @tenant_hot_mutex.read { @tenant_auto_flushing[tenant_id]? }
          return existing
        end
        @tenant_hot_mutex.write do
          @tenant_auto_flushing[tenant_id] ||= Atomic(Bool).new(false)
        end
      end

      # Returns (lazily creating) the per-tenant atomic in-flight hot-compaction guard flag.
      private def hot_compact_flag_for(tenant_id : String) : Atomic(Bool)
        if existing = @tenant_hot_mutex.read { @tenant_hot_compacting[tenant_id]? }
          return existing
        end
        @tenant_hot_mutex.write do
          @tenant_hot_compacting[tenant_id] ||= Atomic(Bool).new(false)
        end
      end

      # Returns (lazily creating) the per-`(tenant_id, bucket_id)` cold compaction mutex.
      private def bucket_compact_mutex_for(tenant_id : String, bucket_id : Int64) : Sync::Mutex
        key = {tenant_id, bucket_id}
        if existing = @bucket_compact_mutex.read { @bucket_compact_locks[key]? }
          return existing
        end
        @bucket_compact_mutex.write do
          @bucket_compact_locks[key] ||= Sync::Mutex.new
        end
      end

      # Extracts the tenant identifier from a `.../tenants/<id>/...` cold object path, or `nil`.
      private def extract_tenant_from_path(path : String) : String?
        if m = path.match(/(?:^|\/)tenants\/([^\/]+)\//)
          m[1]
        else
          nil
        end
      end

      # Acquires flush mutexes for `tenant_ids` in deterministic sorted order to prevent deadlocks.
      private def with_flush_locks(tenant_ids : Array(String), &block)
        sorted = tenant_ids.uniq.sort
        acquired = Array(Sync::Mutex).new(sorted.size)
        begin
          sorted.each do |tid|
            m = flush_mutex_for(tid)
            m.lock
            acquired << m
          end
          yield
        ensure
          acquired.reverse_each(&.unlock)
        end
      end

      # Clears the cached cold file listing used when manifests are disabled.
      def invalidate_cold_cache : Nil
        @cache_mutex.write do
          @cold_files_cache.clear
        end
      end

      # Returns `Boundedness::Bounded` for `TieredTable` snapshots.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Exposes CBO `TableStatistics` directly from `TableManifest` aggregates
      # (plus hot-tier row count) without reading any cold data files.
      def statistics(tenant_id : String? = nil) : TableStatistics?
        eff_tid = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)
        hot_r = hot_row_count(eff_tid)
        if snap = latest_manifest(eff_tid)
          return snap.to_table_statistics(
            @schema,
            hot_rows: hot_r,
            tenant_id: eff_tid,
          )
        end
        hot_r > 0_i64 ? TableStatistics.new(row_count: hot_r) : nil
      end

      # Returns the node-prefixed cold directory prefix for `tenant_id`.
      def node_cold_dir(tenant_id : String = @config.tenant_id) : String
        if @config.multi_tenant?
          StorePaths.join(@config.cold_root, "tenants", tenant_id, @config.node_id, "cold", @config.table_name)
        else
          StorePaths.join(@config.cold_root, @config.node_id, "cold", @config.table_name)
        end
      end

      # Returns the Hive-partitioned cold directory prefix (optionally scoped to `tenant_id`).
      def hive_cold_dir(tenant_id : String? = nil) : String
        if @config.multi_tenant? && tenant_id
          StorePaths.join(@config.cold_root, "tenants", tenant_id, @config.effective_hive_prefix)
        else
          StorePaths.join(@config.cold_root, @config.effective_hive_prefix)
        end
      end

      # Returns `true` if `path` ends with `.parquet` or `.vortex`.
      def self.cold_data_file?(path : String) : Bool
        path.ends_with?(PQ_SUFFIX) || path.ends_with?(VTX_SUFFIX)
      end

      # Derives the co-located `.cidx` `CompanionIndex` sidecar path for `cold_path`.
      def self.cidx_path_for(cold_path : String) : String
        strip_cold_suffix(cold_path) + CIDX_SUFFIX
      end

      # Derives the co-located `.fts` `InvertedIndexSegment` sidecar path for `cold_path`.
      def self.fts_path_for(cold_path : String) : String
        strip_cold_suffix(cold_path) + FTS_SUFFIX
      end

      # Derives the co-located `.tombstone` deletion-vector sidecar path for `cold_path`.
      def self.tombstone_path_for(cold_path : String) : String
        strip_cold_suffix(cold_path) + TOMBSTONE_SUFFIX
      end

      # Strips a trailing `.parquet` or `.vortex` extension from `cold_path`.
      private def self.strip_cold_suffix(cold_path : String) : String
        if cold_path.ends_with?(PQ_SUFFIX)
          cold_path[0...(cold_path.size - PQ_SUFFIX.size)]
        elsif cold_path.ends_with?(VTX_SUFFIX)
          cold_path[0...(cold_path.size - VTX_SUFFIX.size)]
        else
          cold_path
        end
      end

      # Appends a batch to the tenant-isolated hot `BatchChain` (retaining an owned copy).
      # When `tenant_id` is omitted and `multi_tenant` is enabled, automatically routes
      # rows by a `"tenant_id"` Utf8View column if present in the schema; otherwise
      # defaults to `@config.tenant_id` (`"default"`).
      #
      # If `config.auto_flush?` is true and the tenant's hot chain crosses
      # `hot_max_rows`, `hot_max_bytes`, or `hot_max_age_ns`, triggers a non-blocking
      # background flush for that tenant.
      def append(
        batch : Arrow::RecordBatch,
        wal_seq : UInt64 = 0_u64,
        tenant_id : String? = nil,
        ingested_at_ns : Int64 = Time.utc.to_unix_ns.to_i64,
      ) : ChainNode
        pool = @auto_flush_pool || Arrow::MemoryPool.default
        if tid = tenant_id
          node = hot_chain_for(tid).append(batch, wal_seq, ingested_at_ns, explicit_tenant: true, pool: pool)
          maybe_trigger_hot_compact(tid)
          maybe_trigger_auto_flush(tid, ingested_at_ns)
          return node
        end

        if @config.multi_tenant? && batch.row_count > 0
          if tid_col_idx = batch.schema.index_of?("tenant_id")
            col = batch[tid_col_idx]
            if col.is_a?(Arrow::Utf8ViewArray)
              return append_split_by_tenant_column(batch, col, wal_seq, ingested_at_ns)
            end
          end
        end

        node = @hot.append(batch, wal_seq, ingested_at_ns, explicit_tenant: false, pool: pool)
        maybe_trigger_hot_compact(@config.tenant_id)
        maybe_trigger_auto_flush(@config.tenant_id, ingested_at_ns)
        node
      end

      # Routes rows of `batch` into per-tenant hot `BatchChain`s using its `"tenant_id"` column.
      private def append_split_by_tenant_column(
        batch : Arrow::RecordBatch,
        col : Arrow::Utf8ViewArray,
        wal_seq : UInt64,
        ingested_at_ns : Int64,
      ) : ChainNode
        rc = batch.row_count
        orig_sel = batch.selection
        first_phys = orig_sel ? orig_sel[0].to_i32 : 0
        first_tid = col.null?(first_phys) ? @config.tenant_id : String.new(col.raw_bytes(first_phys))

        # Fast path: all rows belong to the same tenant -> zero-copy append!
        single_tenant = true
        (1...rc).each do |i|
          phys = orig_sel ? orig_sel[i].to_i32 : i
          t = col.null?(phys) ? @config.tenant_id : String.new(col.raw_bytes(phys))
          if t != first_tid
            single_tenant = false
            break
          end
        end

        if single_tenant
          node = hot_chain_for(first_tid).append(batch, wal_seq, ingested_at_ns, explicit_tenant: true)
          maybe_trigger_hot_compact(first_tid)
          maybe_trigger_auto_flush(first_tid, ingested_at_ns)
          return node
        end

        # Multi-tenant batch: group row indices per tenant via SelectionVector
        groups = {} of String => Array(UInt32)
        rc.times do |i|
          phys = orig_sel ? orig_sel[i].to_i32 : i
          t = col.null?(phys) ? @config.tenant_id : String.new(col.raw_bytes(phys))
          (groups[t] ||= [] of UInt32) << phys.to_u32
        end

        pool = @auto_flush_pool || Arrow::MemoryPool.default
        last_node : ChainNode? = nil
        groups.each do |tid, indices|
          sel = Arrow::SelectionVector.from_indices(indices, pool: pool)
          cols = Array(Arrow::ColumnArray).new(batch.column_count) { |ci| batch[ci].retain }
          sub = Arrow::RecordBatch.new(batch.schema, cols, batch.physical_row_count, sel)
          begin
            last_node = hot_chain_for(tid).append(sub, wal_seq, ingested_at_ns, explicit_tenant: true)
            maybe_trigger_hot_compact(tid)
            maybe_trigger_auto_flush(tid, ingested_at_ns)
          ensure
            sub.release
          end
        end
        last_node.not_nil!
      end

      # Returns `true` if `tenant_id`'s hot chain (or any tenant's hot chain when
      # `tenant_id` is nil) exceeds `hot_max_rows`, `hot_max_bytes`, or `hot_max_age_ns`.
      def needs_flush?(
        tenant_id : String? = nil,
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
      ) : Bool
        if tid = tenant_id
          chain = @tenant_hot_mutex.read { @tenant_hot[tid]? }
          return false unless chain
          return chain_needs_flush?(chain, now_ns)
        end

        chains = @tenant_hot_mutex.read { @tenant_hot.values }
        chains.any? { |c| chain_needs_flush?(c, now_ns) }
      end

      # Returns `true` if `chain` exceeds configured row, byte, or age flush thresholds at `now_ns`.
      private def chain_needs_flush?(chain : BatchChain, now_ns : Int64) : Bool
        return false if chain.batch_count == 0
        return true if chain.row_count >= @config.hot_max_rows
        return true if @config.hot_max_bytes > 0_i64 && chain.estimated_bytes >= @config.hot_max_bytes
        if (max_age = @config.hot_max_age_ns) && (oldest = chain.oldest_unflushed_ns)
          return true if (now_ns - oldest) >= max_age
        end
        false
      end

      # Spawns an asynchronous hot-tier small-batch coalescer for `tenant_id` if eligible.
      private def maybe_trigger_hot_compact(tenant_id : String) : Nil
        target = @config.hot_compact_target_rows
        return if target <= 0 || @released.get
        chain = hot_chain_for(tenant_id)
        return if chain.approx_batch_count < 16

        flag = hot_compact_flag_for(tenant_id)
        return if flag.swap(true)

        @hot_compact_wg.add(1)
        @hot_compact_inflight.add(1)
        if @released.get
          flag.set(false)
          @hot_compact_inflight.sub(1)
          @hot_compact_wg.done
          return
        end

        pool = @auto_flush_pool || Arrow::MemoryPool.default
        f_mutex = flush_mutex_for(tenant_id)
        spawn do
          begin
            loop do
              break if @released.get
              replaced = f_mutex.synchronize do
                break 0 if @released.get
                chain.compact_small_batches(pool, target_rows: target)
              end
              break if replaced == 0
            end
          rescue
            # Non-critical background compaction; hot batches remain intact on error.
          ensure
            flag.set(false)
            @hot_compact_inflight.sub(1)
            @hot_compact_wg.done
          end
        end
      end

      # Spawns a non-blocking background flush for `tenant_id` when auto-flush thresholds are crossed.
      private def maybe_trigger_auto_flush(tenant_id : String, now_ns : Int64) : Nil
        return unless @config.auto_flush?
        return unless needs_flush?(tenant_id, now_ns)
        flag = auto_flush_flag_for(tenant_id)
        return if flag.swap(true)

        pool = @auto_flush_pool || Arrow::MemoryPool.default
        spawn do
          begin
            flush_to_cold(pool, tenant_id: tenant_id)
          rescue
            # Swallow background flush errors so caller append never crashes;
            # subsequent maintenance/flush ticks will retry cleanly.
          ensure
            flag.set(false)
          end
        end
      end

      # Returns the highest durable WAL watermark for this node across both
      # the transactional `TableManifest` and `ObjectWal` (preventing duplicate
      # replay after a crash between cold flush and WAL watermark persistence).
      def durable_wal_watermark(tenant_id : String? = nil) : UInt64
        manifest_wm = latest_manifest(tenant_id).try(&.max_wal_watermark(@config.node_id)) || 0_u64
        wal_wm = @wal.try(&.load_watermark) || 0_u64
        hot_wm = @tenant_hot_mutex.read do
          best = 0_u64
          @tenant_hot.each_value do |c|
            w = c.durable_watermark
            best = w if w > best
          end
          best
        end
        Math.max(Math.max(hot_wm, wal_wm), manifest_wm)
      end

      # Non-blocking write-then-evict flush of unflushed hot batches into immutable
      # cold Parquet/Vortex file(s) + `.cidx` + optional `.fts` + optional `.tidx`,
      # committed atomically via `TableManifest` CAS alongside the node's durable WAL
      # watermark.
      #
      # When `tenant_id` is `nil`, flushes EACH tenant's hot chain into its own
      # tenant-tagged cold file and tenant manifest so multi-tenant data never leaks
      # across tenants or into `"default"`.
      #
      # ```
      # flushed_rows = table.flush_to_cold(pool)
      # ```
      def flush_to_cold(
        pool : Arrow::MemoryPool,
        tenant_id : String? = nil,
        fencing_token : UInt64? = @config.fencing_token,
      ) : Int64
        if tid = tenant_id
          return flush_single_tenant_to_cold(pool, tid, fencing_token)
        end

        tids = hot_tenant_ids
        return 0_i64 if tids.empty?
        total_rows = 0_i64
        tids.each do |tid|
          total_rows += flush_single_tenant_to_cold(pool, tid, fencing_token)
        end
        total_rows
      end

      # Flushes a single tenant's unflushed hot `BatchChain` to immutable cold storage and updates its manifest.
      private def flush_single_tenant_to_cold(
        pool : Arrow::MemoryPool,
        tenant_id : String,
        fencing_token : UInt64?,
      ) : Int64
        f_mutex = flush_mutex_for(tenant_id)
        t_mutex = transition_mutex_for(tenant_id)

        f_mutex.synchronize do
          chain = hot_chain_for(tenant_id)
          nodes, batches = chain.snapshot_unflushed_nodes_and_batches

          return 0_i64 if nodes.empty?

          max_wal_seq = 0_u64
          nodes.each { |n| max_wal_seq = n.wal_seq if n.wal_seq > max_wal_seq }

          begin
            # Ensure buffered WAL entries are flushed durably before cold swap
            @wal.try(&.sync)

            non_empty = batches.reject(&.empty?)
            if non_empty.empty?
              t_mutex.write { chain.mark_flushed(nodes) }
              chain.evict_flushed
              return 0_i64
            end

            dense = if non_empty.size == 1 && non_empty[0].selection.nil?
                      non_empty[0].retain
                    else
                      Arrow::Kernels.concat_batches(non_empty, @schema, pool)
                    end
            begin
              flushed_rows = dense.row_count.to_i64
              cold_buf, cidx_bytes, fts_bytes, min_t, max_t, col_stats = encode_cold_artifacts(dense, pool)
              cold_size = cold_buf.byte_length
              begin
                ts_ns = min_t || extract_batch_timestamp_ns(dense)
                cold_path, cidx_path, fts_path = next_part_paths(ts_ns, tenant_id: tenant_id)

                # Upload immutable artifacts OUTSIDE transition mutex!
                @store.put(cidx_path, cidx_bytes) if cidx_bytes
                @store.put(fts_path, fts_bytes) if fts_bytes
                @store.put(cold_path, cold_buf.to_slice)
              ensure
                cold_buf.release
              end

              # Update time-partitioned TraceLookupIndex if configured
              if (ti = @trace_index) && (tcol = @config.trace_id_column)
                day_bkt = TraceIndexManager.day_bucket_for(min_t || ts_ns)
                ti.index_file(tenant_id, day_bkt, cold_path, dense, tcol)
              end

              # Commit cold file + node WAL watermark atomically in per-tenant TableManifest
              if @config.use_manifest?
                entry = ManifestFileEntry.new(
                  path: cold_path,
                  tenant_id: tenant_id,
                  node_id: @config.node_id,
                  format: @config.cold_format.vortex? ? "vortex" : "parquet",
                  min_time_ns: min_t,
                  max_time_ns: max_t,
                  row_count: flushed_rows,
                  size_bytes: cold_size,
                  cidx_path: cidx_bytes ? cidx_path : nil,
                  fts_index_path: fts_bytes ? fts_path : nil,
                  column_stats: col_stats,
                )
                begin
                  manifest_store_for(tenant_id).commit(fencing_token: fencing_token) do |snap|
                    snap.files << entry
                    if max_wal_seq > 0_u64
                      prev_wm = snap.wal_watermarks[@config.node_id]? || 0_u64
                      snap.wal_watermarks[@config.node_id] = Math.max(prev_wm, max_wal_seq)
                    end
                    snap
                  end
                rescue ex
                  # Clean up orphan uploaded artifacts if manifest CAS/fencing failed
                  cleanup = [cold_path]
                  cleanup << cidx_path if cidx_bytes
                  cleanup << fts_path if fts_bytes
                  @store.delete_many(cleanup)
                  raise ex
                end
              end

              # Fast in-memory atomic swap ONLY under tenant's transition lock!
              t_mutex.write do
                chain.mark_flushed(nodes)
              end
              invalidate_cold_cache

              chain.evict_flushed

              # Persist coordinated WAL watermark after manifest commit (only when enabled;
              # multi-table databases sharing a single WAL disable this and advance via checkpoint)
              if @config.auto_advance_wal_watermark? && max_wal_seq > 0_u64
                if w = @wal
                  prev = w.load_watermark
                  w.persist_watermark(max_wal_seq) if max_wal_seq > prev
                end
              end

              flushed_rows
            ensure
              dense.release
            end
          ensure
            batches.each(&.release)
          end
        end
      end

      # Discovers active cold `.vortex` and `.parquet` files for this table.
      # Uses O(1) `TableManifest` lookup when a manifest exists (zero `ListObjectsV2`
      # calls!), falling back cleanly to legacy prefix discovery when no manifest exists.
      def discover_cold_files(tenant_id : String? = nil, all_tenants : Bool = false) : Array(String)
        if @config.use_manifest?
          if @config.multi_tenant? && all_tenants && tenant_id.nil?
            paths = [] of String
            discover_all_tenant_ids.each do |tid|
              if snap = latest_manifest(tid)
                snap.files.each { |e| paths << e.path }
              end
            end
            unless paths.empty?
              paths.sort!
              return paths
            end
          elsif snap = latest_manifest(tenant_id)
            eff_tenant = tenant_id || ((@config.multi_tenant? && !all_tenants) ? @config.tenant_id : nil)
            paths = [] of String
            snap.files.each do |entry|
              next if eff_tenant && entry.tenant_id != eff_tenant
              paths << entry.path
            end
            paths.sort!
            return paths
          elsif @config.multi_tenant?
            # Tenant manifest does not exist yet (e.g. after delete_tenant or brand-new tenant)
            return [] of String
          end
        end

        discover_cold_files_legacy(tenant_id: tenant_id, all_tenants: all_tenants)
      end

      # Legacy O(N) prefix-listing discovery used only when no `TableManifest` exists yet
      # (or when `use_manifest: false`). Enforces strict per-tenant isolation.
      private def discover_cold_files_legacy(
        tenant_id : String? = nil,
        all_tenants : Bool = false,
      ) : Array(String)
        eff_tenant : String? = if all_tenants && tenant_id.nil?
          nil
        elsif tenant_id
          tenant_id
        elsif @config.multi_tenant?
          @config.tenant_id
        else
          nil
        end

        use_cache = @store.is_a?(IOStore::LocalObjectStore)
        if use_cache
          @cache_mutex.read do
            if entry = @cold_files_cache[eff_tenant]?
              cached, at = entry
              if (Time.instant - at) < @cold_files_cache_ttl
                return cached
              end
            end
          end
        end

        matched = Set(String).new

        if @config.cold_layout.hive_partitioned?
          if @config.multi_tenant? && eff_tenant.nil?
            troot = StorePaths.join(@config.cold_root, "tenants")
            tprefix = troot.empty? ? "" : "#{troot}/"
            hive_seg = @config.effective_hive_prefix
            StorePaths.list_recursive(@store, tprefix).each do |path|
              next unless TieredTable.cold_data_file?(path)
              rel = path.starts_with?(tprefix) ? path[tprefix.size..] : path.lstrip('/')
              parts = rel.split('/', 3)
              next unless parts.size >= 3 && parts[1] == hive_seg
              matched << path
            end
          else
            hdir = hive_cold_dir(@config.multi_tenant? ? eff_tenant : nil)
            hprefix = hdir.empty? ? "" : "#{hdir}/"
            StorePaths.list_recursive(@store, hprefix).each do |path|
              next unless TieredTable.cold_data_file?(path)
              rel = hprefix.empty? ? path.lstrip('/') : (path.starts_with?(hprefix) ? path[hprefix.size..] : path)
              first_seg = rel.split('/', 2).first
              next if rel.includes?('/') && !first_seg.starts_with?("year=") && !(first_seg.size >= 4 && first_seg[0].ascii_number?)
              matched << path
            end
          end
        end

        root = @config.cold_root.strip('/')
        prefix = root.empty? ? "" : "#{root}/"
        check_node_dir = node_cold_dir(eff_tenant || @config.tenant_id)
        if @config.cold_layout.node_prefixed? || @store.exists?(check_node_dir)
          list_prefix = if @config.multi_tenant? && eff_tenant
                          StorePaths.join(@config.cold_root, "tenants", eff_tenant) + "/"
                        else
                          prefix
                        end
          StorePaths.list_recursive(@store, list_prefix).each do |path|
            next unless TieredTable.cold_data_file?(path)
            rel = if !root.empty? && path.starts_with?(prefix)
                    path[prefix.size..]
                  else
                    path.lstrip('/')
                  end
            parts = rel.split('/')
            if parts.size == 6 && parts[0] == "tenants" && parts[3] == "cold" && parts[4] == @config.table_name
              if eff_tenant.nil? || parts[1] == eff_tenant
                matched << path
              end
            elsif parts.size == 4 && parts[1] == "cold" && parts[2] == @config.table_name
              if !@config.multi_tenant? && (eff_tenant.nil? || eff_tenant == @config.tenant_id)
                matched << path
              end
            end
          end
        end

        res = matched.to_a
        res.sort!
        if use_cache
          @cache_mutex.write do
            @cold_files_cache[eff_tenant] = {res, Time.instant}
          end
        end
        res
      end

      # Discovers cold files owned by THIS node (`config.node_id`).
      def discover_node_cold_files(tenant_id : String? = nil) : Array(String)
        if snap = latest_manifest(tenant_id)
          eff_tenant = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)
          paths = [] of String
          snap.files.each do |entry|
            next if entry.node_id != @config.node_id
            next if eff_tenant && entry.tenant_id != eff_tenant
            paths << entry.path
          end
          paths.sort!
          return paths
        end

        matched = [] of String
        if @config.cold_layout.hive_partitioned?
          node_tag = "-#{@config.node_id}-"
          discover_cold_files_legacy(tenant_id: tenant_id).each do |path|
            base = File.basename(path)
            if base.includes?(node_tag) || base.starts_with?("compacted-")
              matched << path
            end
          end
        else
          dir = node_cold_dir(tenant_id || @config.tenant_id)
          prefix = "#{dir}/"
          StorePaths.list_recursive(@store, prefix).each do |path|
            if TieredTable.cold_data_file?(path) && File.dirname(path) == dir
              matched << path
            end
          end
        end
        matched.sort!
        matched
      end

      # Loads the co-located `.cidx` `CompanionIndex` for `cold_path`, or `nil` if absent.
      # Backed by a bounded thread-safe LRU cache and single-RPC `get_if_exists`.
      def load_companion_index(cold_path : String, cidx_path : String? = nil) : CompanionIndex?
        found, cached = @cidx_cache.fetch_if_present(cold_path)
        return cached if found

        @cidx_reads_count.add(1_i64)
        resolved_cidx = cidx_path || TieredTable.cidx_path_for(cold_path)
        raw = @store.get_if_exists(resolved_cidx)
        cidx = raw ? CompanionIndex.from_bytes(raw) : nil
        @cidx_cache.put(cold_path, cidx)
      end

      # Loads the co-located `.fts` persisted `Search::InvertedIndexSegment` for
      # `cold_path`, or `nil` if absent. Backed by a bounded thread-safe LRU cache
      # and single-RPC `get_if_exists`.
      def load_fts_segment(cold_path : String, fts_path : String? = nil) : Search::InvertedIndexSegment?
        found, cached = @fts_cache.fetch_if_present(cold_path)
        return cached if found

        resolved_fts = fts_path || TieredTable.fts_path_for(cold_path)
        raw = @store.get_if_exists(resolved_fts)
        seg = raw ? Search::InvertedIndexSegment.from_bytes(raw) : nil
        @fts_cache.put(cold_path, seg)
      end

      # Loads and caches `Vortex::FileMetadata` for `cold_path` from `store`.
      protected def cached_vortex_metadata(store : IOStore::ObjectStore, cold_path : String) : Vortex::FileMetadata
        found, cached = @vortex_meta_cache.fetch_if_present(cold_path)
        return cached.not_nil! if found && cached

        meta = Vortex::Reader.read_metadata(store, cold_path)
        @vortex_meta_cache.put(cold_path, meta)
      end

      # Loads and caches `IOFormat::Parquet::FileMetaData` for `cold_path` from `store`.
      protected def cached_parquet_metadata(store : IOStore::ObjectStore, cold_path : String) : IOFormat::Parquet::FileMetaData
        found, cached = @parquet_meta_cache.fetch_if_present(cold_path)
        return cached.not_nil! if found && cached

        meta = IOFormat::Parquet::Reader.read_metadata(store, cold_path)
        @parquet_meta_cache.put(cold_path, meta)
      end

      # Returns the number of cached `Vortex::FileMetadata` entries.
      def vortex_meta_cache_size : Int32
        @vortex_meta_cache.size
      end

      # Returns the number of cached `IOFormat::Parquet::FileMetaData` entries.
      def parquet_meta_cache_size : Int32
        @parquet_meta_cache.size
      end

      # Returns the number of cached `.cidx` `CompanionIndex` entries (including negative hits).
      def cidx_cache_size : Int32
        @cidx_cache.size
      end

      # Returns the number of cached `.fts` `InvertedIndexSegment` entries (including negative hits).
      def fts_cache_size : Int32
        @fts_cache.size
      end

      # Time-bucketed streaming compaction with optional fencing token validation,
      # 75% target-size eligibility threshold (eliminating infinite compaction loops),
      # optional `bucket_filter` for consistent-hash compactor sharding, and
      # grace-period retention of superseded files.
      #
      # Runs WITHOUT holding a global flush lock so hot flushes and disjoint-bucket
      # compactions proceed concurrently.
      #
      # ```
      # compacted = table.compact_cold(pool, min_files: 2)
      # ```
      def compact_cold(
        pool : Arrow::MemoryPool,
        min_files : Int32 = 2,
        all_nodes : Bool = false,
        bucket_ns : Int64 = @config.compaction_bucket_ns,
        target_file_bytes : Int64 = @config.target_cold_file_bytes,
        grace_period : Time::Span = @config.compaction_grace_period,
        fencing_token : UInt64? = @config.fencing_token,
        tenant_id : String? = nil,
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        bucket_filter : Proc(String, Int64, Bool)? = nil,
      ) : Int32
        # Sweep any previously expired grace-period deletes first
        gc_pending_deletes_internal(now_ns, fencing_token, tenant_id) if @config.use_manifest?

        result = if @config.use_manifest? && @config.multi_tenant? && tenant_id.nil?
                   total = 0
                   discover_all_tenant_ids.each do |tid|
                     total += compact_single_manifest(
                       pool,
                       min_files: min_files,
                       all_nodes: all_nodes,
                       bucket_ns: bucket_ns,
                       target_file_bytes: target_file_bytes,
                       grace_period: grace_period,
                       fencing_token: fencing_token,
                       tenant_id: tid,
                       now_ns: now_ns,
                       bucket_filter: bucket_filter,
                     )
                   end
                   total
                 else
                   compact_single_manifest(
                     pool,
                     min_files: min_files,
                     all_nodes: all_nodes,
                     bucket_ns: bucket_ns,
                     target_file_bytes: target_file_bytes,
                     grace_period: grace_period,
                     fencing_token: fencing_token,
                     tenant_id: tenant_id,
                     now_ns: now_ns,
                     bucket_filter: bucket_filter,
                   )
                 end

        gc_manifest_versions(tenant_id: tenant_id) if @config.use_manifest?
        result
      end

      # Deletes obsolete manifest version files (`v1..v<N-keep_last>.json`) for
      # `tenant_id` (or across all tenants when `multi_tenant?` and `tenant_id` is nil),
      # protecting any snapshot within `min_retention` (defaults to `config.pitr_retention`).
      def gc_manifest_versions(
        keep_last : Int32 = 16,
        tenant_id : String? = nil,
        min_retention : Time::Span? = @config.pitr_retention,
      ) : Int32
        return 0 unless @config.use_manifest?
        if @config.multi_tenant? && tenant_id.nil?
          total = 0
          discover_all_tenant_ids.each do |tid|
            total += manifest_store_for(tid).gc_old_versions(keep_last, min_retention: min_retention)
          end
          return total
        end
        manifest_store_for(tenant_id).gc_old_versions(keep_last, min_retention: min_retention)
      end

      # Lists all available immutable `TableManifest` snapshots for `tenant_id`
      # sorted ascending by version.
      def list_snapshots(tenant_id : String? = nil) : Array(ManifestSnapshotInfo)
        return [] of ManifestSnapshotInfo unless @config.use_manifest?
        eff_tid = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)
        manifest_store_for(eff_tid).list_snapshots(tenant_id: eff_tid)
      end

      # Builds a point-in-time read `ExecutionPlan` over the exact cold files recorded
      # in historical manifest snapshot `v<version>.json` without reading hot memory or
      # newer manifest versions. Raises `ArgumentError` if `version` does not exist.
      #
      # ```
      # plan = table.scan_at_version(version: 1_i64, pool: pool)
      # stream = plan.execute(0, ctx)
      # stream.each_batch { |b| b.release }
      # ```
      def scan_at_version(
        version : Int64,
        tenant_id : String? = nil,
        projection : Array(Int32)? = nil,
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        pool : Arrow::MemoryPool = @auto_flush_pool || Arrow::MemoryPool.default,
        fetch : Int64? = nil,
      ) : ExecutionPlan
        raise Error.new("scan_at_version requires TableManifest (use_manifest: true)") unless @config.use_manifest?
        snap = manifest_store_for(tenant_id).load_version(version)
        raise ArgumentError.new("Manifest snapshot version #{version} not found") unless snap
        build_snapshot_scan_plan(snap, tenant_id, projection, filters, fetch)
      end

      # Resolves the latest manifest snapshot whose `created_at_ns <= target_time.to_unix_ns`
      # and returns an `ExecutionPlan` scanning strictly that historical snapshot
      # (or an empty scan plan if no snapshot existed at or before `target_time`).
      def scan_at_time(
        target_time : Time,
        tenant_id : String? = nil,
        projection : Array(Int32)? = nil,
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        pool : Arrow::MemoryPool = @auto_flush_pool || Arrow::MemoryPool.default,
        fetch : Int64? = nil,
      ) : ExecutionPlan
        raise Error.new("scan_at_time requires TableManifest (use_manifest: true)") unless @config.use_manifest?
        snap = manifest_store_for(tenant_id).snapshot_at_time(target_time)
        build_snapshot_scan_plan(snap, tenant_id, projection, filters, fetch)
      end

      # Atomically restores the table's active manifest to historical snapshot
      # `v<target_version>.json` by committing a new monotonic version `v<latest+1>.json`
      # via CAS while preserving all historical snapshots, invalidates metadata caches,
      # and returns the newly committed `TableManifest`.
      def restore_to_version(
        target_version : Int64,
        tenant_id : String? = nil,
        fencing_token : UInt64? = @config.fencing_token,
      ) : TableManifest
        raise Error.new("restore_to_version requires TableManifest (use_manifest: true)") unless @config.use_manifest?
        mstore = manifest_store_for(tenant_id)
        restored = mstore.restore_to_version(target_version, fencing_token: fencing_token)
        mstore.invalidate_cache
        invalidate_cold_cache
        restored
      end

      # Exports a self-contained portable backup of all live manifest files and
      # companion sidecars (`.cidx`, `.fts`, `.tombstone`) into `dest_store` under
      # `backup_prefix` and writes `{backup_prefix}/backup.json`.
      #
      # ```
      # backup_store = IOStore::MemoryObjectStore.new
      # bundle = table.export_backup(backup_store, "backups/logs-v1")
      # ```
      def export_backup(
        dest_store : IOStore::ObjectStore,
        backup_prefix : String,
        tenant_id : String? = nil,
      ) : BackupBundle
        raise Error.new("export_backup requires TableManifest (use_manifest: true)") unless @config.use_manifest?
        clean_prefix = backup_prefix.strip('/')
        eff_tid = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)
        snap = latest_manifest(eff_tid, bypass_cache: true)
        manifest_copy = if snap
                          cloned = snap.clone
                          if eff_tid
                            cloned.files.select! { |e| e.tenant_id == eff_tid }
                          end
                          cloned.pending_deletes.clear
                          cloned
                        else
                          TableManifest.new
                        end

        copied_files = [] of String
        seen = Set(String).new
        manifest_copy.files.each do |entry|
          obj_paths = entry.all_object_paths
          # Also capture co-located sidecars if present even when not explicitly recorded
          cidx_p = TieredTable.cidx_path_for(entry.path)
          if entry.cidx_path.nil? && @store.exists?(cidx_p)
            entry.cidx_path = cidx_p
            obj_paths << cidx_p
          end
          fts_p = TieredTable.fts_path_for(entry.path)
          if entry.fts_index_path.nil? && @store.exists?(fts_p)
            entry.fts_index_path = fts_p
            obj_paths << fts_p
          end

          obj_paths.each do |rel_path|
            next unless seen.add?(rel_path)
            if raw = @store.get_if_exists(rel_path)
              dest_path = StorePaths.join(clean_prefix, "files", rel_path)
              dest_store.put(dest_path, raw)
              copied_files << dest_path
            end
          end
        end

        bundle = BackupBundle.new(
          table_name: @config.table_name,
          tenant_id: eff_tid,
          created_at_ns: Time.utc.to_unix_ns.to_i64,
          manifest: manifest_copy,
          copied_files: copied_files,
          format_version: 1,
        )
        backup_json_path = StorePaths.join(clean_prefix, "backup.json")
        dest_store.put(backup_json_path, bundle.to_json.to_slice)
        bundle
      end

      # Restores a portable backup from `src_store` at `{backup_prefix}/backup.json`,
      # copying any missing data and sidecar objects into `@store` and committing a
      # new monotonic manifest version via CAS.
      def restore_backup(
        src_store : IOStore::ObjectStore,
        backup_prefix : String,
        tenant_id : String? = nil,
        fencing_token : UInt64? = @config.fencing_token,
      ) : TableManifest
        raise Error.new("restore_backup requires TableManifest (use_manifest: true)") unless @config.use_manifest?
        clean_prefix = backup_prefix.strip('/')
        backup_json_path = StorePaths.join(clean_prefix, "backup.json")
        raw_bundle = src_store.get_if_exists(backup_json_path)
        raise IOStore::NotFoundError.new("Backup descriptor not found at #{backup_json_path}") unless raw_bundle

        bundle = BackupBundle.from_json(String.new(raw_bundle))
        eff_tid = tenant_id || bundle.tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)

        restored_entries = bundle.manifest.files.map do |entry|
          cloned = entry.clone
          if tid = tenant_id
            cloned.tenant_id = tid
          end
          cloned
        end

        active_paths = Set(String).new
        cold_paths = [] of String
        restored_entries.each do |entry|
          cold_paths << entry.path
          entry.all_object_paths.each do |rel_path|
            active_paths << rel_path
            next if @store.exists?(rel_path)
            src_path = StorePaths.join(clean_prefix, "files", rel_path)
            bytes = src_store.get_if_exists(src_path) || src_store.get_if_exists(StorePaths.join(clean_prefix, rel_path))
            if bytes
              @store.put(rel_path, bytes)
            elsif rel_path == entry.path
              raise IOStore::NotFoundError.new("Backup object missing at #{src_path}")
            end
          end
        end

        mstore = manifest_store_for(eff_tid)
        committed = mstore.commit(fencing_token: fencing_token) do |cur|
          cur.files = restored_entries.map(&.clone)
          unless cur.pending_deletes.empty?
            filtered_pds = [] of PendingDeleteEntry
            cur.pending_deletes.each do |pd|
              rem = pd.paths.reject { |p| active_paths.includes?(p) }
              filtered_pds << PendingDeleteEntry.new(rem, pd.delete_after_ns) unless rem.empty?
            end
            cur.pending_deletes = filtered_pds
          end
          cur
        end

        mstore.invalidate_cache
        evict_cold_caches(cold_paths)
        invalidate_cold_cache

        # Advance local part sequence past any restored part numbers so subsequent
        # flushes never collide with restored object keys.
        discovered_seq = discover_max_part_seq
        loop do
          cur_seq = @part_seq.get
          break if cur_seq >= discovered_seq
          break if @part_seq.compare_and_set(cur_seq, discovered_seq)[1]
        end

        committed
      end

      # Builds a pinned cold-only `ExecutionPlan` (with residual filter, projection, and limit) for a historical snapshot.
      private def build_snapshot_scan_plan(
        snap : TableManifest?,
        tenant_id : String?,
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        eff_tenant = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)
        all_cold = if snap
                     list = snap.files.select { |e| eff_tenant.nil? || e.tenant_id == eff_tenant }
                     list.sort_by!(&.path)
                     list
                   else
                     [] of ManifestFileEntry
                   end
        matched, pruned = filter_cold_entries(all_cold, filters, tenant_id: tenant_id)
        snap_id = snap.try(&.snapshot_id)

        if filters.empty?
          return TieredScanExec.new(
            self,
            QueryScope::ColdOnly,
            projection,
            filters,
            fetch,
            tenant_id: tenant_id,
            precomputed_cold_entries: matched,
            total_cold_files: all_cold.size,
            pruned_cold_files: pruned,
            manifest_snapshot_id: snap_id,
            pinned_snapshot: true,
          )
        end

        combined_expr = filters.reduce { |acc, f| BinaryExpr.new(acc, BinaryOp::And, f).as(LogicalExpr) }
        needed_cols = combined_expr.referenced_columns

        if proj = projection
          proj_set = proj.to_set
          scan_proj = proj.dup
          needed_cols.each do |cname|
            if ci = @schema.index_of?(cname)
              unless proj_set.includes?(ci)
                scan_proj << ci
                proj_set << ci
              end
            end
          end

          scan_exec = TieredScanExec.new(
            self,
            QueryScope::ColdOnly,
            scan_proj,
            filters,
            nil,
            tenant_id: tenant_id,
            precomputed_cold_entries: matched,
            total_cold_files: all_cold.size,
            pruned_cold_files: pruned,
            manifest_snapshot_id: snap_id,
            pinned_snapshot: true,
          )
          phys_pred = PhysicalExprCompiler.compile(combined_expr, scan_exec.schema)
          plan : ExecutionPlan = Physical::FilterExec.new(scan_exec, phys_pred)
          if scan_proj.size > proj.size
            out_schema = @schema.project(proj)
            proj_exprs = Array(PhysicalExpr).new(proj.size) do |i|
              f = scan_exec.schema[i]
              PhysicalColumn.new(f.name, i, f.data_type, f.nullable?).as(PhysicalExpr)
            end
            plan = Physical::ProjectionExec.new(plan, proj_exprs, out_schema)
          end
          plan = Physical::LimitExec.new(plan, 0_i64, fetch) if fetch
          plan
        else
          scan_exec = TieredScanExec.new(
            self,
            QueryScope::ColdOnly,
            nil,
            filters,
            nil,
            tenant_id: tenant_id,
            precomputed_cold_entries: matched,
            total_cold_files: all_cold.size,
            pruned_cold_files: pruned,
            manifest_snapshot_id: snap_id,
            pinned_snapshot: true,
          )
          phys_pred = PhysicalExprCompiler.compile(combined_expr, scan_exec.schema)
          filtered_plan : ExecutionPlan = Physical::FilterExec.new(scan_exec, phys_pred)
          filtered_plan = Physical::LimitExec.new(filtered_plan, 0_i64, fetch) if fetch
          filtered_plan
        end
      end

      # Compacts eligible small or tombstoned cold files within a single manifest grouped by `(tenant_id, time_bucket)`.
      private def compact_single_manifest(
        pool : Arrow::MemoryPool,
        min_files : Int32,
        all_nodes : Bool,
        bucket_ns : Int64,
        target_file_bytes : Int64,
        grace_period : Time::Span,
        fencing_token : UInt64?,
        tenant_id : String?,
        now_ns : Int64,
        bucket_filter : Proc(String, Int64, Bool)?,
      ) : Int32
        snap = latest_manifest(tenant_id, bypass_cache: true)
        # When manifests are enabled and no manifest exists yet (e.g. brand-new or
        # deleted tenant), return 0 cleanly instead of falling back to legacy listing.
        return 0 if @config.use_manifest? && snap.nil?
        size_threshold = (target_file_bytes * 3_i64) // 4_i64

        entries : Array(ManifestFileEntry) = if snap
          snap.files.select do |e|
            next false unless (all_nodes || e.node_id == @config.node_id)
            next false unless (tenant_id.nil? || e.tenant_id == tenant_id)
            # Only compact small files (< 75% target size) or files with tombstones
            e.has_deletions? || e.size_bytes < size_threshold
          end
        else
          raw_files = all_nodes ? discover_cold_files_legacy(tenant_id: tenant_id) : discover_node_cold_files(tenant_id)
          raw_files.compact_map do |p|
            fsize = begin
              @store.head_size(p)
            rescue
              0_i64
            end
            next nil if fsize >= size_threshold
            cidx = load_companion_index(p)
            ManifestFileEntry.new(
              path: p,
              tenant_id: extract_tenant_from_path(p) || tenant_id || @config.tenant_id,
              node_id: @config.node_id,
              format: p.ends_with?(VTX_SUFFIX) ? "vortex" : "parquet",
              min_time_ns: cidx.try(&.min_time_ns) || infer_max_time_ns_from_path(p),
              max_time_ns: cidx.try(&.max_time_ns) || infer_max_time_ns_from_path(p),
              size_bytes: fsize,
            )
          end
        end

        return 0 if entries.empty?

        # Group eligible files into `(tenant_id, time_bucket)` partitions
        eff_bucket_ns = bucket_ns > 0_i64 ? bucket_ns : Int64::MAX
        buckets = {} of {String, Int64} => Array(ManifestFileEntry)
        entries.each do |e|
          t = e.min_time_ns || e.max_time_ns || infer_max_time_ns_from_path(e.path) || 0_i64
          bid = eff_bucket_ns == Int64::MAX ? 0_i64 : (t // eff_bucket_ns)
          key = {e.tenant_id, bid}
          (buckets[key] ||= [] of ManifestFileEntry) << e
        end

        total_compacted = 0
        ctx = background_task_context(pool)

        buckets.each do |(b_tenant, bid), bucket_entries|
          if bf = bucket_filter
            next unless bf.call(b_tenant, bid)
          end
          has_tombstones = bucket_entries.any?(&.has_deletions?)
          next if bucket_entries.size < min_files && !has_tombstones

          b_mutex = bucket_compact_mutex_for(b_tenant, bid)
          b_mutex.synchronize do
            new_entries = [] of ManifestFileEntry
            uploaded_paths = [] of String
            acc_batches = [] of Arrow::RecordBatch
            acc_est_bytes = 0_i64
            old_path_set = bucket_entries.map(&.path).to_set

            begin
              bucket_entries.each do |src_entry|
                stream = begin
                  open_cold_entry_stream(cold_read_store, src_entry, @schema, @schema, nil, [] of LogicalExpr, nil, ctx)
                rescue IOStore::NotFoundError | File::NotFoundError
                  next
                end

                stream.each_batch do |b|
                  if b.empty?
                    b.release
                  else
                    acc_batches << b
                    acc_est_bytes += estimate_batch_bytes(b)
                  end
                end

                # Stream out a compacted segment once target_file_bytes is reached
                if acc_est_bytes >= target_file_bytes && !acc_batches.empty?
                  out_entry = write_compacted_chunk(acc_batches, b_tenant, pool, uploaded_paths, old_paths: old_path_set)
                  new_entries << out_entry if out_entry
                  acc_batches.each(&.release)
                  acc_batches.clear
                  acc_est_bytes = 0_i64
                end
              end

              unless acc_batches.empty?
                out_entry = write_compacted_chunk(acc_batches, b_tenant, pool, uploaded_paths, old_paths: old_path_set)
                new_entries << out_entry if out_entry
                acc_batches.each(&.release)
                acc_batches.clear
              end

              superseded_paths = bucket_entries.flat_map(&.all_object_paths)

              if @config.use_manifest? && snap
                aborted = false
                begin
                  manifest_store_for(b_tenant).commit(fencing_token: fencing_token) do |cur|
                    aborted = false
                    # GDPR Resurrection Guard: verify EVERY input file in old_path_set
                    # is STILL present in `cur.files` with unchanged tombstones! If any
                    # file was removed by a concurrent delete_tenant, run_retention, or
                    # another compactor (or gained new deletions), abort the commit.
                    by_path = {} of String => ManifestFileEntry
                    cur.files.each { |f| by_path[f.path] = f }
                    all_still_valid = bucket_entries.all? do |src|
                      cur_e = by_path[src.path]?
                      !cur_e.nil? &&
                        cur_e.deleted_row_ids == src.deleted_row_ids &&
                        cur_e.tombstone_path == src.tombstone_path
                    end
                    unless all_still_valid
                      aborted = true
                      next nil
                    end

                    cur.files.reject! { |f| old_path_set.includes?(f.path) }
                    cur.files.concat(new_entries)
                    if grace_period > Time::Span.zero
                      cur.pending_deletes << PendingDeleteEntry.new(
                        paths: superseded_paths,
                        delete_after_ns: now_ns + grace_period.total_nanoseconds.to_i64,
                      )
                    end
                    cur
                  end
                rescue ex
                  @store.delete_many(uploaded_paths) unless uploaded_paths.empty?
                  raise ex
                end

                if aborted
                  if ti = @trace_index
                    aborted_set = new_entries.map(&.path).to_set
                    day_bkts = new_entries.map { |e| TraceIndexManager.day_bucket_for(e.min_time_ns || e.max_time_ns) }
                    ti.remove_files(b_tenant, aborted_set, day_bkts) unless aborted_set.empty?
                  end
                  @store.delete_many(uploaded_paths) unless uploaded_paths.empty?
                  evict_cold_caches(uploaded_paths)
                  next
                end

                if grace_period <= Time::Span.zero
                  delete_paths_and_evict_caches(superseded_paths, bucket_entries.map(&.path))
                else
                  evict_cold_caches(bucket_entries.map(&.path))
                end
              else
                transition_mutex_for(b_tenant).write do
                  if grace_period <= Time::Span.zero
                    delete_paths_and_evict_caches(superseded_paths, bucket_entries.map(&.path))
                  end
                end
              end

              invalidate_cold_cache
              total_compacted += bucket_entries.size
            ensure
              acc_batches.each(&.release)
            end
          end
        end

        total_compacted
      end

      # Physically deletes any superseded files whose compaction grace period has
      # elapsed (`delete_after_ns <= now_ns`). Returns number of object paths deleted.
      def gc_pending_deletes(
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        fencing_token : UInt64? = @config.fencing_token,
        tenant_id : String? = nil,
      ) : Int32
        gc_pending_deletes_internal(now_ns, fencing_token, tenant_id)
      end

      # Dispatches deferred pending-delete garbage collection across one or all tenant manifests.
      private def gc_pending_deletes_internal(
        now_ns : Int64,
        fencing_token : UInt64?,
        tenant_id : String? = nil,
      ) : Int32
        if @config.multi_tenant? && tenant_id.nil?
          total = 0
          discover_all_tenant_ids.each do |tid|
            total += gc_pending_deletes_for_manifest(now_ns, fencing_token, tid)
          end
          return total
        end
        gc_pending_deletes_for_manifest(now_ns, fencing_token, tenant_id)
      end

      # Commits removal of expired `pending_deletes` entries for one manifest and deletes their objects.
      private def gc_pending_deletes_for_manifest(
        now_ns : Int64,
        fencing_token : UInt64?,
        tenant_id : String?,
      ) : Int32
        snap = latest_manifest(tenant_id, bypass_cache: true)
        return 0 unless snap && !snap.pending_deletes.empty?

        to_delete = [] of String
        snap.pending_deletes.each do |pd|
          if pd.delete_after_ns <= now_ns
            to_delete.concat(pd.paths)
          end
        end
        return 0 if to_delete.empty?

        manifest_store_for(tenant_id).commit(fencing_token: fencing_token) do |cur|
          cur.pending_deletes.reject! { |pd| pd.delete_after_ns <= now_ns }
          cur
        end

        @store.delete_many(to_delete)
        evict_cold_caches(to_delete)
        to_delete.size
      end

      # Records GDPR row-level deletions (`row_ids` = 0-based file-local row offsets)
      # into the manifest deletion vector for `file_path`. Subsequent scans filter
      # deleted rows out transparently; compaction physically purges them.
      def delete_rows(
        file_path : String,
        row_ids : Array(Int64),
        fencing_token : UInt64? = @config.fencing_token,
        tenant_id : String? = nil,
      ) : Int32
        return 0 if row_ids.empty?
        raise Error.new("delete_rows requires TableManifest (use_manifest: true)") unless @config.use_manifest?

        eff_tid = tenant_id || (@config.multi_tenant? ? (extract_tenant_from_path(file_path) || @config.tenant_id) : nil)
        added = 0
        manifest_store_for(eff_tid).commit(fencing_token: fencing_token) do |cur|
          added = 0
          entry = cur.files.find { |f| f.path == file_path }
          next nil unless entry

          existing = load_deleted_row_ids(entry)
          before = existing.size
          row_ids.each { |rid| existing << rid if rid >= 0_i64 }
          added = existing.size - before
          next nil if added == 0

          sorted = existing.to_a.sort!
          if sorted.size > INLINE_TOMBSTONE_LIMIT
            tpath = TieredTable.tombstone_path_for(file_path)
            @store.put(tpath, ManifestStore.encode_tombstone(sorted))
            entry.tombstone_path = tpath
            entry.deleted_row_ids.clear
          else
            entry.deleted_row_ids = sorted
          end
          cur
        end
        added
      end

      # Evaluates `predicate` across both hot batches and matching cold files,
      # removing matching rows from the tenant's hot `BatchChain` and recording deletion
      # vectors in the transactional `TableManifest` for every affected cold file.
      # Returns total rows deleted.
      #
      # ```
      # deleted = table.delete_where_predicate(
      #   pool,
      #   QueryFlow::Expr.col("service").eq(QueryFlow::Expr.lit("deprecated")),
      # )
      # ```
      def delete_where_predicate(
        pool : Arrow::MemoryPool,
        predicate : LogicalExpr,
        tenant_id : String? = nil,
        fencing_token : UInt64? = @config.fencing_token,
      ) : Int64
        phys_pred = PhysicalExprCompiler.compile(predicate, @schema)
        eff_tenant = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)

        lock_tids = if tid = eff_tenant
                      [tid]
                    else
                      tids = @tenant_hot_mutex.read { @tenant_hot.keys }
                      tids << @config.tenant_id unless tids.includes?(@config.tenant_id)
                      tids
                    end

        with_flush_locks(lock_tids) do
          hot_deleted = 0_i64

          # 1. Filter matching rows out of target tenant's hot BatchChain(s)
          target_chains = if tid = eff_tenant
                            c = @tenant_hot_mutex.read { @tenant_hot[tid]? }
                            c ? [c] : [] of BatchChain
                          else
                            @tenant_hot_mutex.read { @tenant_hot.values }
                          end

          target_chains.each do |chain|
            hot_removed = chain.replace_unflushed do |batch|
              mask_arr = phys_pred.evaluate(batch, pool)
              begin
                rc = batch.row_count
                keep = [] of UInt32
                orig_sel = batch.selection
                rc.times do |i|
                  unless eval_bool_true?(mask_arr, i)
                    keep << (orig_sel ? orig_sel[i] : i.to_u32)
                  end
                end

                if keep.size == rc
                  batch # unchanged
                elsif keep.empty?
                  nil # drop entire batch
                else
                  sel = Arrow::SelectionVector.from_indices(keep, pool: pool)
                  begin
                    cols = Array(Arrow::ColumnArray).new(batch.column_count) { |ci| batch[ci].retain }
                    Arrow::RecordBatch.new(batch.schema, cols, batch.physical_row_count, sel)
                  rescue ex
                    sel.release
                    raise ex
                  end
                end
              ensure
                mask_arr.release
              end
            end
            hot_deleted += hot_removed
          end

          # 2. Scan candidate cold files (pruned by manifest + TraceIndex + CompanionIndex + FTS) and collect matching row IDs
          snap = latest_manifest(eff_tenant, bypass_cache: true)
          return hot_deleted unless snap

          candidates = snap.files.select { |e| eff_tenant.nil? || e.tenant_id == eff_tenant }
          matched_entries, _ = filter_cold_entries(candidates, [predicate], tenant_id: eff_tenant)
          return hot_deleted if matched_entries.empty?

          ctx = background_task_context(pool)
          file_deletes = {} of String => Array(Int64)

          matched_entries.each do |entry|
            existing_deleted = load_deleted_row_ids(entry)
            newly_deleted = [] of Int64
            row_offset = 0_i64

            stream = begin
              open_cold_file_stream(cold_read_store, entry.path, @schema, @schema, nil, [] of LogicalExpr, nil, ctx)
            rescue IOStore::NotFoundError | File::NotFoundError
              next
            end

            stream.each_batch do |batch|
              begin
                rc = batch.row_count
                mask_arr = phys_pred.evaluate(batch, pool)
                begin
                  rc.times do |i|
                    rid = row_offset + i.to_i64
                    next if existing_deleted.includes?(rid)
                    if eval_bool_true?(mask_arr, i)
                      newly_deleted << rid
                    end
                  end
                ensure
                  mask_arr.release
                end
                row_offset += rc.to_i64
              ensure
                batch.release
              end
            end

            unless newly_deleted.empty?
              file_deletes[entry.path] = newly_deleted
            end
          end

          return hot_deleted if file_deletes.empty?

          # 3. Atomically commit all cold deletion vectors in a single manifest CAS transaction
          # Reset cold_deleted on every CAS retry so retried attempts never double-count!
          cold_deleted = 0_i64
          manifest_store_for(eff_tenant).commit(fencing_token: fencing_token) do |cur|
            cold_deleted = 0_i64
            file_deletes.each do |fpath, new_rids|
              entry = cur.files.find { |f| f.path == fpath }
              next unless entry
              existing = load_deleted_row_ids(entry)
              before = existing.size
              new_rids.each { |rid| existing << rid }
              added = existing.size - before
              next if added == 0
              cold_deleted += added.to_i64

              sorted = existing.to_a.sort!
              if sorted.size > INLINE_TOMBSTONE_LIMIT
                tpath = TieredTable.tombstone_path_for(fpath)
                @store.put(tpath, ManifestStore.encode_tombstone(sorted))
                entry.tombstone_path = tpath
                entry.deleted_row_ids.clear
              else
                entry.deleted_row_ids = sorted
              end
            end
            cur
          end

          hot_deleted + cold_deleted
        end
      end

      # Atomically purges ALL hot batches AND cold files belonging to `tenant_id`
      # (including per-tenant manifest entries, pending grace-period deletes,
      # manifest version files, and `.tidx` trace lookup indexes) and bulk-deletes
      # their objects via `ObjectStore#delete_many`.
      # Returns the number of cold data files removed.
      def delete_tenant(
        tenant_id : String,
        fencing_token : UInt64? = @config.fencing_token,
      ) : Int32
        f_mutex = flush_mutex_for(tenant_id)
        t_mutex = transition_mutex_for(tenant_id)

        f_mutex.synchronize do
          # 1. Purge tenant's hot BatchChain so zero hot rows remain for this tenant
          t_mutex.write do
            if chain = @tenant_hot_mutex.read { @tenant_hot[tenant_id]? }
              chain.clear_all
            end
          end

          # 2. Remove tenant's TraceLookupIndex entries if enabled
          @trace_index.try(&.delete_tenant(tenant_id))

          paths_to_delete = [] of String
          cold_paths = [] of String
          deleted_files = 0

          if @config.use_manifest? && latest_manifest(tenant_id, bypass_cache: true)
            mstore = manifest_store_for(tenant_id)
            manifest_empty_after = false

            mstore.commit(fencing_token: fencing_token) do |cur|
              paths_to_delete.clear
              cold_paths.clear
              deleted_files = 0

              removed = cur.files.select { |f| f.tenant_id == tenant_id }
              removed.each do |e|
                cold_paths << e.path
                paths_to_delete.concat(e.all_object_paths)
              end
              deleted_files = removed.size
              cur.files.reject! { |f| f.tenant_id == tenant_id }

              # Also purge pending_deletes (even when cur.files is already empty!)
              purged_pending = false
              if @config.multi_tenant? || cur.files.empty?
                unless cur.pending_deletes.empty?
                  cur.pending_deletes.each do |pd|
                    paths_to_delete.concat(pd.paths)
                    pd.paths.each { |p| cold_paths << p if TieredTable.cold_data_file?(p) }
                  end
                  cur.pending_deletes.clear
                  purged_pending = true
                end
              else
                tenant_seg = "/tenants/#{tenant_id}/"
                remaining_pds = [] of PendingDeleteEntry
                cur.pending_deletes.each do |pd|
                  t_paths, other_paths = pd.paths.partition { |p| p.includes?(tenant_seg) || p.starts_with?("tenants/#{tenant_id}/") }
                  if t_paths.empty?
                    remaining_pds << pd
                  else
                    purged_pending = true
                    paths_to_delete.concat(t_paths)
                    t_paths.each { |p| cold_paths << p if TieredTable.cold_data_file?(p) }
                    remaining_pds << PendingDeleteEntry.new(other_paths, pd.delete_after_ns) unless other_paths.empty?
                  end
                end
                cur.pending_deletes = remaining_pds
              end

              manifest_empty_after = @config.multi_tenant? || (cur.files.empty? && cur.pending_deletes.empty?)
              next nil if removed.empty? && !purged_pending
              cur
            end

            unless paths_to_delete.empty?
              @store.delete_many(paths_to_delete.uniq)
              evict_cold_caches(cold_paths.uniq)
            end

            if manifest_empty_after
              mstore.purge_all
              if @config.multi_tenant?
                @tenant_manifests_mutex.write { @tenant_manifests.delete(tenant_id) }
              end
            end

            invalidate_cold_cache
            return deleted_files
          end

          # Fallback when no manifest exists (also clean up any stray manifest version files)
          if @config.use_manifest? && @config.multi_tenant?
            manifest_store_for(tenant_id).purge_all
            @tenant_manifests_mutex.write { @tenant_manifests.delete(tenant_id) }
          end

          prefix = StorePaths.join(@config.cold_root, "tenants", tenant_id) + "/"
          found = StorePaths.list_recursive(@store, prefix)
          return 0 if found.empty?
          data_count = found.count { |p| TieredTable.cold_data_file?(p) }
          @store.delete_many(found)
          evict_cold_caches(found)
          invalidate_cold_cache
          data_count
        end
      end

      # Deletes expired cold files whose `max_time_ns < cutoff_ns`.
      # Supports optional per-tenant retention (`tenant_id`), atomic manifest removal,
      # trace index cleanup, and batch deletion via `ObjectStore#delete_many`.
      def run_retention(
        cutoff_ns : Int64,
        tenant_id : String? = nil,
        fencing_token : UInt64? = @config.fencing_token,
      ) : Int32
        if @config.use_manifest? && @config.multi_tenant? && tenant_id.nil?
          total = 0
          discover_all_tenant_ids.each do |tid|
            total += run_retention_for_manifest(cutoff_ns, tid, fencing_token)
          end
          return total
        end
        run_retention_for_manifest(cutoff_ns, tenant_id, fencing_token)
      end

      # Enforces retention cutoff `cutoff_ns` against a single manifest (or legacy cold directory).
      private def run_retention_for_manifest(
        cutoff_ns : Int64,
        tenant_id : String?,
        fencing_token : UInt64?,
      ) : Int32
        eff_tid = tenant_id || @config.tenant_id
        flush_mutex_for(eff_tid).synchronize do
          if @config.use_manifest? && (snap = latest_manifest(tenant_id, bypass_cache: true))
            expired = [] of ManifestFileEntry
            snap.files.each do |entry|
              next if tenant_id && entry.tenant_id != tenant_id
              max_t = entry.max_time_ns ||
                      load_companion_index(entry.path).try(&.max_time_ns) ||
                      infer_max_time_ns_from_path(entry.path)
              next unless max_t
              expired << entry if max_t < cutoff_ns
            end

            return 0 if expired.empty?
            expired_set = expired.map(&.path).to_set
            all_paths = expired.flat_map(&.all_object_paths)

            manifest_store_for(tenant_id).commit(fencing_token: fencing_token) do |cur|
              cur.files.reject! { |f| expired_set.includes?(f.path) }
              cur
            end

            if ti = @trace_index
              day_bkts = expired.map { |e| TraceIndexManager.day_bucket_for(e.min_time_ns || e.max_time_ns) }
              ti.remove_files(eff_tid, expired_set, day_bkts)
            end

            delete_paths_and_evict_caches(all_paths, expired.map(&.path))
            invalidate_cold_cache
            return expired.size
          end

          deleted = 0
          to_delete = [] of String
          cold_paths = [] of String
          discover_cold_files_legacy(tenant_id: tenant_id).each do |cold_path|
            max_t = if cidx = load_companion_index(cold_path)
                      cidx.max_time_ns
                    else
                      infer_max_time_ns_from_path(cold_path)
                    end
            next unless max_t
            if max_t < cutoff_ns
              cold_paths << cold_path
              to_delete << cold_path
              cidx_p = TieredTable.cidx_path_for(cold_path)
              to_delete << cidx_p if @store.exists?(cidx_p)
              fts_p = TieredTable.fts_path_for(cold_path)
              to_delete << fts_p if @store.exists?(fts_p)
              deleted += 1
            end
          end

          unless to_delete.empty?
            @transition_mutex.write do
              delete_paths_and_evict_caches(to_delete, cold_paths)
            end
            invalidate_cold_cache
          end
          deleted
        end
      end

      # Executes flush (if above `hot_max_rows`/`hot_max_bytes`/`hot_max_age_ns`),
      # compaction (if enough eligible cold files exist), pending-delete GC, and
      # retention (if `retention_ns` is configured).
      #
      # ```
      # stats = table.run_maintenance(pool, min_compact_files: 4)
      # stats.flushed_rows
      # ```
      def run_maintenance(
        pool : Arrow::MemoryPool,
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        min_compact_files : Int32 = 4,
      ) : MaintenanceStats
        flushed_batches = 0
        flushed_rows = 0_i64
        if needs_flush?(now_ns: now_ns)
          flushed_batches = hot_batch_count
          flushed_rows = flush_to_cold(pool)
        end

        compacted = compact_cold(pool, min_files: min_compact_files, now_ns: now_ns)
        deleted = if ret = @config.retention_ns
                    run_retention(now_ns - ret)
                  else
                    0
                  end
        gc_manifest_versions if @config.use_manifest? && deleted > 0

        MaintenanceStats.new(
          flushed_batches: flushed_batches,
          flushed_rows: flushed_rows,
          compacted_files: compacted,
          deleted_expired_files: deleted,
        )
      end

      # Returns a `TableProvider` view restricted to `scope` (`All`, `HotOnly`, or
      # `ColdOnly`), optional `tenant_id`, and optional `assigned_files` partition set.
      def scoped(
        scope : QueryScope,
        tenant_id : String? = nil,
        assigned_files : Set(String)? = nil,
      ) : TableProvider
        ScopedTieredTable.new(self, scope, tenant_id: tenant_id, assigned_files: assigned_files)
      end

      # Returns a tenant-isolated `TableProvider` view for `tenant_id`.
      def for_tenant(
        tenant_id : String,
        scope : QueryScope = QueryScope::All,
        assigned_files : Set(String)? = nil,
      ) : TableProvider
        ScopedTieredTable.new(self, scope, tenant_id: tenant_id, assigned_files: assigned_files)
      end

      # Reports `FilterPushdown::Inexact` for prunable predicates and `Unsupported` for others.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if pushable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Plans a unified hot + cold scan (`QueryScope::All`) with projection,
      # predicate, and limit pushdown.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
        assigned_files : Set(String)? = nil,
      ) : ExecutionPlan
        scan_with_scope(QueryScope::All, projection, filters, fetch, assigned_files: assigned_files)
      end

      # Plans a scan constrained to `scope` (`All`, `HotOnly`, or `ColdOnly`)
      # and optional `tenant_id` / `assigned_files`.
      def scan_with_scope(
        scope : QueryScope,
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
        tenant_id : String? = nil,
        assigned_files : Set(String)? = nil,
      ) : ExecutionPlan
        TieredScanExec.new(
          self,
          scope,
          projection,
          filters,
          fetch,
          tenant_id: tenant_id,
          assigned_files: assigned_files,
        )
      end

      # Snapshots ONLY the target tenant's hot batches (guaranteeing strict
      # per-tenant hot isolation!), applying per-`ChainNode` zone-map + SBBF
      # pruning and optional dictionary shadow column substitution OUTSIDE the
      # transition lock so concurrent readers run in parallel with zero lock
      # contention.
      protected def snapshot_hot_for_scan(
        scope : QueryScope,
        tenant_id : String? = nil,
        projection : Array(Int32)? = nil,
        projected_schema : Arrow::Schema? = nil,
        filters : Array(LogicalExpr)? = nil,
        preserve_dictionary : Bool = false,
        pool : Arrow::MemoryPool? = nil,
      ) : Array(Arrow::RecordBatch)
        return [] of Arrow::RecordBatch unless scope.all? || scope.hot_only?
        eff_tid = tenant_id || @config.tenant_id
        t_mutex = transition_mutex_for(eff_tid)
        chain, retained_nodes = t_mutex.read do
          c = @tenant_hot_mutex.read { @tenant_hot[eff_tid]? }
          if c
            {c, c.retain_unflushed_nodes}
          else
            {nil, [] of ChainNode}
          end
        end
        return [] of Arrow::RecordBatch unless chain && !retained_nodes.empty?

        eff_pool = @auto_flush_pool || pool || Arrow::MemoryPool.default
        chain.materialize_nodes_for_scan(
          retained_nodes,
          projection: projection,
          projected_schema: projected_schema,
          filters: filters,
          preserve_dictionary: preserve_dictionary,
          pool: eff_pool,
        )
      end

      # Snapshots hot batches + cold manifest entries in a single consistent point-in-time view.
      protected def snapshot_for_scan(
        scope : QueryScope,
        filters : Array(LogicalExpr),
        tenant_id : String? = nil,
        assigned_files : Set(String)? = nil,
      ) : {Array(Arrow::RecordBatch), Array(ManifestFileEntry), Int32}
        hot_batches = snapshot_hot_for_scan(scope, tenant_id: tenant_id, filters: filters)
        cold_candidates = [] of ManifestFileEntry

        if scope.all? || scope.cold_only?
          cold_candidates = discover_cold_entries(tenant_id, assigned_files: assigned_files, sort: false)
        end

        matched_cold, pruned = filter_cold_entries(cold_candidates, filters, tenant_id: tenant_id)
        matched_cold.sort_by!(&.path) if matched_cold.size > 1
        {hot_batches, matched_cold, pruned}
      end

      # Discovers active cold `ManifestFileEntry` records together with their manifest `snapshot_id`.
      protected def discover_cold_entries_with_snapshot(
        tenant_id : String? = nil,
        assigned_files : Set(String)? = nil,
        sort : Bool = true,
      ) : {UInt64?, Array(ManifestFileEntry)}
        snap_id : UInt64? = nil
        entries : Array(ManifestFileEntry) = if @config.use_manifest?
          if snap = latest_manifest(tenant_id)
            snap_id = snap.snapshot_id
            eff_tenant = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)
            base_list = snap.files_for_tenant(eff_tenant)
            if sort && base_list.size > 1
              sorted = base_list.dup
              sorted.sort_by!(&.path)
              sorted
            else
              base_list
            end
          elsif @config.multi_tenant?
            [] of ManifestFileEntry
          else
            discover_cold_files_legacy(tenant_id: tenant_id).map do |p|
              ManifestFileEntry.new(
                path: p,
                tenant_id: @config.tenant_id,
                node_id: @config.node_id,
                format: p.ends_with?(VTX_SUFFIX) ? "vortex" : "parquet",
              )
            end
          end
        else
          discover_cold_files_legacy(tenant_id: tenant_id).map do |p|
            ManifestFileEntry.new(
              path: p,
              tenant_id: extract_tenant_from_path(p) || tenant_id || @config.tenant_id,
              node_id: @config.node_id,
              format: p.ends_with?(VTX_SUFFIX) ? "vortex" : "parquet",
            )
          end
        end

        if assigned = assigned_files
          entries = entries.select { |e| assigned.includes?(e.path) }
        end
        {snap_id, entries}
      end

      # Discovers active cold `ManifestFileEntry` records for `tenant_id` (optionally filtered by `assigned_files`).
      protected def discover_cold_entries(
        tenant_id : String? = nil,
        assigned_files : Set(String)? = nil,
        sort : Bool = true,
      ) : Array(ManifestFileEntry)
        discover_cold_entries_with_snapshot(tenant_id, assigned_files: assigned_files, sort: sort)[1]
      end

      # Prunes raw cold file paths against `filters`, returning `{matched_paths, pruned_count}`.
      protected def filter_cold_files(
        candidates : Array(String),
        filters : Array(LogicalExpr),
        tenant_id : String? = nil,
      ) : {Array(String), Int32}
        entries = candidates.map { |p| ManifestFileEntry.new(path: p) }
        matched, pruned = filter_cold_entries(entries, filters, tenant_id: tenant_id)
        {matched.map(&.path), pruned}
      end

      # Prunes cold `ManifestFileEntry` candidates using zone maps, `.tidx`, `.fts`, and `.cidx` indexes.
      protected def filter_cold_entries(
        candidates : Array(ManifestFileEntry),
        filters : Array(LogicalExpr),
        tenant_id : String? = nil,
      ) : {Array(ManifestFileEntry), Int32}
        return {candidates.dup, 0} if candidates.empty? || filters.empty?

        tc = @config.time_column
        zm_filter = ManifestZoneMapFilter.compile(filters, time_column: tc)
        cidx_filter = CompanionIndexFilter.compile(filters, time_column: tc)
        min_ns = zm_filter.min_time_ns
        max_ns = zm_filter.max_time_ns
        fts_queries = @config.fts_columns.empty? ? [] of {String, Bool} : extract_fts_queries(filters)

        # 0. O(1) Time-Partitioned TraceLookupIndex resolution for `WHERE trace_id = '...'`
        # Resolves candidate files in 1 .tidx read instead of N serial .cidx S3 requests!
        tidx_candidates : Set(String)? = nil
        tidx_indexed : Set(String)? = nil
        if (ti = @trace_index) && (tcol = @config.trace_id_column)
          if trace_val = extract_equality_string(filters, tcol)
            eff_tid = tenant_id || @config.tenant_id
            day_buckets = Set(Int64).new
            candidates.each do |entry|
              next unless zm_filter.might_match?(entry)
              day_buckets << TraceIndexManager.day_bucket_for(entry.min_time_ns || entry.max_time_ns)
            end
            unless day_buckets.empty?
              tidx_candidates, tidx_indexed = ti.lookup_candidates(eff_tid, trace_val, day_buckets.to_a)
            end
          end
        end

        write_cidx = @config.write_companion_index?
        cidx_has_non_time = cidx_filter.has_bloom_or_trigram_predicates?
        cidx_has_time = cidx_filter.has_time_predicates?
        has_time_range = !tc.nil? && (!min_ns.nil? || !max_ns.nil?)

        matched = [] of ManifestFileEntry
        pruned = 0
        candidates.each do |entry|
          # 1. Zero-IO manifest time-range + column zone-map (min/max/null) pruning!
          unless zm_filter.might_match?(entry)
            pruned += 1
            next
          end

          cold_path = entry.path

          # 1b. TraceLookupIndex pruning BEFORE any .cidx or .fts S3 reads!
          if (t_idx = tidx_indexed) && (t_cand = tidx_candidates)
            if t_idx.includes?(cold_path) && !t_cand.includes?(cold_path)
              pruned += 1
              next
            end
          end

          # 2. Exact persisted FTS InvertedIndexSegment pruning for fts_match / fts_match_any!
          if !fts_queries.empty? && fts_pruned_queries?(entry, fts_queries)
            pruned += 1
            next
          end

          # 3. CompanionIndex (.cidx) SBBF + Trigram + time pruning (pre-compiled zero-alloc filter)
          entry_has_time = !entry.min_time_ns.nil? && !entry.max_time_ns.nil?
          need_cidx = cidx_has_non_time || (!entry_has_time && cidx_has_time)
          cidx = if need_cidx && (entry.cidx_path || write_cidx)
                   load_companion_index(cold_path, cidx_path: entry.cidx_path)
                 else
                   nil
                 end

          if cidx
            if !cidx_filter.might_match?(cidx, check_time: !entry_has_time)
              pruned += 1
              next
            end
            # Per-chunk SBBF pruning (.cidx v4): prune the entire file immediately if 0 chunks match
            # (eliminates cross-chunk file-level SBBF false positives and cross-chunk conjunction misses).
            if cidx.has_chunk_sbbfs? && cidx_filter.has_bloom_predicates?
              if chunk_hits = cidx.matching_chunks(cidx_filter)
                if chunk_hits.empty?
                  pruned += 1
                  next
                end
              end
            end
          elsif has_time_range && entry.min_time_ns.nil? && cold_path.ends_with?(VTX_SUFFIX)
            if range = cached_vortex_time_range(cold_path, tc.not_nil!)
              file_min, file_max = range
              if (min_ns && file_max < min_ns) || (max_ns && file_min > max_ns)
                pruned += 1
                next
              end
            end
          end

          matched << entry
        end
        {matched, pruned}
      end

      # Iteratively splits top-level `AND` expressions and yields each leaf conjunct.
      private def each_conjunct(expr : LogicalExpr, &) : Nil
        unless expr.is_a?(BinaryExpr) && expr.op.and?
          yield expr
          return
        end
        stack = [expr.right, expr.left]
        while cur = stack.pop?
          if cur.is_a?(BinaryExpr) && cur.op.and?
            stack << cur.right
            stack << cur.left
          else
            yield cur
          end
        end
      end

      # Extracts a top-level string equality literal for `col_name` from `filters`, or `nil`.
      private def extract_equality_string(filters : Array(LogicalExpr), col_name : String) : String?
        filters.each do |filter|
          each_conjunct(filter) do |conj|
            next unless conj.is_a?(BinaryExpr) && conj.op.eq?
            if conj.left.is_a?(ColumnExpr) && conj.right.is_a?(LiteralExpr)
              if conj.left.as(ColumnExpr).name == col_name
                if v = conj.right.as(LiteralExpr).value.value
                  return v.is_a?(String) ? v : v.to_s
                end
              end
            elsif conj.left.is_a?(LiteralExpr) && conj.right.is_a?(ColumnExpr)
              if conj.right.as(ColumnExpr).name == col_name
                if v = conj.left.as(LiteralExpr).value.value
                  return v.is_a?(String) ? v : v.to_s
                end
              end
            end
          end
        end
        nil
      end

      # Extracts `{query, match_all}` tuples for `fts_match` / `fts_match_any` predicates on configured FTS columns.
      private def extract_fts_queries(filters : Array(LogicalExpr)) : Array({String, Bool})
        fts_queries = [] of {String, Bool} # {query, match_all}
        filters.each do |filter|
          each_conjunct(filter) do |conj|
            next unless conj.is_a?(ScalarUdfExpr)
            next unless conj.args.size == 2
            col_expr = conj.args[0].as?(ColumnExpr)
            lit_expr = conj.args[1].as?(LiteralExpr)
            next unless col_expr && lit_expr
            next unless @config.fts_columns.includes?(col_expr.name)
            q = lit_expr.value.value.as?(String)
            next unless q
            uname = conj.udf.name.downcase
            if uname == "fts_match"
              fts_queries << {q, true}
            elsif uname == "fts_match_any"
              fts_queries << {q, false}
            end
          end
        end
        fts_queries
      end

      # Returns `true` if `entry`'s persisted `.fts` segment provably prunes any query in `fts_queries`.
      private def fts_pruned_queries?(entry : ManifestFileEntry, fts_queries : Array({String, Bool})) : Bool
        return false if fts_queries.empty?
        seg = load_fts_segment(entry.path, fts_path: entry.fts_index_path)
        return false unless seg
        fts_queries.any? { |q, match_all| !seg.might_match_query?(q, match_all: match_all) }
      end

      # Returns `true` if `entry`'s persisted `.fts` segment provably prunes any FTS predicate in `filters`.
      private def fts_pruned?(entry : ManifestFileEntry, filters : Array(LogicalExpr)) : Bool
        fts_pruned_queries?(entry, extract_fts_queries(filters))
      end

      # Loads and caches the `{min_time_ns, max_time_ns}` range for `time_col` from a Vortex file's zone maps.
      private def cached_vortex_time_range(cold_path : String, time_col : String) : {Int64, Int64}?
        found, cached = @vortex_time_range_cache.fetch_if_present(cold_path)
        return cached if found

        range = begin
          rstore = cold_read_store
          meta = cached_vortex_metadata(rstore, cold_path)
          if tc_idx = meta.schema.index_of?(time_col)
            zm_pool = Arrow::MemoryPool.default
            zone_maps = rstore.open_read(cold_path) do |io|
              Vortex::Reader.load_zone_maps(io, meta, [tc_idx], zm_pool)
            end
            begin
              if zm = zone_maps[tc_idx]?
                file_min : Int64? = nil
                file_max : Int64? = nil
                if min_c = zm.min_col.as?(Arrow::Int64Array)
                  min_c.length.times do |i|
                    next if min_c.null?(i)
                    v = min_c.values_ptr[i]
                    file_min = file_min ? Math.min(file_min, v) : v
                  end
                end
                if max_c = zm.max_col.as?(Arrow::Int64Array)
                  max_c.length.times do |i|
                    next if max_c.null?(i)
                    v = max_c.values_ptr[i]
                    file_max = file_max ? Math.max(file_max, v) : v
                  end
                end
                (file_min && file_max) ? {file_min, file_max} : nil
              else
                nil
              end
            ensure
              zone_maps.each_value(&.release)
            end
          else
            nil
          end
        rescue
          nil
        end

        @vortex_time_range_cache.put(cold_path, range)
      end

      # Extracts tightened inclusive `{min_ns, max_ns}` bounds for `time_col` from `filters`.
      private def extract_time_bounds(filters : Array(LogicalExpr), time_col : String) : {Int64?, Int64?}
        min_ns : Int64? = nil
        max_ns : Int64? = nil
        filters.each do |f|
          min_ns, max_ns = update_time_bounds(f, time_col, min_ns, max_ns)
        end
        {min_ns, max_ns}
      end

      # Recursively tightens `{min_ns, max_ns}` from comparison predicates on `time_col` within `expr`.
      private def update_time_bounds(
        expr : LogicalExpr,
        time_col : String,
        min_ns : Int64?,
        max_ns : Int64?,
      ) : {Int64?, Int64?}
        return {min_ns, max_ns} unless expr.is_a?(BinaryExpr)
        if expr.op.and?
          min_ns, max_ns = update_time_bounds(expr.left, time_col, min_ns, max_ns)
          return update_time_bounds(expr.right, time_col, min_ns, max_ns)
        end
        return {min_ns, max_ns} unless expr.op.comparison?

        col_name : String? = nil
        op = expr.op
        lit : ScalarValue? = nil

        if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
          col_name = expr.left.as(ColumnExpr).name
          lit = expr.right.as(LiteralExpr).value
        elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
          col_name = expr.right.as(ColumnExpr).name
          lit = expr.left.as(LiteralExpr).value
          op = case op
               when .lt?  then BinaryOp::Gt
               when .lte? then BinaryOp::Gte
               when .gt?  then BinaryOp::Lt
               when .gte? then BinaryOp::Lte
               else            op
               end
        end

        return {min_ns, max_ns} unless col_name == time_col && lit && !lit.null?
        val : Int64? = case raw = lit.value
        when Int64  then raw
        when Int32  then raw.to_i64
        when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
        when UInt32 then raw.to_i64
        else             nil
        end
        return {min_ns, max_ns} unless val

        case op
        when .gt?, .gte?
          lo = op.gt? ? (val &+ 1_i64) : val
          min_ns = min_ns ? Math.max(min_ns, lo) : lo
        when .lt?, .lte?
          hi = op.lt? ? (val &- 1_i64) : val
          max_ns = max_ns ? Math.min(max_ns, hi) : hi
        when .eq?
          min_ns = min_ns ? Math.max(min_ns, val) : val
          max_ns = max_ns ? Math.min(max_ns, val) : val
        end
        {min_ns, max_ns}
      end

      # Returns a point-in-time `StorageStats` snapshot of hot batches/rows,
      # cold files/bytes, WAL segments, and durable watermark.
      def stats(tenant_id : String? = nil, include_wal : Bool = true) : StorageStats
        cold_files_count = 0
        cold_bytes = 0_i64
        eff_tenant = tenant_id || (@config.multi_tenant? ? @config.tenant_id : nil)

        snap = latest_manifest(eff_tenant)
        if snap
          snap.files.each do |entry|
            next if eff_tenant && entry.tenant_id != eff_tenant
            cold_files_count += 1
            cold_bytes += entry.size_bytes
          end
        elsif !@config.use_manifest? || !@config.multi_tenant?
          cold_files = discover_cold_files_legacy(tenant_id: eff_tenant)
          cold_files_count = cold_files.size
          cold_files.each do |path|
            cold_bytes += (@store.head_size(path) rescue 0_i64)
          end
        end

        wal_segs = include_wal ? (@wal.try(&.cached_segment_count) || 0) : 0
        manifest_wm = snap.try(&.max_wal_watermark(@config.node_id)) || 0_u64
        wal_wm = include_wal ? (@wal.try(&.cached_watermark) || 0_u64) : 0_u64
        hot_wm, h_batches, h_rows = @tenant_hot_mutex.read do
          best = 0_u64
          bc = 0
          rc = 0_i64
          @tenant_hot.each do |tid, c|
            w = c.durable_watermark
            best = w if w > best
            if eff_tenant.nil? || tid == eff_tenant
              bc += c.batch_count
              rc += c.row_count
            end
          end
          {best, bc, rc}
        end
        durable_wm = Math.max(Math.max(hot_wm, wal_wm), manifest_wm)

        StorageStats.new(
          hot_batches: h_batches,
          hot_rows: h_rows,
          cold_files: cold_files_count,
          cold_bytes: cold_bytes,
          wal_segments: wal_segs,
          durable_watermark: durable_wm,
        )
      end

      # Releases all hot-tier batches, in-flight compaction resources, and caches.
      def release : Nil
        @released.set(true)
        if @hot_compact_inflight.get > 0
          done = Channel(Nil).new(1)
          spawn do
            @hot_compact_wg.wait
            done.send(nil)
          end
          select
          when done.receive
          when timeout(500.milliseconds)
          end
        end
        chains = @tenant_hot_mutex.read { @tenant_hot.values }
        chains.each(&.release_all)
        @mmap_store.try(&.evict_all)
      end

      # Loads all tombstoned 0-based file-local row IDs for `entry` from inline metadata and any `.tombstone` sidecar.
      protected def load_deleted_row_ids(entry : ManifestFileEntry) : Set(Int64)
        ids = Set(Int64).new
        entry.deleted_row_ids.each { |rid| ids << rid }
        if tpath = entry.tombstone_path
          if raw = @store.get_if_exists(tpath)
            ManifestStore.decode_tombstone(raw).each { |rid| ids << rid }
          end
        end
        ids
      end

      # Returns the chunk count of a cold `.vortex` entry (or `1` for Parquet, tombstoned, or unreadable files).
      protected def cold_vortex_chunk_count(entry : ManifestFileEntry) : Int32
        return 1 if entry.has_deletions? || !entry.path.ends_with?(VTX_SUFFIX)
        meta = cached_vortex_metadata(cold_read_store, entry.path)
        Math.max(1, meta.num_chunks)
      rescue
        1
      end

      # Returns raw chunk count for a cold `.vortex` file without deletions so
      # unfiltered multi-partition sharding can split chunks without allocating
      # an intermediate `(0...num_chunks).to_a` array.
      protected def cold_vortex_chunk_count_if_splittable(entry : ManifestFileEntry) : Int32?
        return nil if entry.has_deletions? || !entry.path.ends_with?(VTX_SUFFIX)
        meta = cached_vortex_metadata(cold_read_store, entry.path)
        meta.num_chunks
      rescue
        nil
      end

      # Returns active chunk indices for a cold `.vortex` entry after intersecting
      # `.cidx` v4 per-chunk SBBF pruning with Vortex zone-map pruning, or `nil` when
      # chunk-level pre-pruning is not applicable (e.g. deletions, non-Vortex file, or
      # unreadable file).
      def cold_vortex_active_chunks(
        entry : ManifestFileEntry,
        filters : Array(LogicalExpr),
        compiled_cidx_filter : CompanionIndexFilter? = nil,
      ) : Array(Int32)?
        return nil if entry.has_deletions? || !entry.path.ends_with?(VTX_SUFFIX)
        rstore = cold_read_store
        meta = cached_vortex_metadata(rstore, entry.path)
        if filters.empty?
          return (0...meta.num_chunks).to_a
        end
        file_schema = meta.schema
        if TieredSchemaEvolution.provably_false_on_missing_columns?(filters, file_schema)
          return [] of Int32
        end
        file_filters = TieredSchemaEvolution.filters_for_file_schema(filters, file_schema)

        sbbf_candidates : Array(Int32)? = nil
        if meta.num_chunks > 1 && (entry.cidx_path || @config.write_companion_index?)
          cidx_filter = compiled_cidx_filter || CompanionIndexFilter.compile(file_filters, time_column: @config.time_column)
          if cidx_filter.has_bloom_predicates?
            if cidx = load_companion_index(entry.path, cidx_path: entry.cidx_path)
              if cidx.matches_chunk_layout?(meta.chunk_ranges)
                if hits = cidx.matching_chunks(cidx_filter)
                  return [] of Int32 if hits.empty?
                  sbbf_candidates = hits
                end
              end
            end
          end
        end

        active, _ = Vortex::Reader.prune_chunks_cached(
          rstore,
          entry.path,
          meta,
          file_schema,
          file_filters,
          Arrow::MemoryPool.default,
          candidates: sbbf_candidates,
        )
        active
      rescue
        nil
      end

      # Opens a `RecordBatchStream` for cold file `entry` with schema evolution, chunk pruning, and tombstone filtering.
      protected def open_cold_entry_stream(
        store : IOStore::ObjectStore,
        entry : ManifestFileEntry,
        full_schema : Arrow::Schema,
        out_schema : Arrow::Schema,
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        rem_fetch : Int64?,
        context : TaskContext,
        chunk_indices : Array(Int32)? = nil,
        chunks_pre_pruned : Bool = false,
        soft_limit_hint : Int64? = nil,
        preserve_dictionary : Bool = false,
        compiled_cidx_filter : CompanionIndexFilter? = nil,
      ) : RecordBatchStream
        has_dels = entry.has_deletions?
        inner_fetch = has_dels ? nil : rem_fetch
        inner_chunks = has_dels ? nil : chunk_indices
        inner_pre_pruned = has_dels ? false : chunks_pre_pruned
        inner_hint = has_dels ? nil : soft_limit_hint
        inner = open_cold_file_stream(
          store,
          entry.path,
          full_schema,
          out_schema,
          projection,
          filters,
          inner_fetch,
          context,
          inner_chunks,
          chunks_pre_pruned: inner_pre_pruned,
          soft_limit_hint: inner_hint,
          preserve_dictionary: preserve_dictionary,
          cidx_path: entry.cidx_path,
          allow_chunk_sbbf: !has_dels,
          compiled_cidx_filter: compiled_cidx_filter,
        )
        return inner unless has_dels

        deleted_ids = load_deleted_row_ids(entry)
        return inner if deleted_ids.empty?
        DeletionVectorStream.new(out_schema, inner, deleted_ids, context.memory_pool)
      end

      # Opens a cold `.vortex` or `.parquet` file as a `RecordBatchStream`, adapting
      # column positions by name, filling newly added columns with all-null arrays,
      # widening compatible numeric types, and sanitizing pushed-down filters if the
      # on-disk file's schema predates `full_schema`.
      protected def open_cold_file_stream(
        store : IOStore::ObjectStore,
        cold_path : String,
        full_schema : Arrow::Schema,
        out_schema : Arrow::Schema,
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        rem_fetch : Int64?,
        context : TaskContext,
        chunk_indices : Array(Int32)? = nil,
        chunks_pre_pruned : Bool = false,
        soft_limit_hint : Int64? = nil,
        preserve_dictionary : Bool = false,
        cidx_path : String? = nil,
        allow_chunk_sbbf : Bool = true,
        compiled_cidx_filter : CompanionIndexFilter? = nil,
      ) : RecordBatchStream
        sub_ctx = TaskContext.new(context.runtime_env, CancellationToken.new)
        if cold_path.ends_with?(VTX_SUFFIX)
          if chunks_pre_pruned && (ci = chunk_indices) && ci.empty?
            return EmptyColdStream.new(out_schema)
          end
          meta = cached_vortex_metadata(store, cold_path)
          file_schema = meta.schema

          if TieredSchemaEvolution.provably_false_on_missing_columns?(filters, file_schema)
            return EmptyColdStream.new(out_schema)
          end
          file_filters = TieredSchemaEvolution.filters_for_file_schema(filters, file_schema)
          active_chunks = chunks_pre_pruned ? chunk_indices : nil
          restrict_chunks = chunks_pre_pruned ? nil : chunk_indices

          if !chunks_pre_pruned && allow_chunk_sbbf && !file_filters.empty? && meta.num_chunks > 1 && (cidx_path || @config.write_companion_index?)
            cidx_filter = compiled_cidx_filter || CompanionIndexFilter.compile(file_filters, time_column: @config.time_column)
            if cidx_filter.has_bloom_predicates?
              if cidx = load_companion_index(cold_path, cidx_path: cidx_path)
                if cidx.matches_chunk_layout?(meta.chunk_ranges)
                  if hits = cidx.matching_chunks(cidx_filter)
                    return EmptyColdStream.new(out_schema) if hits.empty?
                    if rc = restrict_chunks
                      inter = intersect_sorted_chunks(rc, hits)
                      return EmptyColdStream.new(out_schema) if inter.empty?
                      restrict_chunks = inter
                    else
                      restrict_chunks = hits
                    end
                  end
                end
              end
            end
          end

          if TieredSchemaEvolution.exact_match?(file_schema, full_schema)
            vtx_exec = Vortex::VortexScanExec.new(
              store,
              cold_path,
              meta,
              file_schema,
              projection,
              file_filters,
              rem_fetch,
              pool: context.memory_pool,
              active_chunk_indices: active_chunks,
              restrict_chunks: restrict_chunks,
              soft_limit_hint: soft_limit_hint,
              preserve_dictionary: preserve_dictionary,
            )
            inner = vtx_exec.execute(0, sub_ctx)
            if preserve_dictionary || inner.schema == out_schema
              inner
            else
              col_map = Array(Int32?).new(out_schema.size) { |i| i }
              SchemaAdaptStream.new(out_schema, inner, col_map, context.memory_pool)
            end
          else
            file_proj, col_map = TieredSchemaEvolution.plan_projection(file_schema, out_schema)
            vtx_exec = Vortex::VortexScanExec.new(
              store,
              cold_path,
              meta,
              file_schema,
              file_proj,
              file_filters,
              rem_fetch,
              pool: context.memory_pool,
              active_chunk_indices: active_chunks,
              restrict_chunks: restrict_chunks,
              soft_limit_hint: soft_limit_hint,
              preserve_dictionary: preserve_dictionary,
            )
            SchemaAdaptStream.new(
              out_schema,
              vtx_exec.execute(0, sub_ctx),
              col_map,
              context.memory_pool,
              preserve_dictionary: preserve_dictionary,
            )
          end
        else
          meta = cached_parquet_metadata(store, cold_path)
          file_schema = meta.to_arrow_schema

          if TieredSchemaEvolution.provably_false_on_missing_columns?(filters, file_schema)
            return EmptyColdStream.new(out_schema)
          end
          file_filters = TieredSchemaEvolution.filters_for_file_schema(filters, file_schema)

          if TieredSchemaEvolution.exact_match?(file_schema, full_schema)
            pq_exec = IOFormat::Parquet::ParquetScanExec.new(
              store,
              cold_path,
              meta,
              full_schema,
              projection,
              file_filters,
              rem_fetch,
            )
            pq_exec.execute(0, sub_ctx)
          else
            file_proj, col_map = TieredSchemaEvolution.plan_projection(file_schema, out_schema)
            pq_exec = IOFormat::Parquet::ParquetScanExec.new(
              store,
              cold_path,
              meta,
              file_schema,
              file_proj,
              file_filters,
              rem_fetch,
            )
            SchemaAdaptStream.new(out_schema, pq_exec.execute(0, sub_ctx), col_map, context.memory_pool)
          end
        end
      end

      # Returns the sorted intersection of two sorted chunk index arrays `a` and `b`.
      private def intersect_sorted_chunks(a : Array(Int32), b : Array(Int32)) : Array(Int32)
        out = Array(Int32).new(Math.min(a.size, b.size))
        i = 0
        j = 0
        while i < a.size && j < b.size
          va = a[i]
          vb = b[j]
          if va == vb
            out << va
            i += 1
            j += 1
          elsif va < vb
            i += 1
          else
            j += 1
          end
        end
        out
      end

      # Concatenates `batches`, encodes and uploads a compacted cold file with sidecars, and returns its `ManifestFileEntry`.
      private def write_compacted_chunk(
        batches : Array(Arrow::RecordBatch),
        tenant_id : String,
        pool : Arrow::MemoryPool,
        uploaded_paths : Array(String),
        old_paths : Set(String)? = nil,
      ) : ManifestFileEntry?
        dense = Arrow::Kernels.concat_batches(batches, @schema, pool)
        begin
          return nil if dense.row_count == 0
          cold_buf, cidx_bytes, fts_bytes, min_t, max_t, col_stats = encode_cold_artifacts(dense, pool)
          cold_size = cold_buf.byte_length
          begin
            ts_ns = min_t || extract_batch_timestamp_ns(dense)
            new_cold_path, new_cidx_path, new_fts_path = next_part_paths(ts_ns, tenant_id: tenant_id)

            if cidx_bytes
              @store.put(new_cidx_path, cidx_bytes)
              uploaded_paths << new_cidx_path
            end
            if fts_bytes
              @store.put(new_fts_path, fts_bytes)
              uploaded_paths << new_fts_path
            end
            @store.put(new_cold_path, cold_buf.to_slice)
            uploaded_paths << new_cold_path
          ensure
            cold_buf.release
          end

          if (ti = @trace_index) && (tcol = @config.trace_id_column)
            day_bkt = TraceIndexManager.day_bucket_for(min_t || ts_ns)
            if olds = old_paths
              ti.replace_files(tenant_id, day_bkt, olds, new_cold_path, dense, tcol)
            else
              ti.index_file(tenant_id, day_bkt, new_cold_path, dense, tcol)
            end
          end

          ManifestFileEntry.new(
            path: new_cold_path,
            tenant_id: tenant_id,
            node_id: @config.node_id,
            format: @config.cold_format.vortex? ? "vortex" : "parquet",
            min_time_ns: min_t,
            max_time_ns: max_t,
            row_count: dense.row_count.to_i64,
            size_bytes: cold_size,
            cidx_path: cidx_bytes ? new_cidx_path : nil,
            fts_index_path: fts_bytes ? new_fts_path : nil,
            column_stats: col_stats,
          )
        ensure
          dense.release
        end
      end

      # Computes a fast upper-bound byte-size estimate of `batch` for compaction target sizing.
      private def estimate_batch_bytes(batch : Arrow::RecordBatch) : Int64
        # Lightweight upper-bound memory estimate for streaming compaction target_file_bytes
        est = batch.row_count.to_i64 * batch.column_count.to_i64 * 16_i64
        batch.column_count.times do |ci|
          col = batch[ci]
          if col.is_a?(Arrow::Utf8ViewArray)
            sample = Math.min(batch.row_count, 32)
            if sample > 0
              sbytes = 0_i64
              sample.times do |i|
                next if col.null?(i)
                sbytes += col.raw_bytes(i).size.to_i64
              end
              est += (sbytes * batch.row_count.to_i64) // sample.to_i64
            end
          end
        end
        est
      end

      # Evaluates whether boolean column `arr` is non-null and `true` at physical row index `row`.
      private def eval_bool_true?(arr : Arrow::ColumnArray, row : Int32) : Bool
        if arr.is_a?(Arrow::ConstantArray)
          return eval_bool_true?(arr.value, 0)
        end
        return false if arr.null?(row)
        arr.as(Arrow::BooleanArray).raw_value(row)
      end

      # Returns `true` if `expr` can be used for manifest, `.cidx`, `.fts`, or hot-node pruning.
      private def pushable_filter?(expr : LogicalExpr) : Bool
        case expr
        when BinaryExpr
          return pushable_filter?(expr.left) || pushable_filter?(expr.right) if expr.op.and?
          return pushable_filter?(expr.left) && pushable_filter?(expr.right) if expr.op.or?
          return false unless expr.op.comparison?
          (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
            (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
        when LikeExpr
          expr.expr.is_a?(ColumnExpr) && expr.pattern.is_a?(LiteralExpr)
        when InListExpr
          expr.expr.is_a?(ColumnExpr) && expr.list.all?(&.is_a?(LiteralExpr))
        when IsNullExpr
          expr.expr.is_a?(ColumnExpr)
        when ScalarUdfExpr
          return false unless expr.args.size == 2
          col_expr = expr.args[0].as?(ColumnExpr)
          lit_expr = expr.args[1].as?(LiteralExpr)
          return false unless col_expr && lit_expr
          @config.trigram_columns.includes?(col_expr.name) || @config.fts_columns.includes?(col_expr.name)
        else
          false
        end
      end

      # Sorts `dense` and encodes cold data bytes alongside optional `.cidx`, `.fts`, time bounds, and column stats.
      private def encode_cold_artifacts(
        dense : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Bytes?, Bytes?, Int64?, Int64?, Hash(String, ColumnStatSummary)}
        sorted_batch = sort_batch_for_cold(dense, pool)
        begin
          {% if flag?(:execution_context) %}
            if sorted_batch.row_count >= 4_096 && System.cpu_count > 1
              return encode_cold_artifacts_parallel(sorted_batch, pool)
            end
          {% end %}

          io = Arrow::AlignedBufferIO.new(65_536, pool: pool)
          cold_buf : Arrow::AlignedBuffer? = nil
          begin
            case @config.cold_format
            when .vortex?
              stream = SingleBatchStream.new(@schema, sorted_batch.retain)
              begin
                Vortex::Writer.write_stream(stream, io, pool, @config.vortex_options)
              ensure
                stream.close
              end
            else
              IOFormat::Parquet::Writer.write_batches([sorted_batch], @schema, io, pool, @config.parquet_options)
            end
            cold_buf = io.finish

            col_stats = ColumnStatSummary.compute_for_batch(sorted_batch)
            min_t : Int64? = nil
            max_t : Int64? = nil
            has_time_bounds = false
            if tc = @config.time_column
              if st = col_stats[tc]?
                min_t = st.min_i64
                max_t = st.max_i64
                has_time_bounds = true
              end
            end

            cidx_chunk_size = @config.cold_format.vortex? ? @config.vortex_options.chunk_rows : 0
            cidx_bytes = if @config.write_companion_index?
                           cidx = CompanionIndex.build(
                             sorted_batch,
                             @config.bloom_columns,
                             @config.trigram_columns,
                             @config.time_column,
                             file_size_bytes: cold_buf.byte_length,
                             precomputed_min_time_ns: min_t,
                             precomputed_max_time_ns: max_t,
                             has_precomputed_time_bounds: has_time_bounds,
                             chunk_size: cidx_chunk_size,
                           )
                           min_t ||= cidx.min_time_ns
                           max_t ||= cidx.max_time_ns
                           cidx.to_bytes
                         else
                           nil
                         end

            fts_bytes = if @config.write_fts_index? && !@config.fts_columns.empty?
                          build_fts_segment_bytes(sorted_batch)
                        else
                          nil
                        end

            ret_buf = cold_buf
            cold_buf = nil
            {ret_buf, cidx_bytes, fts_bytes, min_t, max_t, col_stats}
          rescue ex
            cold_buf.try(&.release)
            io.release
            raise ex
          end
        ensure
          sorted_batch.release
        end
      end

      {% if flag?(:execution_context) %}
        # Encodes cold data file, column stats, `.cidx` companion index (v3 SBBF + Trigram),
        # and `.fts` inverted index concurrently across worker OS threads over the immutable
        # `sorted_batch`, joining every fiber before returning so `sorted_batch` stays alive
        # and exceptions propagate deterministically with zero `MemoryPool` leaks.
        private def encode_cold_artifacts_parallel(
          sorted_batch : Arrow::RecordBatch,
          pool : Arrow::MemoryPool,
        ) : {Arrow::AlignedBuffer, Bytes?, Bytes?, Int64?, Int64?, Hash(String, ColumnStatSummary)}
          exec_ctx : Fiber::ExecutionContext = if configured = @config.vortex_options.execution_context
            if pctx = configured.as?(Fiber::ExecutionContext::Parallel)
              pctx.scale_up if pctx.size < pctx.capacity
            end
            configured
          else
            TieredTable.shared_flush_execution_context
          end

          vtx_opts = if @config.vortex_options.execution_context.nil?
                       Vortex::WriterOptions.new(
                         chunk_rows: @config.vortex_options.chunk_rows,
                         alignment_exponent: @config.vortex_options.alignment_exponent,
                         strategy: @config.vortex_options.strategy,
                         write_zone_maps: @config.vortex_options.write_zone_maps?,
                         execution_context: exec_ctx,
                       )
                     else
                       @config.vortex_options
                     end

          stats_ch = Channel({Hash(String, ColumnStatSummary)?, Exception?}).new(1)
          fts_ch = Channel({Bytes?, Exception?}).new(1)
          cidx_ch = Channel({CompanionIndex?, Exception?}).new(1)

          # `ColumnStatSummary.compute_for_batch` computes exact Int64/Int32 min/max for
          # timestamp columns, so `.cidx` skips re-scanning the time column when present.
          time_covered_by_stats = false
          if tc = @config.time_column
            if tc_idx = @schema.index_of?(tc)
              tcol = sorted_batch[tc_idx]
              time_covered_by_stats = tcol.is_a?(Arrow::Int64Array) || tcol.is_a?(Arrow::Int32Array)
            end
          end

          exec_ctx.spawn do
            begin
              stats_ch.send({ColumnStatSummary.compute_for_batch(sorted_batch), nil})
            rescue ex
              stats_ch.send({nil, ex})
            end
          end

          want_fts = @config.write_fts_index? && !@config.fts_columns.empty?
          if want_fts
            exec_ctx.spawn do
              begin
                fts_ch.send({build_fts_segment_bytes(sorted_batch), nil})
              rescue ex
                fts_ch.send({nil, ex})
              end
            end
          end

          want_cidx = @config.write_companion_index?
          cidx_chunk_size = @config.cold_format.vortex? ? @config.vortex_options.chunk_rows : 0
          if want_cidx
            exec_ctx.spawn do
              begin
                cidx = CompanionIndex.build(
                  sorted_batch,
                  @config.bloom_columns,
                  @config.trigram_columns,
                  @config.time_column,
                  has_precomputed_time_bounds: time_covered_by_stats,
                  chunk_size: cidx_chunk_size,
                )
                cidx_ch.send({cidx, nil})
              rescue ex
                cidx_ch.send({nil, ex})
              end
            end
          end

          # Run primary cold file encoding on current fiber into off-GC AlignedBufferIO
          io = Arrow::AlignedBufferIO.new(65_536, pool: pool)
          cold_err : Exception? = nil
          cold_buf : Arrow::AlignedBuffer? = nil
          begin
            case @config.cold_format
            when .vortex?
              stream = SingleBatchStream.new(@schema, sorted_batch.retain)
              begin
                Vortex::Writer.write_stream(stream, io, pool, vtx_opts)
              ensure
                stream.close
              end
            else
              IOFormat::Parquet::Writer.write_batches([sorted_batch], @schema, io, pool, @config.parquet_options)
            end
            cold_buf = io.finish
          rescue ex
            io.release
            cold_err = ex
          end

          # Always join all spawned fibers before returning so `sorted_batch` stays alive!
          col_stats_res, stats_err = stats_ch.receive
          fts_res, fts_err = want_fts ? fts_ch.receive : {nil, nil}
          cidx_obj, cidx_err = want_cidx ? cidx_ch.receive : {nil, nil}

          if err = (cold_err || stats_err || fts_err || cidx_err)
            cold_buf.try(&.release)
            raise err
          end

          buf = cold_buf.not_nil!
          begin
            col_stats = col_stats_res.not_nil!
            min_t : Int64? = nil
            max_t : Int64? = nil
            if tc = @config.time_column
              if st = col_stats[tc]?
                min_t = st.min_i64
                max_t = st.max_i64
              end
            end

            cidx_bytes = if cidx = cidx_obj
                           if time_covered_by_stats
                             cidx.min_time_ns = min_t
                             cidx.max_time_ns = max_t
                           else
                             min_t ||= cidx.min_time_ns
                             max_t ||= cidx.max_time_ns
                           end
                           cidx.file_size_bytes = buf.byte_length
                           cidx.to_bytes
                         else
                           nil
                         end

            {buf, cidx_bytes, fts_res, min_t, max_t, col_stats}
          rescue ex
            buf.release
            raise ex
          end
        end
      {% end %}

      # Sorts `dense` by `@config.sort_columns` (if any exist in schema) before writing
      # cold files so zone maps, run-end/FOR compression, and range pruning are tight.
      # Column type dispatch is hoisted completely out of the O(N log N) comparator.
      # Returns a retained `RecordBatch` owned by the caller.
      private def sort_batch_for_cold(
        dense : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        return dense.retain if @config.sort_columns.empty? || dense.row_count <= 1

        sort_cols = [] of Int32
        @config.sort_columns.each do |cname|
          if ci = @schema.index_of?(cname)
            sort_cols << ci
          end
        end
        return dense.retain if sort_cols.empty?

        rc = dense.row_count
        order = if sort_cols.size == 1
                  compute_single_column_sort_order(dense[sort_cols[0]], rc)
                else
                  comparators = sort_cols.map { |ci| build_column_comparator(dense[ci]) }
                  compute_multi_column_sort_order(comparators, rc)
                end
        return dense.retain if order.nil?

        sel = Arrow::SelectionVector.from_indices(order, pool: pool)
        begin
          cols = Array(Arrow::ColumnArray).new(dense.column_count)
          begin
            dense.column_count.times do |ci|
              cols << Arrow::Kernels.take(dense[ci], sel, pool)
            end
            Arrow::RecordBatch.new(@schema, cols, rc, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        ensure
          sel.release
        end
      end

      # Returns `nil` if already sorted; otherwise returns sorted row indices with
      # column type dispatch hoisted outside the O(N log N) comparator loop.
      private def compute_single_column_sort_order(col : Arrow::ColumnArray, rc : Int32) : Array(UInt32)?
        has_nulls = !col.validity.nil?
        case col
        when Arrow::Int64Array
          i64_ptr = col.values_ptr
          if !has_nulls
            return nil if already_sorted?(rc) { |a, b| i64_ptr[a] <=> i64_ptr[b] }
            order = Array(UInt32).new(rc) { |i| i.to_u32 }
            order.sort! do |a, b|
              ia = a.to_i32; ib = b.to_i32
              c = i64_ptr[ia] <=> i64_ptr[ib]
              c != 0 ? c : (ia <=> ib)
            end
            return order
          else
            return nil if already_sorted?(rc) { |a, b| cmp_nullable_ord(col, i64_ptr, a, b) }
            order = Array(UInt32).new(rc) { |i| i.to_u32 }
            order.sort! do |a, b|
              ia = a.to_i32; ib = b.to_i32
              c = cmp_nullable_ord(col, i64_ptr, ia, ib)
              c != 0 ? c : (ia <=> ib)
            end
            return order
          end
        when Arrow::Int32Array
          i32_ptr = col.values_ptr
          if !has_nulls
            return nil if already_sorted?(rc) { |a, b| i32_ptr[a] <=> i32_ptr[b] }
            order = Array(UInt32).new(rc) { |i| i.to_u32 }
            order.sort! do |a, b|
              ia = a.to_i32; ib = b.to_i32
              c = i32_ptr[ia] <=> i32_ptr[ib]
              c != 0 ? c : (ia <=> ib)
            end
            return order
          else
            return nil if already_sorted?(rc) { |a, b| cmp_nullable_ord(col, i32_ptr, a, b) }
            order = Array(UInt32).new(rc) { |i| i.to_u32 }
            order.sort! do |a, b|
              ia = a.to_i32; ib = b.to_i32
              c = cmp_nullable_ord(col, i32_ptr, ia, ib)
              c != 0 ? c : (ia <=> ib)
            end
            return order
          end
        when Arrow::Float64Array
          f64_ptr = col.values_ptr
          if !has_nulls
            return nil if already_sorted?(rc) { |a, b| compare_floats(f64_ptr[a], f64_ptr[b]) }
            order = Array(UInt32).new(rc) { |i| i.to_u32 }
            order.sort! do |a, b|
              ia = a.to_i32; ib = b.to_i32
              c = compare_floats(f64_ptr[ia], f64_ptr[ib])
              c != 0 ? c : (ia <=> ib)
            end
            return order
          end
        when Arrow::Utf8ViewArray
          if !has_nulls
            return nil if already_sorted?(rc) { |a, b| compare_byte_slices(col.raw_bytes(a), col.raw_bytes(b)) }
            order = Array(UInt32).new(rc) { |i| i.to_u32 }
            order.sort! do |a, b|
              ia = a.to_i32; ib = b.to_i32
              c = compare_byte_slices(col.raw_bytes(ia), col.raw_bytes(ib))
              c != 0 ? c : (ia <=> ib)
            end
            return order
          end
        end

        cmp = build_column_comparator(col)
        return nil if already_sorted?(rc) { |a, b| cmp.call(a, b) }
        order = Array(UInt32).new(rc) { |i| i.to_u32 }
        order.sort! do |a, b|
          ia = a.to_i32; ib = b.to_i32
          c = cmp.call(ia, ib)
          c != 0 ? c : (ia <=> ib)
        end
        order
      end

      # Computes a stable multi-column sort permutation across `comparators`, returning `nil` if already sorted.
      private def compute_multi_column_sort_order(
        comparators : Array(Proc(Int32, Int32, Int32)),
        rc : Int32,
      ) : Array(UInt32)?
        already = already_sorted?(rc) do |a, b|
          res = 0
          comparators.each do |cmp|
            c = cmp.call(a, b)
            if c != 0
              res = c
              break
            end
          end
          res
        end
        return nil if already

        order = Array(UInt32).new(rc) { |i| i.to_u32 }
        order.sort! do |a, b|
          ia = a.to_i32; ib = b.to_i32
          res = 0
          comparators.each do |cmp|
            c = cmp.call(ia, ib)
            if c != 0
              res = c
              break
            end
          end
          res != 0 ? res : (ia <=> ib)
        end
        order
      end

      # Returns `true` if `0...rc` is already non-decreasing according to the yielded row comparator.
      @[AlwaysInline]
      private def already_sorted?(rc : Int32, & : Int32, Int32 -> Int32) : Bool
        i = 1
        while i < rc
          return false if yield(i - 1, i) > 0
          i += 1
        end
        true
      end

      # Compares nullable primitive elements at indices `a` and `b` with `NULLS LAST` ordering.
      @[AlwaysInline]
      private def cmp_nullable_ord(col, ptr, a : Int32, b : Int32) : Int32
        na = col.null?(a)
        nb = col.null?(b)
        if na || nb
          return 0 if na && nb
          return na ? 1 : -1 # NULLS LAST
        end
        ptr[a] <=> ptr[b]
      end

      # Resolves the concrete column type ONCE and returns a specialized comparator
      # closure (NULLS LAST, NaN last) for multi-column or fallback cold sorting.
      private def build_column_comparator(col : Arrow::ColumnArray) : Proc(Int32, Int32, Int32)
        has_nulls = !col.validity.nil?
        case col
        when Arrow::Int64Array
          i64_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, i64_ptr, a, b) } : ->(a : Int32, b : Int32) { i64_ptr[a] <=> i64_ptr[b] }
        when Arrow::Int32Array
          i32_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, i32_ptr, a, b) } : ->(a : Int32, b : Int32) { i32_ptr[a] <=> i32_ptr[b] }
        when Arrow::Int16Array
          i16_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, i16_ptr, a, b) } : ->(a : Int32, b : Int32) { i16_ptr[a] <=> i16_ptr[b] }
        when Arrow::Int8Array
          i8_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, i8_ptr, a, b) } : ->(a : Int32, b : Int32) { i8_ptr[a] <=> i8_ptr[b] }
        when Arrow::UInt64Array
          u64_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, u64_ptr, a, b) } : ->(a : Int32, b : Int32) { u64_ptr[a] <=> u64_ptr[b] }
        when Arrow::UInt32Array
          u32_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, u32_ptr, a, b) } : ->(a : Int32, b : Int32) { u32_ptr[a] <=> u32_ptr[b] }
        when Arrow::UInt16Array
          u16_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, u16_ptr, a, b) } : ->(a : Int32, b : Int32) { u16_ptr[a] <=> u16_ptr[b] }
        when Arrow::UInt8Array
          u8_ptr = col.values_ptr
          has_nulls ? ->(a : Int32, b : Int32) { cmp_nullable_ord(col, u8_ptr, a, b) } : ->(a : Int32, b : Int32) { u8_ptr[a] <=> u8_ptr[b] }
        when Arrow::Float64Array
          f64_ptr = col.values_ptr
          if has_nulls
            ->(a : Int32, b : Int32) do
              na = col.null?(a); nb = col.null?(b)
              return (na && nb ? 0 : (na ? 1 : -1)) if na || nb
              compare_floats(f64_ptr[a], f64_ptr[b])
            end
          else
            ->(a : Int32, b : Int32) { compare_floats(f64_ptr[a], f64_ptr[b]) }
          end
        when Arrow::Float32Array
          f32_ptr = col.values_ptr
          if has_nulls
            ->(a : Int32, b : Int32) do
              na = col.null?(a); nb = col.null?(b)
              return (na && nb ? 0 : (na ? 1 : -1)) if na || nb
              compare_floats(f32_ptr[a].to_f64, f32_ptr[b].to_f64)
            end
          else
            ->(a : Int32, b : Int32) { compare_floats(f32_ptr[a].to_f64, f32_ptr[b].to_f64) }
          end
        when Arrow::BooleanArray
          if has_nulls
            ->(a : Int32, b : Int32) do
              na = col.null?(a); nb = col.null?(b)
              return (na && nb ? 0 : (na ? 1 : -1)) if na || nb
              (col.raw_value(a) ? 1 : 0) <=> (col.raw_value(b) ? 1 : 0)
            end
          else
            ->(a : Int32, b : Int32) { (col.raw_value(a) ? 1 : 0) <=> (col.raw_value(b) ? 1 : 0) }
          end
        when Arrow::Utf8ViewArray
          if has_nulls
            ->(a : Int32, b : Int32) do
              na = col.null?(a); nb = col.null?(b)
              return (na && nb ? 0 : (na ? 1 : -1)) if na || nb
              compare_byte_slices(col.raw_bytes(a), col.raw_bytes(b))
            end
          else
            ->(a : Int32, b : Int32) { compare_byte_slices(col.raw_bytes(a), col.raw_bytes(b)) }
          end
        else
          ->(_a : Int32, _b : Int32) { 0 }
        end
      end

      # Total-order float comparison placing `NaN` values last.
      private def compare_floats(a : Float64, b : Float64) : Int32
        return 0 if a.nan? && b.nan?
        return 1 if a.nan?
        return -1 if b.nan?
        (a <=> b) || 0
      end

      # Lexicographically compares two `Bytes` slices using `memcmp`.
      private def compare_byte_slices(a : Bytes, b : Bytes) : Int32
        lim = Math.min(a.size, b.size)
        if lim > 0
          c = Arrow::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), lim.to_u64)
          return c if c != 0
        end
        a.size <=> b.size
      end

      # Builds a serialized BM25 `Search::InvertedIndexSegment` over configured `fts_columns`, or `nil` if empty.
      private def build_fts_segment_bytes(batch : Arrow::RecordBatch) : Bytes?
        col_indices = [] of Int32
        @config.fts_columns.each do |cname|
          if ci = @schema.index_of?(cname)
            col_indices << ci if batch[ci].is_a?(Arrow::Utf8ViewArray)
          end
        end
        return nil if col_indices.empty?

        rc = batch.row_count
        return nil if rc <= 0

        builder = Search::InvertedIndexSegment::Builder.new(
          include_positions: true,
          max_terms: @config.fts_max_terms,
          initial_docs: rc,
        )

        if col_indices.size == 1
          col = batch[col_indices[0]].as(Arrow::Utf8ViewArray)
          has_nulls = !col.validity.nil? && col.null_count > 0
          rc.times do |row|
            next if has_nulls && col.null?(row)
            builder.add_bytes(row.to_i64, col.raw_bytes(row))
          end
        else
          cols = col_indices.map { |ci| batch[ci].as(Arrow::Utf8ViewArray) }
          join_io = IO::Memory.new(256)
          rc.times do |row|
            join_io.clear
            any = false
            cols.each do |col|
              next if col.null?(row)
              join_io.write_byte(' '.ord.to_u8) if any
              join_io.write(col.raw_bytes(row))
              any = true
            end
            builder.add_bytes(row.to_i64, join_io.to_slice) if any
          end
        end
        return nil if builder.empty?

        builder.finish.to_bytes
      end

      # Allocates the next monotonic `{cold_path, cidx_path, fts_path}` tuple for `ts_ns` and `tenant_id`.
      private def next_part_paths(ts_ns : Int64, tenant_id : String = @config.tenant_id) : {String, String, String}
        seq = @part_seq.add(1_u64) + 1_u64
        suffix = @config.cold_format.vortex? ? VTX_SUFFIX : PQ_SUFFIX

        cold_path = case @config.cold_layout
                    when .hive_partitioned?
                      t = Time.unix_ns(ts_ns).to_utc
                      y = t.year.to_s.rjust(4, '0')
                      m = t.month.to_s.rjust(2, '0')
                      d = t.day.to_s.rjust(2, '0')
                      StorePaths.join(
                        hive_cold_dir(@config.multi_tenant? ? tenant_id : nil),
                        "year=#{y}",
                        "month=#{m}",
                        "day=#{d}",
                        "#{ts_ns}-#{@config.node_id}-#{seq}#{suffix}",
                      )
                    else
                      StorePaths.join(node_cold_dir(tenant_id), "#{PART_PREFIX}#{seq.to_s.rjust(20, '0')}#{suffix}")
                    end
        {cold_path, TieredTable.cidx_path_for(cold_path), TieredTable.fts_path_for(cold_path)}
      end

      # Extracts the first positive timestamp from `config.time_column` in `batch`, falling back to `Time.utc`.
      private def extract_batch_timestamp_ns(batch : Arrow::RecordBatch) : Int64
        if tc = @config.time_column
          if idx = @schema.index_of?(tc)
            col = batch[idx]
            if col.is_a?(Arrow::Int64Array) && col.length > 0
              col.length.times do |i|
                next if col.null?(i)
                v = col.values_ptr[i]
                return v if v > 0_i64
              end
            end
          end
        end
        Time.utc.to_unix_ns.to_i64
      end

      # Infers an upper-bound timestamp in nanoseconds from Hive date partitions or filename timestamp prefixes.
      private def infer_max_time_ns_from_path(path : String) : Int64?
        if m = path.match(/year=(\d{4})\/month=(\d{2})\/day=(\d{2})/)
          y = m[1].to_i
          mo = m[2].to_i
          d = m[3].to_i
          return (Time.utc(y, mo, d) + 1.day).to_unix_ns.to_i64
        end
        base = File.basename(path)
        if dash = base.index('-')
          if ts = base[0...dash].to_i64?
            return ts if ts > 1_000_000_000_000_000_000_i64
          end
        end
        nil
      rescue ArgumentError
        nil
      end

      # Deletes `all_paths` from object storage and evicts `cold_paths` from all local metadata and index caches.
      private def delete_paths_and_evict_caches(all_paths : Array(String), cold_paths : Array(String)) : Nil
        @store.delete_many(all_paths) unless all_paths.empty?
        evict_cold_caches(cold_paths)
      end

      # Evicts `cold_paths` from file listing, metadata, time-range, `.cidx`, `.fts`, and mmap caches.
      private def evict_cold_caches(cold_paths : Array(String)) : Nil
        @cache_mutex.write do
          @cold_files_cache.clear
        end
        cold_paths.each do |p|
          @vortex_meta_cache.delete(p)
          @parquet_meta_cache.delete(p)
          @vortex_time_range_cache.delete(p)
          @cidx_cache.delete(p)
          @fts_cache.delete(p)
          @mmap_store.try(&.evict(p))
        end
      end

      # Scans this node's existing cold files to recover the highest persisted part sequence number.
      private def discover_max_part_seq : UInt64
        max_seq = 0_u64
        node_tag = "-#{@config.node_id}-"
        discover_node_cold_files.each do |path|
          base = File.basename(path)
          stem = if base.ends_with?(VTX_SUFFIX)
                   base[0...(base.size - VTX_SUFFIX.size)]
                 elsif base.ends_with?(PQ_SUFFIX)
                   base[0...(base.size - PQ_SUFFIX.size)]
                 else
                   base
                 end
          if stem.starts_with?(PART_PREFIX)
            if seq = stem[PART_PREFIX.size..].to_u64?
              max_seq = seq if seq > max_seq
            end
          elsif idx = stem.rindex(node_tag)
            tail = stem[(idx + node_tag.size)..]
            if seq = tail.to_u64?
              max_seq = seq if seq > max_seq
            end
          end
        end
        max_seq
      end
    end

    # Lightweight `TableProvider` facade over a `TieredTable` pinned to a
    # specific `QueryScope` (`All`, `HotOnly`, or `ColdOnly`), optional `tenant_id`,
    # and optional coordinator-assigned cold file split (`assigned_files`).
    #
    # ```
    # cold_view = QueryFlow::Tiered::ScopedTieredTable.new(
    #   table,
    #   QueryFlow::Tiered::QueryScope::ColdOnly,
    #   tenant_id: "acme",
    # )
    # plan = cold_view.scan(projection: nil, filters: [] of QueryFlow::LogicalExpr, fetch: 100_i64)
    # ```
    class ScopedTieredTable
      include TableProvider

      # Underlying `TieredTable` backing this scoped view.
      getter table : TieredTable

      # Storage tier scope (`All`, `HotOnly`, or `ColdOnly`) enforced on scans.
      getter scope : QueryScope

      # Optional tenant identifier isolating scans to a single tenant.
      getter tenant_id : String?

      # Optional explicit set of cold file paths assigned to this worker/shard.
      getter assigned_files : Set(String)?

      # Creates a `ScopedTieredTable` pinned to `@scope`, optional `@tenant_id`,
      # and optional `@assigned_files`.
      def initialize(
        @table : TieredTable,
        @scope : QueryScope,
        @tenant_id : String? = nil,
        @assigned_files : Set(String)? = nil,
      )
      end

      # Returns the underlying `TieredTable`'s current Arrow schema.
      def schema : Arrow::Schema
        @table.schema
      end

      # Returns the underlying `TieredTable`'s boundedness (`Boundedness::Bounded`).
      def boundedness : Boundedness
        @table.boundedness
      end

      # Returns manifest-backed `TableStatistics` scoped to `#scope` and `#tenant_id`.
      def statistics : TableStatistics?
        eff_tid = @tenant_id || (@table.config.multi_tenant? ? @table.config.tenant_id : nil)
        if snap = @table.latest_manifest(eff_tid)
          hot_r = (@scope.all? || @scope.hot_only?) ? @table.hot_row_count(eff_tid) : 0_i64
          if @scope.hot_only?
            return TableStatistics.new(row_count: hot_r)
          end
          return snap.to_table_statistics(
            @table.schema,
            hot_rows: hot_r,
            tenant_id: eff_tid,
          )
        end
        @table.statistics(eff_tid)
      end

      # Delegates filter pushdown support classification to `#table`.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        @table.supports_filter_pushdown(filters)
      end

      # Builds a `TieredScanExec` physical plan respecting `#scope`, `#tenant_id`,
      # and `#assigned_files`.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        @table.scan_with_scope(@scope, projection, filters, fetch, tenant_id: @tenant_id, assigned_files: @assigned_files)
      end
    end

    # Physical execution operator uniting hot `BatchChain` batches and cold
    # Parquet/Vortex streams according to `QueryScope`, optional `tenant_id`,
    # optional coordinator-assigned `assigned_files` split, and multi-partition
    # parallel execution (`with_target_partitions`).
    #
    # ```
    # plan = QueryFlow::Tiered::TieredScanExec.new(
    #   table,
    #   scope: QueryFlow::Tiered::QueryScope::All,
    #   filters: [QueryFlow::Expr.col("service").eq(QueryFlow::Expr.lit("api"))],
    # )
    # plan.matched_cold_files # => number of cold files surviving pruning
    # stream = plan.execute(0, ctx)
    # stream.each_batch { |b| b.release }
    # ```
    class TieredScanExec < ExecutionPlan
      # Source `TieredTable` scanned by this execution plan.
      getter table : TieredTable

      # Storage tier scope (`All`, `HotOnly`, or `ColdOnly`) for this scan.
      getter scope : QueryScope

      # Optional tenant identifier isolating hot and cold reads.
      getter tenant_id : String?

      # Optional coordinator-assigned cold file split restricting scanned cold objects.
      getter assigned_files : Set(String)?

      # Full unprojected table schema.
      getter full_schema : Arrow::Schema

      # Projected output schema produced by this scan operator.
      getter schema : Arrow::Schema

      # Optional column index projection applied across hot and cold reads.
      getter projection : Array(Int32)?

      # Pushed-down filter predicates applied to manifest, trace, `.cidx`, `.fts`, and hot pruning.
      getter filters : Array(LogicalExpr)

      # Optional exact row limit (`LIMIT`) enforced by the scan.
      getter fetch : Int64?

      # Optional advisory row limit hint used for early-stop optimizations.
      getter soft_limit_hint : Int64?

      # Total number of candidate cold files discovered before predicate pruning.
      getter total_cold_files : Int32

      # Number of cold files remaining after manifest, trace-index, `.cidx`, and `.fts` pruning.
      getter matched_cold_files : Int32

      # Number of cold files eliminated by predicate pruning.
      getter pruned_cold_files : Int32

      # Number of parallel output partitions configured for this scan.
      getter partitions : Int32

      # Whether compatible `DictionaryArray` columns are preserved without decoding.
      getter? preserve_dictionary : Bool

      @matched_cold_entries : Array(ManifestFileEntry)
      @manifest_snapshot_id : UInt64?
      @pinned_snapshot : Bool
      @planned_cold_rows : Int64 = 0_i64
      @snapshot_mutex = Sync::Mutex.new
      @executed_partitions = Set(Int32).new
      @exec_hot_shards : Array(Array(Arrow::RecordBatch))? = nil
      @exec_cold_shards : Array(Array(ColdScanUnit))? = nil

      # Creates a new `TieredScanExec`, discovering and pruning cold files up front
      # (unless `precomputed_cold_entries` is supplied).
      def initialize(
        @table : TieredTable,
        @scope : QueryScope = QueryScope::All,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
        @tenant_id : String? = nil,
        @assigned_files : Set(String)? = nil,
        @partitions : Int32 = 1,
        precomputed_cold_entries : Array(ManifestFileEntry)? = nil,
        total_cold_files : Int32? = nil,
        pruned_cold_files : Int32? = nil,
        manifest_snapshot_id : UInt64? = nil,
        @pinned_snapshot : Bool = false,
        @soft_limit_hint : Int64? = nil,
        @preserve_dictionary : Bool = false,
      )
        raise ArgumentError.new("TieredScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
        @full_schema = @table.schema
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end

        if pre = precomputed_cold_entries
          @matched_cold_entries = pre
          @total_cold_files = total_cold_files || pre.size
          @matched_cold_files = pre.size
          @pruned_cold_files = pruned_cold_files || 0
          @manifest_snapshot_id = manifest_snapshot_id
          @planned_cold_rows = pre.sum(&.effective_row_count)
        elsif @scope.all? || @scope.cold_only?
          snap_id, all_cold = @table.discover_cold_entries_with_snapshot(@tenant_id, assigned_files: @assigned_files, sort: false)
          @manifest_snapshot_id = snap_id
          matched, pruned = @table.filter_cold_entries(all_cold, @filters, tenant_id: @tenant_id)
          matched.sort_by!(&.path) if matched.size > 1
          @matched_cold_entries = matched
          @total_cold_files = all_cold.size
          @matched_cold_files = matched.size
          @pruned_cold_files = pruned
          @planned_cold_rows = matched.sum(&.effective_row_count)
        else
          @matched_cold_entries = [] of ManifestFileEntry
          @manifest_snapshot_id = nil
          @total_cold_files = 0
          @matched_cold_files = 0
          @pruned_cold_files = 0
        end
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `Partitioning::Unknown` with `#partitions` output partitions.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Returns a copy of this scan plan carrying a soft row-limit hint for early Vortex chunk stopping.
      def with_soft_limit_hint(limit : Int64) : ExecutionPlan
        return self if limit <= 0_i64 || @soft_limit_hint == limit
        TieredScanExec.new(
          @table,
          @scope,
          @projection,
          @filters,
          @fetch,
          tenant_id: @tenant_id,
          assigned_files: @assigned_files,
          partitions: @partitions,
          precomputed_cold_entries: @matched_cold_entries,
          total_cold_files: @total_cold_files,
          pruned_cold_files: @pruned_cold_files,
          manifest_snapshot_id: @manifest_snapshot_id,
          pinned_snapshot: @pinned_snapshot,
          soft_limit_hint: limit,
          preserve_dictionary: @preserve_dictionary,
        )
      end

      # Returns a copy of this scan plan with dictionary-encoded column preservation toggled to `enabled`.
      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self if @preserve_dictionary == enabled
        TieredScanExec.new(
          @table,
          @scope,
          @projection,
          @filters,
          @fetch,
          tenant_id: @tenant_id,
          assigned_files: @assigned_files,
          partitions: @partitions,
          precomputed_cold_entries: @matched_cold_entries,
          total_cold_files: @total_cold_files,
          pruned_cold_files: @pruned_cold_files,
          manifest_snapshot_id: @manifest_snapshot_id,
          pinned_snapshot: @pinned_snapshot,
          soft_limit_hint: @soft_limit_hint,
          preserve_dictionary: enabled,
        )
      end

      # Scales this scan plan up to `target_partitions` parallel partitions across hot batches and cold files/chunks.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && target_partitions > 1
          tid = @tenant_id || @table.config.tenant_id
          hot_units = 0
          if @scope.all? || @scope.hot_only?
            hot_count = @table.hot_batch_count(tid)
            if hot_count > 1
              hot_rows = @table.hot_row_count(tid)
              row_units = ((hot_rows + 32_767_i64) // 32_768_i64).to_i32
              hot_units = Math.min(hot_count, Math.max(1, row_units))
            end
          end

          cold_units = 0
          if (@scope.all? || @scope.cold_only?) && !@matched_cold_entries.empty?
            if @matched_cold_entries.size >= target_partitions
              cold_units = @matched_cold_entries.size
            else
              cidx_filter = @filters.empty? ? nil : CompanionIndexFilter.compile(@filters, time_column: @table.config.time_column)
              @matched_cold_entries.each do |entry|
                if @filters.empty?
                  cold_units += @table.cold_vortex_chunk_count_if_splittable(entry) || 1
                elsif active = @table.cold_vortex_active_chunks(entry, @filters, cidx_filter)
                  cold_units += active.size
                else
                  cold_units += @table.cold_vortex_chunk_count(entry)
                end
                break if cold_units >= target_partitions
              end
            end
          end

          work_units = Math.max(cold_units, hot_units)
          if work_units > 1
            eff = Math.min(target_partitions, work_units)
            return TieredScanExec.new(
              @table,
              @scope,
              @projection,
              @filters,
              @fetch,
              tenant_id: @tenant_id,
              assigned_files: @assigned_files,
              partitions: eff,
              precomputed_cold_entries: @matched_cold_entries,
              total_cold_files: @total_cold_files,
              pruned_cold_files: @pruned_cold_files,
              manifest_snapshot_id: @manifest_snapshot_id,
              pinned_snapshot: @pinned_snapshot,
              soft_limit_hint: @soft_limit_hint,
              preserve_dictionary: @preserve_dictionary,
            )
          end
        end
        self
      end

      # Estimates total rows to be scanned across hot and cold tiers (capped by `#fetch` when set).
      def estimated_row_count : Int64?
        est = 0_i64
        if @scope.all? || @scope.hot_only?
          est += @table.hot_row_count(@tenant_id || @table.config.tenant_id)
        end
        if @scope.all? || @scope.cold_only?
          est += @planned_cold_rows > 0_i64 ? @planned_cold_rows : (@matched_cold_files.to_i64 * 10_000_i64)
        end
        if f = @fetch
          Math.min(est, f)
        else
          est
        end
      end

      # Returns an empty array (leaf scan operator).
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes `partition` (in `0...@partitions`) over a single shared point-in-time
      # hot/cold snapshot, returning a `RecordBatchStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("TieredScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        # Capture ONE shared point-in-time snapshot across partitions `0...@partitions`
        # so concurrent flushes/compactions between partition executions NEVER cause
        # cross-partition snapshot skew (duplicate or skipped cold files / hot batches).
        hot_batches, shard_cold = @snapshot_mutex.synchronize do
          if @executed_partitions.empty? || @executed_partitions.includes?(partition)
            # Starting a fresh execution pass: release any unclaimed hot shards first
            if leftover_shards = @exec_hot_shards
              leftover_shards.each { |sh| sh.each(&.release) }
              @exec_hot_shards = nil
            end
            @executed_partitions.clear

            snap_hot = @table.snapshot_hot_for_scan(
              @scope,
              tenant_id: @tenant_id,
              projection: @projection,
              projected_schema: @schema,
              filters: @filters,
              preserve_dictionary: @preserve_dictionary,
              pool: context.memory_pool,
            )
            snap_cold = if @scope.all? || @scope.cold_only?
                          if @pinned_snapshot
                            @matched_cold_entries
                          else
                            cur_snap_id = @table.latest_manifest_snapshot_id(@tenant_id)
                            if cur_snap_id == @manifest_snapshot_id
                              @matched_cold_entries
                            else
                              all_cold = @table.discover_cold_entries(@tenant_id, assigned_files: @assigned_files)
                              matched, _ = @table.filter_cold_entries(all_cold, @filters, tenant_id: @tenant_id)
                              matched
                            end
                          end
                        else
                          [] of ManifestFileEntry
                        end
            if snap_hot.empty?
              @exec_hot_shards = nil
            else
              shards = Array(Array(Arrow::RecordBatch)).new(@partitions) { [] of Arrow::RecordBatch }
              if @partitions == 1
                shards[0] = snap_hot
              else
                total_h = snap_hot.size
                base_h = total_h // @partitions
                rem_h = total_h % @partitions
                offset_h = 0
                @partitions.times do |pi|
                  len_h = base_h + (pi < rem_h ? 1 : 0)
                  if len_h > 0
                    shards[pi] = snap_hot[offset_h, len_h]
                    offset_h += len_h
                  end
                end
              end
              @exec_hot_shards = shards
            end
            @exec_cold_shards = build_cold_shards(snap_cold)
          end

          @executed_partitions.add(partition)

          part_hot = if shards = @exec_hot_shards
                       claimed = shards[partition]
                       shards[partition] = [] of Arrow::RecordBatch
                       claimed
                     else
                       [] of Arrow::RecordBatch
                     end
          part_cold = if cshards = @exec_cold_shards
                        cshards[partition]
                      else
                        [] of ColdScanUnit
                      end
          {part_hot, part_cold}
        end

        TieredScanStream.new(
          @table,
          @schema,
          @full_schema,
          @table.cold_read_store,
          hot_batches,
          shard_cold,
          @projection,
          @filters,
          @fetch,
          context,
          hot_pre_projected: true,
          soft_limit_hint: @soft_limit_hint,
          preserve_dictionary: @preserve_dictionary,
        )
      end

      # A single cold scan work unit pairing a `ManifestFileEntry` with optional pre-pruned Vortex chunk indices.
      private struct ColdScanUnit
        # Cold file manifest entry to scan.
        getter entry : ManifestFileEntry
        # Optional subset of Vortex chunk indices assigned to this scan unit (`nil` scans the whole file).
        getter chunk_indices : Array(Int32)?
        # Whether `#chunk_indices` already incorporates `.cidx` SBBF and Vortex zone-map pruning.
        getter? chunks_pre_pruned : Bool

        # Creates a new `ColdScanUnit`.
        def initialize(
          @entry : ManifestFileEntry,
          @chunk_indices : Array(Int32)? = nil,
          @chunks_pre_pruned : Bool = false,
        )
        end
      end

      # Pre-shards `cold_entries` across all `@partitions` once per execution pass,
      # expanding multi-chunk `.vortex` files into chunk ranges when there are fewer
      # files than `@partitions` so a single large `.vortex` file still scans in
      # parallel across cores without repeating metadata/zone-map pruning per partition.
      private def build_cold_shards(cold_entries : Array(ManifestFileEntry)) : Array(Array(ColdScanUnit))
        if cold_entries.empty?
          return Array(Array(ColdScanUnit)).new(@partitions) { [] of ColdScanUnit }
        end

        cidx_filter = @filters.empty? ? nil : CompanionIndexFilter.compile(@filters, time_column: @table.config.time_column)

        if @partitions == 1
          units = if @filters.empty?
                    Array(ColdScanUnit).new(cold_entries.size) { |i| ColdScanUnit.new(cold_entries[i], nil) }
                  else
                    cold_entries.compact_map do |e|
                      if active = @table.cold_vortex_active_chunks(e, @filters, cidx_filter)
                        active.empty? ? nil : ColdScanUnit.new(e, active, chunks_pre_pruned: true)
                      else
                        ColdScanUnit.new(e, nil)
                      end
                    end
                  end
          return [units]
        end

        if cold_entries.size >= @partitions
          total = cold_entries.size
          base = total // @partitions
          rem = total % @partitions
          return Array(Array(ColdScanUnit)).new(@partitions) do |pi|
            start = pi * base + Math.min(pi, rem)
            len = base + (pi < rem ? 1 : 0)
            if len > 0
              Array(ColdScanUnit).new(len) { |j| ColdScanUnit.new(cold_entries[start + j], nil) }
            else
              [] of ColdScanUnit
            end
          end
        end

        # Expand multi-chunk `.vortex` files into fine-grained `(entry, chunk_idx, pre_pruned)`
        # items once using cached metadata / per-chunk SBBF + zone-map pruning, slice each
        # partition's contiguous range, and coalesce consecutive chunks of the same file back
        # into one `ColdScanUnit`.
        items = [] of {ManifestFileEntry, Int32?, Bool}
        cold_entries.each do |entry|
          if @filters.empty?
            if nc = @table.cold_vortex_chunk_count_if_splittable(entry)
              nc.times { |ci| items << {entry, ci, true} }
            else
              items << {entry, nil, false}
            end
          elsif active = @table.cold_vortex_active_chunks(entry, @filters, cidx_filter)
            active.each { |ci| items << {entry, ci, true} }
          else
            nc = @table.cold_vortex_chunk_count(entry)
            if nc > 1
              nc.times { |ci| items << {entry, ci, false} }
            else
              items << {entry, nil, false}
            end
          end
        end

        total = items.size
        base = total // @partitions
        rem = total % @partitions
        Array(Array(ColdScanUnit)).new(@partitions) do |pi|
          start = pi * base + Math.min(pi, rem)
          len = base + (pi < rem ? 1 : 0)
          if len <= 0
            [] of ColdScanUnit
          else
            units = [] of ColdScanUnit
            idx = start
            stop = start + len
            while idx < stop
              entry, ci, pre_pruned = items[idx]
              if ci.nil?
                units << ColdScanUnit.new(entry, nil, chunks_pre_pruned: false)
                idx += 1
              else
                chunks = [ci]
                idx += 1
                while idx < stop
                  next_entry, next_ci, next_pre = items[idx]
                  break unless next_entry.path == entry.path && next_ci && next_pre == pre_pruned
                  chunks << next_ci
                  idx += 1
                end
                units << ColdScanUnit.new(entry, chunks, chunks_pre_pruned: pre_pruned)
              end
            end
            units
          end
        end
      end

      # :nodoc:
      def finalize : Nil
        if leftover_shards = @exec_hot_shards
          @exec_hot_shards = nil
          leftover_shards.each { |sh| sh.each(&.release) }
        end
      end

      # Writes a single-line human-readable EXPLAIN summary of this scan to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["TieredScanExec: table=#{@table.config.table_name.inspect} scope=#{@scope}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        if tid = @tenant_id
          parts << "tenant=#{tid.inspect}"
        end
        if @scope.all? || @scope.hot_only?
          parts << "hot_batches=#{@table.hot_batch_count(@tenant_id || @table.config.tenant_id)}"
        end
        if @scope.all? || @scope.cold_only?
          parts << "cold_files=#{@matched_cold_files}/#{@total_cold_files}"
          parts << "pruned=#{@pruned_cold_files}" if @pruned_cold_files > 0
        end
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # `RecordBatchStream` draining snapshotted hot batches followed by cold Parquet/Vortex scan units
      # with optional background prefetching, fetch-limit slicing, and scan-byte accounting.
      private class TieredScanStream < RecordBatchStream
        # Output Arrow schema of batches emitted by this stream.
        getter schema : Arrow::Schema
        @table : TieredTable
        @full_schema : Arrow::Schema
        @store : IOStore::ObjectStore
        @hot_batches : Array(Arrow::RecordBatch)
        @cold_entries : Array(ColdScanUnit)
        @projection : Array(Int32)?
        @filters : Array(LogicalExpr)
        @fetch : Int64?
        @context : TaskContext
        @hot_pre_projected : Bool
        @soft_limit_hint : Int64?
        @preserve_dictionary : Bool
        @compiled_cidx_filter : CompanionIndexFilter?

        @hot_idx = 0
        @cold_idx = 0
        @active_cold_stream : RecordBatchStream? = nil
        @prefetch_ch : Channel(StreamMessage)? = nil
        @prefetch_cancel : CancellationToken? = nil
        @prefetch_done : Channel(Nil)? = nil
        @prefetch_finished = false
        @emitted = 0_i64
        @watermark_sent = false
        @closed = Atomic(Bool).new(false)

        # Creates a `TieredScanStream` taking ownership of retained `@hot_batches` and cold `@cold_entries`.
        def initialize(
          @table,
          @schema,
          @full_schema,
          @store,
          @hot_batches,
          @cold_entries,
          @projection,
          @filters,
          @fetch,
          @context,
          @hot_pre_projected : Bool = false,
          @soft_limit_hint : Int64? = nil,
          @preserve_dictionary : Bool = false,
        )
          @compiled_cidx_filter = if !@filters.empty? && @cold_entries.any? { |u| !u.chunks_pre_pruned? }
                                    CompanionIndexFilter.compile(@filters, time_column: @table.config.time_column)
                                  else
                                    nil
                                  end
          if @cold_entries.size > 1 && @table.config.scan_prefetch > 0 && @soft_limit_hint.nil?
            start_prefetcher
          end
        end

        # Spawns a background fiber that prefetches cold file streams into a bounded channel.
        private def start_prefetcher : Nil
          cap = Math.max(2, @table.config.scan_prefetch * 2)
          ch = Channel(StreamMessage).new(cap)
          cancel = CancellationToken.new
          done = Channel(Nil).new(1)
          @prefetch_ch = ch
          @prefetch_cancel = cancel
          @prefetch_done = done

          table = @table
          store = @store
          entries = @cold_entries
          full_schema = @full_schema
          out_schema = @schema
          projection = @projection
          filters = @filters
          ctx = @context
          preserve_dictionary = @preserve_dictionary
          compiled_cidx_filter = @compiled_cidx_filter

          @context.spawn_work do
            active : RecordBatchStream? = nil
            begin
              entries.each do |unit|
                break if cancel.cancelled? || ctx.cancelled?
                stream = begin
                  table.open_cold_entry_stream(
                    store,
                    unit.entry,
                    full_schema,
                    out_schema,
                    projection,
                    filters,
                    nil,
                    ctx,
                    chunk_indices: unit.chunk_indices,
                    chunks_pre_pruned: unit.chunks_pre_pruned?,
                    preserve_dictionary: preserve_dictionary,
                    compiled_cidx_filter: compiled_cidx_filter,
                  )
                rescue IOStore::NotFoundError | File::NotFoundError
                  next
                end

                active = stream
                aborted = false
                begin
                  loop do
                    if cancel.cancelled? || ctx.cancelled?
                      aborted = true
                      break
                    end
                    msg = stream.next_message
                    case msg
                    when Arrow::RecordBatch
                      if msg.empty?
                        msg.release
                        next
                      end
                      if cancel.cancelled? || ctx.cancelled?
                        msg.release
                        aborted = true
                        break
                      end
                      begin
                        ch.send(msg)
                      rescue Channel::ClosedError
                        msg.release
                        aborted = true
                        break
                      end
                    when EndOfStream
                      break
                    when StreamError
                      if msg.exception.is_a?(IOStore::NotFoundError | File::NotFoundError)
                        break
                      end
                      begin
                        ch.send(msg)
                      rescue Channel::ClosedError
                      end
                      aborted = true
                      break
                    else
                      next
                    end
                  end
                rescue IOStore::NotFoundError | File::NotFoundError
                  # Gracefully skip cold files removed after metadata was cached
                end

                stream.close
                active = nil
                break if aborted
              end

              unless cancel.cancelled? || ctx.cancelled?
                begin
                  ch.send(EndOfStream.new)
                rescue Channel::ClosedError
                end
              end
            rescue ex
              begin
                ch.send(StreamError.new(ex))
              rescue Channel::ClosedError
              end
            ensure
              active.try(&.close)
              ch.close
              begin
                done.send(nil)
              rescue Channel::ClosedError
              end
            end
          end
        end

        # Emits the next hot or cold `RecordBatch`, followed by `Watermark::MAX` and `EndOfStream`.
        def next_message : StreamMessage
          if @closed.get || @context.cancelled?
            close
            return EndOfStream.new
          end

          # Phase 1: Drain snapshotted hot batches
          while @hot_idx < @hot_batches.size
            if (f = @fetch) && @emitted >= f
              close_remaining_hot
              break
            end

            raw = @hot_batches[@hot_idx]
            @hot_idx += 1
            if raw.empty?
              raw.release
              next
            end

            batch = if !@hot_pre_projected && (proj = @projection)
                      projected = raw.project_with_schema(proj, @schema)
                      raw.release
                      projected
                    else
                      raw
                    end

            batch = apply_fetch_limit(batch)
            record_batch_scan_bytes!(batch)
            @emitted += batch.row_count
            return batch
          end

          # Phase 2: Stream cold Parquet/Vortex files (prefetched via bounded channel when >1 file)
          if pch = @prefetch_ch
            unless @prefetch_finished
              loop do
                if (f = @fetch) && @emitted >= f
                  @prefetch_finished = true
                  break
                end

                msg = pch.receive?
                if msg.nil?
                  @prefetch_finished = true
                  break
                end

                case msg
                when Arrow::RecordBatch
                  if msg.empty?
                    msg.release
                    next
                  end
                  batch = apply_fetch_limit(msg)
                  record_batch_scan_bytes!(batch)
                  @emitted += batch.row_count
                  return batch
                when EndOfStream
                  @prefetch_finished = true
                  break
                when StreamError
                  @prefetch_finished = true
                  close
                  raise msg.exception
                else
                  next
                end
              end
            end
          else
            loop do
              if (f = @fetch) && @emitted >= f
                break
              end

              if stream = @active_cold_stream
                msg = begin
                  stream.next_message
                rescue IOStore::NotFoundError | File::NotFoundError
                  stream.close
                  @active_cold_stream = nil
                  next
                end
                case msg
                when Arrow::RecordBatch
                  if msg.empty?
                    msg.release
                    next
                  end
                  batch = apply_fetch_limit(msg)
                  record_batch_scan_bytes!(batch)
                  @emitted += batch.row_count
                  return batch
                when EndOfStream
                  stream.close
                  @active_cold_stream = nil
                when StreamError
                  stream.close
                  @active_cold_stream = nil
                  if msg.exception.is_a?(IOStore::NotFoundError | File::NotFoundError)
                    next
                  end
                  close
                  raise msg.exception
                else
                  next
                end
              end

              break if @cold_idx >= @cold_entries.size
              unit = @cold_entries[@cold_idx]
              @cold_idx += 1

              rem_fetch = @fetch ? Math.max(0_i64, @fetch.not_nil! - @emitted) : nil
              break if rem_fetch && rem_fetch <= 0_i64

              @active_cold_stream = begin
                @table.open_cold_entry_stream(
                  @store,
                  unit.entry,
                  @full_schema,
                  @schema,
                  @projection,
                  @filters,
                  rem_fetch,
                  @context,
                  chunk_indices: unit.chunk_indices,
                  chunks_pre_pruned: unit.chunks_pre_pruned?,
                  soft_limit_hint: @soft_limit_hint,
                  preserve_dictionary: @preserve_dictionary,
                  compiled_cidx_filter: @compiled_cidx_filter,
                )
              rescue IOStore::NotFoundError | File::NotFoundError
                # Gracefully skip cold files removed by retention/compaction GC
                next
              end
            end
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        # Idempotently closes active cold streams, cancels prefetching, and releases all queued batches.
        def close : Nil
          return if @closed.swap(true)
          close_remaining_hot
          if stream = @active_cold_stream
            @active_cold_stream = nil
            stream.close
          end
          if cancel = @prefetch_cancel
            cancel.cancel
          end
          if ch = @prefetch_ch
            @prefetch_ch = nil
            ch.close
            while (queued = ch.receive?)
              queued.release if queued.is_a?(Arrow::RecordBatch)
            end
          end
          if done = @prefetch_done
            @prefetch_done = nil
            done.receive?
          end
        end

        # Records estimated scanned bytes on `@context`, releasing `batch` and closing the stream if limits are exceeded.
        private def record_batch_scan_bytes!(batch : Arrow::RecordBatch) : Nil
          @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
        rescue ex
          batch.release
          close
          raise ex
        end

        # Releases all unconsumed hot `RecordBatch` handles remaining in `@hot_batches`.
        private def close_remaining_hot : Nil
          while @hot_idx < @hot_batches.size
            @hot_batches[@hot_idx].release
            @hot_idx += 1
          end
        end

        # Slices `batch` down to the remaining `@fetch` row allowance if needed.
        private def apply_fetch_limit(batch : Arrow::RecordBatch) : Arrow::RecordBatch
          if f = @fetch
            rem = (f - @emitted).to_i32
            if batch.row_count > rem
              sliced = batch.slice(0, rem)
              batch.release
              return sliced
            end
          end
          batch
        end
      end
    end
  end
end
