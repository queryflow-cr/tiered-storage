require "json"
require "sync"
require "queryflow-engine"
require "./query_scope"

module QueryFlow
  module Tiered
    # Compact JSON-serializable per-column min/max/null summary stored in `ManifestFileEntry`
    # for zero-IO manifest-level file pruning and cost-based optimization (`TableStatistics`).
    #
    # ```
    # stats = QueryFlow::Tiered::ColumnStatSummary.compute_for_batch(batch)
    # stats["ts"].min_i64
    # stats["ts"].null_count # => 0
    # ```
    struct ColumnStatSummary
      include JSON::Serializable

      # Maximum UTF-8 byte length retained for truncated string min/max bounds (`64`).
      MAX_STAT_STRING_BYTES = 64

      # Minimum signed integer value (used for integer, date32, timestamp, and duration columns).
      @[JSON::Field(emit_null: false)]
      property min_i64 : Int64? = nil

      # Maximum signed integer value (used for integer, date32, timestamp, and duration columns).
      @[JSON::Field(emit_null: false)]
      property max_i64 : Int64? = nil

      # Minimum finite floating-point value (ignoring `NaN`).
      @[JSON::Field(emit_null: false)]
      property min_f64 : Float64? = nil

      # Maximum finite floating-point value (ignoring `NaN`).
      @[JSON::Field(emit_null: false)]
      property max_f64 : Float64? = nil

      # Sound lower-bound UTF-8 string value (truncated to `MAX_STAT_STRING_BYTES`).
      @[JSON::Field(emit_null: false)]
      property min_str : String? = nil

      # Sound upper-bound UTF-8 string value (truncated and incremented to preserve soundness).
      @[JSON::Field(emit_null: false)]
      property max_str : String? = nil

      # Number of null rows observed in this column.
      property null_count : Int64 = 0_i64

      # Creates a `ColumnStatSummary` with optional typed min/max bounds and null count.
      def initialize(
        @min_i64 : Int64? = nil,
        @max_i64 : Int64? = nil,
        @min_f64 : Float64? = nil,
        @max_f64 : Float64? = nil,
        @min_str : String? = nil,
        @max_str : String? = nil,
        @null_count : Int64 = 0_i64,
      )
      end

      # Truncates a string to at most `max_bytes` UTF-8 bytes without splitting
      # a multi-byte character. The result is lexicographically `<= s` (sound lower bound).
      def self.truncate_min_str(s : String, max_bytes : Int32 = MAX_STAT_STRING_BYTES) : String
        return s if s.bytesize <= max_bytes
        utf8_prefix(s, max_bytes)
      end

      # Truncates a string to at most `max_bytes` UTF-8 bytes and increments the
      # trailing character so the result is lexicographically `>= s` (sound upper bound
      # that never causes false-negative pruning).
      def self.truncate_max_str(s : String, max_bytes : Int32 = MAX_STAT_STRING_BYTES) : String?
        return s if s.bytesize <= max_bytes
        prefix = utf8_prefix(s, max_bytes)
        chars = prefix.chars
        i = chars.size - 1
        while i >= 0
          cp = chars[i].ord
          if cp < 0x10FFFF
            next_cp = cp + 1
            # Skip UTF-16 surrogate range
            next_cp = 0xE000 if next_cp == 0xD800
            candidate = String.build do |io|
              i.times { |k| io << chars[k] }
              io << next_cp.chr
            end
            return candidate if candidate.bytesize <= max_bytes
          end
          i -= 1
        end
        nil
      end

      # Returns the longest valid UTF-8 prefix of `s` fitting within `max_bytes`.
      private def self.utf8_prefix(s : String, max_bytes : Int32) : String
        return "" if max_bytes <= 0
        bytes = s.to_slice
        return s if bytes.size <= max_bytes
        # Walk back from max_bytes so we never cut inside a UTF-8 continuation byte (10xxxxxx)
        cut = max_bytes
        while cut > 0 && (bytes[cut] & 0xC0_u8) == 0x80_u8
          cut -= 1
        end
        String.new(bytes[0, cut])
      end

      # Lexicographically compares two raw byte spans `(p1, l1)` and `(p2, l2)`.
      @[AlwaysInline]
      private def self.compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
        min_len = l1 < l2 ? l1 : l2
        if min_len > 0
          b1 = p1[0]
          b2 = p2[0]
          return b1.to_i32 - b2.to_i32 if b1 != b2
          if min_len > 1
            c = Arrow::AlignedLibC.memcmp((p1 + 1).as(Void*), (p2 + 1).as(Void*), (min_len - 1).to_u64)
            return c if c != 0
          end
        end
        l1 <=> l2
      end

      # Computes a `ColumnStatSummary` for every column in `batch`, keyed by column name.
      def self.compute_for_batch(batch : Arrow::RecordBatch) : Hash(String, ColumnStatSummary)
        schema = batch.schema
        sel = batch.selection
        rc = batch.row_count
        out = Hash(String, ColumnStatSummary).new(initial_capacity: schema.size)

        schema.fields.each_with_index do |field, ci|
          out[field.name] = compute_for_column(batch[ci], rc, sel)
        end

        out
      end

      # Computes min/max/null zone-map statistics for `rc` logical rows of `col`
      # (honoring an optional `SelectionVector` `sel`).
      def self.compute_for_column(
        col : Arrow::ColumnArray,
        rc : Int32,
        sel : Arrow::SelectionVector? = nil,
      ) : ColumnStatSummary
        nulls = 0_i64
        has_nulls = !col.validity.nil? && col.null_count > 0
        case col
        when Arrow::Int64Array
          ptr = col.values_ptr
          if sel.nil? && !has_nulls
            if rc > 0
              mn = ptr[0]
              mx = mn
              i = 1
              while i < rc
                v = ptr[i]
                if v < mn
                  mn = v
                elsif v > mx
                  mx = v
                end
                i += 1
              end
              new(min_i64: mn, max_i64: mx, null_count: 0_i64)
            else
              new(null_count: 0_i64)
            end
          else
            mn_i64 : Int64? = nil
            mx_i64 : Int64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if has_nulls && col.null?(phys)
                nulls += 1_i64
              else
                v = ptr[phys]
                mn_i64 = v if mn_i64.nil? || v < mn_i64
                mx_i64 = v if mx_i64.nil? || v > mx_i64
              end
            end
            new(min_i64: mn_i64, max_i64: mx_i64, null_count: nulls)
          end
        when Arrow::Int32Array
          ptr = col.values_ptr
          if sel.nil? && !has_nulls
            if rc > 0
              mn = ptr[0].to_i64
              mx = mn
              i = 1
              while i < rc
                v = ptr[i].to_i64
                if v < mn
                  mn = v
                elsif v > mx
                  mx = v
                end
                i += 1
              end
              new(min_i64: mn, max_i64: mx, null_count: 0_i64)
            else
              new(null_count: 0_i64)
            end
          else
            mn_i32 : Int64? = nil
            mx_i32 : Int64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if has_nulls && col.null?(phys)
                nulls += 1_i64
              else
                v = ptr[phys].to_i64
                mn_i32 = v if mn_i32.nil? || v < mn_i32
                mx_i32 = v if mx_i32.nil? || v > mx_i32
              end
            end
            new(min_i64: mn_i32, max_i64: mx_i32, null_count: nulls)
          end
        when Arrow::Int16Array, Arrow::Int8Array, Arrow::UInt32Array, Arrow::UInt16Array, Arrow::UInt8Array
          has_v = false
          mn_small = 0_i64
          mx_small = 0_i64
          rc.times do |i|
            phys = sel ? sel[i].to_i32 : i
            if has_nulls && col.null?(phys)
              nulls += 1_i64
            else
              v = col.raw_value(phys).to_i64
              if !has_v
                mn_small = v
                mx_small = v
                has_v = true
              elsif v < mn_small
                mn_small = v
              elsif v > mx_small
                mx_small = v
              end
            end
          end
          new(min_i64: has_v ? mn_small : nil, max_i64: has_v ? mx_small : nil, null_count: nulls)
        when Arrow::UInt64Array
          ptr = col.values_ptr
          mn_u64 : UInt64? = nil
          mx_u64 : UInt64? = nil
          rc.times do |i|
            phys = sel ? sel[i].to_i32 : i
            if has_nulls && col.null?(phys)
              nulls += 1_i64
            else
              v = ptr[phys]
              mn_u64 = v if mn_u64.nil? || v < mn_u64
              mx_u64 = v if mx_u64.nil? || v > mx_u64
            end
          end
          if (mnv = mn_u64) && (mxv = mx_u64) && mxv <= Int64::MAX.to_u64
            new(min_i64: mnv.to_i64, max_i64: mxv.to_i64, null_count: nulls)
          else
            new(null_count: nulls)
          end
        when Arrow::Float64Array
          ptr = col.values_ptr
          if sel.nil? && !has_nulls
            has_v = false
            mn = 0.0
            mx = 0.0
            i = 0
            while i < rc
              v = ptr[i]
              unless v.nan?
                if !has_v
                  mn = v; mx = v; has_v = true
                elsif v < mn
                  mn = v
                elsif v > mx
                  mx = v
                end
              end
              i += 1
            end
            new(min_f64: has_v ? mn : nil, max_f64: has_v ? mx : nil, null_count: 0_i64)
          else
            mn_f64 : Float64? = nil
            mx_f64 : Float64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if has_nulls && col.null?(phys)
                nulls += 1_i64
              else
                v = ptr[phys]
                next if v.nan?
                mn_f64 = v if mn_f64.nil? || v < mn_f64
                mx_f64 = v if mx_f64.nil? || v > mx_f64
              end
            end
            new(min_f64: mn_f64, max_f64: mx_f64, null_count: nulls)
          end
        when Arrow::Float32Array
          ptr = col.values_ptr
          if sel.nil? && !has_nulls
            has_v = false
            mn = 0.0
            mx = 0.0
            i = 0
            while i < rc
              v = ptr[i].to_f64
              unless v.nan?
                if !has_v
                  mn = v; mx = v; has_v = true
                elsif v < mn
                  mn = v
                elsif v > mx
                  mx = v
                end
              end
              i += 1
            end
            new(min_f64: has_v ? mn : nil, max_f64: has_v ? mx : nil, null_count: 0_i64)
          else
            mn_f32 : Float64? = nil
            mx_f32 : Float64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if has_nulls && col.null?(phys)
                nulls += 1_i64
              else
                v = ptr[phys].to_f64
                next if v.nan?
                mn_f32 = v if mn_f32.nil? || v < mn_f32
                mx_f32 = v if mx_f32.nil? || v > mx_f32
              end
            end
            new(min_f64: mn_f32, max_f64: mx_f32, null_count: nulls)
          end
        when Arrow::Utf8ViewArray
          has_v = false
          min_ptr = Pointer(UInt8).null
          min_len = 0
          max_ptr = Pointer(UInt8).null
          max_len = 0
          vptr = col.views_ptr
          buf_ptrs = col.data_buffers.map(&.data_ptr)
          bptrs = buf_ptrs.to_unsafe

          if sel.nil? && !has_nulls
            i = 0
            while i < rc
              vp = vptr + i
              slen = vp.value.length
              src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                      vp.as(Pointer(UInt8)) + 4
                    else
                      bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                    end
              if !has_v
                min_ptr = src; min_len = slen
                max_ptr = src; max_len = slen
                has_v = true
              elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                min_ptr = src; min_len = slen
              elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                max_ptr = src; max_len = slen
              end
              i += 1
            end
          else
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if has_nulls && col.null?(phys)
                nulls += 1_i64
              else
                vp = vptr + phys
                slen = vp.value.length
                src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                if !has_v
                  min_ptr = src; min_len = slen
                  max_ptr = src; max_len = slen
                  has_v = true
                elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                  min_ptr = src; min_len = slen
                elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                  max_ptr = src; max_len = slen
                end
              end
            end
          end

          new(
            min_str: has_v ? truncate_min_str(String.new(Bytes.new(min_ptr, min_len))) : nil,
            max_str: has_v ? truncate_max_str(String.new(Bytes.new(max_ptr, max_len))) : nil,
            null_count: nulls,
          )
        when Arrow::DictionaryArray
          if vals = col.values.as?(Arrow::Utf8ViewArray)
            has_v = false
            min_ptr = Pointer(UInt8).null
            min_len = 0
            max_ptr = Pointer(UInt8).null
            max_len = 0
            kptr = col.keys.values_ptr
            vptr = vals.views_ptr
            buf_ptrs = vals.data_buffers.map(&.data_ptr)
            bptrs = buf_ptrs.to_unsafe

            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if has_nulls && col.null?(phys)
                nulls += 1_i64
              else
                code = kptr[phys]
                vp = vptr + code
                slen = vp.value.length
                src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                if !has_v
                  min_ptr = src; min_len = slen
                  max_ptr = src; max_len = slen
                  has_v = true
                elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                  min_ptr = src; min_len = slen
                elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                  max_ptr = src; max_len = slen
                end
              end
            end

            new(
              min_str: has_v ? truncate_min_str(String.new(Bytes.new(min_ptr, min_len))) : nil,
              max_str: has_v ? truncate_max_str(String.new(Bytes.new(max_ptr, max_len))) : nil,
              null_count: nulls,
            )
          else
            if has_nulls
              rc.times do |i|
                phys = sel ? sel[i].to_i32 : i
                nulls += 1_i64 if col.null?(phys)
              end
            end
            new(null_count: nulls)
          end
        else
          if has_nulls
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              nulls += 1_i64 if col.null?(phys)
            end
          end
          new(null_count: nulls)
        end
      end
    end

    # Metadata entry for a single immutable cold data file tracked by `TableManifest`.
    #
    # ```
    # entry = QueryFlow::Tiered::ManifestFileEntry.new(
    #   path: "logs/node-1/cold/logs/part-0001.vortex",
    #   format: "vortex",
    #   row_count: 10_000_i64,
    #   size_bytes: 262_144_i64,
    #   cidx_path: "logs/node-1/cold/logs/part-0001.cidx",
    # )
    # entry.effective_row_count   # => 10_000_i64
    # entry.all_object_paths.size # => 2
    # ```
    class ManifestFileEntry
      include JSON::Serializable

      # Relative object-store key of the `.parquet` or `.vortex` data file.
      property path : String

      # Tenant identifier owning this cold file (defaults to `"default"`).
      property tenant_id : String = "default"

      # Node identifier that wrote this cold file.
      property node_id : String = "local"

      # File format identifier (`"parquet"` or `"vortex"`).
      property format : String = "parquet"

      # Minimum timestamp in nanoseconds across rows in this file, if known.
      @[JSON::Field(emit_null: false)]
      property min_time_ns : Int64? = nil

      # Maximum timestamp in nanoseconds across rows in this file, if known.
      @[JSON::Field(emit_null: false)]
      property max_time_ns : Int64? = nil

      # Total physical row count stored in this file (before subtracting tombstones).
      property row_count : Int64 = 0_i64

      # Size of the cold data file in bytes.
      property size_bytes : Int64 = 0_i64

      # Optional object-store key of the co-located `.cidx` `CompanionIndex` sidecar.
      @[JSON::Field(emit_null: false)]
      property cidx_path : String? = nil

      # Optional object-store key of the co-located `.fts` `InvertedIndexSegment` sidecar.
      @[JSON::Field(emit_null: false)]
      property fts_index_path : String? = nil

      # Per-column min/max/null zone-map summaries keyed by column name.
      property column_stats : Hash(String, ColumnStatSummary) = {} of String => ColumnStatSummary

      # Inline 0-based file-local row IDs masked out by GDPR/predicate deletions.
      property deleted_row_ids : Array(Int64) = [] of Int64

      # Optional external `.tombstone` deletion-vector object path when deletions exceed inline limits.
      @[JSON::Field(emit_null: false)]
      property tombstone_path : String? = nil

      # Creates a new `ManifestFileEntry`.
      def initialize(
        @path : String,
        @tenant_id : String = "default",
        @node_id : String = "local",
        @format : String = "parquet",
        @min_time_ns : Int64? = nil,
        @max_time_ns : Int64? = nil,
        @row_count : Int64 = 0_i64,
        @size_bytes : Int64 = 0_i64,
        @cidx_path : String? = nil,
        @fts_index_path : String? = nil,
        @column_stats : Hash(String, ColumnStatSummary) = {} of String => ColumnStatSummary,
        @deleted_row_ids : Array(Int64) = [] of Int64,
        @tombstone_path : String? = nil,
      )
      end

      # Returns the non-negative live row count (`row_count - deleted_row_ids.size`).
      def effective_row_count : Int64
        Math.max(0_i64, @row_count - @deleted_row_ids.size.to_i64)
      end

      # Returns `true` if this file has inline or external tombstoned rows.
      def has_deletions? : Bool
        !@deleted_row_ids.empty? || !@tombstone_path.nil?
      end

      # Returns the data file path together with any present `.cidx`, `.fts`, and
      # `.tombstone` sidecar object paths.
      def all_object_paths : Array(String)
        paths = [@path]
        paths << @cidx_path.not_nil! if @cidx_path
        paths << @fts_index_path.not_nil! if @fts_index_path
        paths << @tombstone_path.not_nil! if @tombstone_path
        paths
      end

      # Returns a deep copy of this `ManifestFileEntry`.
      def clone : ManifestFileEntry
        ManifestFileEntry.new(
          path: @path,
          tenant_id: @tenant_id,
          node_id: @node_id,
          format: @format,
          min_time_ns: @min_time_ns,
          max_time_ns: @max_time_ns,
          row_count: @row_count,
          size_bytes: @size_bytes,
          cidx_path: @cidx_path,
          fts_index_path: @fts_index_path,
          column_stats: @column_stats.dup,
          deleted_row_ids: @deleted_row_ids.dup,
          tombstone_path: @tombstone_path,
        )
      end
    end

    # Superseded files scheduled for deferred physical deletion after a grace period
    # so concurrent in-flight readers never observe missing files during compaction.
    #
    # ```
    # entry = QueryFlow::Tiered::PendingDeleteEntry.new(
    #   paths: ["cold/part-0001.vortex", "cold/part-0001.cidx"],
    #   delete_after_ns: (Time.utc + 60.seconds).to_unix_ns.to_i64,
    # )
    # ```
    struct PendingDeleteEntry
      include JSON::Serializable

      # Object-store keys queued for deferred physical deletion.
      property paths : Array(String)

      # UTC epoch nanosecond timestamp after which `#paths` may be physically deleted.
      property delete_after_ns : Int64

      # Creates a new `PendingDeleteEntry`.
      def initialize(@paths : Array(String), @delete_after_ns : Int64)
      end
    end

    # Immutable point-in-time snapshot of a `TieredTable`'s cold files, WAL watermarks,
    # fencing token, and deferred deletions.
    #
    # ```
    # manifest = QueryFlow::Tiered::TableManifest.new(snapshot_id: 1_u64)
    # manifest.wal_watermarks["node-1"] = 42_u64
    # manifest.max_wal_watermark("node-1") # => 42_u64
    # ```
    class TableManifest
      include JSON::Serializable

      # Monotonically increasing manifest snapshot version (`v<snapshot_id>.json`).
      property snapshot_id : UInt64 = 0_u64

      # Highest fencing token observed by a writer committing to this manifest.
      property fencing_token : UInt64 = 0_u64

      # Snapshot commit timestamp in UTC epoch nanoseconds.
      property updated_at_ns : Int64 = 0_i64

      # Map from writer `node_id` to its highest durably flushed WAL sequence number.
      property wal_watermarks : Hash(String, UInt64) = {} of String => UInt64

      # Active cold data file entries belonging to this snapshot.
      property files : Array(ManifestFileEntry) = [] of ManifestFileEntry

      # Superseded object paths awaiting grace-period physical garbage collection.
      property pending_deletes : Array(PendingDeleteEntry) = [] of PendingDeleteEntry

      @[JSON::Field(ignore: true)]
      @stats_cache_mutex = Sync::RWLock.new
      @[JSON::Field(ignore: true)]
      @stats_cache : Hash(String?, TableStatistics)? = nil
      @[JSON::Field(ignore: true)]
      @tenant_files_cache : Hash(String, {Int32, Array(ManifestFileEntry)})? = nil

      # Creates a new `TableManifest` snapshot.
      def initialize(
        @snapshot_id : UInt64 = 0_u64,
        @fencing_token : UInt64 = 0_u64,
        @updated_at_ns : Int64 = 0_i64,
        @wal_watermarks : Hash(String, UInt64) = {} of String => UInt64,
        @files : Array(ManifestFileEntry) = [] of ManifestFileEntry,
        @pending_deletes : Array(PendingDeleteEntry) = [] of PendingDeleteEntry,
      )
      end

      # Returns a deep copy of this `TableManifest` suitable for CAS mutation.
      def clone : TableManifest
        TableManifest.new(
          snapshot_id: @snapshot_id,
          fencing_token: @fencing_token,
          updated_at_ns: @updated_at_ns,
          wal_watermarks: @wal_watermarks.dup,
          files: @files.map(&.clone),
          pending_deletes: @pending_deletes.map { |pd| PendingDeleteEntry.new(pd.paths.dup, pd.delete_after_ns) },
        )
      end

      # Returns the recorded durable WAL watermark for `node_id`, or `0` if absent.
      def max_wal_watermark(node_id : String) : UInt64
        @wal_watermarks[node_id]? || 0_u64
      end

      # Returns cold files matching `tenant_id` (or all `@files` when `tenant_id` is nil)
      # without rebuilding `Array(ManifestFileEntry)` on repeated queries against an
      # immutable manifest snapshot.
      def files_for_tenant(tenant_id : String?) : Array(ManifestFileEntry)
        return @files if tenant_id.nil? || @files.empty?
        cur_size = @files.size
        cached = @stats_cache_mutex.read do
          if c = @tenant_files_cache.try(&.[tenant_id]?)
            c[0] == cur_size ? c[1] : nil
          else
            nil
          end
        end
        return cached if cached

        all_match = @files.all? { |e| e.tenant_id == tenant_id }
        res = all_match ? @files : @files.select { |e| e.tenant_id == tenant_id }
        @stats_cache_mutex.write do
          cache = (@tenant_files_cache ||= Hash(String, {Int32, Array(ManifestFileEntry)}).new)
          cache[tenant_id] = {cur_size, res}
        end
        res
      end

      # Zero-IO manifest-level pruning across tenant, time range, and per-column
      # zone-map min/max/null statistics (`ManifestFileEntry#column_stats`).
      def prune_files(
        filters : Array(LogicalExpr),
        time_column : String? = nil,
        tenant_id : String? = nil,
      ) : {Array(ManifestFileEntry), Int32}
        zm = ManifestZoneMapFilter.compile(filters, time_column: time_column)
        matched = [] of ManifestFileEntry
        pruned = 0
        @files.each do |entry|
          if tenant_id && entry.tenant_id != tenant_id
            next
          end
          if zm.might_match?(entry)
            matched << entry
          else
            pruned += 1
          end
        end
        {matched, pruned}
      end

      # Computes CBO `TableStatistics` directly from manifest aggregates in O(files)
      # without opening any Parquet or Vortex files. Caches immutable cold-only
      # statistics per `tenant_id` on this immutable `TableManifest` snapshot.
      def to_table_statistics(
        schema : Arrow::Schema,
        hot_rows : Int64 = 0_i64,
        tenant_id : String? = nil,
      ) : TableStatistics
        base = @stats_cache_mutex.read do
          @stats_cache.try(&.[tenant_id]?)
        end
        unless base
          base = compute_cold_table_statistics(schema, tenant_id)
          @stats_cache_mutex.write do
            cache = (@stats_cache ||= Hash(String?, TableStatistics).new)
            cache[tenant_id] = base
          end
        end
        return base if hot_rows == 0_i64
        TableStatistics.new(
          row_count: (base.row_count || 0_i64) + hot_rows,
          total_byte_size: base.total_byte_size,
          column_statistics: base.column_statistics,
        )
      end

      # Aggregates cold-only `TableStatistics` across all manifest file entries matching `tenant_id`.
      private def compute_cold_table_statistics(
        schema : Arrow::Schema,
        tenant_id : String?,
      ) : TableStatistics
        total_rows = 0_i64
        total_bytes = 0_i64
        col_mins_i64 = {} of String => Int64
        col_maxs_i64 = {} of String => Int64
        col_mins_f64 = {} of String => Float64
        col_maxs_f64 = {} of String => Float64
        col_mins_str = {} of String => String
        col_maxs_str = {} of String => String
        col_nulls = {} of String => Int64

        @files.each do |entry|
          next if tenant_id && entry.tenant_id != tenant_id
          total_rows += entry.effective_row_count
          total_bytes += entry.size_bytes

          entry.column_stats.each do |cname, cs|
            col_nulls[cname] = (col_nulls[cname]? || 0_i64) + cs.null_count
            if v = cs.min_i64
              cur = col_mins_i64[cname]?
              col_mins_i64[cname] = (cur.nil? || v < cur) ? v : cur
            end
            if v = cs.max_i64
              cur = col_maxs_i64[cname]?
              col_maxs_i64[cname] = (cur.nil? || v > cur) ? v : cur
            end
            if v = cs.min_f64
              cur = col_mins_f64[cname]?
              col_mins_f64[cname] = (cur.nil? || v < cur) ? v : cur
            end
            if v = cs.max_f64
              cur = col_maxs_f64[cname]?
              col_maxs_f64[cname] = (cur.nil? || v > cur) ? v : cur
            end
            if v = cs.min_str
              cur = col_mins_str[cname]?
              col_mins_str[cname] = (cur.nil? || v < cur) ? v : cur
            end
            if v = cs.max_str
              cur = col_maxs_str[cname]?
              col_maxs_str[cname] = (cur.nil? || v > cur) ? v : cur
            end
          end
        end

        col_stats = {} of String => ColumnStatistics
        schema.fields.each do |field|
          cname = field.name
          next unless col_nulls.has_key?(cname)
          min_sv : ScalarValue? = nil
          max_sv : ScalarValue? = nil

          case field.data_type.kind
          when .int64?, .timestamp?, .duration?
            if v = col_mins_i64[cname]?
              min_sv = ScalarValue.new(field.data_type, v)
            end
            if v = col_maxs_i64[cname]?
              max_sv = ScalarValue.new(field.data_type, v)
            end
          when .int32?, .date32?
            if v = col_mins_i64[cname]?
              min_sv = ScalarValue.new(field.data_type, v.to_i32)
            end
            if v = col_maxs_i64[cname]?
              max_sv = ScalarValue.new(field.data_type, v.to_i32)
            end
          when .float64?
            if v = col_mins_f64[cname]?
              min_sv = ScalarValue.new(field.data_type, v)
            end
            if v = col_maxs_f64[cname]?
              max_sv = ScalarValue.new(field.data_type, v)
            end
          when .float32?
            if v = col_mins_f64[cname]?
              min_sv = ScalarValue.new(field.data_type, v.to_f32)
            end
            if v = col_maxs_f64[cname]?
              max_sv = ScalarValue.new(field.data_type, v.to_f32)
            end
          when .utf8_view?
            if v = col_mins_str[cname]?
              min_sv = ScalarValue.new(field.data_type, v)
            end
            if v = col_maxs_str[cname]?
              max_sv = ScalarValue.new(field.data_type, v)
            end
          end

          col_stats[cname] = ColumnStatistics.new(
            min_value: min_sv,
            max_value: max_sv,
            null_count: col_nulls[cname]?,
          )
        end

        TableStatistics.new(
          row_count: total_rows,
          total_byte_size: total_bytes,
          column_statistics: col_stats,
        )
      end
    end

    # Summary metadata for a single immutable `TableManifest` snapshot (`v<N>.json`).
    #
    # ```
    # snapshots = manifest_store.list_snapshots
    # snapshots.each do |info|
    #   puts "v#{info.version}: #{info.file_count} files, #{info.total_rows} rows"
    # end
    # ```
    struct ManifestSnapshotInfo
      include JSON::Serializable

      # Monotonic snapshot version number.
      property version : Int64

      # Snapshot commit timestamp in UTC epoch nanoseconds.
      property created_at_ns : Int64

      # Number of active cold files in this snapshot.
      property file_count : Int32

      # Total effective (non-deleted) rows across all files in this snapshot.
      property total_rows : Int64

      # Total size in bytes across all cold files in this snapshot.
      property total_bytes : Int64

      # Optional tenant identifier inferred from the manifest directory or file entries.
      property tenant_id : String? = nil

      # Creates a new `ManifestSnapshotInfo` summary.
      def initialize(
        @version : Int64,
        @created_at_ns : Int64,
        @file_count : Int32,
        @total_rows : Int64,
        @total_bytes : Int64,
        @tenant_id : String? = nil,
      )
      end
    end

    # Portable self-contained backup descriptor persisted as `{backup_prefix}/backup.json`
    # alongside copied immutable cold data files and companion sidecars.
    #
    # ```
    # bundle = table.export_backup(backup_store, "backups/logs-2026-01-01")
    # bundle.table_name        # => "logs"
    # bundle.copied_files.size # => 4
    # ```
    struct BackupBundle
      include JSON::Serializable

      # Backup bundle schema version (`1`).
      property format_version : Int32 = 1

      # Name of the backed-up `TieredTable`.
      property table_name : String

      # Optional tenant scope when backing up a single tenant.
      property tenant_id : String? = nil

      # Backup creation timestamp in UTC epoch nanoseconds.
      property created_at_ns : Int64

      # Point-in-time `TableManifest` snapshot captured in this backup.
      property manifest : TableManifest

      # List of object-store keys copied into the backup destination.
      property copied_files : Array(String) = [] of String

      # Creates a new `BackupBundle`.
      def initialize(
        @table_name : String,
        @created_at_ns : Int64,
        @manifest : TableManifest,
        @copied_files : Array(String) = [] of String,
        @tenant_id : String? = nil,
        @format_version : Int32 = 1,
      )
      end
    end

    # Transactional CAS store for `TableManifest` persisted in any `ObjectStore`
    # under `{manifest_dir}/latest.json` and immutable `{manifest_dir}/v<N>.json`
    # snapshots committed atomically via `ObjectStore#put_if_absent`.
    #
    # ```
    # store = IOStore::MemoryObjectStore.new
    # ms = QueryFlow::Tiered::ManifestStore.new(store, "logs/_manifest")
    #
    # snap = ms.commit do |cur|
    #   cur.files << QueryFlow::Tiered::ManifestFileEntry.new(path: "logs/part-0001.vortex", row_count: 100_i64)
    #   cur
    # end
    # snap.snapshot_id                 # => 1_u64
    # ms.load_latest.try(&.files.size) # => 1
    # ```
    class ManifestStore
      # Filename of the mutable latest-manifest pointer (`"latest.json"`).
      LATEST_FILE = "latest.json"

      # Default in-memory cache TTL for `#load_latest` (`1.second`).
      DEFAULT_CACHE_TTL = 1.second

      # Default initial exponential-backoff delay in milliseconds on CAS conflict (`2`).
      DEFAULT_BASE_BACKOFF_MS = 2

      # Default maximum exponential-backoff cap in milliseconds on CAS conflict (`200`).
      DEFAULT_MAX_BACKOFF_MS = 200

      # Backing object store for manifest snapshots.
      getter store : IOStore::ObjectStore

      # Object-store directory prefix holding `latest.json` and `v<N>.json` snapshots.
      getter manifest_dir : String

      # TTL for the local cached latest manifest snapshot.
      getter cache_ttl : Time::Span

      # Cached `TableManifest` snapshot paired with its fetch timestamp and object-store metadata for validation.
      private class CachedSnapshot
        # Cached manifest snapshot, or `nil` for negative-cached absence.
        getter manifest : TableManifest?
        # Monotonic instant when this cache entry was populated.
        getter cached_at : Time::Instant
        # Optional object-store ETag of `latest.json` at fetch time.
        getter e_tag : String?
        # Byte size of `latest.json` at fetch time (`-1` if unknown).
        getter size : Int64
        # Optional last-modified timestamp of `latest.json` at fetch time.
        getter last_modified : Time?

        # Creates a new `CachedSnapshot`.
        def initialize(
          @manifest : TableManifest?,
          @cached_at : Time::Instant,
          @e_tag : String? = nil,
          @size : Int64 = -1_i64,
          @last_modified : Time? = nil,
        )
        end
      end

      @cas_retries_total = Atomic(Int64).new(0_i64)
      @cached = Atomic(CachedSnapshot?).new(nil)
      @latest_write_mutex = Sync::Mutex.new
      @base_backoff_ms : Int32
      @max_backoff_ms : Int32

      # Creates a `ManifestStore` managing manifests under `@manifest_dir` in `@store`.
      def initialize(
        @store : IOStore::ObjectStore,
        @manifest_dir : String,
        @cache_ttl : Time::Span = DEFAULT_CACHE_TTL,
        @base_backoff_ms : Int32 = DEFAULT_BASE_BACKOFF_MS,
        @max_backoff_ms : Int32 = DEFAULT_MAX_BACKOFF_MS,
      )
      end

      # Returns the cumulative number of CAS retry attempts triggered by concurrent commits.
      def cas_retries_total : Int64
        @cas_retries_total.get
      end

      # Clears the local cached `TableManifest` snapshot so the next `#load_latest` reads from storage.
      def invalidate_cache : Nil
        @cached.set(nil)
      end

      # Loads an exact historical manifest snapshot `v<version>.json`, or returns `nil`
      # if no snapshot exists at that version.
      def load_version(version : Int64) : TableManifest?
        return nil if version <= 0_i64
        raw = @store.get_if_exists(version_path(version.to_u64))
        return nil unless raw
        TableManifest.from_json(String.new(raw))
      end

      # Lists all available immutable `v*.json` manifest snapshots sorted ascending
      # by `version` with their metadata summaries.
      def list_snapshots(tenant_id : String? = nil) : Array(ManifestSnapshotInfo)
        inferred_dir_tenant = infer_tenant_from_manifest_dir
        snapshots = [] of ManifestSnapshotInfo
        list_version_entries.each do |ver, path|
          raw = @store.get_if_exists(path)
          next unless raw
          snap = TableManifest.from_json(String.new(raw))
          tid = tenant_id || inferred_dir_tenant || infer_tenant_from_files(snap)
          snapshots << ManifestSnapshotInfo.new(
            version: snap.snapshot_id > 0_u64 ? snap.snapshot_id.to_i64 : ver.to_i64,
            created_at_ns: snap.updated_at_ns,
            file_count: snap.files.size,
            total_rows: snap.files.sum(&.effective_row_count),
            total_bytes: snap.files.sum(&.size_bytes),
            tenant_id: tid,
          )
        end
        snapshots.sort_by!(&.version)
        snapshots
      end

      # Returns the latest manifest snapshot whose `created_at_ns <= target_time.to_unix_ns`,
      # or `nil` if no snapshot exists at or before `target_time`.
      def snapshot_at_time(target_time : Time) : TableManifest?
        target_ns = target_time.to_unix_ns.to_i64
        list_version_entries.reverse_each do |_ver, path|
          raw = @store.get_if_exists(path)
          next unless raw
          snap = TableManifest.from_json(String.new(raw))
          return snap if snap.updated_at_ns <= target_ns
        end
        nil
      end

      # Restores table state to historical snapshot `v<target_version>.json` by committing
      # a **new monotonic version** `v<latest+1>.json` via CAS whose `files` match
      # `target.files` while preserving historical snapshots and protecting restored files
      # from deferred `pending_deletes`. Raises `ArgumentError` if `target_version` is missing.
      def restore_to_version(target_version : Int64, fencing_token : UInt64? = nil) : TableManifest
        target = load_version(target_version)
        raise ArgumentError.new("Manifest snapshot version #{target_version} not found") unless target

        active_paths = Set(String).new
        target.files.each do |f|
          f.all_object_paths.each { |p| active_paths << p }
        end

        commit(fencing_token: fencing_token) do |cur|
          cur.files = target.files.map(&.clone)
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
      end

      # Deletes obsolete manifest version files (`v1.json .. v<N-keep_last>.json`),
      # retaining `latest.json`, the most recent `keep_last` immutable snapshots,
      # and (when `min_retention` is set) any snapshot created within the PITR
      # retention window (`created_at_ns >= (Time.utc - min_retention).to_unix_ns`).
      # Returns the number of deleted version files.
      def gc_old_versions(keep_last : Int32 = 16, min_retention : Time::Span? = nil) : Int32
        keep = Math.max(1, keep_last)
        cur = load_latest(bypass_cache: true)
        return 0 unless cur
        return 0 if cur.snapshot_id <= keep.to_u64

        cutoff_id = cur.snapshot_id - keep.to_u64
        retention_cutoff_ns : Int64? = if mr = min_retention
          (Time.utc - mr).to_unix_ns.to_i64
        else
          nil
        end

        to_delete = [] of String
        list_version_entries.each do |ver, path|
          next unless ver <= cutoff_id
          if rc_ns = retention_cutoff_ns
            if raw = @store.get_if_exists(path)
              snap = TableManifest.from_json(String.new(raw))
              next if snap.updated_at_ns >= rc_ns
            end
          end
          to_delete << path
        end

        return 0 if to_delete.empty?
        @store.delete_many(to_delete)
        to_delete.size
      end

      # Lists all immutable `v<N>.json` snapshot files directly under `@manifest_dir`, sorted by version.
      private def list_version_entries : Array({UInt64, String})
        dir = @manifest_dir.rstrip('/')
        prefix = dir.empty? ? "" : "#{dir}/"
        entries = [] of {UInt64, String}
        StorePaths.list_recursive(@store, prefix).each do |p|
          parent = p.includes?('/') ? File.dirname(p) : ""
          next unless parent == dir
          base = File.basename(p)
          next unless base.starts_with?("v") && base.ends_with?(".json")
          ver_str = base[1...(base.size - 5)]
          if ver = ver_str.to_u64?
            entries << {ver, p}
          end
        end
        entries.sort_by!(&.[0])
        entries
      end

      # Extracts the tenant identifier from `@manifest_dir` when it follows the `.../tenants/<id>` convention.
      private def infer_tenant_from_manifest_dir : String?
        if m = @manifest_dir.match(/(?:^|\/)tenants\/([^\/]+)\/?$/)
          m[1]
        else
          nil
        end
      end

      # Infers a single common `tenant_id` across all files in `snap`, or returns `nil` if empty or mixed.
      private def infer_tenant_from_files(snap : TableManifest) : String?
        return nil if snap.files.empty?
        first = snap.files[0].tenant_id
        snap.files.all? { |f| f.tenant_id == first } ? first : nil
      end

      # Deletes `latest.json` and all immutable `v<N>.json` snapshot files directly
      # under `@manifest_dir`, invalidating the local cache. Returns the count deleted.
      def purge_all : Int32
        dir = @manifest_dir.rstrip('/')
        prefix = dir.empty? ? "" : "#{dir}/"
        to_delete = [] of String

        StorePaths.list_recursive(@store, prefix).each do |p|
          parent = p.includes?('/') ? File.dirname(p) : ""
          next unless parent == dir
          base = File.basename(p)
          if base == LATEST_FILE || (base.starts_with?("v") && base.ends_with?(".json"))
            to_delete << p
          end
        end

        invalidate_cache
        return 0 if to_delete.empty?
        @store.delete_many(to_delete)
        to_delete.size
      end

      # Returns the object-store key of `latest.json`.
      def latest_path : String
        StorePaths.join(@manifest_dir, LATEST_FILE)
      end

      # Returns the object-store key of immutable snapshot `v<snapshot_id>.json`.
      def version_path(snapshot_id : UInt64) : String
        StorePaths.join(@manifest_dir, "v#{snapshot_id}.json")
      end

      # Reads the latest committed `TableManifest` snapshot in O(1) object-store GETs
      # using single-RPC `get_if_exists`, advancing forward if a newer `v<N+1>.json`
      # was committed via `put_if_absent` before `latest.json` was updated.
      # Cached for `cache_ttl` (default 1s) and invalidated immediately on local commit.
      # Returns `nil` if no manifest exists yet.
      def load_latest(bypass_cache : Bool = false) : TableManifest?
        lp = latest_path
        cached_entry = @cached.get
        if entry = cached_entry
          if !bypass_cache && @cache_ttl > Time::Span.zero && (Time.instant - entry.cached_at) < @cache_ttl
            return entry.manifest
          end
          # Linearizable metadata validation: even when bypassing the TTL shortcut,
          # verify latest.json via head() + absence of v<N+1>.json before re-reading
          # and JSON-parsing the full manifest.
          if (cached_manifest = entry.manifest) && (entry.e_tag || entry.size >= 0_i64)
            if meta = head_if_exists(lp)
              if meta.size == entry.size &&
                 meta.e_tag == entry.e_tag &&
                 meta.last_modified == entry.last_modified &&
                 @store.get_if_exists(version_path(cached_manifest.snapshot_id + 1_u64)).nil?
                if @cache_ttl > Time::Span.zero
                  @cached.set(CachedSnapshot.new(cached_manifest, Time.instant, meta.e_tag, meta.size, meta.last_modified))
                end
                return cached_manifest
              end
            end
          end
        end

        snap : TableManifest? = nil
        latest_meta : IOStore::ObjectMeta? = nil
        if raw = @store.get_if_exists(lp)
          latest_meta = head_if_exists(lp)
          snap = TableManifest.from_json(String.new(raw))
        elsif raw_v1 = @store.get_if_exists(version_path(1_u64))
          snap = TableManifest.from_json(String.new(raw_v1))
        else
          if @cache_ttl > Time::Span.zero && !@store.is_a?(IOStore::MemoryObjectStore)
            @cached.set(CachedSnapshot.new(nil, Time.instant))
          end
          return nil
        end

        # Walk forward past any committed v<N+1>.json (linearizable crash recovery)
        cur = snap.not_nil!
        advanced = false
        loop do
          next_vp = version_path(cur.snapshot_id + 1_u64)
          next_raw = @store.get_if_exists(next_vp)
          break unless next_raw
          cur = TableManifest.from_json(String.new(next_raw))
          advanced = true
        end

        if @cache_ttl > Time::Span.zero
          if !advanced && (m = latest_meta)
            @cached.set(CachedSnapshot.new(cur, Time.instant, m.e_tag, m.size, m.last_modified))
          else
            @cached.set(CachedSnapshot.new(cur, Time.instant))
          end
        end
        cur
      end

      # Fetches object metadata for `path`, returning `nil` if the object does not exist.
      private def head_if_exists(path : String) : IOStore::ObjectMeta?
        @store.head(path)
      rescue IOStore::NotFoundError
        nil
      end

      # Atomically transforms and commits a new immutable `v<N>.json` snapshot using
      # `ObjectStore#put_if_absent` CAS, retrying with exponential backoff + jitter
      # on concurrent conflicts. Validates `fencing_token` if provided (raising
      # `IOStore::PreconditionFailedError` if stale).
      def commit(
        fencing_token : UInt64? = nil,
        max_retries : Int32 = 32,
        &transform : TableManifest -> TableManifest?
      ) : TableManifest
        attempt = 0
        while attempt < max_retries
          cur = load_latest(bypass_cache: true) || TableManifest.new
          if ft = fencing_token
            if ft < cur.fencing_token
              raise IOStore::PreconditionFailedError.new(
                "Stale fencing token #{ft} < current manifest fencing_token #{cur.fencing_token}"
              )
            end
          end

          candidate = yield cur.clone
          return cur if candidate.nil?

          next_id = cur.snapshot_id + 1_u64
          candidate.snapshot_id = next_id
          now_ns = Time.utc.to_unix_ns.to_i64
          candidate.updated_at_ns = (cur.updated_at_ns > 0_i64 && now_ns < cur.updated_at_ns) ? cur.updated_at_ns : now_ns
          if ft = fencing_token
            candidate.fencing_token = Math.max(cur.fencing_token, ft)
          else
            candidate.fencing_token = Math.max(cur.fencing_token, candidate.fencing_token)
          end

          json_bytes = candidate.to_json.to_slice
          if @store.put_if_absent(version_path(next_id), json_bytes)
            write_latest_monotonic(next_id, json_bytes)
            invalidate_cache
            return candidate
          end

          @cas_retries_total.add(1_i64)
          attempt += 1
          if attempt < max_retries && @base_backoff_ms > 0
            exp = Math.min(attempt - 1, 10)
            cap_ms = Math.min(@max_backoff_ms.to_i64, @base_backoff_ms.to_i64 * (1_i64 << exp))
            delay_ms = Random.rand(1_i64..Math.max(1_i64, cap_ms))
            sleep(delay_ms.milliseconds)
          end
        end

        raise IOStore::PreconditionFailedError.new("TableManifest CAS commit failed after #{max_retries} retries")
      end

      # Prevents backwards `latest.json` overwrites under concurrent writers:
      # only writes `latest.json` if no newer snapshot_id is already stored there.
      private def write_latest_monotonic(new_snapshot_id : UInt64, json_bytes : Bytes) : Nil
        @latest_write_mutex.synchronize do
          lp = latest_path
          if existing_raw = @store.get_if_exists(lp)
            begin
              existing_id = extract_snapshot_id(existing_raw)
              return if existing_id && existing_id >= new_snapshot_id
            rescue
              # If existing latest.json is malformed, overwrite it cleanly
            end
          end
          @store.put(lp, json_bytes)
        end
      end

      # Extracts the top-level `snapshot_id` integer from raw manifest JSON bytes without full deserialization.
      private def extract_snapshot_id(raw : Bytes) : UInt64?
        parser = JSON::PullParser.new(String.new(raw))
        return nil unless parser.kind.begin_object?
        parser.read_object do |key|
          if key == "snapshot_id"
            return parser.read_int.to_u64
          else
            parser.skip
          end
        end
        nil
      rescue
        nil
      end

      # Binary magic header (`"QTMB"`) for external tombstone deletion-vector files.
      TOMBSTONE_MAGIC = Bytes[81, 84, 77, 66]

      # Encodes `row_ids` into the binary tombstone format (`[u32 "QTMB"][u32 count][Int64 LE...]`).
      def self.encode_tombstone(row_ids : Array(Int64)) : Bytes
        io = IO::Memory.new(8 + row_ids.size * 8)
        io.write(TOMBSTONE_MAGIC)
        io.write_bytes(row_ids.size.to_u32, IO::ByteFormat::LittleEndian)
        row_ids.each { |id| io.write_bytes(id, IO::ByteFormat::LittleEndian) }
        io.to_slice
      end

      # Decodes a binary tombstone deletion-vector payload created by `.encode_tombstone`.
      def self.decode_tombstone(bytes : Bytes) : Array(Int64)
        raise Error.new("Tombstone payload too short") if bytes.size < 8
        raise Error.new("Invalid tombstone magic") unless bytes[0, 4] == TOMBSTONE_MAGIC
        count = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[4, 4]).to_i32
        out = Array(Int64).new(count)
        count.times do |i|
          out << IO::ByteFormat::LittleEndian.decode(Int64, bytes[8 + i * 8, 8])
        end
        out
      end
    end

    # Pre-compiled zero-IO manifest zone-map predicate evaluator.
    # Compiled once per query from `Array(LogicalExpr)` so pruning 100,000+
    # `ManifestFileEntry` records executes in a single linear pass with zero
    # per-file allocations and guaranteed soundness (never false-negative prunes).
    #
    # ```
    # filter = QueryFlow::Tiered::ManifestZoneMapFilter.compile(
    #   [QueryFlow::Expr.col("ts").gte(QueryFlow::Expr.lit(1_000_i64))],
    #   time_column: "ts",
    # )
    # filter.might_match?(entry)
    # ```
    class ManifestZoneMapFilter
      # Comparison and nullability operators supported by compiled zone-map predicates.
      enum Op : UInt8
        # Equality (`=`).
        Eq
        # Strictly less than (`<`).
        Lt
        # Less than or equal (`<=`).
        Lte
        # Strictly greater than (`>`).
        Gt
        # Greater than or equal (`>=`).
        Gte
        # Set membership (`IN (...)`).
        In
        # Null check (`IS NULL`).
        IsNull
        # Non-null check (`IS NOT NULL`).
        IsNotNull
      end

      # Compiled integer zone-map predicate against a column's `min_i64`/`max_i64` bounds.
      private struct IntPredicate
        # Target column name.
        getter col : String
        # Comparison operator.
        getter op : Op
        # Scalar threshold value for non-`IN` comparisons.
        getter val : Int64
        # Candidate values for `Op::In` predicates.
        getter in_vals : Array(Int64)?

        # Creates a new `IntPredicate`.
        def initialize(@col : String, @op : Op, @val : Int64 = 0_i64, @in_vals : Array(Int64)? = nil)
        end
      end

      # Compiled floating-point zone-map predicate against a column's `min_f64`/`max_f64` bounds.
      private struct FloatPredicate
        # Target column name.
        getter col : String
        # Comparison operator.
        getter op : Op
        # Scalar threshold value for non-`IN` comparisons.
        getter val : Float64
        # Candidate values for `Op::In` predicates.
        getter in_vals : Array(Float64)?

        # Creates a new `FloatPredicate`.
        def initialize(@col : String, @op : Op, @val : Float64 = 0.0, @in_vals : Array(Float64)? = nil)
        end
      end

      # Compiled string zone-map predicate against a column's `min_str`/`max_str` bounds.
      private struct StringPredicate
        # Target column name.
        getter col : String
        # Comparison operator.
        getter op : Op
        # Scalar threshold string for non-`IN` comparisons.
        getter val : String
        # Candidate strings for `Op::In` predicates.
        getter in_vals : Array(String)?

        # Creates a new `StringPredicate`.
        def initialize(@col : String, @op : Op, @val : String = "", @in_vals : Array(String)? = nil)
        end
      end

      # Compiled `IS NULL` / `IS NOT NULL` predicate against a column's `null_count`.
      private struct NullPredicate
        # Target column name.
        getter col : String
        # `true` for `IS NULL`, `false` for `IS NOT NULL`.
        getter? is_null : Bool

        # Creates a new `NullPredicate`.
        def initialize(@col : String, @is_null : Bool)
        end
      end

      # Tightened inclusive lower time bound (nanoseconds) derived from `time_column` predicates.
      getter min_time_ns : Int64?

      # Tightened inclusive upper time bound (nanoseconds) derived from `time_column` predicates.
      getter max_time_ns : Int64?
      @time_column : String?
      @int_preds : Array(IntPredicate)
      @float_preds : Array(FloatPredicate)
      @str_preds : Array(StringPredicate)
      @null_preds : Array(NullPredicate)

      # Creates a `ManifestZoneMapFilter` from pre-compiled predicate lists.
      # Prefer `.compile` to construct from `Array(LogicalExpr)`.
      def initialize(
        @min_time_ns : Int64?,
        @max_time_ns : Int64?,
        @int_preds : Array(IntPredicate),
        @float_preds : Array(FloatPredicate),
        @str_preds : Array(StringPredicate),
        @null_preds : Array(NullPredicate),
        @time_column : String? = nil,
      )
      end

      # Returns `true` when no prunable time or column zone-map predicates were compiled.
      def empty? : Bool
        @min_time_ns.nil? && @max_time_ns.nil? &&
          @int_preds.empty? && @float_preds.empty? && @str_preds.empty? && @null_preds.empty?
      end

      # Returns `true` when at least one non-time column predicate was compiled.
      def has_column_predicates? : Bool
        !@int_preds.empty? || !@float_preds.empty? || !@str_preds.empty? || !@null_preds.empty?
      end

      # Compiles `filters` into a reusable `ManifestZoneMapFilter` for zero-IO
      # file-level pruning against `ManifestFileEntry` metadata.
      def self.compile(filters : Array(LogicalExpr), time_column : String? = nil) : ManifestZoneMapFilter
        min_time : Int64? = nil
        max_time : Int64? = nil
        int_preds = [] of IntPredicate
        float_preds = [] of FloatPredicate
        str_preds = [] of StringPredicate
        null_preds = [] of NullPredicate

        filters.each do |filter|
          each_conjunct(filter) do |conj|
            case conj
            when IsNullExpr
              if col = conj.expr.as?(ColumnExpr)
                null_preds << NullPredicate.new(col.name, !conj.negated?)
              end
            when InListExpr
              next if conj.negated?
              col = conj.expr.as?(ColumnExpr)
              next unless col
              next if conj.list.empty?

              all_int = true
              all_float = true
              all_str = true
              i_vals = [] of Int64
              f_vals = [] of Float64
              s_vals = [] of String
              valid = true

              conj.list.each do |item|
                lit_expr = item.as?(LiteralExpr)
                unless lit_expr
                  valid = false
                  break
                end
                sv = lit_expr.value
                if sv.null?
                  valid = false
                  break
                end
                if iv = extract_i64(sv)
                  i_vals << iv
                  f_vals << iv.to_f64
                  all_str = false
                elsif fv = extract_f64(sv)
                  all_int = false
                  all_str = false
                  f_vals << fv unless fv.nan?
                elsif str = sv.value.as?(String)
                  all_int = false
                  all_float = false
                  s_vals << str
                else
                  valid = false
                  break
                end
              end

              next unless valid
              if all_int && !i_vals.empty?
                int_preds << IntPredicate.new(col.name, Op::In, in_vals: i_vals)
              elsif all_float && !f_vals.empty?
                float_preds << FloatPredicate.new(col.name, Op::In, in_vals: f_vals)
              elsif all_str && !s_vals.empty?
                str_preds << StringPredicate.new(col.name, Op::In, in_vals: s_vals)
              end
            when BinaryExpr
              next unless conj.op.comparison?
              next if conj.op.neq?

              col_name : String? = nil
              op = conj.op
              lit : ScalarValue? = nil

              if conj.left.is_a?(ColumnExpr) && conj.right.is_a?(LiteralExpr)
                col_name = conj.left.as(ColumnExpr).name
                lit = conj.right.as(LiteralExpr).value
              elsif conj.left.is_a?(LiteralExpr) && conj.right.is_a?(ColumnExpr)
                col_name = conj.right.as(ColumnExpr).name
                lit = conj.left.as(LiteralExpr).value
                op = case op
                     when .lt?  then BinaryOp::Gt
                     when .lte? then BinaryOp::Gte
                     when .gt?  then BinaryOp::Lt
                     when .gte? then BinaryOp::Lte
                     else            op
                     end
              end

              next unless col_name && lit && !lit.null?
              zm_op = case op
                      when .eq?  then Op::Eq
                      when .lt?  then Op::Lt
                      when .lte? then Op::Lte
                      when .gt?  then Op::Gt
                      when .gte? then Op::Gte
                      else            next
                      end

              if iv = extract_i64(lit)
                if time_column && col_name == time_column
                  case op
                  when .gt?, .gte?
                    lo = op.gt? ? (iv &+ 1_i64) : iv
                    min_time = (cur = min_time) ? Math.max(cur, lo) : lo
                  when .lt?, .lte?
                    hi = op.lt? ? (iv &- 1_i64) : iv
                    max_time = (cur = max_time) ? Math.min(cur, hi) : hi
                  when .eq?
                    min_time = (cur = min_time) ? Math.max(cur, iv) : iv
                    max_time = (cur = max_time) ? Math.min(cur, iv) : iv
                  end
                end
                int_preds << IntPredicate.new(col_name, zm_op, iv)
              elsif fv = extract_f64(lit)
                next if fv.nan?
                float_preds << FloatPredicate.new(col_name, zm_op, fv)
              elsif sv_str = lit.value.as?(String)
                str_preds << StringPredicate.new(col_name, zm_op, sv_str)
              end
            end
          end
        end

        new(min_time, max_time, int_preds, float_preds, str_preds, null_preds, time_column)
      end

      # Evaluates compiled time bounds and per-column zone-map predicates against `entry`.
      # Returns `false` only when `entry` is provably guaranteed to contain zero matching rows.
      def might_match?(entry : ManifestFileEntry) : Bool
        # 1. Fast manifest-level time-range check
        checked_time = false
        if @min_time_ns || @max_time_ns
          if (fmin = entry.min_time_ns) && (fmax = entry.max_time_ns)
            if (lo = @min_time_ns) && fmax < lo
              return false
            end
            if (hi = @max_time_ns) && fmin > hi
              return false
            end
            checked_time = true
          end
        end

        stats = entry.column_stats
        return true if stats.empty?

        # 2. Int64/Int32/Timestamp zone-map checks
        @int_preds.each do |p|
          next if checked_time && (tc = @time_column) && p.col == tc && p.op != Op::In
          cs = stats[p.col]?
          next unless cs
          if entry.row_count > 0 && cs.null_count >= entry.row_count
            return false
          end
          if cs.min_i64 || cs.max_i64
            mn = cs.min_i64
            mx = cs.max_i64
            case p.op
            when .eq?
              return false if (mn && p.val < mn) || (mx && p.val > mx)
            when .lt?
              return false if mn && mn >= p.val
            when .lte?
              return false if mn && mn > p.val
            when .gt?
              return false if mx && mx <= p.val
            when .gte?
              return false if mx && mx < p.val
            when .in?
              if vals = p.in_vals
                any = false
                vals.each do |v|
                  if (mn.nil? || v >= mn) && (mx.nil? || v <= mx)
                    any = true
                    break
                  end
                end
                return false unless any
              end
            end
          elsif cs.min_f64 || cs.max_f64
            # Handle integer literal compared against Float64/Float32 column stats
            mn = cs.min_f64
            mx = cs.max_f64
            fv = p.val.to_f64
            case p.op
            when .eq?
              return false if (mn && fv < mn) || (mx && fv > mx)
            when .lt?
              return false if mn && mn >= fv
            when .lte?
              return false if mn && mn > fv
            when .gt?
              return false if mx && mx <= fv
            when .gte?
              return false if mx && mx < fv
            when .in?
              if vals = p.in_vals
                any = false
                vals.each do |v|
                  vf = v.to_f64
                  if (mn.nil? || vf >= mn) && (mx.nil? || vf <= mx)
                    any = true
                    break
                  end
                end
                return false unless any
              end
            end
          end
        end

        # 3. Float64/Float32 zone-map checks
        @float_preds.each do |p|
          cs = stats[p.col]?
          next unless cs
          if entry.row_count > 0 && cs.null_count >= entry.row_count
            return false
          end
          mn = cs.min_f64
          mx = cs.max_f64
          next unless mn || mx
          case p.op
          when .eq?
            return false if (mn && p.val < mn) || (mx && p.val > mx)
          when .lt?
            return false if mn && mn >= p.val
          when .lte?
            return false if mn && mn > p.val
          when .gt?
            return false if mx && mx <= p.val
          when .gte?
            return false if mx && mx < p.val
          when .in?
            if vals = p.in_vals
              any = false
              vals.each do |v|
                if (mn.nil? || v >= mn) && (mx.nil? || v <= mx)
                  any = true
                  break
                end
              end
              return false unless any
            end
          end
        end

        # 4. String (Utf8View) zone-map checks
        @str_preds.each do |p|
          cs = stats[p.col]?
          next unless cs
          if entry.row_count > 0 && cs.null_count >= entry.row_count
            return false
          end
          mn = cs.min_str
          mx = cs.max_str
          next unless mn || mx
          case p.op
          when .eq?
            return false if (mn && p.val < mn) || (mx && p.val > mx)
          when .lt?
            return false if mn && mn >= p.val
          when .lte?
            return false if mn && mn > p.val
          when .gt?
            return false if mx && mx <= p.val
          when .gte?
            return false if mx && mx < p.val
          when .in?
            if vals = p.in_vals
              any = false
              vals.each do |v|
                if (mn.nil? || v >= mn) && (mx.nil? || v <= mx)
                  any = true
                  break
                end
              end
              return false unless any
            end
          end
        end

        # 5. IS NULL / IS NOT NULL checks
        @null_preds.each do |p|
          cs = stats[p.col]?
          next unless cs
          if p.is_null?
            return false if cs.null_count == 0_i64
          else
            return false if entry.row_count > 0 && cs.null_count >= entry.row_count
          end
        end

        true
      end

      # Iteratively splits top-level `AND` expressions and yields each leaf conjunct.
      private def self.each_conjunct(expr : LogicalExpr, &) : Nil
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

      # Extracts an `Int64` value from `lit` if it is a lossless integer scalar, otherwise `nil`.
      private def self.extract_i64(lit : ScalarValue) : Int64?
        case raw = lit.value
        when Int64  then raw
        when Int32  then raw.to_i64
        when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
        when UInt32 then raw.to_i64
        else             nil
        end
      end

      # Extracts a `Float64` value from `lit` if it is a floating-point scalar, otherwise `nil`.
      private def self.extract_f64(lit : ScalarValue) : Float64?
        case raw = lit.value
        when Float64 then raw
        when Float32 then raw.to_f64
        else              nil
        end
      end
    end
  end
end
