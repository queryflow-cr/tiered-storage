require "sync"
require "queryflow-bloom"
require "arrow-parquet"
require "./manifest"
require "./companion_index"

module QueryFlow
  module Tiered
    # A single immutable hot-tier batch entry inside `BatchChain`.
    #
    # Owns an immutable off-GC `RecordBatch` plus optional lazily/background-built:
    # - O(1)-indexed per-column `ColumnStatSummary` zone maps
    # - O(1)-indexed per-column cache-line-aligned `SplitBlockBloomFilter`s
    # - O(1)-indexed low-cardinality `DictionaryArray` shadow columns for
    #   `preserve_dictionary: true` scans
    #
    # Uses atomic reference counting (`#retain_node` / `#release`) so concurrent
    # scans can build and probe metadata outside `BatchChain`'s lock while
    # compaction or flush eviction deterministically frees `@batch` and all cached
    # shadow `DictionaryArray`s as soon as the last reference drops.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
    #
    # node = QueryFlow::Tiered::ChainNode.new(batch, wal_seq: 1_u64)
    # node.column_stat(0).try(&.max_i64) # => 2_i64
    # node.release
    # ```
    class ChainNode
      # Minimum row count required before a node is eligible for shadow dictionary encoding.
      MIN_DICT_ROWS = 4_096

      # Number of initial non-null rows sampled to detect low-cardinality string columns.
      DICT_SAMPLE_ROWS = 64

      # Maximum distinct values allowed in the 64-row sample before aborting dictionary encoding.
      DICT_SAMPLE_MAX_DISTINCT = 32

      # Maximum unique dictionary entries permitted in a cached shadow `DictionaryArray`.
      DICT_MAX_UNIQUE = 4_096

      # Dictionary cache state indicating shadow encoding has not been attempted yet.
      private DICT_STATE_UNCOMPUTED = 0_u8
      # Dictionary cache state indicating a shadow `DictionaryArray` is cached for the column.
      private DICT_STATE_CACHED = 1_u8
      # Dictionary cache state indicating the column failed cardinality or type eligibility checks.
      private DICT_STATE_INELIGIBLE = 2_u8

      # Open-addressed hash table slot used during off-GC shadow dictionary encoding.
      private struct HotDictSlot
        # Pre-computed XXH64 hash of the interned string bytes.
        property hash : UInt64
        # 1-based dictionary code (`0` denotes an empty slot).
        property code_plus_1 : UInt32
        # Byte length of the interned string value.
        property slen : Int32

        # Creates a new `HotDictSlot`.
        def initialize(@hash : UInt64 = 0_u64, @code_plus_1 : UInt32 = 0_u32, @slen : Int32 = 0)
        end
      end

      # Owned immutable `Arrow::RecordBatch` stored in this hot-tier node.
      getter batch : Arrow::RecordBatch

      # WAL sequence number associated with this batch (`0` when ingested without a WAL).
      getter wal_seq : UInt64

      # Ingestion timestamp in UTC epoch nanoseconds.
      getter ingested_at_ns : Int64

      # Estimated off-GC memory footprint of `@batch` in bytes.
      getter estimated_bytes : Int64

      # Whether this batch was explicitly routed to a specific tenant on append.
      getter? explicit_tenant : Bool

      # Atomic flag flipped to `true` once this node's rows are durable in cold storage.
      getter flushed : Atomic(Bool)

      @refcount : Atomic(Int32)
      @meta_mutex = Sync::Mutex.new
      @stats_mask = Atomic(UInt64).new(0_u64)
      @col_stats : Array(ColumnStatSummary?)? = nil
      @sbbf_mask = Atomic(UInt64).new(0_u64)
      @sbbf_filters : Array(QueryFlow::Bloom::SplitBlockBloomFilter?)? = nil
      @sbbf_built : Array(Bool)? = nil
      @dict_mask = Atomic(UInt64).new(0_u64)
      @dict_cache : Array(Arrow::DictionaryArray?)? = nil
      @dict_state : Array(UInt8)? = nil

      # Creates a new `ChainNode` taking ownership of `@batch` with an initial reference count of `1`.
      def initialize(
        @batch : Arrow::RecordBatch,
        @wal_seq : UInt64 = 0_u64,
        @ingested_at_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        @explicit_tenant : Bool = false,
      )
        @estimated_bytes = ColumnarSpillCodec.estimate_batch_bytes(@batch)
        @flushed = Atomic(Bool).new(false)
        @refcount = Atomic(Int32).new(1)
      end

      # Returns `true` if this node has been marked flushed to cold storage.
      def flushed? : Bool
        @flushed.get
      end

      # Atomically increments the node's reference count and returns `self`.
      # Raises `Error` if called on an already-released node.
      @[AlwaysInline]
      def retain_node : ChainNode
        prev = @refcount.add(1)
        raise Error.new("Attempted to retain a released ChainNode") if prev <= 0
        self
      end

      # Decrements the node reference count and deterministically releases `@batch`
      # plus all cached shadow `DictionaryArray`s when the final reference drops.
      def release : Nil
        if @refcount.sub(1) == 1
          @batch.release
          if cache = @dict_cache
            cache.each do |entry|
              entry.release if entry
            end
            @dict_cache = nil
          end
        end
      end

      # Returns true when this node is large enough to benefit from dictionary
      # shadow columns on `preserve_dictionary: true` scans.
      @[AlwaysInline]
      def dict_eligible? : Bool
        @batch.row_count >= MIN_DICT_ROWS
      end

      # Returns (computing and caching lazily if needed) the `ColumnStatSummary`
      # for column `col_idx`. Lock-free O(1) fast path for columns 0..63 once cached.
      def column_stat(col_idx : Int32) : ColumnStatSummary?
        ncols = @batch.column_count
        return nil if col_idx < 0 || col_idx >= ncols

        if col_idx < 64 && (@stats_mask.get & (1_u64 << col_idx)) != 0_u64
          if arr = @col_stats
            return arr.unsafe_fetch(col_idx)
          end
        end

        @meta_mutex.synchronize do
          arr = (@col_stats ||= Array(ColumnStatSummary?).new(ncols, nil))
          if existing = arr[col_idx]
            return existing
          end
          stat = ColumnStatSummary.compute_for_column(@batch[col_idx], @batch.row_count, @batch.selection)
          arr[col_idx] = stat
          @stats_mask.or(1_u64 << col_idx) if col_idx < 64
          stat
        end
      end

      # Returns (building and caching lazily if needed) the cache-line-aligned
      # `SplitBlockBloomFilter` for column `col_idx`. Lock-free O(1) fast path
      # for columns 0..63 once built.
      def ensure_sbbf(col_idx : Int32) : QueryFlow::Bloom::SplitBlockBloomFilter?
        ncols = @batch.column_count
        return nil if col_idx < 0 || col_idx >= ncols

        if col_idx < 64 && (@sbbf_mask.get & (1_u64 << col_idx)) != 0_u64
          if arr = @sbbf_filters
            return arr.unsafe_fetch(col_idx)
          end
        end

        @meta_mutex.synchronize do
          built = (@sbbf_built ||= Array(Bool).new(ncols, false))
          arr = (@sbbf_filters ||= Array(QueryFlow::Bloom::SplitBlockBloomFilter?).new(ncols, nil))
          return arr[col_idx] if built[col_idx]

          col = @batch[col_idx]
          kind = CompanionIndex::SbbfValueKind.for_column(col)
          sbbf : QueryFlow::Bloom::SplitBlockBloomFilter? = nil
          unless kind.unknown?
            ndv = Math.max(@batch.row_count.to_i64, 64_i64)
            bf = QueryFlow::Bloom::SplitBlockBloomFilter.for_expected_ndv(ndv, CompanionIndex::DEFAULT_SBBF_FPP)
            bf.insert_column(col, @batch.selection)
            sbbf = bf
          end

          arr[col_idx] = sbbf
          built[col_idx] = true
          @sbbf_mask.or(1_u64 << col_idx) if col_idx < 64
          sbbf
        end
      end

      # Returns a retained cached `DictionaryArray` for `Utf8ViewArray` column
      # `col_idx` if this node is dict-eligible and low-cardinality, or `nil`
      # otherwise. Caller MUST hold a node reference (`#retain_node`) across the
      # call and MUST `#release` the returned `DictionaryArray`.
      def retain_dict_if_eligible(
        col_idx : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::DictionaryArray?
        return nil unless dict_eligible?
        ncols = @batch.column_count
        return nil if col_idx < 0 || col_idx >= ncols

        if col_idx < 64 && (@dict_mask.get & (1_u64 << col_idx)) != 0_u64
          if arr = @dict_cache
            cached = arr.unsafe_fetch(col_idx)
            return cached ? cached.retain : nil
          end
        end

        @meta_mutex.synchronize do
          states = (@dict_state ||= Array(UInt8).new(ncols, DICT_STATE_UNCOMPUTED))
          cache = (@dict_cache ||= Array(Arrow::DictionaryArray?).new(ncols, nil))
          state = states[col_idx]
          if state != DICT_STATE_UNCOMPUTED
            cached = cache[col_idx]
            return cached ? cached.retain : nil
          end

          col = @batch[col_idx]
          if utf8 = col.as?(Arrow::Utf8ViewArray)
            encoded = begin
              self.class.try_encode_dict_utf8(utf8, pool)
            rescue QueryFlow::MemoryLimitError
              # Do not mark permanently ineligible on a transient query pool limit.
              return nil
            end

            if encoded
              cache[col_idx] = encoded
              states[col_idx] = DICT_STATE_CACHED
              @dict_mask.or(1_u64 << col_idx) if col_idx < 64
              return encoded.retain
            end
          end

          states[col_idx] = DICT_STATE_INELIGIBLE
          @dict_mask.or(1_u64 << col_idx) if col_idx < 64
          nil
        end
      end

      # Pre-warms zone maps, SBBF Bloom filters, and low-cardinality dictionary
      # shadow columns on a newly compacted `ChainNode` (runs in the background
      # compaction fiber BEFORE the node is published into `BatchChain`).
      def prebuild_compacted_metadata(
        bloom_col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
      ) : Nil
        return if @batch.row_count <= 0

        # 1. Pre-build SBBF Bloom filters for configured bloom columns.
        bloom_col_indices.each do |ci|
          ensure_sbbf(ci)
        end

        # 2. Pre-build lightweight zone-map stats for numeric/timestamp columns
        #    and configured bloom columns.
        ncols = @batch.column_count
        ncols.times do |ci|
          col = @batch[ci]
          case col
          when Arrow::Int64Array, Arrow::Int32Array, Arrow::Int16Array, Arrow::Int8Array,
               Arrow::UInt64Array, Arrow::UInt32Array, Arrow::UInt16Array, Arrow::UInt8Array,
               Arrow::Float64Array, Arrow::Float32Array
            column_stat(ci)
          end
        end
        bloom_col_indices.each do |ci|
          column_stat(ci)
        end

        # 3. Pre-build dictionary shadow columns for low-cardinality Utf8ViewArray
        #    columns (high-cardinality columns abort in <1us during 64-row probe).
        if dict_eligible?
          ncols.times do |ci|
            next unless @batch[ci].is_a?(Arrow::Utf8ViewArray)
            prebuild_dict(ci, pool)
          end
        end
      end

      # Pre-computes and caches a shadow `DictionaryArray` for `col_idx` if it is low-cardinality.
      private def prebuild_dict(col_idx : Int32, pool : Arrow::MemoryPool) : Nil
        ncols = @batch.column_count
        return if col_idx < 0 || col_idx >= ncols

        @meta_mutex.synchronize do
          states = (@dict_state ||= Array(UInt8).new(ncols, DICT_STATE_UNCOMPUTED))
          cache = (@dict_cache ||= Array(Arrow::DictionaryArray?).new(ncols, nil))
          return if states[col_idx] != DICT_STATE_UNCOMPUTED

          if utf8 = @batch[col_idx].as?(Arrow::Utf8ViewArray)
            encoded = begin
              self.class.try_encode_dict_utf8(utf8, pool)
            rescue QueryFlow::MemoryLimitError
              return
            end

            if encoded
              cache[col_idx] = encoded
              states[col_idx] = DICT_STATE_CACHED
              @dict_mask.or(1_u64 << col_idx) if col_idx < 64
              return
            end
          end

          states[col_idx] = DICT_STATE_INELIGIBLE
          @dict_mask.or(1_u64 << col_idx) if col_idx < 64
        end
      end

      # Fast byte equality helper for `try_encode_dict_utf8`.
      @[AlwaysInline]
      private def self.bytes_equal_fast?(a : Pointer(UInt8), b : Pointer(UInt8), len : Int32) : Bool
        return true if a == b || len == 0
        if len >= 8
          return false if a.as(Pointer(UInt64)).value != b.as(Pointer(UInt64)).value
          return true if len == 8
          return Arrow::AlignedLibC.memcmp((a + 8).as(Void*), (b + 8).as(Void*), (len - 8).to_u64) == 0
        elsif len >= 4
          return false if a.as(Pointer(UInt32)).value != b.as(Pointer(UInt32)).value
          return true if len == 4
          return Arrow::AlignedLibC.memcmp((a + 4).as(Void*), (b + 4).as(Void*), (len - 4).to_u64) == 0
        else
          Arrow::AlignedLibC.memcmp(a.as(Void*), b.as(Void*), len.to_u64) == 0
        end
      end

      # Off-GC open-addressed flat hash table dictionary encoder for `Utf8ViewArray`.
      #
      # 1. Samples the first 64 non-null rows in a zero-allocation stack table:
      #    aborts immediately if distinct > 32.
      # 2. Encodes into a `Arrow::DictionaryArray` backed entirely by `pool`
      #    `AlignedBuffer`s (zero GC `Hash`, zero per-row `String` allocations).
      # 3. Aborts early if distinct exceeds `min(4096, len / 4)` (> 25% of rows),
      #    deterministically releasing all temporary buffers in `ensure`.
      def self.try_encode_dict_utf8(
        col : Arrow::Utf8ViewArray,
        pool : Arrow::MemoryPool,
      ) : Arrow::DictionaryArray?
        len = col.length
        return nil if len < MIN_DICT_ROWS

        max_unique = Math.min(DICT_MAX_UNIQUE, len // 4)
        return nil if max_unique < 1

        views_ptr = col.views_ptr
        data_bufs = col.data_buffers
        data_bufs_ptr = data_bufs.to_unsafe
        has_nulls = !col.validity.nil? && col.null_count > 0
        validity = has_nulls ? col.validity : nil

        # Phase 1: Zero-allocation 64-row sample probe (128-slot open-addressed stack table).
        sample_seen = StaticArray(UInt64, 128).new(0_u64)
        sample_ptr = sample_seen.to_unsafe
        sampled = 0
        sample_distinct = 0
        si = 0
        while si < len && sampled < DICT_SAMPLE_ROWS
          if validity && !validity.valid?(si)
            si += 1
            next
          end
          vp = views_ptr + si
          slen = vp.value.length
          sptr = if slen <= Arrow::StringView::INLINE_MAX_LEN
                   vp.as(Pointer(UInt8)) + 4
                 else
                   data_bufs_ptr[vp.value.buffer_index].data_ptr + vp.value.buffer_offset
                 end
          h = QueryFlow::Bloom::Hasher.xxh64_bytes(sptr, slen)
          h = 1_u64 if h == 0_u64
          slot = (h & 127_u64).to_i32
          loop do
            cur = sample_ptr[slot]
            if cur == 0_u64
              sample_ptr[slot] = h
              sample_distinct += 1
              return nil if sample_distinct > DICT_SAMPLE_MAX_DISTINCT
              break
            elsif cur == h
              break
            end
            slot = (slot + 1) & 127
          end
          sampled += 1
          si += 1
        end
        return nil if sampled == 0

        # Phase 2: Full-column pass using an off-GC open-addressed flat hash table.
        cap = 128
        mask = cap - 1
        grow_at = (cap * 7) // 10
        uviews_cap = Math.min(max_unique, 64)

        keys_buf : Arrow::AlignedBuffer? = nil
        slots_buf : Arrow::AlignedBuffer? = nil
        uviews_buf : Arrow::AlignedBuffer? = nil
        vals_col : Arrow::Utf8ViewArray? = nil

        begin
          keys_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int32), pool: pool, zero: true)
          slots_buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(HotDictSlot), pool: pool, zero: true)
          uviews_buf = Arrow::AlignedBuffer.allocate(uviews_cap.to_i64 * sizeof(Arrow::StringView), pool: pool, zero: false)

          keys_ptr = keys_buf.not_nil!.as_ptr(Int32)
          slots_ptr = slots_buf.not_nil!.as_ptr(HotDictSlot)
          uviews_ptr = uviews_buf.not_nil!.as_ptr(Arrow::StringView)

          unique_count = 0
          aborted = false

          i = 0
          while i < len
            if validity && !validity.valid?(i)
              i += 1
              next
            end

            v_ptr = views_ptr + i
            slen = v_ptr.value.length
            sptr = if slen <= Arrow::StringView::INLINE_MAX_LEN
                     v_ptr.as(Pointer(UInt8)) + 4
                   else
                     data_bufs_ptr[v_ptr.value.buffer_index].data_ptr + v_ptr.value.buffer_offset
                   end
            h = QueryFlow::Bloom::Hasher.xxh64_bytes(sptr, slen)

            slot = (h & mask.to_u64).to_i32
            loop do
              entry = slots_ptr[slot]
              cp1 = entry.code_plus_1
              if cp1 == 0_u32
                if unique_count >= max_unique
                  aborted = true
                  break
                end

                if unique_count >= grow_at
                  new_cap = cap << 1
                  new_mask = new_cap - 1
                  new_slots_buf = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(HotDictSlot), pool: pool, zero: true)
                  new_slots_ptr = new_slots_buf.as_ptr(HotDictSlot)
                  old_i = 0
                  while old_i < cap
                    oe = slots_ptr[old_i]
                    if oe.code_plus_1 != 0_u32
                      ns = (oe.hash & new_mask.to_u64).to_i32
                      while new_slots_ptr[ns].code_plus_1 != 0_u32
                        ns = (ns + 1) & new_mask
                      end
                      new_slots_ptr[ns] = oe
                    end
                    old_i += 1
                  end
                  slots_buf.not_nil!.release
                  slots_buf = new_slots_buf
                  slots_ptr = new_slots_ptr
                  cap = new_cap
                  mask = new_mask
                  grow_at = (cap * 7) // 10

                  slot = (h & mask.to_u64).to_i32
                  while slots_ptr[slot].code_plus_1 != 0_u32
                    slot = (slot + 1) & mask
                  end
                end

                if unique_count >= uviews_cap
                  new_ucap = Math.min(max_unique, uviews_cap << 1)
                  new_uviews_buf = Arrow::AlignedBuffer.allocate(new_ucap.to_i64 * sizeof(Arrow::StringView), pool: pool, zero: false)
                  Arrow::AlignedLibC.memcpy(
                    new_uviews_buf.data_ptr.as(Void*),
                    uviews_ptr.as(Void*),
                    (unique_count.to_i64 * sizeof(Arrow::StringView)).to_u64,
                  )
                  uviews_buf.not_nil!.release
                  uviews_buf = new_uviews_buf
                  uviews_ptr = new_uviews_buf.as_ptr(Arrow::StringView)
                  uviews_cap = new_ucap
                end

                code = unique_count
                slots_ptr[slot] = HotDictSlot.new(h, (code + 1).to_u32, slen)
                uviews_ptr[code] = v_ptr.value
                unique_count += 1
                keys_ptr[i] = code
                break
              elsif entry.hash == h && entry.slen == slen
                code = (cp1 - 1_u32).to_i32
                ev_ptr = uviews_ptr + code
                matched = if slen == 0
                            true
                          elsif slen <= Arrow::StringView::INLINE_MAX_LEN
                            eptr = ev_ptr.as(Pointer(UInt8)) + 4
                            bytes_equal_fast?(sptr, eptr, slen)
                          else
                            ev_ptr.value.prefix == v_ptr.value.prefix &&
                              begin
                                eptr = data_bufs_ptr[ev_ptr.value.buffer_index].data_ptr + ev_ptr.value.buffer_offset
                                bytes_equal_fast?(sptr, eptr, slen)
                              end
                          end
                if matched
                  keys_ptr[i] = code
                  break
                end
              end
              slot = (slot + 1) & mask
            end

            break if aborted
            i += 1
          end

          slots_buf.try(&.release)
          slots_buf = nil

          return nil if aborted || unique_count == 0

          # Build compact unique dictionary Utf8ViewArray.
          vb = Arrow::Utf8ViewArrayBuilder.new(unique_count, pool: pool)
          begin
            c = 0
            while c < unique_count
              uv_ptr = uviews_ptr + c
              ulen = uv_ptr.value.length
              uptr = if ulen <= Arrow::StringView::INLINE_MAX_LEN
                       uv_ptr.as(Pointer(UInt8)) + 4
                     else
                       data_bufs_ptr[uv_ptr.value.buffer_index].data_ptr + uv_ptr.value.buffer_offset
                     end
              vb.append_bytes(Bytes.new(uptr, ulen))
              c += 1
            end
            vals_col = vb.finish
          rescue ex
            vb.release if vals_col.nil?
            raise ex
          end

          uviews_buf.try(&.release)
          uviews_buf = nil

          owned_keys = keys_buf.not_nil!
          keys_buf = nil
          keys_arr = Arrow::Int32Array.new(owned_keys, len, nil)
          owned_vals = vals_col.not_nil!
          vals_col = nil
          valid_bm = has_nulls ? col.validity.try(&.retain) : nil

          Arrow::DictionaryArray.new(keys_arr, owned_vals, valid_bm)
        ensure
          slots_buf.try(&.release)
          uviews_buf.try(&.release)
          keys_buf.try(&.release)
          vals_col.try(&.release)
        end
      end
    end

    # Pre-compiled zone-map + SBBF Bloom predicate evaluator for hot `ChainNode`s.
    #
    # Compiled ONCE per scan from `filters : Array(LogicalExpr)` with column names
    # pre-resolved to integer column indices and SBBF XXH64 hashes pre-computed,
    # enabling O(1) zero-allocation pruning across hot `ChainNode`s with guaranteed
    # soundness (never false-negative prunes on nulls, `SelectionVector`s, or `OR`).
    #
    # ```
    # filter = QueryFlow::Tiered::HotNodeFilter.compile(
    #   [QueryFlow::Expr.col("service").eq(QueryFlow::Expr.lit("api"))],
    #   schema,
    #   bloom_col_indices: [1],
    # )
    # filter.might_match?(node)
    # ```
    class HotNodeFilter
      # Comparison operator supported by compiled zone-map predicates.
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
      end

      # Compiled integer zone-map predicate against a hot `ChainNode` column.
      private struct IntPred
        # Resolved 0-based column index in the chain schema.
        getter col_idx : Int32
        # Comparison operator.
        getter op : Op
        # Scalar threshold value for non-`IN` comparisons.
        getter val : Int64
        # Candidate values for `Op::In` predicates.
        getter in_vals : Array(Int64)?

        # Creates a new `IntPred`.
        def initialize(@col_idx : Int32, @op : Op, @val : Int64 = 0_i64, @in_vals : Array(Int64)? = nil)
        end
      end

      # Compiled floating-point zone-map predicate against a hot `ChainNode` column.
      private struct FloatPred
        # Resolved 0-based column index in the chain schema.
        getter col_idx : Int32
        # Comparison operator.
        getter op : Op
        # Scalar threshold value for non-`IN` comparisons.
        getter val : Float64
        # Candidate values for `Op::In` predicates.
        getter in_vals : Array(Float64)?

        # Creates a new `FloatPred`.
        def initialize(@col_idx : Int32, @op : Op, @val : Float64 = 0.0, @in_vals : Array(Float64)? = nil)
        end
      end

      # Compiled string zone-map predicate against a hot `ChainNode` column.
      private struct StrPred
        # Resolved 0-based column index in the chain schema.
        getter col_idx : Int32
        # Comparison operator.
        getter op : Op
        # Scalar threshold string for non-`IN` comparisons.
        getter val : String
        # Candidate strings for `Op::In` predicates.
        getter in_vals : Array(String)?

        # Creates a new `StrPred`.
        def initialize(@col_idx : Int32, @op : Op, @val : String = "", @in_vals : Array(String)? = nil)
        end
      end

      # Compiled `IS NULL` / `IS NOT NULL` predicate against a hot `ChainNode` column.
      private struct NullPred
        # Resolved 0-based column index in the chain schema.
        getter col_idx : Int32
        # `true` for `IS NULL`, `false` for `IS NOT NULL`.
        getter? is_null : Bool

        # Creates a new `NullPred`.
        def initialize(@col_idx : Int32, @is_null : Bool)
        end
      end

      # Compiled SBBF Bloom equality or `IN` predicate with pre-computed XXH64 hash(es).
      private struct BloomPred
        # Resolved 0-based column index in the chain schema.
        getter col_idx : Int32
        # Pre-computed XXH64 hash for single-value equality predicates.
        getter hash : UInt64
        # Pre-computed XXH64 hashes for `IN (...)` predicates.
        getter in_hashes : Array(UInt64)?
        # `true` when the literal is out of range for the column type and can never match.
        getter? impossible : Bool

        # Creates a new `BloomPred`.
        def initialize(
          @col_idx : Int32,
          @hash : UInt64 = 0_u64,
          @in_hashes : Array(UInt64)? = nil,
          @impossible : Bool = false,
        )
        end
      end

      @int_preds : Array(IntPred)
      @float_preds : Array(FloatPred)
      @str_preds : Array(StrPred)
      @null_preds : Array(NullPred)
      @bloom_preds : Array(BloomPred)

      # Creates a `HotNodeFilter` from pre-compiled predicate lists.
      # Prefer `.compile` to construct from `Array(LogicalExpr)`.
      def initialize(
        @int_preds : Array(IntPred),
        @float_preds : Array(FloatPred),
        @str_preds : Array(StrPred),
        @null_preds : Array(NullPred),
        @bloom_preds : Array(BloomPred),
      )
      end

      # Returns `true` when no prunable predicates were compiled.
      def empty? : Bool
        @int_preds.empty? && @float_preds.empty? && @str_preds.empty? &&
          @null_preds.empty? && @bloom_preds.empty?
      end

      # Compiles `filters` against `schema` and `bloom_col_indices` into a
      # reusable `HotNodeFilter` for fast per-node pruning.
      def self.compile(
        filters : Array(LogicalExpr),
        schema : Arrow::Schema,
        bloom_col_indices : Array(Int32),
      ) : HotNodeFilter
        int_preds = [] of IntPred
        float_preds = [] of FloatPred
        str_preds = [] of StrPred
        null_preds = [] of NullPred
        bloom_preds = [] of BloomPred

        filters.each do |filter|
          each_conjunct(filter) do |conj|
            case conj
            when IsNullExpr
              if col = conj.expr.as?(ColumnExpr)
                if ci = schema.index_of?(col.name)
                  null_preds << NullPred.new(ci, !conj.negated?)
                end
              end
            when InListExpr
              next if conj.negated?
              col = conj.expr.as?(ColumnExpr)
              next unless col
              ci = schema.index_of?(col.name)
              next unless ci
              next if conj.list.empty?

              all_int = true
              all_float = true
              all_str = true
              i_vals = [] of Int64
              f_vals = [] of Float64
              s_vals = [] of String
              scalars = [] of ScalarValue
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
                scalars << sv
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
                  all_int = false
                  all_float = false
                  all_str = false
                end
              end

              next unless valid
              if all_int && !i_vals.empty?
                int_preds << IntPred.new(ci, Op::In, in_vals: i_vals)
              elsif all_float && !f_vals.empty?
                float_preds << FloatPred.new(ci, Op::In, in_vals: f_vals)
              elsif all_str && !s_vals.empty?
                str_preds << StrPred.new(ci, Op::In, in_vals: s_vals)
              end

              if bloom_col_indices.includes?(ci)
                dt = schema[ci].data_type
                hashes = [] of UInt64
                all_supported = true
                scalars.each do |sv|
                  h, impossible, supported = hash_literal_for_dtype(sv, dt)
                  unless supported
                    all_supported = false
                    break
                  end
                  hashes << h if !impossible && h
                end
                if all_supported
                  if hashes.empty?
                    bloom_preds << BloomPred.new(ci, impossible: true)
                  else
                    bloom_preds << BloomPred.new(ci, in_hashes: hashes)
                  end
                end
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
              ci = schema.index_of?(col_name)
              next unless ci

              zm_op = case op
                      when .eq?  then Op::Eq
                      when .lt?  then Op::Lt
                      when .lte? then Op::Lte
                      when .gt?  then Op::Gt
                      when .gte? then Op::Gte
                      else            next
                      end

              if iv = extract_i64(lit)
                int_preds << IntPred.new(ci, zm_op, iv)
              elsif fv = extract_f64(lit)
                next if fv.nan?
                float_preds << FloatPred.new(ci, zm_op, fv)
              elsif sv_str = lit.value.as?(String)
                str_preds << StrPred.new(ci, zm_op, sv_str)
              end

              if op.eq? && bloom_col_indices.includes?(ci)
                h, impossible, supported = hash_literal_for_dtype(lit, schema[ci].data_type)
                if supported
                  if impossible
                    bloom_preds << BloomPred.new(ci, impossible: true)
                  elsif h
                    bloom_preds << BloomPred.new(ci, hash: h)
                  end
                end
              end
            end
          end
        end

        new(int_preds, float_preds, str_preds, null_preds, bloom_preds)
      end

      # Evaluates compiled zone-map, SBBF Bloom, and null predicates against `node`.
      # Returns `false` only when `node` is provably guaranteed to contain zero matching rows.
      def might_match?(node : ChainNode) : Bool
        rc = node.batch.row_count.to_i64
        return false if rc <= 0_i64

        # 1. Numeric/Timestamp zone-map checks (cheap to compute, prunes time windows immediately)
        @int_preds.each do |p|
          cs = node.column_stat(p.col_idx)
          next unless cs
          return false if cs.null_count >= rc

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
            # Integer literal compared against Float64/Float32 column stats
            # Guard against Int64 precision loss beyond 2^53.
            mn = cs.min_f64
            mx = cs.max_f64
            case p.op
            when .in?
              if vals = p.in_vals
                all_exact = vals.all? { |v| v.abs <= 9_007_199_254_740_992_i64 }
                if all_exact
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
            else
              if p.val.abs <= 9_007_199_254_740_992_i64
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
                end
              end
            end
          end
        end

        @float_preds.each do |p|
          cs = node.column_stat(p.col_idx)
          next unless cs
          return false if cs.null_count >= rc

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

        # 2. SBBF Bloom checks (`=` and `IN (...)` on configured bloom columns).
        #    Evaluated BEFORE string min/max so random point lookups (`trace_id = ...`)
        #    prune 99% of non-matching chunks without computing string zone maps.
        @bloom_preds.each do |bp|
          return false if bp.impossible?
          sbbf = node.ensure_sbbf(bp.col_idx)
          next unless sbbf

          if hashes = bp.in_hashes
            any = false
            hashes.each do |h|
              if sbbf.might_contain_hash?(h)
                any = true
                break
              end
            end
            return false unless any
          else
            return false unless sbbf.might_contain_hash?(bp.hash)
          end
        end

        # 3. String (Utf8View) zone-map checks
        @str_preds.each do |p|
          cs = node.column_stat(p.col_idx)
          next unless cs
          return false if cs.null_count >= rc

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

        # 4. IS NULL / IS NOT NULL checks
        @null_preds.each do |p|
          cs = node.column_stat(p.col_idx)
          next unless cs
          if p.is_null?
            return false if cs.null_count == 0_i64
          else
            return false if cs.null_count >= rc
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
        when Int16  then raw.to_i64
        when Int8   then raw.to_i64
        when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
        when UInt32 then raw.to_i64
        when UInt16 then raw.to_i64
        when UInt8  then raw.to_i64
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

      # Returns `{hash, impossible, supported}` matching `SplitBlockBloomFilter#insert_column`.
      private def self.hash_literal_for_dtype(
        lit : ScalarValue,
        dt : Arrow::DataType,
      ) : {UInt64?, Bool, Bool}
        eff = dt
        while eff.dictionary?
          eff = eff.dict_value_type
        end

        raw = lit.value
        case eff.kind
        when .utf8_view?
          if s = raw.as?(String)
            {QueryFlow::Bloom::Hasher.hash_string(s), false, true}
          else
            {nil, false, false}
          end
        when .binary_view?
          if b = raw.as?(Bytes)
            {QueryFlow::Bloom::Hasher.hash_slice(b), false, true}
          elsif s = raw.as?(String)
            {QueryFlow::Bloom::Hasher.hash_string(s), false, true}
          else
            {nil, false, false}
          end
        when .int64?, .timestamp?, .duration?
          case raw
          when Int64, Int32, Int16, Int8
            {QueryFlow::Bloom::Hasher.hash_i64(raw.to_i64), false, true}
          when UInt64
            raw <= Int64::MAX.to_u64 ? {QueryFlow::Bloom::Hasher.hash_i64(raw.to_i64), false, true} : {nil, true, true}
          when UInt32, UInt16, UInt8
            {QueryFlow::Bloom::Hasher.hash_i64(raw.to_i64), false, true}
          else
            {nil, false, false}
          end
        when .int32?, .int16?, .int8?, .date32?
          case raw
          when Int32, Int16, Int8
            {QueryFlow::Bloom::Hasher.hash_i32(raw.to_i32), false, true}
          when Int64
            (raw >= Int32::MIN && raw <= Int32::MAX) ? {QueryFlow::Bloom::Hasher.hash_i32(raw.to_i32), false, true} : {nil, true, true}
          when UInt64
            raw <= Int32::MAX.to_u64 ? {QueryFlow::Bloom::Hasher.hash_i32(raw.to_i32), false, true} : {nil, true, true}
          when UInt32
            raw <= Int32::MAX.to_u32 ? {QueryFlow::Bloom::Hasher.hash_i32(raw.to_i32), false, true} : {nil, true, true}
          when UInt16, UInt8
            {QueryFlow::Bloom::Hasher.hash_i32(raw.to_i32), false, true}
          else
            {nil, false, false}
          end
        when .uint64?
          case raw
          when UInt64, UInt32, UInt16, UInt8
            {QueryFlow::Bloom::Hasher.hash_u64(raw.to_u64), false, true}
          when Int64, Int32, Int16, Int8
            raw >= 0 ? {QueryFlow::Bloom::Hasher.hash_u64(raw.to_u64), false, true} : {nil, true, true}
          else
            {nil, false, false}
          end
        when .uint32?, .uint16?, .uint8?
          case raw
          when UInt32, UInt16, UInt8
            {QueryFlow::Bloom::Hasher.hash_u32(raw.to_u32), false, true}
          when UInt64
            raw <= UInt32::MAX.to_u64 ? {QueryFlow::Bloom::Hasher.hash_u32(raw.to_u32), false, true} : {nil, true, true}
          when Int64, Int32, Int16, Int8
            (raw >= 0 && raw.to_i64 <= UInt32::MAX.to_i64) ? {QueryFlow::Bloom::Hasher.hash_u32(raw.to_u32), false, true} : {nil, true, true}
          else
            {nil, false, false}
          end
        when .float64?
          case raw
          when Float64, Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            f = raw.to_f64
            # Skip NaN and +/-0.0 (IEEE -0.0 == +0.0 have distinct bit patterns).
            (f.nan? || f == 0.0) ? {nil, false, false} : {QueryFlow::Bloom::Hasher.hash_f64(f), false, true}
          else
            {nil, false, false}
          end
        when .float32?
          case raw
          when Float64, Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            f = raw.to_f32
            (f.nan? || f == 0.0_f32) ? {nil, false, false} : {QueryFlow::Bloom::Hasher.hash_f32(f), false, true}
          else
            {nil, false, false}
          end
        when .boolean?
          if b = raw.as?(Bool)
            {QueryFlow::Bloom::Hasher.hash_value(b), false, true}
          else
            {nil, false, false}
          end
        else
          {nil, false, false}
        end
      end
    end

    # Thread-safe append-only chain of immutable hot `RecordBatch`es implementing
    # `TableProvider`.
    #
    # Supports write-then-evict flushes via a two-phase transition:
    # 1. `#mark_flushed(nodes)` atomically flips `node.flushed = true` once cold
    #    Parquet/Vortex bytes are durable, immediately hiding those batches from hot scans.
    # 2. `#evict_flushed` removes flushed nodes and deterministically `#release`s
    #    their off-GC `RecordBatch` and shadow `DictionaryArray` handles.
    #
    # In-flight scans retain their own handles via `#snapshot_unflushed_batches`
    # so concurrent eviction can never free memory out from under active readers.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # chain = QueryFlow::Tiered::BatchChain.new(schema, bloom_columns: ["service"])
    #
    # batch = Arrow::RecordBatch.new(schema, [
    #   Arrow::Int64Array.from_values([100_i64, 200_i64], pool: pool),
    #   Arrow::Utf8ViewArray.from_values(["auth", "billing"], pool: pool),
    # ] of Arrow::ColumnArray)
    # chain.append(batch, wal_seq: 1_u64)
    # batch.release
    #
    # chain.row_count # => 2
    # chain.release_all
    # ```
    class BatchChain
      include TableProvider

      # Current Arrow schema of all batches held in this hot chain.
      getter schema : Arrow::Schema

      # Resolved column indices eligible for lazy per-node SBBF Bloom pruning.
      getter bloom_col_indices : Array(Int32)

      @bloom_columns : Array(String)
      @mutex = Sync::RWLock.new
      @nodes = [] of ChainNode
      @max_ingested_seq = Atomic(UInt64).new(0_u64)
      @durable_watermark = Atomic(UInt64).new(0_u64)
      @hot_nodes_pruned_total = Atomic(Int64).new(0_i64)

      # Creates an empty `BatchChain` for `@schema` with optional `bloom_columns`
      # enabled for hot-tier SBBF pruning.
      def initialize(
        @schema : Arrow::Schema,
        bloom_columns : Array(String) = [] of String,
      )
        @bloom_columns = bloom_columns.dup
        @bloom_col_indices = resolve_bloom_indices(@schema, @bloom_columns)
      end

      # Resolves configured Bloom column names into deduplicated 0-based indices in `schema`.
      private def resolve_bloom_indices(schema : Arrow::Schema, names : Array(String)) : Array(Int32)
        indices = [] of Int32
        names.each do |col_name|
          if ci = schema.index_of?(col_name)
            indices << ci unless indices.includes?(ci)
          end
        end
        indices
      end

      # Dynamically evolves this hot `BatchChain` to `new_schema`, aligning every
      # unflushed in-memory `ChainNode` cleanly (synthesizing all-null columns for
      # newly appended nullable fields and widening compatible numeric types).
      def evolve_schema!(new_schema : Arrow::Schema, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Nil
        @mutex.write do
          return unless SchemaEvolution.needs_alignment?(@schema, new_schema)
          new_nodes = Array(ChainNode).new(@nodes.size)
          begin
            @nodes.each do |node|
              if node.flushed?
                next
              end
              aligned = SchemaEvolution.align_batch(node.batch, new_schema, pool)
              new_nodes << ChainNode.new(aligned, node.wal_seq, node.ingested_at_ns, explicit_tenant: node.explicit_tenant?)
            end
          rescue ex
            new_nodes.each(&.release)
            raise ex
          end
          old_nodes = @nodes
          @nodes = new_nodes
          @schema = new_schema
          @bloom_col_indices = resolve_bloom_indices(@schema, @bloom_columns)
          old_nodes.each(&.release)
        end
      end

      # Returns `Boundedness::Bounded` since `BatchChain` snapshots finite unflushed batches.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns the cumulative number of hot `ChainNode`s pruned by `HotNodeFilter` during scans.
      def hot_nodes_pruned_total : Int64
        @hot_nodes_pruned_total.get
      end

      # Resets `#hot_nodes_pruned_total` to zero.
      def reset_hot_nodes_pruned_total : Nil
        @hot_nodes_pruned_total.set(0_i64)
      end

      # Appends a retained owned copy of `batch` to the hot chain.
      # Performs zero stats/SBBF/dictionary work on the ingest path so tiny appends
      # stay latency-free.
      def append(
        batch : Arrow::RecordBatch,
        wal_seq : UInt64 = 0_u64,
        ingested_at_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        explicit_tenant : Bool = false,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : ChainNode
        @mutex.write do
          owned = if SchemaEvolution.needs_alignment?(batch.schema, @schema)
                    SchemaEvolution.align_batch(batch, @schema, pool)
                  else
                    batch.retain
                  end
          node = ChainNode.new(owned, wal_seq, ingested_at_ns, explicit_tenant: explicit_tenant)
          @nodes << node
          if wal_seq > @max_ingested_seq.get
            @max_ingested_seq.set(wal_seq)
          end
          node
        end
      end

      # Returns a snapshot of nodes not yet marked flushed.
      def unflushed_nodes : Array(ChainNode)
        @mutex.read do
          @nodes.reject(&.flushed?)
        end
      end

      # Atomically snapshots all unflushed nodes AND retains their `RecordBatch`
      # handles under `@mutex` so concurrent hot compaction or eviction cannot
      # release a batch before the caller retains it.
      def snapshot_unflushed_nodes_and_batches : {Array(ChainNode), Array(Arrow::RecordBatch)}
        @mutex.read do
          nodes = [] of ChainNode
          batches = [] of Arrow::RecordBatch
          @nodes.each do |node|
            next if node.flushed?
            nodes << node
            batches << node.batch.retain
          end
          {nodes, batches}
        end
      end

      # Atomically snapshots and retains references (`ChainNode#retain_node`) to
      # all unflushed hot `ChainNode`s. Caller MUST release every returned node
      # (or pass the array to `#materialize_nodes_for_scan`, which releases them
      # deterministically in `ensure`).
      def retain_unflushed_nodes : Array(ChainNode)
        @mutex.read do
          list = Array(ChainNode).new(@nodes.size)
          @nodes.each do |node|
            next if node.flushed?
            list << node.retain_node
          end
          list
        end
      end

      # Atomically snapshots unflushed hot `ChainNode`s, applies zone-map + SBBF
      # pruning when `filters` is non-empty, and retains ONLY the projected
      # columns (substituting cached low-cardinality `DictionaryArray`s when
      # `preserve_dictionary: true`).
      #
      # Pruning and lazy metadata construction run OUTSIDE `@mutex` while holding
      # per-node references (`ChainNode#retain_node`), so concurrent appends and
      # multi-threaded readers never block on `@mutex` and concurrent eviction can
      # never free buffers in use.
      def snapshot_unflushed_batches(
        projection : Array(Int32)? = nil,
        projected_schema : Arrow::Schema? = nil,
        filters : Array(LogicalExpr)? = nil,
        preserve_dictionary : Bool = false,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::RecordBatch)
        materialize_nodes_for_scan(
          retain_unflushed_nodes,
          projection: projection,
          projected_schema: projected_schema,
          filters: filters,
          preserve_dictionary: preserve_dictionary,
          pool: pool,
        )
      end

      # Filters, projects, and optionally substitutes cached `DictionaryArray`s
      # over a pre-retained snapshot of `ChainNode`s, deterministically releasing
      # every node reference in `ensure`.
      def materialize_nodes_for_scan(
        retained_nodes : Array(ChainNode),
        projection : Array(Int32)? = nil,
        projected_schema : Arrow::Schema? = nil,
        filters : Array(LogicalExpr)? = nil,
        preserve_dictionary : Bool = false,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(Arrow::RecordBatch)
        return [] of Arrow::RecordBatch if retained_nodes.empty?

        out = Array(Arrow::RecordBatch).new(retained_nodes.size)
        pruned_count = 0_i64

        begin
          hot_filter = if flts = filters
                         unless flts.empty?
                           compiled = HotNodeFilter.compile(flts, @schema, @bloom_col_indices)
                           compiled.empty? ? nil : compiled
                         end
                       end
          if proj = projection
            proj_schema = projected_schema || @schema.project(proj)
            retained_nodes.each do |node|
              if hot_filter && !hot_filter.might_match?(node)
                pruned_count += 1_i64
                next
              end

              b = node.batch
              cols = Array(Arrow::ColumnArray).new(proj.size)
              any_dict = false
              if preserve_dictionary && node.dict_eligible?
                proj.each do |ci|
                  if b[ci].is_a?(Arrow::Utf8ViewArray) && (dict = node.retain_dict_if_eligible(ci, pool))
                    cols << dict
                    any_dict = true
                  else
                    cols << b[ci].retain
                  end
                end
              else
                proj.each { |ci| cols << b[ci].retain }
              end

              batch_schema = any_dict ? ExecutionPlan.schema_for_columns(proj_schema, cols) : proj_schema
              out << Arrow::RecordBatch.new(
                batch_schema,
                cols,
                b.physical_row_count,
                b.selection.try(&.retain),
                b.ops.try(&.retain),
              )
            end
          else
            retained_nodes.each do |node|
              if hot_filter && !hot_filter.might_match?(node)
                pruned_count += 1_i64
                next
              end

              b = node.batch
              if preserve_dictionary && node.dict_eligible?
                ncols = b.column_count
                cols = Array(Arrow::ColumnArray).new(ncols)
                any_dict = false
                ncols.times do |ci|
                  if b[ci].is_a?(Arrow::Utf8ViewArray) && (dict = node.retain_dict_if_eligible(ci, pool))
                    cols << dict
                    any_dict = true
                  else
                    cols << b[ci].retain
                  end
                end
                if any_dict
                  batch_schema = ExecutionPlan.schema_for_columns(@schema, cols)
                  out << Arrow::RecordBatch.new(
                    batch_schema,
                    cols,
                    b.physical_row_count,
                    b.selection.try(&.retain),
                    b.ops.try(&.retain),
                  )
                else
                  out << Arrow::RecordBatch.new(
                    @schema,
                    cols,
                    b.physical_row_count,
                    b.selection.try(&.retain),
                    b.ops.try(&.retain),
                  )
                end
              else
                out << b.retain
              end
            end
          end

          @hot_nodes_pruned_total.add(pruned_count) if pruned_count > 0_i64
          out
        rescue ex
          out.each(&.release)
          raise ex
        ensure
          retained_nodes.each(&.release)
        end
      end

      # Atomically flips `flushed = true` on `nodes` BEFORE eviction so
      # concurrent `All` scans never double-count batches that just landed in cold.
      def mark_flushed(nodes : Array(ChainNode)) : Nil
        max_seq = 0_u64
        nodes.each do |node|
          node.flushed.set(true)
          max_seq = node.wal_seq if node.wal_seq > max_seq
        end
        if max_seq > 0_u64
          loop do
            cur = @durable_watermark.get
            break if max_seq <= cur
            break if @durable_watermark.compare_and_set(cur, max_seq)[1]
          end
        end
      end

      # Removes all flushed nodes from the chain and deterministically releases
      # their off-GC `RecordBatch` and shadow `DictionaryArray` buffers. Returns
      # the number of evicted nodes.
      def evict_flushed : Int32
        evicted = [] of ChainNode
        @mutex.write do
          kept = [] of ChainNode
          @nodes.each do |node|
            if node.flushed?
              evicted << node
            else
              kept << node
            end
          end
          @nodes = kept
        end

        evicted.each(&.release)
        evicted.size
      end

      # Returns the highest WAL sequence number ingested into this chain.
      def max_ingested_seq : UInt64
        @max_ingested_seq.get
      end

      # Returns the highest WAL sequence number marked flushed via `#mark_flushed`.
      def durable_watermark : UInt64
        @durable_watermark.get
      end

      # Total logical rows across all unflushed hot batches.
      def row_count : Int64
        @mutex.read do
          total = 0_i64
          @nodes.each do |node|
            total += node.batch.row_count.to_i64 unless node.flushed?
          end
          total
        end
      end

      # Number of unflushed hot batches currently in the chain.
      def batch_count : Int32
        @mutex.read do
          count = 0
          @nodes.each do |node|
            count += 1 unless node.flushed?
          end
          count
        end
      end

      # Fast O(1) upper bound on unflushed batch count (for cheap trigger checks).
      def approx_batch_count : Int32
        @mutex.read { @nodes.size }
      end

      # O(N) non-blocking hot-tier batch coalescer.
      #
      # Finds the first contiguous run of unflushed small batches (`row_count <= max_small_rows`)
      # with matching `explicit_tenant?` flag (containing at least `min_small_batches` nodes, up
      # to `target_rows` total rows), concatenates them into a single dense `RecordBatch` OUTSIDE
      # `@mutex`, pre-warms per-node zone maps, SBBF Bloom filters, and low-cardinality dictionary
      # shadow columns, and atomically swaps that exact run by node identity if none of the nodes
      # were concurrently flushed or evicted.
      #
      # Because compacted nodes exceed `max_small_rows`, they are never re-merged (strictly O(N)
      # total copy work, avoiding O(N^2) append compaction amplification).
      # Returns the number of small batches replaced (0 if no eligible run was found).
      def compact_small_batches(
        pool : Arrow::MemoryPool,
        target_rows : Int32 = 32_768,
        max_small_rows : Int32 = 4_096,
        min_small_batches : Int32 = 16,
        prebuild_metadata : Bool = false,
      ) : Int32
        return 0 if target_rows <= 0 || min_small_batches < 2

        target_nodes : Array(ChainNode)? = nil
        retained = [] of Arrow::RecordBatch
        max_seq = 0_u64
        min_ts = Int64::MAX
        run_explicit = false

        @mutex.read do
          n = @nodes.size
          return 0 if n < min_small_batches

          i = 0
          while i < n
            node = @nodes[i]
            if node.flushed? || node.batch.row_count > max_small_rows || node.batch.row_count == 0
              i += 1
              next
            end

            run = [] of ChainNode
            run_rows = 0
            exp = node.explicit_tenant?
            j = i
            while j < n && run_rows < target_rows
              cand = @nodes[j]
              break if cand.flushed? || cand.explicit_tenant? != exp || cand.batch.row_count > max_small_rows
              run << cand
              run_rows += cand.batch.row_count
              j += 1
            end

            if run.size >= min_small_batches
              target_nodes = run
              run_explicit = exp
              run.each do |rn|
                retained << rn.batch.retain
                max_seq = rn.wal_seq if rn.wal_seq > max_seq
                min_ts = rn.ingested_at_ns if rn.ingested_at_ns < min_ts
              end
              break
            end
            i = j
          end
        end

        run = target_nodes
        return 0 unless run

        merged : Arrow::RecordBatch? = nil
        begin
          merged = Arrow::Kernels.concat_batches(retained, @schema, pool)
        ensure
          retained.each(&.release)
        end

        return 0 unless merged

        # Build the new ChainNode and pre-warm zone maps, SBBF Bloom filters, and
        # low-cardinality dictionary shadow columns OUTSIDE `@mutex`.
        new_node : ChainNode? = ChainNode.new(
          merged,
          max_seq,
          min_ts == Int64::MAX ? Time.utc.to_unix_ns.to_i64 : min_ts,
          explicit_tenant: run_explicit,
        )
        if prebuild_metadata
          begin
            new_node.not_nil!.prebuild_compacted_metadata(@bloom_col_indices, pool)
          rescue ex
            new_node.try(&.release)
            raise ex
          end
        end

        swapped_old = [] of ChainNode
        replaced = 0

        @mutex.write do
          # Locate the exact contiguous run by object identity and verify none were flushed.
          first = run[0]
          start_idx : Int32? = nil
          @nodes.each_with_index do |nd, idx|
            if nd.same?(first)
              start_idx = idx
              break
            end
          end

          valid = false
          if si = start_idx
            if si + run.size <= @nodes.size
              valid = true
              run.each_with_index do |expected, offset|
                cur = @nodes[si + offset]
                if !cur.same?(expected) || cur.flushed?
                  valid = false
                  break
                end
              end
            end
          end

          if valid && (si = start_idx) && (nn = new_node)
            @nodes[si, run.size] = nn
            run.each { |old_n| swapped_old << old_n }
            replaced = run.size
            new_node = nil
          end
        end

        new_node.try(&.release)
        swapped_old.each(&.release)
        replaced
      end

      # Total estimated in-memory bytes across all unflushed hot batches.
      def estimated_bytes : Int64
        @mutex.read do
          total = 0_i64
          @nodes.each do |node|
            total += node.estimated_bytes unless node.flushed?
          end
          total
        end
      end

      # Ingestion timestamp (UTC epoch ns) of the oldest unflushed hot batch, or `nil` if empty.
      def oldest_unflushed_ns : Int64?
        @mutex.read do
          oldest : Int64? = nil
          @nodes.each do |node|
            next if node.flushed?
            ts = node.ingested_at_ns
            oldest = ts if oldest.nil? || ts < oldest
          end
          oldest
        end
      end

      # Releases all nodes in the chain and returns the number of unflushed rows cleared.
      def clear_all : Int64
        cleared_rows = 0_i64
        to_release = @mutex.write do
          nodes = @nodes
          @nodes = [] of ChainNode
          nodes
        end
        to_release.each do |node|
          cleared_rows += node.batch.row_count.to_i64 unless node.flushed?
          node.release
        end
        cleared_rows
      end

      # Builds a `BatchChainScanExec` physical plan over this chain's unflushed batches.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        BatchChainScanExec.new(self, projection, filters, fetch)
      end

      # Deterministically releases every `RecordBatch` and shadow `DictionaryArray`
      # held by the chain.
      def release_all : Nil
        to_release = @mutex.write do
          nodes = @nodes
          @nodes = [] of ChainNode
          nodes
        end
        to_release.each(&.release)
      end

      # Replaces unflushed hot batches by yielding each batch to `&transform`.
      # If `&transform` returns a new `RecordBatch`, the old node is replaced and
      # released; if it returns `nil`, the node is removed. Returns total rows removed.
      def replace_unflushed(&transform : Arrow::RecordBatch -> Arrow::RecordBatch?) : Int64
        old_nodes = [] of ChainNode
        removed_rows = 0_i64

        @mutex.write do
          new_nodes = Array(ChainNode).new(@nodes.size)
          @nodes.each do |node|
            if node.flushed?
              new_nodes << node
              next
            end

            orig_rows = node.batch.row_count.to_i64
            replacement = yield node.batch
            if replacement.nil?
              removed_rows += orig_rows
              old_nodes << node
            elsif replacement.same?(node.batch)
              new_nodes << node
            else
              removed_rows += Math.max(0_i64, orig_rows - replacement.row_count.to_i64)
              old_nodes << node
              if replacement.row_count > 0
                new_nodes << ChainNode.new(replacement, node.wal_seq, node.ingested_at_ns, explicit_tenant: node.explicit_tenant?)
              else
                replacement.release
              end
            end
          end
          @nodes = new_nodes
        end

        old_nodes.each(&.release)
        removed_rows
      end
    end

    # Physical scan over a `BatchChain`'s unflushed hot batches.
    # Snapshots and retains handles only when `#execute` is called (so `EXPLAIN`
    # alone retains zero off-GC buffers) and deterministically releases any
    # unyielded handles in `BatchChainStream#close`.
    #
    # ```
    # plan = QueryFlow::Tiered::BatchChainScanExec.new(chain, projection: [0])
    # stream = plan.execute(0, ctx)
    # stream.each_batch do |batch|
    #   batch.release
    # end
    # ```
    class BatchChainScanExec < ExecutionPlan
      # Source `BatchChain` scanned by this operator.
      getter chain : BatchChain

      # Full unprojected schema of `@chain`.
      getter full_schema : Arrow::Schema

      # Projected output schema produced by this scan operator.
      getter schema : Arrow::Schema

      # Optional column index projection applied to each scanned batch.
      getter projection : Array(Int32)?

      # Pushed-down filter predicates used for hot-node zone-map and SBBF pruning.
      getter filters : Array(LogicalExpr)

      # Optional maximum row count limit (`LIMIT`) pushed into the scan.
      getter fetch : Int64?

      # Whether cached low-cardinality shadow `DictionaryArray` columns are preserved.
      getter? preserve_dictionary : Bool

      # Creates a new `BatchChainScanExec` over `@chain`.
      def initialize(
        @chain : BatchChain,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
        @preserve_dictionary : Bool = false,
      )
        @full_schema = @chain.schema
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array (leaf scan operator).
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Returns a copy of this scan plan with dictionary preservation toggled to `enabled`.
      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self if @preserve_dictionary == enabled
        BatchChainScanExec.new(@chain, @projection, @filters, @fetch, preserve_dictionary: enabled)
      end

      # Executes partition `0` by snapshotting and retaining unflushed hot batches
      # and returning a `RecordBatchStream`. Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        unless partition == 0
          raise ArgumentError.new("BatchChainScanExec only has 1 partition, got #{partition}")
        end
        retained = @chain.snapshot_unflushed_batches(
          projection: @projection,
          projected_schema: @schema,
          filters: @filters,
          preserve_dictionary: @preserve_dictionary,
          pool: context.memory_pool,
        )
        BatchChainStream.new(@schema, retained, nil, @fetch, context)
      end

      # Writes a single-line human-readable EXPLAIN summary of this scan to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["BatchChainScanExec: hot_batches=#{@chain.batch_count} hot_rows=#{@chain.row_count}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # `RecordBatchStream` emitting retained hot `BatchChain` batches with optional projection and limit.
      private class BatchChainStream < RecordBatchStream
        # Output Arrow schema of batches emitted by this stream.
        getter schema : Arrow::Schema
        @batches : Array(Arrow::RecordBatch)
        @projection : Array(Int32)?
        @fetch : Int64?
        @context : TaskContext
        @cancellation : CancellationToken
        @index = 0
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        # Creates a stream taking ownership of the retained `RecordBatch` handles in `@batches`.
        def initialize(@schema, @batches, @projection, @fetch, @context)
          @cancellation = @context.cancellation
        end

        # Emits the next projected/sliced hot batch, `Watermark::MAX`, or `EndOfStream`.
        def next_message : StreamMessage
          if @closed || @cancellation.cancelled?
            close
            return EndOfStream.new
          end

          while @index < @batches.size
            if (f = @fetch) && @emitted >= f
              break
            end

            raw = @batches[@index]
            @index += 1
            if raw.empty?
              raw.release
              next
            end

            batch = if proj = @projection
                      projected = raw.project(proj)
                      raw.release
                      projected
                    else
                      raw
                    end

            if f = @fetch
              remaining = (f - @emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            begin
              @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
            rescue ex
              batch.release
              close
              raise ex
            end

            @emitted += batch.row_count
            return batch
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        # Closes the stream and deterministically releases any unyielded `RecordBatch` handles.
        def close : Nil
          return if @closed
          @closed = true
          while @index < @batches.size
            @batches[@index].release
            @index += 1
          end
        end
      end
    end
  end
end
