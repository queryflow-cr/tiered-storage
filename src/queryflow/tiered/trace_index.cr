require "sync"
require "./query_scope"
require "./lru_cache"
require "./companion_index"

module QueryFlow
  module Tiered
    # Compact per-day, per-tenant inverted bucket index mapping `trace_id` hash
    # buckets to cold file paths.
    #
    # Persisted as `_trace_index/{tenant_id}/{day_bucket}.tidx` so point lookups
    # (`WHERE trace_id = '...'`) resolve exact candidate cold files in 1 object
    # store read instead of issuing O(N) serial `.cidx` GETs across 200k+ files.
    #
    # ```
    # idx = QueryFlow::Tiered::TraceLookupIndex.new
    # idx.add_file("cold/part-0001.vortex", ["trace-aaa", "trace-bbb"])
    # idx.lookup("trace-aaa") # => ["cold/part-0001.vortex"]
    #
    # reloaded = QueryFlow::Tiered::TraceLookupIndex.from_bytes(idx.to_bytes)
    # reloaded.file_count # => 1
    # ```
    class TraceLookupIndex
      # Binary file magic header (`"TIDX"`).
      MAGIC = Bytes[84, 73, 68, 88]

      # Binary serialization format version (`1`).
      VERSION = 1_u16

      # Default hash bucket bit width (`20` bits = 1,048,576 hash buckets).
      DEFAULT_BUCKET_BITS = 20_u8

      # Bit width of the FNV-1a hash bucket space (`8..31`).
      getter bucket_bits : UInt8

      # Interned cold file paths indexed by 0-based file ID.
      getter files : Array(String)

      # Inverted map from hash bucket ID to interned file IDs.
      getter buckets : Hash(UInt32, Array(UInt32))

      @bucket_mask : UInt64
      @file_to_id : Hash(String, UInt32)

      # Creates a new `TraceLookupIndex` with `@bucket_bits` hash precision and
      # optional pre-populated `@files` and `@buckets`.
      def initialize(
        @bucket_bits : UInt8 = DEFAULT_BUCKET_BITS,
        @files : Array(String) = [] of String,
        @buckets : Hash(UInt32, Array(UInt32)) = {} of UInt32 => Array(UInt32),
      )
        raise ArgumentError.new("bucket_bits must be in 8..31, got #{@bucket_bits}") if @bucket_bits < 8_u8 || @bucket_bits > 31_u8
        @bucket_mask = (1_u64 << @bucket_bits.to_i32) - 1_u64
        @file_to_id = Hash(String, UInt32).new(initial_capacity: @files.size)
        @files.each_with_index { |p, idx| @file_to_id[p] = idx.to_u32 }
      end

      # Returns the number of cold files tracked in this index.
      def file_count : Int32
        @files.size
      end

      # Returns the number of populated hash buckets in this index.
      def bucket_count : Int32
        @buckets.size
      end

      # Returns `true` if `path` is already registered in this index.
      def includes_file?(path : String) : Bool
        @file_to_id.has_key?(path)
      end

      # Computes the hash bucket ID for raw `trace_id` bytes.
      @[AlwaysInline]
      def bucket_for(trace_id : Bytes) : UInt32
        (IndexHash.fnv1a_64(trace_id) & @bucket_mask).to_u32
      end

      # Computes the hash bucket ID for a `trace_id` string.
      @[AlwaysInline]
      def bucket_for(trace_id : String) : UInt32
        bucket_for(trace_id.to_slice)
      end

      # Registers `path` and indexes all given `trace_ids` into its hash buckets.
      def add_file(path : String, trace_ids : Enumerable(String)) : Nil
        fid = intern_file(path)
        seen_buckets = Set(UInt32).new
        trace_ids.each do |tid|
          next if tid.empty?
          b = bucket_for(tid)
          next unless seen_buckets.add?(b)
          list = @buckets[b]?
          if list
            list << fid unless list.includes?(fid)
          else
            @buckets[b] = [fid]
          end
        end
      end

      # Registers `path` and indexes every non-null value in `trace_id_col` of `batch`.
      def add_batch(path : String, batch : Arrow::RecordBatch, trace_id_col : String) : Nil
        col_idx = batch.schema.index_of?(trace_id_col)
        return unless col_idx
        col = batch[col_idx]
        fid = intern_file(path)
        sel = batch.selection
        rc = batch.row_count
        seen_buckets = Set(UInt32).new

        rc.times do |i|
          phys = sel ? sel[i].to_i32 : i
          next if col.null?(phys)
          raw_bytes = case col
                      when Arrow::Utf8ViewArray then col.raw_bytes(phys)
                      when Arrow::Int64Array    then col.raw_value(phys).to_s.to_slice
                      when Arrow::UInt64Array   then col.raw_value(phys).to_s.to_slice
                      when Arrow::Int32Array    then col.raw_value(phys).to_s.to_slice
                      else                           next
                      end
          next if raw_bytes.empty?
          b = bucket_for(raw_bytes)
          next unless seen_buckets.add?(b)
          list = @buckets[b]?
          if list
            list << fid unless list.includes?(fid)
          else
            @buckets[b] = [fid]
          end
        end
      end

      # Removes all entries referring to `paths` and compacts internal file IDs.
      # Returns the number of files removed.
      def remove_files(paths : Set(String)) : Int32
        return 0 if paths.empty? || @files.empty?

        old_to_new = Array(UInt32?).new(@files.size, nil)
        new_files = [] of String
        removed = 0

        @files.each_with_index do |p, idx|
          if paths.includes?(p)
            removed += 1
          else
            old_to_new[idx] = new_files.size.to_u32
            new_files << p
          end
        end

        return 0 if removed == 0

        new_buckets = Hash(UInt32, Array(UInt32)).new
        @buckets.each do |b, fids|
          remapped = [] of UInt32
          fids.each do |old_fid|
            if new_fid = old_to_new[old_fid.to_i32]?
              remapped << new_fid
            end
          end
          new_buckets[b] = remapped unless remapped.empty?
        end

        @files = new_files
        @buckets = new_buckets
        @file_to_id.clear
        @files.each_with_index { |p, idx| @file_to_id[p] = idx.to_u32 }
        removed
      end

      # Returns all candidate cold file paths that may contain `trace_id`.
      def lookup(trace_id : String) : Array(String)
        return [] of String if trace_id.empty?
        fids = @buckets[bucket_for(trace_id)]?
        return [] of String unless fids
        fids.map { |fid| @files[fid.to_i32] }
      end

      # Serializes this index into the binary `.tidx` format.
      def to_bytes : Bytes
        io = IO::Memory.new
        io.write(MAGIC)
        io.write_bytes(VERSION, IO::ByteFormat::LittleEndian)
        io.write_byte(@bucket_bits)
        io.write_bytes(@files.size.to_u32, IO::ByteFormat::LittleEndian)
        @files.each do |f|
          fb = f.to_slice
          io.write_bytes(fb.size.to_u32, IO::ByteFormat::LittleEndian)
          io.write(fb) unless fb.empty?
        end
        io.write_bytes(@buckets.size.to_u32, IO::ByteFormat::LittleEndian)
        @buckets.each do |b, fids|
          io.write_bytes(b, IO::ByteFormat::LittleEndian)
          io.write_bytes(fids.size.to_u32, IO::ByteFormat::LittleEndian)
          fids.each { |fid| io.write_bytes(fid, IO::ByteFormat::LittleEndian) }
        end
        io.to_slice
      end

      # Deserializes a `TraceLookupIndex` from binary `.tidx` bytes.
      def self.from_bytes(bytes : Bytes) : TraceLookupIndex
        io = IO::Memory.new(bytes, writable: false)
        magic = Bytes.new(4)
        io.read_fully(magic)
        raise Error.new("Invalid TraceLookupIndex magic header") unless magic == MAGIC

        version = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        raise Error.new("Unsupported TraceLookupIndex version #{version}") unless version == VERSION

        bucket_bits = io.read_byte || raise Error.new("Unexpected EOF reading TraceLookupIndex bucket_bits")
        file_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        files = Array(String).new(file_count)
        file_count.times do
          len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          if len > 0
            buf = Bytes.new(len)
            io.read_fully(buf)
            files << String.new(buf)
          else
            files << ""
          end
        end

        bucket_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        buckets = Hash(UInt32, Array(UInt32)).new(initial_capacity: bucket_count)
        bucket_count.times do
          b = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
          cnt = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          fids = Array(UInt32).new(cnt)
          cnt.times { fids << io.read_bytes(UInt32, IO::ByteFormat::LittleEndian) }
          buckets[b] = fids
        end

        new(bucket_bits, files, buckets)
      end

      # Interns `path` into `@files` and returns its 0-based `UInt32` file ID.
      private def intern_file(path : String) : UInt32
        if existing = @file_to_id[path]?
          return existing
        end
        fid = @files.size.to_u32
        @files << path
        @file_to_id[path] = fid
        fid
      end
    end

    # Manages time-partitioned per-day, per-tenant `.tidx` lookup indexes persisted
    # at `{root}/_trace_index/{tenant_id}/{day_bucket}.tidx` with a bounded LRU cache.
    #
    # ```
    # store = IOStore::MemoryObjectStore.new
    # mgr = QueryFlow::Tiered::TraceIndexManager.new(store, "traces")
    # day = QueryFlow::Tiered::TraceIndexManager.day_bucket_for(1_700_000_000_000_000_000_i64)
    #
    # candidates, indexed = mgr.lookup_candidates("default", "trace-aaa", [day])
    # candidates.empty? # => true
    # indexed.empty?    # => true
    # ```
    class TraceIndexManager
      # Number of nanoseconds in one UTC day (`86_400_000_000_000`).
      DAY_NS = 86_400_000_000_000_i64

      # Backing object store for `.tidx` files.
      getter store : IOStore::ObjectStore

      # Root prefix under which `_trace_index/` objects are stored.
      getter root : String

      @mutex = Sync::Mutex.new
      @cache : LruCache(String, TraceLookupIndex?)
      @reads_count = Atomic(Int64).new(0_i64)
      @cache_hits_count = Atomic(Int64).new(0_i64)

      # Creates a new `TraceIndexManager` storing day indexes under `@root` with
      # an LRU cache bounded to `max_cache_entries`.
      def initialize(
        @store : IOStore::ObjectStore,
        @root : String,
        max_cache_entries : Int32 = 256,
      )
        @cache = LruCache(String, TraceLookupIndex?).new(max_cache_entries)
      end

      # Returns the cumulative number of object-store reads performed for `.tidx` files.
      def reads_count : Int64
        @reads_count.get
      end

      # Returns the cumulative number of `.tidx` LRU cache hits.
      def cache_hits_count : Int64
        @cache_hits_count.get
      end

      # Resets `#reads_count` and `#cache_hits_count` counters to zero.
      def reset_metrics : Nil
        @reads_count.set(0_i64)
        @cache_hits_count.set(0_i64)
      end

      # Computes the integer UTC day bucket (`ts_ns // DAY_NS`) for a nanosecond
      # timestamp, returning `0` when `ts_ns` is `nil`.
      def self.day_bucket_for(ts_ns : Int64?) : Int64
        return 0_i64 unless ts_ns
        ts_ns // DAY_NS
      end

      # Returns the object-store key for `(tenant_id, day_bucket)`.
      def index_path(tenant_id : String, day_bucket : Int64) : String
        StorePaths.join(@root, "_trace_index", tenant_id, "#{day_bucket}.tidx")
      end

      # Returns the object-store key prefix covering all `.tidx` files for `tenant_id`.
      def tenant_prefix(tenant_id : String) : String
        StorePaths.join(@root, "_trace_index", tenant_id) + "/"
      end

      # Loads the `.tidx` index for `(tenant_id, day_bucket)` from cache or object
      # storage, returning `nil` if no index exists for that day.
      def load_day_index(tenant_id : String, day_bucket : Int64, bypass_cache : Bool = false) : TraceLookupIndex?
        path = index_path(tenant_id, day_bucket)
        unless bypass_cache
          found, cached = @cache.fetch_if_present(path)
          if found
            @cache_hits_count.add(1_i64)
            return cached
          end
        end

        @reads_count.add(1_i64)
        raw = @store.get_if_exists(path)
        idx = raw ? TraceLookupIndex.from_bytes(raw) : nil
        @cache.put(path, idx)
        idx
      end

      # Indexes `cold_path` from `batch` into the day bucket's `.tidx` file.
      def index_file(
        tenant_id : String,
        day_bucket : Int64,
        cold_path : String,
        batch : Arrow::RecordBatch,
        trace_id_col : String,
      ) : Nil
        @mutex.synchronize do
          path = index_path(tenant_id, day_bucket)
          idx = if raw = @store.get_if_exists(path)
                  TraceLookupIndex.from_bytes(raw)
                else
                  TraceLookupIndex.new
                end
          idx.add_batch(cold_path, batch, trace_id_col)
          @store.put(path, idx.to_bytes)
          @cache.put(path, idx)
        end
      end

      # Atomically updates a day bucket's `.tidx` after compaction by removing
      # `old_paths` and indexing `new_path`.
      def replace_files(
        tenant_id : String,
        day_bucket : Int64,
        old_paths : Set(String),
        new_path : String,
        batch : Arrow::RecordBatch,
        trace_id_col : String,
      ) : Nil
        @mutex.synchronize do
          path = index_path(tenant_id, day_bucket)
          idx = if raw = @store.get_if_exists(path)
                  TraceLookupIndex.from_bytes(raw)
                else
                  TraceLookupIndex.new
                end
          idx.remove_files(old_paths)
          idx.add_batch(new_path, batch, trace_id_col)
          @store.put(path, idx.to_bytes)
          # Invalidate instead of pinning rebuilt compaction arrays in RAM; lookups reload lazily on demand.
          @cache.delete(path)
        end
      end

      # Removes expired or superseded file paths from the specified day buckets.
      def remove_files(
        tenant_id : String,
        paths : Set(String),
        day_buckets : Array(Int64),
      ) : Nil
        return if paths.empty? || day_buckets.empty?
        @mutex.synchronize do
          day_buckets.uniq.each do |db|
            p = index_path(tenant_id, db)
            raw = @store.get_if_exists(p)
            next unless raw
            idx = TraceLookupIndex.from_bytes(raw)
            if idx.remove_files(paths) > 0
              @store.put(p, idx.to_bytes)
              @cache.delete(p)
            end
          end
        end
      end

      # Deletes all `.tidx` index objects for `tenant_id`.
      def delete_tenant(tenant_id : String) : Int32
        @mutex.synchronize do
          found = StorePaths.list_recursive(@store, tenant_prefix(tenant_id))
          return 0 if found.empty?
          @store.delete_many(found)
          found.each { |p| @cache.delete(p) }
          found.size
        end
      end

      # Resolves candidate cold file paths for `trace_id` across the given `day_buckets`.
      # Returns `{candidate_paths, indexed_paths}` where `indexed_paths` is the set of
      # all cold files tracked in those `.tidx` indexes (so any tracked file NOT in
      # `candidate_paths` can be pruned immediately with ZERO `.cidx` reads, while
      # untracked legacy files fall back safely to `.cidx`).
      def lookup_candidates(
        tenant_id : String,
        trace_id : String,
        day_buckets : Array(Int64),
      ) : {Set(String), Set(String)}
        candidates = Set(String).new
        indexed = Set(String).new

        day_buckets.uniq.each do |db|
          idx = load_day_index(tenant_id, db)
          next unless idx
          idx.files.each { |f| indexed << f }
          idx.lookup(trace_id).each { |f| candidates << f }
        end

        {candidates, indexed}
      end

      # Clears all cached `.tidx` entries from memory.
      def invalidate_cache : Nil
        @cache.clear
      end
    end
  end
end
