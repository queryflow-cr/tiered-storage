require "sync"
require "queryflow-engine"

module QueryFlow
  module Tiered
    # Reference-counted read-only `mmap` backing for immutable local cold files
    # (`.vortex` / `.parquet`). Closes the OS file descriptor immediately after
    # mapping so hundreds of cached cold files consume zero open FDs, and unmaps
    # deterministically when the final reader + cache reference is released.
    #
    # ```
    # if region = QueryFlow::Tiered::MmapRegion.open("/path/to/part-0001.vortex")
    #   begin
    #     bytes = region.to_slice
    #     bytes.size # => region.size
    #   ensure
    #     region.release
    #   end
    # end
    # ```
    class MmapRegion
      # Size of the mapped file in bytes.
      getter size : Int64

      @ptr : Pointer(UInt8)
      @ref_count : Atomic(Int32)
      @unmapped : Atomic(Bool)

      # Opens `full_path`, maps it read-only with `MAP_PRIVATE`, and immediately
      # closes the file descriptor. Returns `nil` if the file is empty, exceeds
      # `Int32::MAX` bytes, fails to map, or on non-Unix platforms.
      def self.open(full_path : String) : MmapRegion?
        {% if flag?(:unix) %}
          file = File.open(full_path, "rb")
          begin
            fsize = file.size.to_i64
            return nil if fsize <= 0_i64 || fsize > Int32::MAX.to_i64
            mapped = LibC.mmap(
              Pointer(Void).null,
              fsize.to_u64,
              LibC::PROT_READ,
              LibC::MAP_PRIVATE,
              file.fd,
              0,
            )
            return nil if mapped == LibC::MAP_FAILED
            new(mapped.as(Pointer(UInt8)), fsize)
          ensure
            file.close unless file.closed?
          end
        {% else %}
          nil
        {% end %}
      end

      # Creates a region wrapping an already-mapped pointer `@ptr` of `@size` bytes
      # with an initial reference count of `1`.
      def initialize(@ptr : Pointer(UInt8), @size : Int64)
        @ref_count = Atomic(Int32).new(1)
        @unmapped = Atomic(Bool).new(false)
      end

      # Atomically increments the reference count and returns `self`.
      def retain : self
        @ref_count.add(1)
        self
      end

      # Atomically decrements the reference count and calls `munmap` once it reaches zero.
      def release : Nil
        if @ref_count.sub(1) == 1
          unmap!
        end
      end

      # Returns `true` if this region has already been unmapped.
      def unmapped? : Bool
        @unmapped.get
      end

      # Returns a zero-copy `Bytes` slice over the mapped address range.
      def to_slice : Bytes
        Bytes.new(@ptr, @size.to_i32)
      end

      # Idempotently unmaps the underlying memory region via `munmap`.
      private def unmap! : Nil
        return if @unmapped.swap(true)
        {% if flag?(:unix) %}
          unless @ptr.null? || @size <= 0_i64
            LibC.munmap(@ptr.as(Pointer(Void)), @size.to_u64)
          end
        {% end %}
      end

      # :nodoc:
      def finalize : Nil
        unmap!
      end
    end

    # Zero-copy read-only `IO::Memory` view over a retained `MmapRegion`.
    # Because it subclasses `IO::Memory`, `Vortex::Reader` and `Parquet::Reader`
    # resolve file size in O(1) without syscalls and perform `seek`/`read_fully`
    # directly against OS page-cache memory.
    #
    # ```
    # if region = QueryFlow::Tiered::MmapRegion.open("/path/to/part-0001.vortex")
    #   io = QueryFlow::Tiered::MmapSliceIO.new(region)
    #   begin
    #     header = Bytes.new(4)
    #     io.read_fully(header)
    #   ensure
    #     io.close
    #   end
    # end
    # ```
    class MmapSliceIO < IO::Memory
      @region : MmapRegion?
      @released : Atomic(Bool)

      # Creates a read-only `IO::Memory` taking ownership of one retained reference
      # to `region`, releasing it when `#close` (or finalization) runs.
      def initialize(region : MmapRegion)
        @region = region
        @released = Atomic(Bool).new(false)
        super(region.to_slice, writable: false)
      end

      # Closes the stream and releases the underlying `MmapRegion` reference.
      def close : Nil
        super
        release_region!
      end

      # Idempotently releases the retained `MmapRegion` reference.
      private def release_region! : Nil
        return if @released.swap(true)
        if r = @region
          @region = nil
          r.release
        end
      end

      # :nodoc:
      def finalize : Nil
        release_region!
      end
    end

    # Bounded thread-safe LRU cache of `MmapRegion` handles for immutable local cold files.
    #
    # ```
    # cache = QueryFlow::Tiered::MmapFileCache.new(max_entries: 128)
    # if region = cache.acquire("part-0001.vortex", "/data/part-0001.vortex")
    #   begin
    #     region.size
    #   ensure
    #     region.release
    #   end
    # end
    # cache.clear
    # ```
    class MmapFileCache
      # Maximum number of mapped regions retained simultaneously in the cache.
      getter max_entries : Int32

      @mutex = Sync::Mutex.new
      @map = Hash(String, MmapRegion).new
      @hits : Int64 = 0_i64
      @misses : Int64 = 0_i64

      # Creates a new cache holding up to `@max_entries` active mappings
      # (use `0` to disable caching while still opening uncached mappings).
      def initialize(@max_entries : Int32 = 256)
        raise ArgumentError.new("max_entries must be >= 0, got #{@max_entries}") if @max_entries < 0
      end

      # Returns the number of currently cached `MmapRegion` entries.
      def size : Int32
        @mutex.synchronize { @map.size }
      end

      # Returns the cumulative number of cache hits.
      def hits : Int64
        @mutex.synchronize { @hits }
      end

      # Returns the cumulative number of cache misses.
      def misses : Int64
        @mutex.synchronize { @misses }
      end

      # Returns the cached file size in bytes for `logical_path`, or `nil` if not cached.
      def size_of?(logical_path : String) : Int64?
        return nil if @max_entries == 0
        @mutex.synchronize do
          @map[logical_path]?.try(&.size)
        end
      end

      # Returns a retained `MmapRegion` owned by the caller (who MUST call `#release`),
      # or `nil` if the file cannot be mmapped (e.g. empty, >2 GiB, or non-Unix).
      # Raises `File::NotFoundError` if `full_path` does not exist.
      def acquire(logical_path : String, full_path : String) : MmapRegion?
        if @max_entries == 0
          return MmapRegion.open(full_path)
        end

        cached = @mutex.synchronize do
          if region = @map[logical_path]?
            @hits += 1_i64
            if @map.size > (@max_entries >> 1)
              @map.delete(logical_path)
              @map[logical_path] = region
            end
            region.retain
          else
            @misses += 1_i64
            nil
          end
        end
        return cached if cached

        opened = MmapRegion.open(full_path)
        return nil unless opened

        evicted = [] of MmapRegion
        result = @mutex.synchronize do
          if existing = @map[logical_path]?
            # Another fiber mapped the same immutable file concurrently
            evicted << opened
            existing.retain
          else
            while @map.size >= @max_entries
              _, old_region = @map.shift
              evicted << old_region
            end
            @map[logical_path] = opened
            opened.retain
          end
        end
        evicted.each(&.release)
        result
      end

      # Removes `logical_path` from the cache and releases the cache's reference.
      def evict(logical_path : String) : Nil
        removed = @mutex.synchronize { @map.delete(logical_path) }
        removed.try(&.release)
      end

      # Evicts all cached mappings and releases their cache-held references.
      def clear : Nil
        removed = @mutex.synchronize do
          vals = @map.values
          @map.clear
          vals
        end
        removed.each(&.release)
      end

      # :nodoc:
      def finalize : Nil
        clear
      end
    end

    # Read-accelerated `IOStore::ObjectStore` adapter wrapping an
    # `IOStore::LocalObjectStore` with a bounded `MmapFileCache` for zero-copy
    # `mmap` cold file scans (`Vortex` / `Parquet`) without open-FD churn.
    #
    # ```
    # local = IOStore::LocalObjectStore.new("/tmp/queryflow-cold")
    # mmap_store = QueryFlow::Tiered::MmapLocalReadStore.new(local, max_entries: 128)
    # mmap_store.put("part-0001.bin", Bytes[1, 2, 3, 4])
    # mmap_store.get_range("part-0001.bin", 1_i64, 2_i64) # => Bytes[2, 3]
    # mmap_store.evict_all
    # ```
    class MmapLocalReadStore
      include IOStore::ObjectStore

      # Underlying local filesystem object store.
      getter local : IOStore::LocalObjectStore

      # Bounded LRU cache of active `MmapRegion` mappings.
      getter cache : MmapFileCache

      # Wraps `@local` with an `MmapFileCache` sized to `max_entries`.
      def initialize(@local : IOStore::LocalObjectStore, max_entries : Int32 = 256)
        @cache = MmapFileCache.new(max_entries)
      end

      # Opens a read-only `IO` for `path`, returning a zero-copy `MmapSliceIO` when
      # the file can be mmapped or falling back to `@local.open_read_io`.
      def open_read_io(path : String) : IO
        full = @local.resolve(path)
        region = begin
          @cache.acquire(path, full)
        rescue File::NotFoundError
          raise IOStore::NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
        end

        if r = region
          MmapSliceIO.new(r)
        else
          @local.open_read_io(path)
        end
      end

      # Opens a read-only `IO` for `path`, yields it to the block, and closes it on return.
      def open_read(path : String, &)
        io = open_read_io(path)
        begin
          yield io
        ensure
          io.close
        end
      end

      # Returns the byte size of `path`, serving from the mmap cache when present.
      def head_size(path : String) : Int64
        if sz = @cache.size_of?(path)
          return sz
        end
        @local.head_size(path)
      end

      # Reads `length` bytes starting at `offset` from `path`, serving directly from
      # the mmap cache when available.
      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        return Bytes.empty if length <= 0_i64
        full = @local.resolve(path)
        region = begin
          @cache.acquire(path, full)
        rescue File::NotFoundError
          raise IOStore::NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
        end

        if r = region
          begin
            slice = r.to_slice
            total = slice.size.to_i64
            start = offset < 0_i64 ? 0_i64 : offset
            return Bytes.empty if start >= total
            actual_len = Math.min(Math.min(length, total - start), Int32::MAX.to_i64).to_i32
            result = Bytes.new(actual_len)
            slice[start.to_i32, actual_len].copy_to(result)
            result
          ensure
            r.release
          end
        else
          @local.get_range(path, offset, length)
        end
      end

      # Reads and returns the full contents of `path` from the underlying local store.
      def get(path : String) : Bytes
        @local.get(path)
      end

      # Reads and returns the full contents of `path`, or `nil` if it does not exist.
      def get_if_exists(path : String) : Bytes?
        @local.get_if_exists(path)
      end

      # Evicts any cached mapping for `path` and writes `data` to the underlying local store.
      def put(path : String, data : Bytes) : Nil
        @cache.evict(path)
        @local.put(path, data)
      end

      # Atomically writes `data` to `path` only if it does not already exist.
      def put_if_absent(path : String, data : Bytes) : Bool
        @local.put_if_absent(path, data)
      end

      # Lists object keys under `prefix` from the underlying local store.
      def list(prefix : String = "") : Array(String)
        @local.list(prefix)
      end

      # Returns `true` if `path` exists in the underlying local store.
      def exists?(path : String) : Bool
        @local.exists?(path)
      end

      # Evicts any cached mapping for `path` and deletes it from the underlying local store.
      def delete(path : String) : Nil
        @cache.evict(path)
        @local.delete(path)
      end

      # Evicts cached mappings for all `paths` and deletes them from the underlying local store.
      def delete_many(paths : Array(String)) : Int32
        paths.each { |p| @cache.evict(p) }
        @local.delete_many(paths)
      end

      # Evicts `path` from the mmap cache.
      def evict(path : String) : Nil
        @cache.evict(path)
      end

      # Evicts all entries from the mmap cache.
      def evict_all : Nil
        @cache.clear
      end
    end
  end
end
