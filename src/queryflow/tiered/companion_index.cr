require "queryflow-bloom"
require "arrow-parquet"
require "queryflow-search"

module QueryFlow
  module Tiered
    # Pure-Crystal FNV-1a 64-bit + SplitMix64 hashing primitives used by
    # `BloomFilter` and `TrigramIndex`.
    #
    # ```
    # h = QueryFlow::Tiered::IndexHash.fnv1a_64("trace-123".to_slice)
    # mixed = QueryFlow::Tiered::IndexHash.splitmix64(h)
    # ```
    module IndexHash
      extend self

      # 64-bit FNV-1a offset basis (`0xcbf29ce484222325`).
      FNV_OFFSET_BASIS = 0xcbf29ce484222325_u64

      # 64-bit FNV-1a prime (`0x00000100000001b3`).
      FNV_PRIME = 0x00000100000001b3_u64

      # Computes the 64-bit FNV-1a hash of `len` bytes starting at `ptr`.
      @[AlwaysInline]
      def fnv1a_64_ptr(ptr : Pointer(UInt8), len : Int32) : UInt64
        h = FNV_OFFSET_BASIS
        i = 0
        while i < len
          h ^= ptr[i].to_u64
          h &*= FNV_PRIME
          i += 1
        end
        h
      end

      # Computes the 64-bit FNV-1a hash of `bytes`.
      @[AlwaysInline]
      def fnv1a_64(bytes : Bytes) : UInt64
        fnv1a_64_ptr(bytes.to_unsafe, bytes.size)
      end

      # Fast 64-bit word-at-a-time hash for exact-match deduplication cache probing.
      @[AlwaysInline]
      def fast_hash64(ptr : Pointer(UInt8), len : Int32) : UInt64
        h = FNV_OFFSET_BASIS ^ (len.to_u64 &* 0x9e3779b97f4a7c15_u64)
        i = 0
        limit8 = len - 8
        while i <= limit8
          word = 0_u64
          Intrinsics.memcpy(pointerof(word).as(Void*), (ptr + i).as(Void*), 8_u64, false)
          h ^= word
          h &*= 0xbf58476d1ce4e5b9_u64
          h ^= h >> 27
          i += 8
        end
        while i < len
          h ^= ptr[i].to_u64
          h &*= FNV_PRIME
          i += 1
        end
        h ^ (h >> 31)
      end

      # Computes the 64-bit FNV-1a hash of a 3-byte trigram `(b0, b1, b2)`.
      @[AlwaysInline]
      def fnv1a_trigram(b0 : UInt8, b1 : UInt8, b2 : UInt8) : UInt64
        h = FNV_OFFSET_BASIS
        h ^= b0.to_u64
        h &*= FNV_PRIME
        h ^= b1.to_u64
        h &*= FNV_PRIME
        h ^= b2.to_u64
        h &*= FNV_PRIME
        h
      end

      # Applies one SplitMix64 finalizer round to `x` to derive an independent hash.
      @[AlwaysInline]
      def splitmix64(x : UInt64) : UInt64
        z = x &+ 0x9e3779b97f4a7c15_u64
        z = (z ^ (z >> 30)) &* 0xbf58476d1ce4e5b9_u64
        z = (z ^ (z >> 27)) &* 0x94d049bb133111eb_u64
        z ^ (z >> 31)
      end
    end

    # Pure-Crystal FNV-1a + SplitMix64 double-hashing Bloom filter for fast
    # equality pruning on high-cardinality columns (e.g. `trace_id`, `span_id`, `user_id`).
    #
    # ```
    # bf = QueryFlow::Tiered::BloomFilter.for_items(100)
    # bf.add("trace-aaa-111")
    # bf.might_contain?("trace-aaa-111") # => true
    # bf.might_contain?("trace-zzz-999") # => false
    # ```
    class BloomFilter
      # Default bit budget per expected item (`10` bits, ~1% false-positive rate).
      DEFAULT_BITS_PER_ITEM = 10

      # Default number of double-hashing probe positions per item (`7`).
      DEFAULT_NUM_HASHES = 7_u8

      # Minimum bitset size in bits (`64`).
      MIN_BITS = 64

      # Total number of bits in the filter bitset.
      getter bit_count : Int32

      # Number of hash probes performed per insert and lookup.
      getter num_hashes : UInt8

      # Underlying bitset byte buffer.
      getter bits : Bytes
      @m : UInt64
      @recip : UInt128
      @is_pow2 : Bool
      @mask : UInt64

      # Allocates an empty `BloomFilter` sized for `expected_items`.
      def self.for_items(
        expected_items : Int32,
        bits_per_item : Int32 = DEFAULT_BITS_PER_ITEM,
        num_hashes : UInt8 = DEFAULT_NUM_HASHES,
      ) : BloomFilter
        raw_bits = Math.max(MIN_BITS, expected_items * bits_per_item)
        byte_len = (raw_bits + 7) // 8
        bit_count = byte_len * 8
        new(bit_count, num_hashes, Bytes.new(byte_len, 0_u8))
      end

      # Creates a `BloomFilter` from an explicit `@bit_count`, `@num_hashes`, and `@bits` buffer.
      def initialize(@bit_count : Int32, @num_hashes : UInt8, @bits : Bytes)
        raise ArgumentError.new("bit_count must be > 0") if @bit_count <= 0
        raise ArgumentError.new("num_hashes must be > 0") if @num_hashes == 0_u8
        expected_bytes = (@bit_count + 7) // 8
        if @bits.size != expected_bytes
          raise ArgumentError.new("BloomFilter bits size mismatch: expected #{expected_bytes}, got #{@bits.size}")
        end
        @m = @bit_count.to_u64
        @is_pow2 = (@m & (@m - 1_u64)) == 0_u64
        @mask = @m - 1_u64
        @recip = @m > 1_u64 ? ((1_u128 << 64) // @m.to_u128) : 0_u128
      end

      # Fast modulo reduction `h % @bit_count` using bitmasking for powers of two or reciprocal multiplication.
      @[AlwaysInline]
      private def reduce_mod(h : UInt64) : Int32
        if @is_pow2
          (h & @mask).to_i32
        else
          q = ((h.to_u128 * @recip) >> 64).to_u64
          rem = h &- (q &* @m)
          rem &-= @m if rem >= @m
          rem.to_i32
        end
      end

      # Inserts `len` raw bytes starting at `ptr` into the Bloom filter.
      @[AlwaysInline]
      def add_ptr(ptr : Pointer(UInt8), len : Int32) : Nil
        h1 = IndexHash.fnv1a_64_ptr(ptr, len)
        h2 = IndexHash.splitmix64(h1) | 1_u64
        bits_ptr = @bits.to_unsafe
        h = h1
        k = @num_hashes
        i = 0_u8
        while i < k
          pos = reduce_mod(h)
          bits_ptr[pos >> 3] |= (1_u8 << (pos & 7))
          h &+= h2
          i += 1_u8
        end
      end

      # Inserts a raw byte slice into the Bloom filter.
      def add(value : Bytes) : Nil
        add_ptr(value.to_unsafe, value.size)
      end

      # Inserts a string's UTF-8 bytes into the Bloom filter.
      def add(value : String) : Nil
        add_ptr(value.to_unsafe, value.bytesize)
      end

      # Returns `false` if `value` is definitely absent; `true` if it might be present.
      def might_contain?(value : Bytes) : Bool
        h1 = IndexHash.fnv1a_64_ptr(value.to_unsafe, value.size)
        h2 = IndexHash.splitmix64(h1) | 1_u64
        bits_ptr = @bits.to_unsafe
        h = h1
        k = @num_hashes
        i = 0_u8
        while i < k
          pos = reduce_mod(h)
          return false if (bits_ptr[pos >> 3] & (1_u8 << (pos & 7))) == 0_u8
          h &+= h2
          i += 1_u8
        end
        true
      end

      # Returns `false` if `value` is definitely absent; `true` if it might be present.
      def might_contain?(value : String) : Bool
        might_contain?(value.to_slice)
      end

      # Serializes this Bloom filter in little-endian binary format to `io`.
      def write_to(io : IO) : Nil
        io.write_bytes(@bit_count.to_u32, IO::ByteFormat::LittleEndian)
        io.write_byte(@num_hashes)
        io.write_bytes(@bits.size.to_u32, IO::ByteFormat::LittleEndian)
        io.write(@bits)
      end

      # Deserializes a `BloomFilter` written by `#write_to` from `io`.
      def self.read_from(io : IO) : BloomFilter
        bit_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        num_hashes = io.read_byte || raise Error.new("Unexpected EOF reading BloomFilter num_hashes")
        byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        bits = Bytes.new(byte_len)
        io.read_fully(bits) if byte_len > 0
        new(bit_count, num_hashes, bits)
      end
    end

    # Adaptive power-of-2 bitset (8 KiB .. 128 KiB) indexing lowercase 3-byte
    # trigrams for skipping cold Parquet/Vortex files on substring, LIKE, and FTS predicates.
    #
    # ```
    # ti = QueryFlow::Tiered::TrigramIndex.for_rows(1_000)
    # ti.add_text("Connection timeout on upstream gateway")
    # ti.might_contain?("TIMEOUT")  # => true
    # ti.might_contain?("deadlock") # => false
    # ```
    class TrigramIndex
      # Default bitset size in bits (`65_536` bits = 8 KiB).
      BIT_COUNT = 65_536

      # Default bitset size in bytes (`8_192` bytes = 8 KiB).
      BYTE_COUNT = BIT_COUNT // 8

      # Minimum supported bitset size in bytes (`64`).
      MIN_BYTE_COUNT = 64

      # Maximum adaptive bitset size in bytes (`131_072` bytes = 128 KiB / 1 Mbit).
      MAX_BYTE_COUNT = 131_072

      # Bitmask corresponding to `BIT_COUNT` (`0xFFFF`).
      BIT_MASK = 0xFFFF_u64

      # Underlying power-of-2 bitset byte buffer.
      getter bits : Bytes

      # Total number of bits in `@bits`.
      getter bit_count : Int32
      @bit_mask : UInt64

      # Allocates an empty `TrigramIndex` adaptively sized for `row_count` (8 KiB to 128 KiB).
      def self.for_rows(row_count : Int32) : TrigramIndex
        byte_len = if row_count <= 2_000
                     BYTE_COUNT # 8 KiB (64 Kbit)
                   elsif row_count <= 16_000
                     32_768 # 32 KiB (256 Kbit)
                   elsif row_count <= 65_536
                     65_536 # 64 KiB (512 Kbit)
                   else
                     MAX_BYTE_COUNT # 128 KiB (1 Mbit)
                   end
        new(Bytes.new(byte_len, 0_u8))
      end

      # Creates a `TrigramIndex` backed by `@bits` (must be a power-of-2 byte size >= `MIN_BYTE_COUNT`).
      def initialize(@bits : Bytes = Bytes.new(BYTE_COUNT, 0_u8))
        sz = @bits.size
        if sz < MIN_BYTE_COUNT || (sz & (sz - 1)) != 0
          raise ArgumentError.new("TrigramIndex requires a power-of-2 byte size >= #{MIN_BYTE_COUNT}, got #{sz}")
        end
        @bit_count = sz * 8
        @bit_mask = (@bit_count - 1).to_u64
      end

      # Indexes all lowercase 3-byte trigrams from `text`.
      def add_text(text : String) : Nil
        add_utf8_ptr(text.to_unsafe, text.bytesize)
      end

      # Indexes all ASCII-lowercased 3-byte trigrams from raw `bytes`.
      def add_bytes(bytes : Bytes) : Nil
        add_bytes_ptr(bytes.to_unsafe, bytes.size)
      end

      # Zero-allocation ASCII fast path for UTF-8 text; falls back to full Unicode
      # `.downcase` only if a non-ASCII byte (>= 0x80) is encountered.
      @[AlwaysInline]
      def add_utf8_ptr(ptr : Pointer(UInt8), size : Int32) : Nil
        return if size < 3
        has_non_ascii = false
        i = 0
        while i < size
          if ptr[i] >= 0x80_u8
            has_non_ascii = true
            break
          end
          i += 1
        end
        if has_non_ascii
          lower = String.new(Bytes.new(ptr, size)).downcase
          add_bytes_ptr(lower.to_unsafe, lower.bytesize)
        else
          add_bytes_ptr(ptr, size)
        end
      end

      # Indexes all ASCII-lowercased 3-byte trigrams in `size` bytes starting at `ptr`.
      def add_bytes_ptr(ptr : Pointer(UInt8), size : Int32) : Nil
        return if size < 3
        bits_ptr = @bits.to_unsafe
        mask = @bit_mask
        b0 = ascii_lower(ptr[0])
        b1 = ascii_lower(ptr[1])
        i = 2
        while i < size
          b2 = ascii_lower(ptr[i])
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          p1 = (h1 & mask).to_i32
          p2 = (h2 & mask).to_i32
          bits_ptr[p1 >> 3] |= (1_u8 << (p1 & 7))
          bits_ptr[p2 >> 3] |= (1_u8 << (p2 & 7))
          b0 = b1
          b1 = b2
          i += 1
        end
      end

      # Pre-computes `{h1, h2}` trigram hash pairs for `substring` so repeated probes
      # across many cold files avoid redundant downcasing and hashing.
      def self.precompute_hashes(substring : String) : Array({UInt64, UInt64})
        bytes = substring.downcase.to_slice
        return [] of {UInt64, UInt64} if bytes.size < 3
        limit = bytes.size - 2
        out = Array({UInt64, UInt64}).new(limit)
        i = 0
        while i < limit
          b0 = bytes[i]
          b1 = bytes[i + 1]
          b2 = bytes[i + 2]
          b0 = (b0 >= 65_u8 && b0 <= 90_u8) ? (b0 + 32_u8) : b0
          b1 = (b1 >= 65_u8 && b1 <= 90_u8) ? (b1 + 32_u8) : b1
          b2 = (b2 >= 65_u8 && b2 <= 90_u8) ? (b2 + 32_u8) : b2
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          out << {h1, h2}
          i += 1
        end
        out
      end

      # Probes pre-computed trigram hash pairs (from `.precompute_hashes`), returning
      # `false` if any trigram bit is unset.
      @[AlwaysInline]
      def might_contain_hashes?(hashes : Array({UInt64, UInt64})) : Bool
        return true if hashes.empty?
        bits_ptr = @bits.to_unsafe
        mask = @bit_mask
        i = 0
        len = hashes.size
        while i < len
          h1, h2 = hashes[i]
          p1 = (h1 & mask).to_i32
          return false if (bits_ptr[p1 >> 3] & (1_u8 << (p1 & 7))) == 0_u8
          p2 = (h2 & mask).to_i32
          return false if (bits_ptr[p2 >> 3] & (1_u8 << (p2 & 7))) == 0_u8
          i += 1
        end
        true
      end

      # Returns `false` if `substring` (case-insensitive) is provably absent from all
      # indexed text, or `true` if it might appear (always `true` when `< 3` bytes).
      def might_contain?(substring : String) : Bool
        bytes = substring.downcase.to_slice
        return true if bytes.size < 3
        limit = bytes.size - 2
        i = 0
        while i < limit
          b0 = ascii_lower(bytes[i])
          b1 = ascii_lower(bytes[i + 1])
          b2 = ascii_lower(bytes[i + 2])
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          return false unless bit_set?((h1 & @bit_mask).to_i32)
          return false unless bit_set?((h2 & @bit_mask).to_i32)
          i += 1
        end
        true
      end

      # Serializes this trigram bitset in little-endian binary format to `io`.
      def write_to(io : IO) : Nil
        io.write_bytes(@bits.size.to_u32, IO::ByteFormat::LittleEndian)
        io.write(@bits)
      end

      # Deserializes a `TrigramIndex` written by `#write_to` from `io`.
      def self.read_from(io : IO) : TrigramIndex
        byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        bits = Bytes.new(byte_len)
        io.read_fully(bits) if byte_len > 0
        new(bits)
      end

      # Lowercases an ASCII uppercase byte `'A'..'Z'`, leaving all other bytes unchanged.
      @[AlwaysInline]
      private def ascii_lower(b : UInt8) : UInt8
        (b >= 65_u8 && b <= 90_u8) ? (b + 32_u8) : b
      end

      # Sets the bit at 0-based bit index `pos` in `@bits`.
      @[AlwaysInline]
      private def set_bit(pos : Int32) : Nil
        @bits[pos >> 3] |= (1_u8 << (pos & 7))
      end

      # Returns `true` if the bit at 0-based bit index `pos` in `@bits` is set.
      @[AlwaysInline]
      private def bit_set?(pos : Int32) : Bool
        (@bits[pos >> 3] & (1_u8 << (pos & 7))) != 0_u8
      end
    end

    # Co-located per-cold-file skip index serialized alongside each `.vortex` or `.parquet`
    # file as a `.cidx` sidecar and deleted atomically with its data file.
    #
    # Format versions:
    # - v1 / v2: Legacy FNV-1a double-hashing `BloomFilter` + adaptive `TrigramIndex`.
    # - v3 (`FORMAT_VERSION_V3`): Cache-line-aligned branchless NEON `SplitBlockBloomFilter`
    #   (XXH64) + optional legacy `BloomFilter` + adaptive `TrigramIndex`.
    # - v4 (`FORMAT_VERSION_V4`): File-level SBBF + per-chunk SBBFs aligned 1-to-1 with
    #   Vortex `chunk_rows` boundaries (`chunk_size`, `num_chunks`, `chunk_sbbfs`) when
    #   `num_chunks > 1`, plus optional legacy `BloomFilter` and adaptive `TrigramIndex`.
    #
    # ```
    # cidx = QueryFlow::Tiered::CompanionIndex.build(
    #   batch,
    #   bloom_cols: ["trace_id"],
    #   trigram_cols: ["body"],
    #   time_col: "ts",
    # )
    # cidx.bloom_might_contain?("trace_id", "trace-aaa-111") # => true
    # cidx.trigram_might_contain?("body", "timeout")         # => true
    #
    # restored = QueryFlow::Tiered::CompanionIndex.from_bytes(cidx.to_bytes)
    # restored.row_count # => batch.row_count
    # ```
    class CompanionIndex
      # Alias for `QueryFlow::Tiered::BloomFilter` retained for backwards compatibility.
      alias BloomFilter = QueryFlow::Tiered::BloomFilter

      # Binary file magic header (`"CIDX"`).
      MAGIC = Bytes[67, 73, 68, 88]

      # Legacy `.cidx` format version 1 (FNV-1a `BloomFilter` + 8 KiB `TrigramIndex`).
      FORMAT_VERSION_V1 = 1_u16

      # Legacy `.cidx` format version 2 (FNV-1a `BloomFilter` + adaptive `TrigramIndex`).
      FORMAT_VERSION_V2 = 2_u16

      # `.cidx` format version 3 (file-level XXH64 `SplitBlockBloomFilter` + adaptive `TrigramIndex`).
      FORMAT_VERSION_V3 = 3_u16

      # `.cidx` format version 4 (file-level + per-chunk XXH64 `SplitBlockBloomFilter`s).
      FORMAT_VERSION_V4 = 4_u16

      # Default `.cidx` wire format version (`FORMAT_VERSION_V4`).
      VERSION = FORMAT_VERSION_V4

      # Default target false-positive probability for `SplitBlockBloomFilter`s (`0.01`).
      DEFAULT_SBBF_FPP = 0.01

      # Default Vortex chunk alignment row count for v4 per-chunk SBBFs (`65_536`).
      DEFAULT_CHUNK_SIZE = 65_536

      # Column value hashing kind recorded per SBBF column in `.cidx` v3/v4 so numeric
      # query literals (e.g. Int64 literal against Int32 column) hash with exact width
      # compatibility and zero false negatives.
      enum SbbfValueKind : UInt8
        # Raw UTF-8 or binary byte slices (`Utf8ViewArray`, `BinaryViewArray`).
        Bytes = 0_u8
        # Signed 64-bit integer values (`Int64Array`).
        Int64 = 1_u8
        # Signed 32-bit (and narrower signed) integer values (`Int32Array`, `Int16Array`, `Int8Array`).
        Int32 = 2_u8
        # Unsigned 64-bit integer values (`UInt64Array`).
        Uint64 = 3_u8
        # Unsigned 32-bit (and narrower unsigned) integer values (`UInt32Array`, `UInt16Array`, `UInt8Array`).
        Uint32 = 4_u8
        # 64-bit IEEE floating-point values (`Float64Array`).
        Float64 = 5_u8
        # 32-bit IEEE floating-point values (`Float32Array`).
        Float32 = 6_u8
        # Boolean values (`BooleanArray`).
        Bool = 7_u8
        # Fallback or unsupported column type (probed conservatively).
        Unknown = 255_u8

        # Infers the canonical SBBF value hashing kind for an `Arrow::ColumnArray`.
        def self.for_column(col : Arrow::ColumnArray) : SbbfValueKind
          case col
          when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
            Bytes
          when Arrow::Int64Array
            Int64
          when Arrow::Int32Array, Arrow::Int16Array, Arrow::Int8Array
            Int32
          when Arrow::UInt64Array
            Uint64
          when Arrow::UInt32Array, Arrow::UInt16Array, Arrow::UInt8Array
            Uint32
          when Arrow::Float64Array
            Float64
          when Arrow::Float32Array
            Float32
          when Arrow::BooleanArray
            Bool
          when Arrow::ConstantArray
            for_column(col.value)
          when Arrow::DictionaryArray
            for_column(col.values)
          else
            Unknown
          end
        end
      end

      # Name of the timestamp column summarized by `#min_time_ns` and `#max_time_ns`.
      getter time_column : String?

      # Minimum timestamp in nanoseconds across all non-null rows in the cold file.
      property min_time_ns : Int64?

      # Maximum timestamp in nanoseconds across all non-null rows in the cold file.
      property max_time_ns : Int64?

      # Total logical row count in the associated cold data file.
      getter row_count : Int64

      # Size of the associated cold data file in bytes.
      property file_size_bytes : Int64

      # File-level cache-line-aligned XXH64 `SplitBlockBloomFilter`s keyed by column name.
      getter sbbf_filters : Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter)

      # Recorded `SbbfValueKind` for each column in `#sbbf_filters`.
      getter sbbf_kinds : Hash(String, SbbfValueKind)

      # Legacy FNV-1a double-hashing `BloomFilter`s keyed by column name (v1/v2 sidecars).
      getter bloom_filters : Hash(String, BloomFilter)

      # Adaptive `TrigramIndex` skip bitsets keyed by column name.
      getter trigram_indexes : Hash(String, TrigramIndex)

      # Row count per chunk used to partition `#chunk_sbbfs` (`0` when not chunked).
      getter chunk_size : Int32

      # Number of chunks covered by `#chunk_sbbfs` (`0` when not chunked).
      getter num_chunks : Int32

      # Per-chunk `SplitBlockBloomFilter` arrays keyed by column name (v4 sidecars).
      getter chunk_sbbfs : Hash(String, Array(QueryFlow::Bloom::SplitBlockBloomFilter))

      # Creates a `CompanionIndex` directly from pre-built filter maps and metadata.
      # Prefer `.build` to construct from an `Arrow::RecordBatch`.
      def initialize(
        @time_column : String? = nil,
        @min_time_ns : Int64? = nil,
        @max_time_ns : Int64? = nil,
        @row_count : Int64 = 0_i64,
        @file_size_bytes : Int64 = 0_i64,
        @bloom_filters : Hash(String, BloomFilter) = {} of String => BloomFilter,
        @trigram_indexes : Hash(String, TrigramIndex) = {} of String => TrigramIndex,
        @sbbf_filters : Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter) = {} of String => QueryFlow::Bloom::SplitBlockBloomFilter,
        @sbbf_kinds : Hash(String, SbbfValueKind) = {} of String => SbbfValueKind,
        @chunk_size : Int32 = 0,
        @num_chunks : Int32 = 0,
        @chunk_sbbfs : Hash(String, Array(QueryFlow::Bloom::SplitBlockBloomFilter)) = {} of String => Array(QueryFlow::Bloom::SplitBlockBloomFilter),
      )
      end

      # Returns `true` when this `.cidx` carries per-chunk v4 SBBF filters across multiple chunks.
      def has_chunk_sbbfs? : Bool
        @num_chunks > 1 && !@chunk_sbbfs.empty?
      end

      # Verifies exact 1-to-1 chunk boundary alignment between this `.cidx` v4 index
      # and a Vortex file's `chunk_ranges` before applying per-chunk SBBF pruning.
      def matches_chunk_layout?(chunk_ranges : Array({Int64, Int64})) : Bool
        return false unless has_chunk_sbbfs?
        return false unless @chunk_size > 0 && chunk_ranges.size == @num_chunks
        cs = @chunk_size.to_i64
        rc = @row_count
        ci = 0
        while ci < @num_chunks
          expected_start = ci.to_i64 * cs
          expected_end = Math.min(expected_start + cs, rc)
          rs, re = chunk_ranges[ci]
          return false unless rs == expected_start && re == expected_end
          ci += 1
        end
        true
      end

      # Returns chunk indices in `0...@num_chunks` where ALL conjunctive Bloom
      # predicates in `filter` might match, or `nil` if this index has no per-chunk
      # SBBFs (v1/v2/v3 or single-chunk file) or if `filter` has no evaluable Bloom
      # predicates against `@chunk_sbbfs`.
      def matching_chunks(filter : CompanionIndexFilter) : Array(Int32)?
        filter.matching_chunks(self)
      end

      # Direct-mapped cache entry for deduplicating repeated string slices during trigram indexing.
      private struct CachedTrigramSlice
        # Pointer to the cached string's bytes inside the pinned `Utf8ViewArray` buffer.
        property ptr : Pointer(UInt8)
        # Byte length of the cached string (`-1` denotes an empty cache slot).
        property len : Int32
        # Pre-computed `IndexHash.fast_hash64` digest of the cached slice.
        property hash : UInt64

        # Creates a new `CachedTrigramSlice` cache entry.
        def initialize(@ptr : Pointer(UInt8) = Pointer(UInt8).null, @len : Int32 = -1, @hash : UInt64 = 0_u64)
        end
      end

      # Builds a v4 `CompanionIndex` over `batch` using cache-line-aligned XXH64
      # `SplitBlockBloomFilter`s (file-level + per-chunk when `row_count > chunk_size > 0`)
      # for `bloom_cols`, adaptive `TrigramIndex`es for `trigram_cols`, and optional
      # timestamp min/max bounds for `time_col`.
      def self.build(
        batch : Arrow::RecordBatch,
        bloom_cols : Array(String),
        trigram_cols : Array(String),
        time_col : String?,
        file_size_bytes : Int64 = 0_i64,
        precomputed_min_time_ns : Int64? = nil,
        precomputed_max_time_ns : Int64? = nil,
        has_precomputed_time_bounds : Bool = false,
        sbbf_fpp : Float64 = DEFAULT_SBBF_FPP,
        chunk_size : Int32 = DEFAULT_CHUNK_SIZE,
      ) : CompanionIndex
        schema = batch.schema
        sel = batch.selection
        row_count = batch.row_count

        min_time : Int64? = precomputed_min_time_ns
        max_time : Int64? = precomputed_max_time_ns

        if !has_precomputed_time_bounds && (tc = time_col)
          if tc_idx = schema.index_of?(tc)
            col = batch[tc_idx]
            has_nulls = !col.validity.nil? && col.null_count > 0
            case col
            when Arrow::Int64Array
              ptr = col.values_ptr
              if sel.nil? && !has_nulls
                if row_count > 0
                  mn = ptr[0]
                  mx = mn
                  i = 1
                  while i < row_count
                    v = ptr[i]
                    if v < mn
                      mn = v
                    elsif v > mx
                      mx = v
                    end
                    i += 1
                  end
                  min_time = mn
                  max_time = mx
                end
              else
                row_count.times do |i|
                  phys = sel ? sel[i].to_i32 : i
                  next if has_nulls && col.null?(phys)
                  v = ptr[phys]
                  min_time = v if min_time.nil? || v < min_time
                  max_time = v if max_time.nil? || v > max_time
                end
              end
            when Arrow::Int32Array
              ptr = col.values_ptr
              if sel.nil? && !has_nulls
                if row_count > 0
                  mn = ptr[0].to_i64
                  mx = mn
                  i = 1
                  while i < row_count
                    v = ptr[i].to_i64
                    if v < mn
                      mn = v
                    elsif v > mx
                      mx = v
                    end
                    i += 1
                  end
                  min_time = mn
                  max_time = mx
                end
              else
                row_count.times do |i|
                  phys = sel ? sel[i].to_i32 : i
                  next if has_nulls && col.null?(phys)
                  v = ptr[phys].to_i64
                  min_time = v if min_time.nil? || v < min_time
                  max_time = v if max_time.nil? || v > max_time
                end
              end
            end
          end
        end

        effective_chunk_size = chunk_size > 0 ? chunk_size : 0
        num_chunks = if effective_chunk_size > 0 && row_count > 0
                       (row_count + effective_chunk_size - 1) // effective_chunk_size
                     else
                       0
                     end
        build_chunks = num_chunks > 1

        sbbfs = Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter).new(initial_capacity: bloom_cols.size)
        sbbf_kinds = Hash(String, SbbfValueKind).new(initial_capacity: bloom_cols.size)
        chunk_sbbfs = if build_chunks
                        Hash(String, Array(QueryFlow::Bloom::SplitBlockBloomFilter)).new(initial_capacity: bloom_cols.size)
                      else
                        {} of String => Array(QueryFlow::Bloom::SplitBlockBloomFilter)
                      end
        ndv = Math.max(row_count.to_i64, 64_i64)
        bloom_cols.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          col = batch[col_idx]
          kind = SbbfValueKind.for_column(col)
          next if kind.unknown?
          sbbf = QueryFlow::Bloom::SplitBlockBloomFilter.for_expected_ndv(ndv, sbbf_fpp)
          if build_chunks
            c_filters = Array(QueryFlow::Bloom::SplitBlockBloomFilter).new(num_chunks)
            num_chunks.times do |ci|
              c_start = ci * effective_chunk_size
              c_end = Math.min(c_start + effective_chunk_size, row_count)
              c_ndv = Math.max((c_end - c_start).to_i64, 64_i64)
              c_sbbf = QueryFlow::Bloom::SplitBlockBloomFilter.for_expected_ndv(c_ndv, sbbf_fpp)
              insert_column_range_dual(sbbf, c_sbbf, col, sel, c_start, c_end)
              c_filters << c_sbbf
            end
            chunk_sbbfs[col_name] = c_filters
          else
            sbbf.insert_column(col, sel)
          end
          sbbfs[col_name] = sbbf
          sbbf_kinds[col_name] = kind
        end

        trigrams = Hash(String, TrigramIndex).new(initial_capacity: trigram_cols.size)
        trigram_cols.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          col = batch[col_idx]
          next unless col.is_a?(Arrow::Utf8ViewArray)
          ti = TrigramIndex.for_rows(row_count)
          has_nulls = !col.validity.nil? && col.null_count > 0
          vptr = col.views_ptr
          buf_ptrs = col.data_buffers.map(&.data_ptr)
          bptrs = buf_ptrs.to_unsafe

          # Exact-match direct-mapped cache of already-indexed slices (pinned in Utf8ViewArray
          # buffers for the duration of this loop) to avoid redundant trigram hashing on
          # repeated log templates with zero false negatives.
          seen = StaticArray(CachedTrigramSlice, 256).new { CachedTrigramSlice.new }
          seen_ptr = seen.to_unsafe

          if sel.nil? && !has_nulls
            i = 0
            while i < row_count
              vp = vptr + i
              slen = vp.value.length
              if slen >= 3
                src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                h = IndexHash.fast_hash64(src, slen)
                slot = seen_ptr + (h & 255_u64)
                if slot.value.len == slen && slot.value.hash == h &&
                   (slot.value.ptr == src || Arrow::AlignedLibC.memcmp(slot.value.ptr.as(Void*), src.as(Void*), slen.to_u64) == 0)
                  # Exact byte match already indexed in `ti`
                else
                  slot.value = CachedTrigramSlice.new(src, slen, h)
                  ti.add_utf8_ptr(src, slen)
                end
              end
              i += 1
            end
          else
            row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              next if has_nulls && col.null?(phys)
              vp = vptr + phys
              slen = vp.value.length
              next if slen < 3
              src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                      vp.as(Pointer(UInt8)) + 4
                    else
                      bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                    end
              h = IndexHash.fast_hash64(src, slen)
              slot = seen_ptr + (h & 255_u64)
              if slot.value.len == slen && slot.value.hash == h &&
                 (slot.value.ptr == src || Arrow::AlignedLibC.memcmp(slot.value.ptr.as(Void*), src.as(Void*), slen.to_u64) == 0)
                next
              end
              slot.value = CachedTrigramSlice.new(src, slen, h)
              ti.add_utf8_ptr(src, slen)
            end
          end
          trigrams[col_name] = ti
        end

        new(
          time_column: time_col,
          min_time_ns: min_time,
          max_time_ns: max_time,
          row_count: row_count.to_i64,
          file_size_bytes: file_size_bytes,
          trigram_indexes: trigrams,
          sbbf_filters: sbbfs,
          sbbf_kinds: sbbf_kinds,
          chunk_size: effective_chunk_size,
          num_chunks: num_chunks,
          chunk_sbbfs: chunk_sbbfs,
        )
      end

      # Single-pass XXH64 hashing over logical rows `[start_row, end_row)` into both
      # the file-level SBBF and the current chunk's SBBF (zero extra allocations).
      private def self.insert_column_range_dual(
        file_sbbf : QueryFlow::Bloom::SplitBlockBloomFilter,
        chunk_sbbf : QueryFlow::Bloom::SplitBlockBloomFilter,
        col : Arrow::ColumnArray,
        sel : Arrow::SelectionVector?,
        start_row : Int32,
        end_row : Int32,
      ) : Nil
        has_nulls = col.null_count > 0
        if sel.nil? && !has_nulls
          case col
          when Arrow::Utf8ViewArray
            r = start_row
            limit = end_row &- 3
            while r < limit
              b0 = col.raw_bytes(r)
              b1 = col.raw_bytes(r &+ 1)
              b2 = col.raw_bytes(r &+ 2)
              b3 = col.raw_bytes(r &+ 3)
              h0 = QueryFlow::Bloom::Hasher.xxh64_bytes(b0.to_unsafe, b0.size)
              h1 = QueryFlow::Bloom::Hasher.xxh64_bytes(b1.to_unsafe, b1.size)
              h2 = QueryFlow::Bloom::Hasher.xxh64_bytes(b2.to_unsafe, b2.size)
              h3 = QueryFlow::Bloom::Hasher.xxh64_bytes(b3.to_unsafe, b3.size)
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              raw = col.raw_bytes(r)
              h = QueryFlow::Bloom::Hasher.xxh64_bytes(raw.to_unsafe, raw.size)
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::BinaryViewArray
            r = start_row
            limit = end_row &- 3
            while r < limit
              b0 = col.raw_bytes(r)
              b1 = col.raw_bytes(r &+ 1)
              b2 = col.raw_bytes(r &+ 2)
              b3 = col.raw_bytes(r &+ 3)
              h0 = QueryFlow::Bloom::Hasher.xxh64_bytes(b0.to_unsafe, b0.size)
              h1 = QueryFlow::Bloom::Hasher.xxh64_bytes(b1.to_unsafe, b1.size)
              h2 = QueryFlow::Bloom::Hasher.xxh64_bytes(b2.to_unsafe, b2.size)
              h3 = QueryFlow::Bloom::Hasher.xxh64_bytes(b3.to_unsafe, b3.size)
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              raw = col.raw_bytes(r)
              h = QueryFlow::Bloom::Hasher.xxh64_bytes(raw.to_unsafe, raw.size)
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::Int64Array
            ptr = col.values_ptr
            r = start_row
            limit = end_row &- 3
            while r < limit
              h0 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r].to_u64!)
              h1 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 1].to_u64!)
              h2 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 2].to_u64!)
              h3 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 3].to_u64!)
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              h = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r].to_u64!)
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::UInt64Array
            ptr = col.values_ptr
            r = start_row
            limit = end_row &- 3
            while r < limit
              h0 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r])
              h1 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 1])
              h2 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 2])
              h3 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 3])
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              h = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r])
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::Int32Array
            ptr = col.values_ptr
            r = start_row
            limit = end_row &- 3
            while r < limit
              h0 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r].to_u32!)
              h1 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 1].to_u32!)
              h2 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 2].to_u32!)
              h3 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 3].to_u32!)
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              h = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r].to_u32!)
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::UInt32Array
            ptr = col.values_ptr
            r = start_row
            limit = end_row &- 3
            while r < limit
              h0 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r])
              h1 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 1])
              h2 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 2])
              h3 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 3])
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              h = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r])
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::Float64Array
            ptr = col.values_ptr.as(Pointer(UInt64))
            r = start_row
            limit = end_row &- 3
            while r < limit
              h0 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r])
              h1 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 1])
              h2 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 2])
              h3 = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r &+ 3])
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              h = QueryFlow::Bloom::Hasher.xxh64_u64(ptr[r])
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          when Arrow::Float32Array
            ptr = col.values_ptr.as(Pointer(UInt32))
            r = start_row
            limit = end_row &- 3
            while r < limit
              h0 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r])
              h1 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 1])
              h2 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 2])
              h3 = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r &+ 3])
              file_sbbf.insert_hash(h0)
              chunk_sbbf.insert_hash(h0)
              file_sbbf.insert_hash(h1)
              chunk_sbbf.insert_hash(h1)
              file_sbbf.insert_hash(h2)
              chunk_sbbf.insert_hash(h2)
              file_sbbf.insert_hash(h3)
              chunk_sbbf.insert_hash(h3)
              r &+= 4
            end
            while r < end_row
              h = QueryFlow::Bloom::Hasher.xxh64_u32(ptr[r])
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
              r &+= 1
            end
            return
          end
        end

        if s = sel
          s_ptr = s.indices_ptr
          r = start_row
          while r < end_row
            phys = s_ptr[r].to_i32
            if h = QueryFlow::Bloom::Hasher.hash_column_row(col, phys)
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
            end
            r &+= 1
          end
        else
          r = start_row
          while r < end_row
            if h = QueryFlow::Bloom::Hasher.hash_column_row(col, r)
              file_sbbf.insert_hash(h)
              chunk_sbbf.insert_hash(h)
            end
            r &+= 1
          end
        end
      end

      # Returns `true` if `col` has either an SBBF or legacy Bloom filter in this index.
      def has_bloom_filter?(col : String) : Bool
        @sbbf_filters.has_key?(col) || @bloom_filters.has_key?(col)
      end

      # Returns `false` if the Bloom filter (v3/v4 SBBF or legacy v1/v2 FNV-1a) for `col`
      # proves `value` is absent; returns `true` if `value` might be present or no
      # Bloom filter exists for `col`.
      def bloom_might_contain?(col : String, value : String) : Bool
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Bytes
          return case kind
          when .bytes?, .unknown?
            sbbf.might_contain?(value)
          when .int64?
            (v = value.to_i64?) ? sbbf.might_contain?(v) : true
          when .int32?
            (v = value.to_i32?) ? sbbf.might_contain?(v) : true
          when .uint64?
            (v = value.to_u64?) ? sbbf.might_contain?(v) : true
          when .uint32?
            (v = value.to_u32?) ? sbbf.might_contain?(v) : true
          when .float64?
            (v = value.to_f64?) ? sbbf.might_contain?(v) : true
          when .float32?
            (v = value.to_f32?) ? sbbf.might_contain?(v) : true
          when .bool?
            value == "true" ? sbbf.might_contain?(true) : (value == "false" ? sbbf.might_contain?(false) : true)
          else
            true
          end
        end

        if bf = @bloom_filters[col]?
          return bf.might_contain?(value)
        end
        true
      end

      # Returns `false` if the Bloom filter for `col` proves raw byte slice `value` is absent.
      def bloom_might_contain?(col : String, value : Bytes) : Bool
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Bytes
          return (kind.bytes? || kind.unknown?) ? sbbf.might_contain?(value) : true
        end
        if bf = @bloom_filters[col]?
          return bf.might_contain?(value)
        end
        true
      end

      # Returns `false` if the Bloom filter for `col` proves typed primitive `value` is absent,
      # coercing across compatible numeric widths via `#sbbf_kinds`.
      def bloom_might_contain?(col : String, value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | Bool) : Bool
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Unknown
          return sbbf_might_contain_typed?(sbbf, kind, value)
        end

        if bf = @bloom_filters[col]?
          return bf.might_contain?(value.to_s)
        end
        true
      end

      # Returns `false` if the Bloom filter for `col` proves `ScalarValue` literal `lit` is absent.
      def bloom_might_contain_scalar?(col : String, lit : ScalarValue) : Bool
        return true if lit.null?
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Unknown
          raw = lit.value
          case raw
          when String
            return bloom_might_contain?(col, raw)
          when Bytes
            return bloom_might_contain?(col, raw)
          when Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8, Float64, Float32, Bool
            return sbbf_might_contain_typed?(sbbf, kind, raw)
          else
            return true
          end
        end

        if bf = @bloom_filters[col]?
          if raw = lit.value
            return bf.might_contain?(raw.is_a?(Bytes) ? raw : raw.to_s)
          end
        end
        true
      end

      # Alias for `#bloom_might_contain?(col, value : String)`.
      def might_contain?(col : String, value : String) : Bool
        bloom_might_contain?(col, value)
      end

      # Alias for `#bloom_might_contain?(col, value : Bytes)`.
      def might_contain?(col : String, value : Bytes) : Bool
        bloom_might_contain?(col, value)
      end

      # Alias for `#bloom_might_contain?(col, value)` for numeric and boolean values.
      def might_contain?(col : String, value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | Bool) : Bool
        bloom_might_contain?(col, value)
      end

      # Returns `false` if the Trigram bitset for `col` proves `substring` is absent;
      # returns `true` if `substring` might be present or no Trigram index exists for `col`.
      def trigram_might_contain?(col : String, substring : String) : Bool
        ti = @trigram_indexes[col]?
        return true unless ti
        ti.might_contain?(substring)
      end

      # Evaluates pushed-down predicates against time bounds, SBBF/legacy Bloom filters,
      # and Trigram skip indexes. Returns `false` ONLY when the file is provably
      # guaranteed to contain zero matching rows.
      def matches_filters?(filters : Array(LogicalExpr)) : Bool
        return true if filters.empty?
        compiled = CompanionIndexFilter.compile(filters, time_column: @time_column)
        compiled.might_match?(self, check_time: true)
      end

      # Returns `true` when this `.cidx` provably prunes the file for `filters`.
      def prune?(filters : Array(LogicalExpr)) : Bool
        !matches_filters?(filters)
      end

      # Evaluates a pre-compiled `CompanionIndexFilter` against this index.
      def matches_filter?(compiled : CompanionIndexFilter, check_time : Bool = true) : Bool
        compiled.might_match?(self, check_time: check_time)
      end

      # Serializes this `.cidx` sidecar to `io` in the specified format `version`
      # (defaults to `FORMAT_VERSION_V4`).
      def write_to(io : IO, version : UInt16 = FORMAT_VERSION_V4) : Nil
        unless version == FORMAT_VERSION_V1 || version == FORMAT_VERSION_V2 || version == FORMAT_VERSION_V3 || version == FORMAT_VERSION_V4
          raise ArgumentError.new("Unsupported CompanionIndex write version #{version}")
        end

        io.write(MAGIC)
        io.write_bytes(version, IO::ByteFormat::LittleEndian)
        io.write_bytes(@row_count, IO::ByteFormat::LittleEndian)
        io.write_bytes(@file_size_bytes, IO::ByteFormat::LittleEndian)

        if tc = @time_column
          io.write_byte(1_u8)
          write_string(io, tc)
        else
          io.write_byte(0_u8)
        end

        if min_t = @min_time_ns
          io.write_byte(1_u8)
          io.write_bytes(min_t, IO::ByteFormat::LittleEndian)
        else
          io.write_byte(0_u8)
        end

        if max_t = @max_time_ns
          io.write_byte(1_u8)
          io.write_bytes(max_t, IO::ByteFormat::LittleEndian)
        else
          io.write_byte(0_u8)
        end

        if version >= FORMAT_VERSION_V3
          io.write_bytes(@sbbf_filters.size.to_u32, IO::ByteFormat::LittleEndian)
          @sbbf_filters.each do |col, sbbf|
            write_string(io, col)
            kind = @sbbf_kinds[col]? || SbbfValueKind::Unknown
            io.write_byte(kind.value)
            raw = sbbf.to_bytes
            io.write_bytes(raw.size.to_u32, IO::ByteFormat::LittleEndian)
            io.write(raw)
          end
        end

        io.write_bytes(@bloom_filters.size.to_u32, IO::ByteFormat::LittleEndian)
        @bloom_filters.each do |col, bf|
          write_string(io, col)
          bf.write_to(io)
        end

        io.write_bytes(@trigram_indexes.size.to_u32, IO::ByteFormat::LittleEndian)
        @trigram_indexes.each do |col, ti|
          write_string(io, col)
          ti.write_to(io)
        end

        if version == FORMAT_VERSION_V4
          io.write_bytes(@chunk_size.to_i32, IO::ByteFormat::LittleEndian)
          io.write_bytes(@num_chunks.to_u32, IO::ByteFormat::LittleEndian)
          if @num_chunks > 1 && !@chunk_sbbfs.empty?
            io.write_bytes(@chunk_sbbfs.size.to_u32, IO::ByteFormat::LittleEndian)
            @chunk_sbbfs.each do |col, c_filters|
              if c_filters.size != @num_chunks
                raise ArgumentError.new(
                  "CompanionIndex chunk_sbbfs[#{col.inspect}] size #{c_filters.size} != num_chunks #{@num_chunks}"
                )
              end
              write_string(io, col)
              c_filters.each do |sbbf|
                raw = sbbf.to_bytes
                io.write_bytes(raw.size.to_u32, IO::ByteFormat::LittleEndian)
                io.write(raw)
              end
            end
          else
            io.write_bytes(0_u32, IO::ByteFormat::LittleEndian)
          end
        end
      end

      # Serializes this `.cidx` sidecar into a newly allocated `Bytes` slice.
      def to_bytes(version : UInt16 = FORMAT_VERSION_V4) : Bytes
        io = IO::Memory.new
        write_to(io, version: version)
        io.to_slice
      end

      # Deserializes a `.cidx` (v1, v2, v3, or v4) sidecar from `io`.
      def self.read_from(io : IO) : CompanionIndex
        magic = uninitialized UInt8[4]
        io.read_fully(magic.to_slice)
        raise Error.new("Invalid CompanionIndex magic header") unless magic.to_slice == MAGIC

        version = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        unless version == FORMAT_VERSION_V1 || version == FORMAT_VERSION_V2 || version == FORMAT_VERSION_V3 || version == FORMAT_VERSION_V4
          raise Error.new("Unsupported CompanionIndex version #{version}")
        end

        row_count = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        file_size_bytes = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)

        time_col = read_flag(io) ? read_string(io) : nil
        min_time = read_flag(io) ? io.read_bytes(Int64, IO::ByteFormat::LittleEndian) : nil
        max_time = read_flag(io) ? io.read_bytes(Int64, IO::ByteFormat::LittleEndian) : nil

        sbbfs = {} of String => QueryFlow::Bloom::SplitBlockBloomFilter
        sbbf_kinds = {} of String => SbbfValueKind

        if version >= FORMAT_VERSION_V3
          sbbf_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          if sbbf_count > 0
            sbbfs = Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter).new(initial_capacity: sbbf_count)
            sbbf_kinds = Hash(String, SbbfValueKind).new(initial_capacity: sbbf_count)
          end
          sbbf_count.times do
            col = read_string(io)
            kind_byte = io.read_byte || raise Error.new("Unexpected EOF reading CompanionIndex SBBF kind")
            kind = SbbfValueKind.from_value?(kind_byte) || SbbfValueKind::Unknown
            byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
            sbbf_bytes = read_payload_slice(io, byte_len, "CompanionIndex SBBF payload")
            sbbfs[col] = QueryFlow::Bloom::SplitBlockBloomFilter.from_bytes(sbbf_bytes)
            sbbf_kinds[col] = kind
          end
        end

        bloom_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        blooms = Hash(String, BloomFilter).new(initial_capacity: bloom_count)
        bloom_count.times do
          col = read_string(io)
          blooms[col] = BloomFilter.read_from(io)
        end

        trigram_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        trigrams = Hash(String, TrigramIndex).new(initial_capacity: trigram_count)
        trigram_count.times do
          col = read_string(io)
          trigrams[col] = TrigramIndex.read_from(io)
        end

        chunk_size = 0
        num_chunks = 0
        chunk_sbbfs = {} of String => Array(QueryFlow::Bloom::SplitBlockBloomFilter)

        if version == FORMAT_VERSION_V4
          chunk_size = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          num_chunks = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          chunk_col_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          if chunk_col_count > 0
            raise Error.new("Invalid CompanionIndex v4 chunk count #{num_chunks}") if num_chunks <= 0
            chunk_sbbfs = Hash(String, Array(QueryFlow::Bloom::SplitBlockBloomFilter)).new(initial_capacity: chunk_col_count)
            chunk_col_count.times do
              col = read_string(io)
              c_filters = Array(QueryFlow::Bloom::SplitBlockBloomFilter).new(num_chunks)
              num_chunks.times do
                byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
                sbbf_bytes = read_payload_slice(io, byte_len, "CompanionIndex chunk SBBF payload")
                c_filters << QueryFlow::Bloom::SplitBlockBloomFilter.from_bytes(sbbf_bytes)
              end
              chunk_sbbfs[col] = c_filters
            end
          end
        end

        new(
          time_column: time_col,
          min_time_ns: min_time,
          max_time_ns: max_time,
          row_count: row_count,
          file_size_bytes: file_size_bytes,
          bloom_filters: blooms,
          trigram_indexes: trigrams,
          sbbf_filters: sbbfs,
          sbbf_kinds: sbbf_kinds,
          chunk_size: chunk_size,
          num_chunks: num_chunks,
          chunk_sbbfs: chunk_sbbfs,
        )
      end

      # Deserializes a `.cidx` sidecar from an in-memory `Bytes` buffer.
      def self.from_bytes(bytes : Bytes) : CompanionIndex
        read_from(IO::Memory.new(bytes, writable: false))
      end

      # Probes `sbbf` with primitive `value` coerced according to the column's recorded `SbbfValueKind`.
      private def sbbf_might_contain_typed?(
        sbbf : QueryFlow::Bloom::SplitBlockBloomFilter,
        kind : SbbfValueKind,
        value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | Bool,
      ) : Bool
        case kind
        when .unknown?
          sbbf.might_contain?(value)
        when .int64?
          case value
          when Int64, Int32, Int16, Int8 then sbbf.might_contain?(value.to_i64)
          when UInt64                    then value <= Int64::MAX.to_u64 ? sbbf.might_contain?(value.to_i64) : false
          when UInt32, UInt16, UInt8     then sbbf.might_contain?(value.to_i64)
          else                                true
          end
        when .int32?
          case value
          when Int32, Int16, Int8 then sbbf.might_contain?(value.to_i32)
          when Int64              then (value >= Int32::MIN && value <= Int32::MAX) ? sbbf.might_contain?(value.to_i32) : false
          when UInt64             then value <= Int32::MAX.to_u64 ? sbbf.might_contain?(value.to_i32) : false
          when UInt32             then value <= Int32::MAX.to_u32 ? sbbf.might_contain?(value.to_i32) : false
          when UInt16, UInt8      then sbbf.might_contain?(value.to_i32)
          else                         true
          end
        when .uint64?
          case value
          when UInt64, UInt32, UInt16, UInt8 then sbbf.might_contain?(value.to_u64)
          when Int64, Int32, Int16, Int8     then value >= 0 ? sbbf.might_contain?(value.to_u64) : false
          else                                    true
          end
        when .uint32?
          case value
          when UInt32, UInt16, UInt8     then sbbf.might_contain?(value.to_u32)
          when UInt64                    then value <= UInt32::MAX.to_u64 ? sbbf.might_contain?(value.to_u32) : false
          when Int64, Int32, Int16, Int8 then (value >= 0 && value.to_i64 <= UInt32::MAX.to_i64) ? sbbf.might_contain?(value.to_u32) : false
          else                                true
          end
        when .float64?
          case value
          when Float64, Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            sbbf.might_contain?(value.to_f64)
          else
            true
          end
        when .float32?
          case value
          when Float64, Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            sbbf.might_contain?(value.to_f32)
          else
            true
          end
        when .bool?
          value.is_a?(Bool) ? sbbf.might_contain?(value) : true
        else
          true
        end
      end

      # Writes a length-prefixed (`UInt32` LE) UTF-8 string to `io`.
      private def write_string(io : IO, s : String) : Nil
        bytes = s.to_slice
        io.write_bytes(bytes.size.to_u32, IO::ByteFormat::LittleEndian)
        io.write(bytes) if bytes.size > 0
      end

      # Reads a length-prefixed (`UInt32` LE) UTF-8 string from `io`.
      private def self.read_string(io : IO) : String
        len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        return "" if len == 0
        if io.is_a?(IO::Memory)
          pos = io.pos
          if pos < 0 || len < 0 || pos + len > io.bytesize
            raise Error.new("Unexpected EOF reading CompanionIndex string")
          end
          s = String.new(io.to_slice[pos, len])
          io.seek(len, IO::Seek::Current)
          return s
        end
        buf = Bytes.new(len)
        io.read_fully(buf)
        String.new(buf)
      end

      # Reads a 1-byte boolean presence flag from `io`.
      private def self.read_flag(io : IO) : Bool
        b = io.read_byte || raise Error.new("Unexpected EOF reading CompanionIndex flag")
        b != 0_u8
      end

      # Reads `byte_len` payload bytes from `io`, borrowing zero-copy when `io` is an `IO::Memory`.
      private def self.read_payload_slice(io : IO, byte_len : Int32, label : String) : Bytes
        if byte_len < 0
          raise Error.new("Invalid negative length reading #{label}")
        end
        if io.is_a?(IO::Memory)
          pos = io.pos
          if pos < 0 || pos + byte_len > io.bytesize
            raise Error.new("Unexpected EOF reading #{label}")
          end
          slice = io.to_slice[pos, byte_len]
          io.seek(byte_len, IO::Seek::Current)
          slice
        else
          buf = Bytes.new(byte_len)
          io.read_fully(buf) if byte_len > 0
          buf
        end
      end
    end

    # Pre-compiled predicate evaluator for `CompanionIndex` pruning across many cold files.
    #
    # Compiled ONCE per query so XXH64 SBBF hashes, FTS tokenizers, LIKE wildcard splitting,
    # and trigram hash tables are computed once instead of per-file — reducing per-file
    # `.cidx` probing on point lookups (`WHERE trace_id = '...'`) to a single branchless
    # cache-line SBBF check with zero allocations.
    #
    # ```
    # filter = QueryFlow::Tiered::CompanionIndexFilter.compile(
    #   [QueryFlow::Expr.col("trace_id").eq(QueryFlow::Expr.lit("trace-aaa-111"))],
    #   time_column: "ts",
    # )
    # filter.might_match?(cidx)    # => true
    # filter.matching_chunks(cidx) # => Array(Int32)?
    # ```
    class CompanionIndexFilter
      # Compiled timestamp range comparison predicate for `.cidx` time-bound pruning.
      private struct TimePred
        # Target timestamp column name.
        getter col : String
        # Comparison operator (`=`, `<`, `<=`, `>`, `>=`).
        getter op : BinaryOp
        # Comparison threshold in UTC epoch nanoseconds.
        getter val : Int64

        # Creates a new `TimePred`.
        def initialize(@col : String, @op : BinaryOp, @val : Int64)
        end
      end

      # Compiled equality predicate with pre-computed XXH64 SBBF hashes for every compatible `SbbfValueKind`.
      private struct EqPred
        # Target column name.
        getter col : String
        # Original literal `ScalarValue`.
        getter lit : ScalarValue
        # String value when the literal is a `String`, otherwise `nil`.
        getter str_val : String?
        # Pre-computed XXH64 hash for `Bytes` / `Utf8View` SBBFs.
        getter str_hash : UInt64
        # Whether `#str_hash` is populated.
        getter has_str_hash : Bool
        # Pre-computed XXH64 hash for `Int64` SBBFs.
        getter i64_hash : UInt64
        # Whether `#i64_hash` is populated.
        getter has_i64_hash : Bool
        # Pre-computed XXH64 hash for `Int32` SBBFs.
        getter i32_hash : UInt64
        # Whether `#i32_hash` is populated.
        getter has_i32_hash : Bool
        # Whether the literal is outside `Int32` range (provably absent from `Int32` columns).
        getter i32_out_of_range : Bool
        # Pre-computed XXH64 hash for `UInt64` SBBFs.
        getter u64_hash : UInt64
        # Whether `#u64_hash` is populated.
        getter has_u64_hash : Bool
        # Whether the literal is outside `UInt64` range (provably absent from `UInt64` columns).
        getter u64_out_of_range : Bool
        # Pre-computed XXH64 hash for `UInt32` SBBFs.
        getter u32_hash : UInt64
        # Whether `#u32_hash` is populated.
        getter has_u32_hash : Bool
        # Whether the literal is outside `UInt32` range (provably absent from `UInt32` columns).
        getter u32_out_of_range : Bool
        # Pre-computed XXH64 hash for `Float64` SBBFs.
        getter f64_hash : UInt64
        # Whether `#f64_hash` is populated.
        getter has_f64_hash : Bool
        # Pre-computed XXH64 hash for `Float32` SBBFs.
        getter f32_hash : UInt64
        # Whether `#f32_hash` is populated.
        getter has_f32_hash : Bool
        # Pre-computed XXH64 hash for `Bool` SBBFs.
        getter bool_hash : UInt64
        # Whether `#bool_hash` is populated.
        getter has_bool_hash : Bool
        # String representation used for legacy v1/v2 `BloomFilter` probes.
        getter legacy_str : String?
        # Pre-computed trigram hash pairs for string literals of length >= 3 bytes.
        getter trigram_hashes : Array({UInt64, UInt64})?

        # Creates a new `EqPred`.
        def initialize(
          @col : String,
          @lit : ScalarValue,
          @str_val : String? = nil,
          @str_hash : UInt64 = 0_u64,
          @has_str_hash : Bool = false,
          @i64_hash : UInt64 = 0_u64,
          @has_i64_hash : Bool = false,
          @i32_hash : UInt64 = 0_u64,
          @has_i32_hash : Bool = false,
          @i32_out_of_range : Bool = false,
          @u64_hash : UInt64 = 0_u64,
          @has_u64_hash : Bool = false,
          @u64_out_of_range : Bool = false,
          @u32_hash : UInt64 = 0_u64,
          @has_u32_hash : Bool = false,
          @u32_out_of_range : Bool = false,
          @f64_hash : UInt64 = 0_u64,
          @has_f64_hash : Bool = false,
          @f32_hash : UInt64 = 0_u64,
          @has_f32_hash : Bool = false,
          @bool_hash : UInt64 = 0_u64,
          @has_bool_hash : Bool = false,
          @legacy_str : String? = nil,
          @trigram_hashes : Array({UInt64, UInt64})? = nil,
        )
        end
      end

      # Compiled `col IN (lit1, lit2, ...)` Bloom predicate.
      private struct InPred
        # Target column name.
        getter col : String
        # Pre-compiled equality predicates for each candidate literal in the `IN` list.
        getter items : Array(EqPred)

        # Creates a new `InPred`.
        def initialize(@col : String, @items : Array(EqPred))
        end
      end

      # One conjunctive branch inside a disjunctive (`OR`) Bloom predicate.
      private struct OrBloomBranch
        # Conjunctive equality predicates in this `OR` branch.
        getter eq_preds : Array(EqPred)
        # Conjunctive `IN` predicates in this `OR` branch.
        getter in_preds : Array(InPred)

        # Creates a new `OrBloomBranch`.
        def initialize(@eq_preds : Array(EqPred), @in_preds : Array(InPred))
        end
      end

      # Compiled disjunctive (`OR`) predicate where every branch has at least one Bloom-prunable predicate.
      private struct OrBloomPred
        # Disjunctive branches (the file/chunk matches if any branch might match).
        getter branches : Array(OrBloomBranch)

        # Creates a new `OrBloomPred`.
        def initialize(@branches : Array(OrBloomBranch))
        end
      end

      # Compiled trigram skip predicate for substring, `LIKE`/`ILIKE`, and full-text search queries.
      private struct TrigramPred
        # Target UTF-8 column name.
        getter col : String
        # `true` when every group in `#groups` must match (`AND`); `false` when any group suffices (`OR`).
        getter match_all : Bool
        # Groups of pre-computed `{h1, h2}` trigram hash pairs.
        getter groups : Array(Array({UInt64, UInt64}))

        # Creates a new `TrigramPred`.
        def initialize(@col : String, @match_all : Bool, @groups : Array(Array({UInt64, UInt64})))
        end
      end

      @time_preds : Array(TimePred)
      @eq_preds : Array(EqPred)
      @in_preds : Array(InPred)
      @or_bloom_preds : Array(OrBloomPred)
      @trigram_preds : Array(TrigramPred)

      # Creates a `CompanionIndexFilter` from pre-compiled predicate arrays.
      # Prefer `.compile` to construct from `Array(LogicalExpr)`.
      def initialize(
        @time_preds : Array(TimePred),
        @eq_preds : Array(EqPred),
        @trigram_preds : Array(TrigramPred),
        @in_preds : Array(InPred) = [] of InPred,
        @or_bloom_preds : Array(OrBloomPred) = [] of OrBloomPred,
      )
      end

      # Returns `true` when no time, Bloom, or trigram predicates were compiled.
      def empty? : Bool
        @time_preds.empty? && !has_bloom_or_trigram_predicates?
      end

      # Returns `true` when at least one equality, `IN`, or `OR` Bloom predicate was compiled.
      def has_bloom_predicates? : Bool
        !@eq_preds.empty? || !@in_preds.empty? || !@or_bloom_preds.empty?
      end

      # Returns `true` when at least one Bloom or trigram predicate was compiled.
      def has_bloom_or_trigram_predicates? : Bool
        has_bloom_predicates? || !@trigram_preds.empty?
      end

      # Returns `true` when at least one timestamp range predicate was compiled.
      def has_time_predicates? : Bool
        !@time_preds.empty?
      end

      # Returns `true` if loading a cold file's `.cidx` sidecar could prune it,
      # given whether the manifest entry already carries min/max time bounds.
      def needs_cidx_for?(entry_has_time_bounds : Bool) : Bool
        return true if has_bloom_or_trigram_predicates?
        return true if !entry_has_time_bounds && has_time_predicates?
        false
      end

      # Compiles `filters` into a reusable `CompanionIndexFilter` with pre-computed
      # XXH64 SBBF hashes and trigram hash tables.
      def self.compile(filters : Array(LogicalExpr), time_column : String? = nil) : CompanionIndexFilter
        time_preds = [] of TimePred
        eq_preds = [] of EqPred
        in_preds = [] of InPred
        or_bloom_preds = [] of OrBloomPred
        trigram_preds = [] of TrigramPred

        filters.each do |filter|
          each_conjunct(filter) do |conj|
            case conj
            when BinaryExpr
              if conj.op.or?
                if obp = compile_or_bloom_pred(conj)
                  or_bloom_preds << obp
                end
                next
              end
              next unless conj.op.comparison?
              col_name, op, lit = extract_col_op_lit(conj)
              next unless col_name && op && lit
              next if lit.null?

              if time_column.nil? || col_name == time_column
                if val = scalar_to_int64(lit)
                  time_preds << TimePred.new(col_name, op, val)
                end
              end

              if op.eq?
                eq_preds << compile_eq_pred(col_name, lit)
              end
            when InListExpr
              if ip = compile_in_pred(conj)
                in_preds << ip
              end
            when LikeExpr
              next if conj.negated?
              col_expr = conj.expr.as?(ColumnExpr)
              lit_expr = conj.pattern.as?(LiteralExpr)
              next unless col_expr && lit_expr
              pat = lit_expr.value.value.as?(String)
              next unless pat
              esc = conj.escape
              next if esc && pat.includes?(esc)
              groups = extract_like_trigram_groups(pat)
              trigram_preds << TrigramPred.new(col_expr.name, true, groups) unless groups.empty?
            when ScalarUdfExpr
              next unless conj.args.size == 2
              col_expr = conj.args[0].as?(ColumnExpr)
              lit_expr = conj.args[1].as?(LiteralExpr)
              next unless col_expr && lit_expr
              query = lit_expr.value.value.as?(String)
              next unless query

              col_name = col_expr.name
              case conj.udf.name.downcase
              when "fts_match"
                tokens = Search::Analyzer.new.tokenize(query)
                groups = [] of Array({UInt64, UInt64})
                tokens.each do |tok|
                  h = TrigramIndex.precompute_hashes(tok)
                  groups << h unless h.empty?
                end
                trigram_preds << TrigramPred.new(col_name, true, groups) unless groups.empty?
              when "fts_match_any"
                tokens = Search::Analyzer.new.tokenize(query)
                unless tokens.empty?
                  # If any token is < 3 bytes it can always match -> conservative skip
                  if tokens.all? { |tok| tok.bytesize >= 3 }
                    groups = tokens.map { |tok| TrigramIndex.precompute_hashes(tok) }
                    trigram_preds << TrigramPred.new(col_name, false, groups) unless groups.empty?
                  end
                end
              when "contains", "str_contains", "strpos"
                h = TrigramIndex.precompute_hashes(query)
                trigram_preds << TrigramPred.new(col_name, true, [h]) unless h.empty?
              when "like", "ilike"
                groups = extract_like_trigram_groups(query)
                trigram_preds << TrigramPred.new(col_name, true, groups) unless groups.empty?
              end
            end
          end
        end

        new(time_preds, eq_preds, trigram_preds, in_preds: in_preds, or_bloom_preds: or_bloom_preds)
      end

      # Evaluates compiled time, Bloom, and trigram predicates against `cidx`.
      # Returns `false` only when the associated cold file is provably guaranteed
      # to contain zero matching rows.
      def might_match?(cidx : CompanionIndex, check_time : Bool = true) : Bool
        # 1. Time range pruning
        if check_time && !@time_preds.empty?
          if (tc = cidx.time_column) && (min_t = cidx.min_time_ns) && (max_t = cidx.max_time_ns)
            @time_preds.each do |tp|
              next unless tp.col == tc
              return false unless range_might_match?(min_t, max_t, tp.val, tp.op)
            end
          end
        end

        # 2. Equality / IN / OR Bloom pruning: SBBF (branchless NEON, pre-computed XXH64) -> legacy BloomFilter -> Trigram
        if has_bloom_predicates?
          sbbfs = cidx.sbbf_filters
          sbbf_kinds = cidx.sbbf_kinds
          legacy_blooms = cidx.bloom_filters
          trigrams = cidx.trigram_indexes

          @eq_preds.each do |ep|
            if sbbf = sbbfs[ep.col]?
              kind = sbbf_kinds[ep.col]? || CompanionIndex::SbbfValueKind::Unknown
              return false unless sbbf_matches_eq?(sbbf, kind, ep)
            elsif bf = legacy_blooms[ep.col]?
              if ls = ep.legacy_str
                return false unless bf.might_contain?(ls)
              elsif raw_b = ep.lit.value.as?(Bytes)
                return false unless bf.might_contain?(raw_b)
              end
            end

            if hashes = ep.trigram_hashes
              if ti = trigrams[ep.col]?
                return false unless ti.might_contain_hashes?(hashes)
              end
            end
          end

          @in_preds.each do |ip|
            return false unless file_matches_in?(ip, sbbfs, sbbf_kinds, legacy_blooms)
          end

          @or_bloom_preds.each do |op|
            next unless or_pred_evaluable_on_file?(op, sbbfs, legacy_blooms)
            any_branch = false
            op.branches.each do |br|
              if file_branch_matches?(br, sbbfs, sbbf_kinds, legacy_blooms)
                any_branch = true
                break
              end
            end
            return false unless any_branch
          end
        end

        # 3. Trigram substring / LIKE / FTS pruning
        unless @trigram_preds.empty?
          trigrams = cidx.trigram_indexes
          @trigram_preds.each do |tp|
            ti = trigrams[tp.col]?
            next unless ti
            if tp.match_all
              tp.groups.each do |hashes|
                return false unless ti.might_contain_hashes?(hashes)
              end
            else
              any_match = false
              tp.groups.each do |hashes|
                if ti.might_contain_hashes?(hashes)
                  any_match = true
                  break
                end
              end
              return false unless any_match
            end
          end
        end

        true
      end

      # Returns the chunk indices `0...cidx.num_chunks` where ALL conjunctive Bloom
      # predicates (`=`, `IN (...)`, and fully-Bloom-evaluable `OR`s) might match, or
      # `nil` if `cidx` lacks per-chunk SBBFs (v1/v2/v3 or single-chunk file) or if
      # no Bloom predicate applies to `cidx`'s per-chunk SBBFs.
      #
      # Zero heap allocations on the probe fast path beyond the small result array.
      def matching_chunks(cidx : CompanionIndex) : Array(Int32)?
        return nil unless cidx.has_chunk_sbbfs?
        return nil unless has_bloom_predicates?

        num_chunks = cidx.num_chunks
        chunk_sbbfs = cidx.chunk_sbbfs
        sbbf_kinds = cidx.sbbf_kinds

        # Ultra-fast path: single equality predicate `col = lit` (e.g. `WHERE trace_id = '...'`)
        if @eq_preds.size == 1 && @in_preds.empty? && @or_bloom_preds.empty?
          ep = @eq_preds[0]
          chunks = chunk_sbbfs[ep.col]?
          return nil unless chunks
          kind = sbbf_kinds[ep.col]? || CompanionIndex::SbbfValueKind::Unknown
          chunks_ptr = chunks.to_unsafe
          result = Array(Int32).new(Math.min(num_chunks, 4))
          ci = 0
          while ci < num_chunks
            result << ci if sbbf_matches_eq?(chunks_ptr[ci], kind, ep)
            ci += 1
          end
          return result
        end

        # Fast path: single `col IN (...)` predicate
        if @in_preds.size == 1 && @eq_preds.empty? && @or_bloom_preds.empty?
          ip = @in_preds[0]
          chunks = chunk_sbbfs[ip.col]?
          return nil unless chunks
          kind = sbbf_kinds[ip.col]? || CompanionIndex::SbbfValueKind::Unknown
          chunks_ptr = chunks.to_unsafe
          result = Array(Int32).new(Math.min(num_chunks, 4))
          ci = 0
          while ci < num_chunks
            sbbf = chunks_ptr[ci]
            matched = false
            ip.items.each do |ep|
              if sbbf_matches_eq?(sbbf, kind, ep)
                matched = true
                break
              end
            end
            result << ci if matched
            ci += 1
          end
          return result
        end

        # General path: check that at least one conjunctive predicate applies to chunk_sbbfs
        any_applied = false
        @eq_preds.each do |ep|
          if chunk_sbbfs.has_key?(ep.col)
            any_applied = true
            break
          end
        end
        unless any_applied
          @in_preds.each do |ip|
            if chunk_sbbfs.has_key?(ip.col)
              any_applied = true
              break
            end
          end
        end
        unless any_applied
          @or_bloom_preds.each do |op|
            if or_pred_evaluable_on_chunks?(op, chunk_sbbfs)
              any_applied = true
              break
            end
          end
        end
        return nil unless any_applied

        result = Array(Int32).new(Math.min(num_chunks, 4))
        ci = 0
        while ci < num_chunks
          keep = true

          @eq_preds.each do |ep|
            if chunks = chunk_sbbfs[ep.col]?
              kind = sbbf_kinds[ep.col]? || CompanionIndex::SbbfValueKind::Unknown
              unless sbbf_matches_eq?(chunks.to_unsafe[ci], kind, ep)
                keep = false
                break
              end
            end
          end

          if keep && !@in_preds.empty?
            @in_preds.each do |ip|
              if chunks = chunk_sbbfs[ip.col]?
                kind = sbbf_kinds[ip.col]? || CompanionIndex::SbbfValueKind::Unknown
                sbbf = chunks.to_unsafe[ci]
                any_item = false
                ip.items.each do |ep|
                  if sbbf_matches_eq?(sbbf, kind, ep)
                    any_item = true
                    break
                  end
                end
                unless any_item
                  keep = false
                  break
                end
              end
            end
          end

          if keep && !@or_bloom_preds.empty?
            @or_bloom_preds.each do |op|
              next unless or_pred_evaluable_on_chunks?(op, chunk_sbbfs)
              any_branch = false
              op.branches.each do |br|
                if chunk_branch_matches?(br, ci, chunk_sbbfs, sbbf_kinds)
                  any_branch = true
                  break
                end
              end
              unless any_branch
                keep = false
                break
              end
            end
          end

          result << ci if keep
          ci += 1
        end
        result
      end

      # Evaluates an `InPred` against file-level SBBF or legacy Bloom filters.
      private def file_matches_in?(
        ip : InPred,
        sbbfs : Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter),
        sbbf_kinds : Hash(String, CompanionIndex::SbbfValueKind),
        legacy_blooms : Hash(String, CompanionIndex::BloomFilter),
      ) : Bool
        if sbbf = sbbfs[ip.col]?
          kind = sbbf_kinds[ip.col]? || CompanionIndex::SbbfValueKind::Unknown
          ip.items.each do |ep|
            return true if sbbf_matches_eq?(sbbf, kind, ep)
          end
          return false
        elsif bf = legacy_blooms[ip.col]?
          ip.items.each do |ep|
            if ls = ep.legacy_str
              return true if bf.might_contain?(ls)
            elsif raw_b = ep.lit.value.as?(Bytes)
              return true if bf.might_contain?(raw_b)
            else
              return true
            end
          end
          return false
        end
        true
      end

      # Returns `true` if every branch of `op` references at least one file-level Bloom-indexed column.
      private def or_pred_evaluable_on_file?(
        op : OrBloomPred,
        sbbfs : Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter),
        legacy_blooms : Hash(String, CompanionIndex::BloomFilter),
      ) : Bool
        op.branches.each do |br|
          has_idx = br.eq_preds.any? { |ep| sbbfs.has_key?(ep.col) || legacy_blooms.has_key?(ep.col) } ||
                    br.in_preds.any? { |ip| sbbfs.has_key?(ip.col) || legacy_blooms.has_key?(ip.col) }
          return false unless has_idx
        end
        true
      end

      # Evaluates a single conjunctive `OrBloomBranch` against file-level Bloom filters.
      private def file_branch_matches?(
        br : OrBloomBranch,
        sbbfs : Hash(String, QueryFlow::Bloom::SplitBlockBloomFilter),
        sbbf_kinds : Hash(String, CompanionIndex::SbbfValueKind),
        legacy_blooms : Hash(String, CompanionIndex::BloomFilter),
      ) : Bool
        br.eq_preds.each do |ep|
          if sbbf = sbbfs[ep.col]?
            kind = sbbf_kinds[ep.col]? || CompanionIndex::SbbfValueKind::Unknown
            return false unless sbbf_matches_eq?(sbbf, kind, ep)
          elsif bf = legacy_blooms[ep.col]?
            if ls = ep.legacy_str
              return false unless bf.might_contain?(ls)
            elsif raw_b = ep.lit.value.as?(Bytes)
              return false unless bf.might_contain?(raw_b)
            end
          end
        end
        br.in_preds.each do |ip|
          return false unless file_matches_in?(ip, sbbfs, sbbf_kinds, legacy_blooms)
        end
        true
      end

      # Returns `true` if every branch of `op` references at least one chunk-level SBBF-indexed column.
      private def or_pred_evaluable_on_chunks?(
        op : OrBloomPred,
        chunk_sbbfs : Hash(String, Array(QueryFlow::Bloom::SplitBlockBloomFilter)),
      ) : Bool
        op.branches.each do |br|
          has_idx = br.eq_preds.any? { |ep| chunk_sbbfs.has_key?(ep.col) } ||
                    br.in_preds.any? { |ip| chunk_sbbfs.has_key?(ip.col) }
          return false unless has_idx
        end
        true
      end

      # Evaluates a single conjunctive `OrBloomBranch` against chunk `ci`'s per-chunk SBBFs.
      private def chunk_branch_matches?(
        br : OrBloomBranch,
        ci : Int32,
        chunk_sbbfs : Hash(String, Array(QueryFlow::Bloom::SplitBlockBloomFilter)),
        sbbf_kinds : Hash(String, CompanionIndex::SbbfValueKind),
      ) : Bool
        br.eq_preds.each do |ep|
          if chunks = chunk_sbbfs[ep.col]?
            kind = sbbf_kinds[ep.col]? || CompanionIndex::SbbfValueKind::Unknown
            return false unless sbbf_matches_eq?(chunks.to_unsafe[ci], kind, ep)
          end
        end
        br.in_preds.each do |ip|
          if chunks = chunk_sbbfs[ip.col]?
            kind = sbbf_kinds[ip.col]? || CompanionIndex::SbbfValueKind::Unknown
            sbbf = chunks.to_unsafe[ci]
            any_item = false
            ip.items.each do |ep|
              if sbbf_matches_eq?(sbbf, kind, ep)
                any_item = true
                break
              end
            end
            return false unless any_item
          end
        end
        true
      end

      # Probes `sbbf` using the pre-computed XXH64 hash matching `kind` from `ep`.
      @[AlwaysInline]
      private def sbbf_matches_eq?(
        sbbf : QueryFlow::Bloom::SplitBlockBloomFilter,
        kind : CompanionIndex::SbbfValueKind,
        ep : EqPred,
      ) : Bool
        case kind
        when .bytes?
          ep.has_str_hash ? sbbf.might_contain_hash?(ep.str_hash) : true
        when .int64?
          ep.has_i64_hash ? sbbf.might_contain_hash?(ep.i64_hash) : true
        when .int32?
          return false if ep.i32_out_of_range
          ep.has_i32_hash ? sbbf.might_contain_hash?(ep.i32_hash) : true
        when .uint64?
          return false if ep.u64_out_of_range
          ep.has_u64_hash ? sbbf.might_contain_hash?(ep.u64_hash) : true
        when .uint32?
          return false if ep.u32_out_of_range
          ep.has_u32_hash ? sbbf.might_contain_hash?(ep.u32_hash) : true
        when .float64?
          ep.has_f64_hash ? sbbf.might_contain_hash?(ep.f64_hash) : true
        when .float32?
          ep.has_f32_hash ? sbbf.might_contain_hash?(ep.f32_hash) : true
        when .bool?
          ep.has_bool_hash ? sbbf.might_contain_hash?(ep.bool_hash) : true
        else
          if h = QueryFlow::Bloom::Hasher.hash_scalar(ep.lit)
            sbbf.might_contain_hash?(h)
          else
            true
          end
        end
      end

      # Pre-computes all type-compatible XXH64 SBBF hashes and trigram hashes for `col_name = lit`.
      private def self.compile_eq_pred(col_name : String, lit : ScalarValue) : EqPred
        raw = lit.value
        case raw
        when String
          sh = QueryFlow::Bloom::Hasher.hash_string(raw)
          th = raw.bytesize >= 3 ? TrigramIndex.precompute_hashes(raw) : nil
          EqPred.new(
            col: col_name,
            lit: lit,
            str_val: raw,
            str_hash: sh,
            has_str_hash: true,
            legacy_str: raw,
            trigram_hashes: th,
          )
        when Bytes
          sh = QueryFlow::Bloom::Hasher.hash_slice(raw)
          EqPred.new(col: col_name, lit: lit, str_hash: sh, has_str_hash: true)
        when Int64
          i32_ok = raw >= Int32::MIN && raw <= Int32::MAX
          u64_ok = raw >= 0_i64
          u32_ok = raw >= 0_i64 && raw <= UInt32::MAX.to_i64
          EqPred.new(
            col: col_name,
            lit: lit,
            i64_hash: QueryFlow::Bloom::Hasher.hash_i64(raw),
            has_i64_hash: true,
            i32_hash: i32_ok ? QueryFlow::Bloom::Hasher.hash_i32(raw.to_i32) : 0_u64,
            has_i32_hash: i32_ok,
            i32_out_of_range: !i32_ok,
            u64_hash: u64_ok ? QueryFlow::Bloom::Hasher.hash_u64(raw.to_u64) : 0_u64,
            has_u64_hash: u64_ok,
            u64_out_of_range: !u64_ok,
            u32_hash: u32_ok ? QueryFlow::Bloom::Hasher.hash_u32(raw.to_u32) : 0_u64,
            has_u32_hash: u32_ok,
            u32_out_of_range: !u32_ok,
            f64_hash: QueryFlow::Bloom::Hasher.hash_f64(raw.to_f64),
            has_f64_hash: true,
            f32_hash: QueryFlow::Bloom::Hasher.hash_f32(raw.to_f32),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when Int32, Int16, Int8
          i64v = raw.to_i64
          i32v = raw.to_i32
          non_neg = i64v >= 0_i64
          EqPred.new(
            col: col_name,
            lit: lit,
            i64_hash: QueryFlow::Bloom::Hasher.hash_i64(i64v),
            has_i64_hash: true,
            i32_hash: QueryFlow::Bloom::Hasher.hash_i32(i32v),
            has_i32_hash: true,
            u64_hash: non_neg ? QueryFlow::Bloom::Hasher.hash_u64(i64v.to_u64) : 0_u64,
            has_u64_hash: non_neg,
            u64_out_of_range: !non_neg,
            u32_hash: non_neg ? QueryFlow::Bloom::Hasher.hash_u32(i32v.to_u32) : 0_u64,
            has_u32_hash: non_neg,
            u32_out_of_range: !non_neg,
            f64_hash: QueryFlow::Bloom::Hasher.hash_f64(i64v.to_f64),
            has_f64_hash: true,
            f32_hash: QueryFlow::Bloom::Hasher.hash_f32(i64v.to_f32),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when UInt64, UInt32, UInt16, UInt8
          u64v = raw.to_u64
          i64_ok = u64v <= Int64::MAX.to_u64
          i32_ok = u64v <= Int32::MAX.to_u64
          u32_ok = u64v <= UInt32::MAX.to_u64
          EqPred.new(
            col: col_name,
            lit: lit,
            i64_hash: i64_ok ? QueryFlow::Bloom::Hasher.hash_i64(u64v.to_i64) : 0_u64,
            has_i64_hash: i64_ok,
            i32_hash: i32_ok ? QueryFlow::Bloom::Hasher.hash_i32(u64v.to_i32) : 0_u64,
            has_i32_hash: i32_ok,
            i32_out_of_range: !i32_ok,
            u64_hash: QueryFlow::Bloom::Hasher.hash_u64(u64v),
            has_u64_hash: true,
            u32_hash: u32_ok ? QueryFlow::Bloom::Hasher.hash_u32(u64v.to_u32) : 0_u64,
            has_u32_hash: u32_ok,
            u32_out_of_range: !u32_ok,
            f64_hash: QueryFlow::Bloom::Hasher.hash_f64(u64v.to_f64),
            has_f64_hash: true,
            f32_hash: QueryFlow::Bloom::Hasher.hash_f32(u64v.to_f32),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when Float64, Float32
          f64v = raw.to_f64
          f32v = raw.to_f32
          EqPred.new(
            col: col_name,
            lit: lit,
            f64_hash: QueryFlow::Bloom::Hasher.hash_f64(f64v),
            has_f64_hash: true,
            f32_hash: QueryFlow::Bloom::Hasher.hash_f32(f32v),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when Bool
          EqPred.new(
            col: col_name,
            lit: lit,
            bool_hash: QueryFlow::Bloom::Hasher.hash_value(raw),
            has_bool_hash: true,
            legacy_str: raw.to_s,
          )
        else
          EqPred.new(col: col_name, lit: lit, legacy_str: raw.try(&.to_s))
        end
      end

      # Splits SQL LIKE/ILIKE pattern on `%` and `_` without regex overhead and
      # pre-computes trigram hashes for every literal fragment >= 3 bytes.
      private def self.extract_like_trigram_groups(pattern : String) : Array(Array({UInt64, UInt64}))
        groups = [] of Array({UInt64, UInt64})
        bytes = pattern.to_slice
        len = bytes.size
        start = 0
        i = 0
        while i <= len
          if i == len || bytes[i] == '%'.ord || bytes[i] == '_'.ord
            frag_len = i - start
            if frag_len >= 3
              frag = String.new(bytes[start, frag_len])
              h = TrigramIndex.precompute_hashes(frag)
              groups << h unless h.empty?
            end
            start = i + 1
          end
          i += 1
        end
        groups
      end

      # Compiles a non-negated `InListExpr` with non-null literals into an `InPred`, or `nil` if unsupported.
      private def self.compile_in_pred(conj : InListExpr) : InPred?
        return nil if conj.negated?
        col_expr = conj.expr.as?(ColumnExpr)
        return nil unless col_expr
        return nil if conj.list.empty?

        items = Array(EqPred).new(conj.list.size)
        conj.list.each do |item|
          lit_expr = item.as?(LiteralExpr)
          return nil unless lit_expr
          lit = lit_expr.value
          return nil if lit.null?
          items << compile_eq_pred(col_expr.name, lit)
        end
        InPred.new(col_expr.name, items)
      end

      # Compiles a disjunctive `OR` expression into an `OrBloomPred` if every branch has a Bloom-prunable predicate.
      private def self.compile_or_bloom_pred(expr : BinaryExpr) : OrBloomPred?
        branches = [] of OrBloomBranch
        all_bloomable = true
        each_disjunct(expr) do |branch_expr|
          b_eq = [] of EqPred
          b_in = [] of InPred
          each_conjunct(branch_expr) do |b_conj|
            case b_conj
            when BinaryExpr
              if b_conj.op.eq?
                col_name, op, lit = extract_col_op_lit(b_conj)
                if col_name && op && lit && !lit.null?
                  b_eq << compile_eq_pred(col_name, lit)
                end
              end
            when InListExpr
              if ip = compile_in_pred(b_conj)
                b_in << ip
              end
            end
          end
          if b_eq.empty? && b_in.empty?
            all_bloomable = false
            break
          end
          branches << OrBloomBranch.new(b_eq, b_in)
        end
        return nil unless all_bloomable && !branches.empty?
        OrBloomPred.new(branches)
      end

      # Iteratively splits top-level `OR` expressions and yields each leaf disjunct.
      private def self.each_disjunct(expr : LogicalExpr, &) : Nil
        unless expr.is_a?(BinaryExpr) && expr.op.or?
          yield expr
          return
        end
        stack = [expr.right, expr.left]
        while cur = stack.pop?
          if cur.is_a?(BinaryExpr) && cur.op.or?
            stack << cur.right
            stack << cur.left
          else
            yield cur
          end
        end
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

      # Extracts `{column_name, op, literal}` from a binary comparison, normalizing `lit <op> col` forms.
      private def self.extract_col_op_lit(expr : BinaryExpr) : {String?, BinaryOp?, ScalarValue?}
        if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
          {expr.left.as(ColumnExpr).name, expr.op, expr.right.as(LiteralExpr).value}
        elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
          flipped = flip_comparison(expr.op)
          {expr.right.as(ColumnExpr).name, flipped, expr.left.as(LiteralExpr).value}
        else
          {nil, nil, nil}
        end
      end

      # Reverses an inequality operator when swapping operand sides (`<` <-> `>`, `<=` <-> `>=`).
      private def self.flip_comparison(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      # Extracts a lossless `Int64` value from `lit`, or `nil` if not an integer scalar.
      private def self.scalar_to_int64(lit : ScalarValue) : Int64?
        case raw = lit.value
        when Int64  then raw
        when Int32  then raw.to_i64
        when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
        when UInt32 then raw.to_i64
        else             nil
        end
      end

      # Returns `true` if any value in `[min_v, max_v]` can satisfy `x <op> val`.
      @[AlwaysInline]
      private def range_might_match?(min_v : Int64, max_v : Int64, val : Int64, op : BinaryOp) : Bool
        case op
        when .eq?  then val >= min_v && val <= max_v
        when .lt?  then min_v < val
        when .lte? then min_v <= val
        when .gt?  then max_v > val
        when .gte? then max_v >= val
        else            true
        end
      end
    end
  end
end
