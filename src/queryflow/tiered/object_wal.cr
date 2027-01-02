require "digest/crc32"
require "sync"
require "./query_scope"

module QueryFlow
  module Tiered
    # On-disk wire format for `ObjectWal` segments and watermark files.
    enum WalFormat : UInt8
      # Native QueryFlow framed WAL (`QWAL` magic + CRC32 + ASCII `watermark.txt`).
      Qwal
      # Swift/Rust Sequins wire-compatible WAL (`[u64 LE len][bincode WalEntry][optional CRC32]`
      # in `segment_{8-digit}.wal` + 8-byte raw LE `u64` `watermark`).
      SequinsBincode
    end

    # A single verified write-ahead log entry returned by `ObjectWal#replay`.
    #
    # ```
    # entry = QueryFlow::Tiered::WalEntry.new(
    #   seq: 1_u64,
    #   tag: "logs",
    #   timestamp_ns: 1_700_000_000_000_000_000_i64,
    #   payload: "hello".to_slice,
    #   tenant_id: "acme",
    # )
    # ```
    struct WalEntry
      # Monotonically increasing WAL sequence number assigned by `ObjectWal`.
      getter seq : UInt64

      # Logical stream or signal tag (e.g. `"logs"`, `"traces"`, `"metrics"`).
      getter tag : String

      # Event or ingestion timestamp in UTC epoch nanoseconds.
      getter timestamp_ns : Int64

      # Raw entry payload bytes.
      getter payload : Bytes

      # Tenant identifier associated with this WAL entry (defaults to `"default"`).
      getter tenant_id : String

      # Creates a new `WalEntry`.
      def initialize(
        @seq : UInt64,
        @tag : String,
        @timestamp_ns : Int64,
        @payload : Bytes,
        @tenant_id : String = "default",
      )
      end
    end

    # Per-node append-only Write-Ahead Log persisted on any `IOStore::ObjectStore`
    # under `{root}/{node_id}/wal/segment_*.wal`.
    #
    # Uses group-commit buffering and **immutable micro-segments** to eliminate
    # O(N^2) full-segment rewrites on object stores: each flush writes a new
    # immutable segment object once and never overwrites it. Buffer swap happens
    # under `@mutex`, while object-store PUTs execute outside `@mutex` so caller
    # appends never stall behind in-flight I/O.
    #
    # Supports IEEE CRC32 checksums and `tenant_id` framing on ALL formats
    # (native `QWAL`/`QWA2` and checksummed v2/v3 `SequinsBincode`), remains
    # backward-compatible reading legacy v1/v2 entries, and surfaces corrupt-entry
    # counters instead of silently swallowing errors.
    #
    # ```
    # store = IOStore::MemoryObjectStore.new
    # wal = QueryFlow::Tiered::ObjectWal.new(store, node_id: "node-1", root: "logs")
    #
    # seq = wal.append("logs", "event-1".to_slice, tenant_id: "acme")
    # wal.sync
    #
    # replayed = [] of QueryFlow::Tiered::WalEntry
    # wal.replay(after_seq: 0_u64) { |entry| replayed << entry }
    # replayed.first.seq # => seq
    #
    # wal.persist_watermark(seq)
    # wal.truncate_before(seq)
    # wal.close
    # ```
    class ObjectWal
      # Little-endian frame magic for v1 QWAL entries (`"QWAL"`, implicit `"default"` tenant).
      ENTRY_MAGIC = 0x5157414C_u32

      # Little-endian frame magic for v2 QWAL entries (`"QWA2"`, explicit `tenant_id`).
      ENTRY_MAGIC_V2 = 0x51574132_u32

      # Fixed header byte size for v1 QWAL frames (`magic + seq + ts + tag_len + payload_len`).
      HEADER_SIZE = 28

      # Fixed header byte size for v2 QWAL frames (`magic + seq + ts + tag_len + tenant_len + payload_len`).
      HEADER_SIZE_V2 = 32

      # Byte length of the trailing IEEE CRC32 checksum.
      CRC_SIZE = 4

      # Fixed header byte size for Sequins bincode entries (`seq + ts + tag + proto_len`).
      BINCODE_FIXED_HEADER = 25

      # Little-endian extension magic (`"TEN3"`) for v3 multi-tenant `SequinsBincode` entries.
      BINCODE_TENANT_MAGIC = 0x54454E33_u32

      # Filename prefix for WAL segment objects (`"segment_"`).
      SEGMENT_PREFIX = "segment_"

      # Filename suffix for WAL segment objects (`".wal"`).
      SEGMENT_SUFFIX = ".wal"

      # Watermark filename used by `WalFormat::Qwal` (`"watermark.txt"`).
      WATERMARK_TEXT_FILE = "watermark.txt"

      # Watermark filename used by `WalFormat::SequinsBincode` (`"watermark"`).
      WATERMARK_BINARY_FILE = "watermark"

      # Default buffered byte threshold before flushing an immutable micro-segment (1 MiB).
      DEFAULT_GROUP_COMMIT_BYTES = 1_048_576_i64

      # Default timer interval for background group-commit flushes (50 ms).
      DEFAULT_GROUP_COMMIT_INTERVAL = 50.milliseconds

      # Backing object store for WAL segments and watermark files.
      getter store : IOStore::ObjectStore

      # Node identifier scoping this node's WAL directory.
      getter node_id : String

      # Root prefix under which `{node_id}/wal/` lives.
      getter root : String

      # Maximum byte size of a single flushed WAL micro-segment.
      getter max_segment_bytes : Int64

      # Wire format used to encode WAL segments and watermark files.
      getter format : WalFormat

      # Whether recovery also checks legacy `{root}/wal/` when `{root}/{node_id}/wal/` is empty.
      getter? include_legacy_root_wal : Bool

      # Byte threshold at which `#append` automatically triggers a micro-segment flush.
      getter group_commit_bytes : Int64

      # Optional periodic flush interval for buffered WAL entries.
      getter group_commit_interval : Time::Span?

      # Whether IEEE CRC32 trailers are appended to `WalFormat::SequinsBincode` entries.
      getter? bincode_checksum : Bool

      # Detached immutable snapshot of buffered WAL entries ready for lock-free object-store upload.
      private struct PendingSnapshot
        # Target object-store key for this micro-segment.
        getter path : String
        # Serialized segment bytes to upload.
        getter data : Bytes
        # Number of WAL entries encoded in `data`.
        getter count : Int32
        # Sequence number of the first entry in this snapshot.
        getter first_seq : UInt64
        # Sequence number of the last entry in this snapshot.
        getter last_seq : UInt64
        # Timestamp when the earliest buffered entry in this snapshot was appended.
        getter since : Time::Instant?

        # Creates a new `PendingSnapshot`.
        def initialize(
          @path : String,
          @data : Bytes,
          @count : Int32,
          @first_seq : UInt64,
          @last_seq : UInt64,
          @since : Time::Instant?,
        )
        end
      end

      @mutex = Sync::Mutex.new
      @io_mutex = Sync::Mutex.new
      @next_seq : UInt64 = 1_u64
      @next_segment_num : UInt64 = 1_u64
      @pending_buf = IO::Memory.new
      @pending_count : Int32 = 0
      @pending_first_seq : UInt64 = 0_u64
      @pending_last_seq : UInt64 = 0_u64
      @pending_since : Time::Instant? = nil
      @corrupt_entries_count = Atomic(Int64).new(0_i64)
      @flush_errors_count = Atomic(Int64).new(0_i64)
      @segment_writes_count = Atomic(Int64).new(0_i64)
      @bytes_written_total = Atomic(Int64).new(0_i64)
      @cached_segment_count = Atomic(Int32).new(0)
      @cached_watermark = Atomic(UInt64).new(0_u64)
      @closed = Atomic(Bool).new(false)
      @bg_stop : Channel(Nil)? = nil
      @bg_done : Channel(Nil)? = nil

      # Opens or initializes an `ObjectWal`, recovering the next sequence number
      # from existing segments and watermark files and optionally starting a
      # background group-commit flush fiber.
      def initialize(
        @store : IOStore::ObjectStore,
        @node_id : String = "local",
        @root : String = "",
        @max_segment_bytes : Int64 = 4_i64 * 1024 * 1024,
        @format : WalFormat = WalFormat::Qwal,
        @include_legacy_root_wal : Bool = false,
        @group_commit_bytes : Int64 = DEFAULT_GROUP_COMMIT_BYTES,
        group_commit_interval : Time::Span? = nil,
        @bincode_checksum : Bool = true,
        enable_background_flush : Bool = false,
      )
        raise ArgumentError.new("max_segment_bytes must be > 0") if @max_segment_bytes <= 0_i64
        raise ArgumentError.new("group_commit_bytes must be >= 0") if @group_commit_bytes < 0_i64
        @group_commit_interval = group_commit_interval || (enable_background_flush ? DEFAULT_GROUP_COMMIT_INTERVAL : nil)
        recover_next_seq
        if iv = @group_commit_interval
          if iv > Time::Span.zero
            start_background_flusher(iv)
          end
        end
      end

      # Stops any background flush fiber and synchronously flushes remaining buffered entries.
      def close : Nil
        return if @closed.swap(true)
        if stop = @bg_stop
          begin
            stop.close
          rescue Channel::ClosedError
          end
        end
        if done = @bg_done
          done.receive?
        end
        sync
      end

      # Returns the cumulative number of corrupt or truncated entries encountered during replay.
      def corrupt_entries_count : Int64
        @corrupt_entries_count.get
      end

      # Resets `#corrupt_entries_count` to zero.
      def reset_corrupt_entries_count : Nil
        @corrupt_entries_count.set(0_i64)
      end

      # Returns the cumulative number of object-store errors encountered while flushing segments.
      def flush_errors_count : Int64
        @flush_errors_count.get
      end

      # Resets `#flush_errors_count` to zero.
      def reset_flush_errors_count : Nil
        @flush_errors_count.set(0_i64)
      end

      # Returns the cumulative number of immutable WAL micro-segments successfully written.
      def segment_writes_count : Int64
        @segment_writes_count.get
      end

      # Returns the cumulative number of WAL segment bytes written to object storage.
      def bytes_written_total : Int64
        @bytes_written_total.get
      end

      # Returns the number of entries currently buffered in memory awaiting flush.
      def pending_entries_count : Int32
        @mutex.synchronize { @pending_count }
      end

      # Returns the object-store directory prefix for this node's WAL files (`{root}/{node_id}/wal`).
      def wal_dir : String
        StorePaths.join(@root, @node_id, "wal")
      end

      # Returns the legacy root WAL directory prefix (`{root}/wal`).
      def legacy_root_wal_dir : String
        StorePaths.join(@root, "wal")
      end

      # Returns the object-store path of the persisted durable watermark file.
      def watermark_path : String
        fname = @format.sequins_bincode? ? WATERMARK_BINARY_FILE : WATERMARK_TEXT_FILE
        StorePaths.join(wal_dir, fname)
      end

      # Returns the object-store path for WAL segment `seg_id`.
      def segment_path(seg_id : UInt64) : String
        width = @format.sequins_bincode? ? 8 : 20
        StorePaths.join(wal_dir, "#{SEGMENT_PREFIX}#{seg_id.to_s.rjust(width, '0')}#{SEGMENT_SUFFIX}")
      end

      # Returns all WAL segment object paths in ascending order.
      # Flushes any pending buffered entries first so callers observe all appended records.
      def segment_paths : Array(String)
        sync
        @io_mutex.synchronize do
          list_all_segment_paths_unlocked
        end
      end

      # Lists all WAL segment paths in sorted basename order without acquiring `@io_mutex`.
      private def list_all_segment_paths_unlocked : Array(String)
        found = list_segments_in(wal_dir)
        if found.empty? && @include_legacy_root_wal
          lroot = legacy_root_wal_dir
          found = list_segments_in(lroot) unless lroot == wal_dir
        end
        found.sort_by! { |p| File.basename(p) }
        found
      end

      # Lists all `segment_*.wal` object keys directly under `dir`.
      private def list_segments_in(dir : String) : Array(String)
        prefix = "#{dir}/"
        found = [] of String
        StorePaths.list_recursive(@store, prefix).each do |p|
          base = File.basename(p)
          if base.starts_with?(SEGMENT_PREFIX) && base.ends_with?(SEGMENT_SUFFIX)
            found << p
          end
        end
        found
      end

      # Flushes pending entries and returns the current number of WAL segment objects in storage.
      def segment_count : Int32
        paths = segment_paths
        @cached_segment_count.set(paths.size)
        paths.size
      end

      # O(1) in-memory cached WAL segment count (maintained across writes and truncations).
      def cached_segment_count : Int32
        @cached_segment_count.get
      end

      # O(1) in-memory cached durable watermark (maintained across startup, load, and persist).
      def cached_watermark : UInt64
        @cached_watermark.get
      end

      # Buffers an entry in memory and flushes an immutable micro-segment once
      # the effective group-commit size (`min(group_commit_bytes, max_segment_bytes)`)
      # or `group_commit_interval` threshold is reached. Object-store PUTs execute
      # outside `@mutex` (and asynchronously when background flushing is active)
      # so caller appends never stall behind in-flight I/O. Never rewrites an
      # already uploaded segment!
      def append(
        tag : String,
        payload : Bytes,
        timestamp_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        tenant_id : String = "default",
      ) : UInt64
        snapshot : PendingSnapshot? = nil
        seq = @mutex.synchronize do
          s = buffer_entry_unlocked(tag, payload, timestamp_ns, tenant_id)

          threshold = effective_flush_threshold_bytes
          should_flush = (@pending_buf.size.to_i64 >= threshold)
          if !should_flush && (iv = @group_commit_interval) && (since = @pending_since)
            should_flush = (Time.instant - since) >= iv
          end

          snapshot = take_pending_snapshot_unlocked if should_flush
          s
        end

        if snap = snapshot
          if @bg_stop && !@closed.get
            spawn do
              begin
                write_segment_snapshot(snap)
              rescue
                # Failed bytes were already re-queued into @pending_buf and
                # flush_errors_count incremented inside write_segment_snapshot.
              end
            end
          else
            write_segment_snapshot(snap)
          end
        end
        seq
      end

      # Group-commits multiple `{tag, payload, timestamp_ns}` entries in a single
      # immutable micro-segment flush.
      def append_batch(
        entries : Array({String, Bytes, Int64}),
        tenant_id : String = "default",
      ) : Array(UInt64)
        return [] of UInt64 if entries.empty?
        snapshots = [] of PendingSnapshot
        seqs = @mutex.synchronize do
          out = Array(UInt64).new(entries.size)
          entries.each do |tag, payload, ts|
            out << buffer_entry_unlocked(tag, payload, ts, tenant_id)
            if @pending_buf.size.to_i64 >= @max_segment_bytes
              if snap = take_pending_snapshot_unlocked
                snapshots << snap
              end
            end
          end
          if @pending_count > 0
            if snap = take_pending_snapshot_unlocked
              snapshots << snap
            end
          end
          out
        end

        write_snapshots_or_requeue(snapshots)
        seqs
      end

      # Group-commits multiple `{tag, payload, timestamp_ns, tenant_id}` entries
      # in a single immutable micro-segment flush.
      def append_batch(entries : Array({String, Bytes, Int64, String})) : Array(UInt64)
        return [] of UInt64 if entries.empty?
        snapshots = [] of PendingSnapshot
        seqs = @mutex.synchronize do
          out = Array(UInt64).new(entries.size)
          entries.each do |tag, payload, ts, tid|
            out << buffer_entry_unlocked(tag, payload, ts, tid)
            if @pending_buf.size.to_i64 >= @max_segment_bytes
              if snap = take_pending_snapshot_unlocked
                snapshots << snap
              end
            end
          end
          if @pending_count > 0
            if snap = take_pending_snapshot_unlocked
              snapshots << snap
            end
          end
          out
        end

        write_snapshots_or_requeue(snapshots)
        seqs
      end

      # Explicitly flushes all buffered entries as a single immutable micro-segment.
      # Returns the number of entries flushed.
      def sync : Int32
        snap = @mutex.synchronize { take_pending_snapshot_unlocked }
        if snap
          write_segment_snapshot(snap)
          snap.count
        else
          # Acquire and release @io_mutex to ensure any in-flight background flush has landed
          @io_mutex.synchronize { }
          0
        end
      end

      # Replays all valid entries across all segments in ascending `seq` order
      # with `entry.seq > after_seq`, stopping cleanly on any torn or corrupted tail
      # while incrementing `corrupt_entries_count`.
      def replay(after_seq : UInt64 = 0_u64, &block : WalEntry ->) : Nil
        paths = segment_paths
        paths.each do |path|
          bytes = @store.get_if_exists(path)
          next unless bytes
          parse_segment(bytes) do |entry|
            yield entry if entry.seq > after_seq
          end
        end
      end

      # Deletes every WAL segment whose maximum valid entry sequence is
      # `<= durable_watermark`. Returns the number of deleted segments.
      def truncate_before(durable_watermark : UInt64) : Int32
        sync
        @io_mutex.synchronize do
          to_delete = [] of String
          list_all_segment_paths_unlocked.each do |path|
            bytes = @store.get_if_exists(path)
            next unless bytes
            max_seq = 0_u64
            has_entries = false
            parse_segment(bytes) do |entry|
              has_entries = true
              max_seq = entry.seq if entry.seq > max_seq
            end

            if !has_entries || max_seq <= durable_watermark
              to_delete << path
            end
          end

          return 0 if to_delete.empty?
          @store.delete_many(to_delete)
          rem = @cached_segment_count.get - to_delete.size
          @cached_segment_count.set(rem < 0 ? 0 : rem)
          to_delete.size
        end
      end

      # Persists the durable flushed sequence `watermark` to object storage and updates
      # `#cached_watermark`.
      def persist_watermark(watermark : UInt64) : Nil
        sync
        @io_mutex.synchronize do
          if @format.sequins_bincode?
            buf = Bytes.new(8)
            IO::ByteFormat::LittleEndian.encode(watermark, buf)
            @store.put(StorePaths.join(wal_dir, WATERMARK_BINARY_FILE), buf)
          else
            @store.put(StorePaths.join(wal_dir, WATERMARK_TEXT_FILE), watermark.to_s.to_slice)
          end
          @cached_watermark.set(watermark)
        end
      end

      # Loads the highest persisted durable watermark from object storage and updates
      # `#cached_watermark`. Returns `0` if no watermark file exists yet.
      def load_watermark : UInt64
        @io_mutex.synchronize do
          wm = load_watermark_unlocked
          @cached_watermark.set(wm)
          wm
        end
      end

      # Maps a signal tag string (e.g. `"traces"`, `"logs"`, `"metrics"`, `"profiles"`)
      # to its 1-byte `SequinsBincode` tag code.
      def self.tag_to_bincode_u8(tag : String) : UInt8
        case tag.downcase
        when "traces", "spans", "otlp.traces" then 0_u8
        when "logs", "otlp.logs"              then 1_u8
        when "metrics", "otlp.metrics"        then 2_u8
        when "profiles", "otlp.profiles"      then 3_u8
        else                                       0_u8
        end
      end

      # Maps a 1-byte `SequinsBincode` tag code back to its canonical signal tag string.
      def self.bincode_u8_to_tag(code : UInt8) : String
        case code
        when 0_u8 then "traces"
        when 1_u8 then "logs"
        when 2_u8 then "metrics"
        when 3_u8 then "profiles"
        else           "unknown_#{code}"
        end
      end

      # Returns the effective buffered byte threshold that triggers a micro-segment flush.
      private def effective_flush_threshold_bytes : Int64
        return 0_i64 if @group_commit_bytes == 0_i64
        Math.min(@group_commit_bytes, @max_segment_bytes)
      end

      # Spawns the periodic background group-commit flush fiber ticking every `interval`.
      private def start_background_flusher(interval : Time::Span) : Nil
        stop = Channel(Nil).new
        done = Channel(Nil).new(1)
        @bg_stop = stop
        @bg_done = done

        spawn do
          begin
            loop do
              select
              when stop.receive?
                break
              when timeout(interval)
                begin
                  snap = @mutex.synchronize do
                    if @pending_count > 0 && (since = @pending_since) && (Time.instant - since) >= interval
                      take_pending_snapshot_unlocked
                    else
                      nil
                    end
                  end
                  write_segment_snapshot(snap) if snap
                rescue
                  # Transient object-store error: failed snapshot was already
                  # re-queued into @pending_buf and flush_errors_count incremented.
                  # Keep the background flusher fiber alive so subsequent ticks retry!
                end
              end
            end
          ensure
            done.send(nil) rescue nil
          end
        end
      end

      # Encodes and appends a single entry into `@pending_buf` while holding `@mutex`.
      private def buffer_entry_unlocked(
        tag : String,
        payload : Bytes,
        timestamp_ns : Int64,
        tenant_id : String = "default",
      ) : UInt64
        seq = @next_seq
        @next_seq += 1_u64

        if @pending_count == 0
          @pending_first_seq = seq
          @pending_since = Time.instant
        end
        @pending_last_seq = seq if seq > @pending_last_seq

        if @format.sequins_bincode?
          encode_bincode_entry(@pending_buf, seq, tag, timestamp_ns, payload, tenant_id)
        else
          encode_qwal_entry(@pending_buf, seq, tag, timestamp_ns, payload, tenant_id)
        end

        @pending_count += 1
        seq
      end

      # Atomically detaches the buffered bytes under `@mutex` so object-store
      # upload runs completely outside `@mutex`.
      private def take_pending_snapshot_unlocked : PendingSnapshot?
        return nil if @pending_count == 0
        count = @pending_count
        first_seq = @pending_first_seq
        last_seq = @pending_last_seq
        since = @pending_since
        seg_id = if @format.sequins_bincode?
                   num = @next_segment_num
                   @next_segment_num += 1_u64
                   num
                 else
                   first_seq
                 end
        path = segment_path(seg_id)
        slice = @pending_buf.to_slice
        copy = Bytes.new(slice.size)
        slice.copy_to(copy) unless slice.empty?

        @pending_buf.clear
        @pending_count = 0
        @pending_first_seq = 0_u64
        @pending_last_seq = 0_u64
        @pending_since = nil
        PendingSnapshot.new(path, copy, count, first_seq, last_seq, since)
      end

      # Uploads a sequence of snapshots in order, re-queuing any remaining snapshots on failure.
      private def write_snapshots_or_requeue(snapshots : Array(PendingSnapshot)) : Nil
        snapshots.each_with_index do |snap, idx|
          begin
            write_segment_snapshot(snap)
          rescue ex
            ((idx + 1)...snapshots.size).each do |rem_idx|
              requeue_failed_snapshot(snapshots[rem_idx])
            end
            raise ex
          end
        end
      end

      # Re-inserts a failed upload snapshot back into `@pending_buf` in sequence order for retry.
      private def requeue_failed_snapshot(snap : PendingSnapshot) : Nil
        @mutex.synchronize do
          if @pending_count == 0
            @pending_buf.clear
            @pending_buf.write(snap.data) unless snap.data.empty?
            @pending_count = snap.count
            @pending_first_seq = snap.first_seq
            @pending_last_seq = snap.last_seq
            @pending_since = snap.since || Time.instant
          elsif snap.first_seq < @pending_first_seq
            existing = @pending_buf.to_slice
            existing_copy = Bytes.new(existing.size)
            existing.copy_to(existing_copy) unless existing.empty?
            @pending_buf.clear
            @pending_buf.write(snap.data) unless snap.data.empty?
            @pending_buf.write(existing_copy) unless existing_copy.empty?
            @pending_count += snap.count
            @pending_first_seq = snap.first_seq
            @pending_last_seq = snap.last_seq if snap.last_seq > @pending_last_seq
            if s = snap.since
              cur_s = @pending_since
              @pending_since = (cur_s.nil? || s < cur_s) ? s : cur_s
            end
          else
            @pending_buf.write(snap.data) unless snap.data.empty?
            @pending_count += snap.count
            @pending_last_seq = snap.last_seq if snap.last_seq > @pending_last_seq
            if @pending_since.nil?
              @pending_since = snap.since || Time.instant
            end
          end
        end
      end

      # Uploads `snap` to object storage under `@io_mutex`, re-queuing it on transient error.
      private def write_segment_snapshot(snap : PendingSnapshot) : Nil
        @io_mutex.synchronize do
          begin
            @store.put(snap.path, snap.data)
            @segment_writes_count.add(1_i64)
            @bytes_written_total.add(snap.data.size.to_i64)
            @cached_segment_count.add(1)
          rescue ex
            @flush_errors_count.add(1_i64)
            requeue_failed_snapshot(snap)
            raise ex
          end
        end
      end

      # Reads the highest durable watermark across primary and legacy paths without acquiring `@io_mutex`.
      private def load_watermark_unlocked : UInt64
        candidates = if @format.sequins_bincode?
                       [
                         StorePaths.join(wal_dir, WATERMARK_BINARY_FILE),
                         StorePaths.join(wal_dir, WATERMARK_TEXT_FILE),
                       ]
                     else
                       [
                         StorePaths.join(wal_dir, WATERMARK_TEXT_FILE),
                         StorePaths.join(wal_dir, WATERMARK_BINARY_FILE),
                       ]
                     end
        if @include_legacy_root_wal
          lroot = legacy_root_wal_dir
          if lroot != wal_dir
            candidates << StorePaths.join(lroot, WATERMARK_BINARY_FILE)
            candidates << StorePaths.join(lroot, WATERMARK_TEXT_FILE)
          end
        end

        best = 0_u64
        candidates.each do |path|
          raw = @store.get_if_exists(path)
          next unless raw
          val = decode_watermark_bytes(path, raw)
          best = val if val > best
        end
        best
      end

      # Decodes a binary (8-byte LE `UInt64`) or ASCII decimal watermark payload.
      private def decode_watermark_bytes(path : String, raw : Bytes) : UInt64
        return 0_u64 if raw.empty?
        if File.basename(path) == WATERMARK_BINARY_FILE && raw.size == 8
          IO::ByteFormat::LittleEndian.decode(UInt64, raw)
        else
          str = String.new(raw).strip
          if parsed = str.to_u64?
            parsed
          elsif raw.size == 8
            IO::ByteFormat::LittleEndian.decode(UInt64, raw)
          else
            0_u64
          end
        end
      end

      # Scans existing watermark and tail WAL segments on startup to initialize `@next_seq` and `@next_segment_num`.
      private def recover_next_seq : Nil
        max_seq = load_watermark_unlocked
        @cached_watermark.set(max_seq)
        max_seg_num = 0_u64
        paths = list_all_segment_paths_unlocked
        @cached_segment_count.set(paths.size)

        paths.each do |path|
          base = File.basename(path)
          if File.dirname(path) == wal_dir && base.starts_with?(SEGMENT_PREFIX) && base.ends_with?(SEGMENT_SUFFIX)
            stem = base[SEGMENT_PREFIX.size...(base.size - SEGMENT_SUFFIX.size)]
            if num = stem.to_u64?
              max_seg_num = num if num > max_seg_num
            end
          end
        end

        # Scan backwards from the tail segment until we find a valid entry
        # (fast O(1) in the normal case, and recovers cleanly if the tail segment is
        # empty or completely corrupt so sequence numbers never collide).
        paths.reverse_each do |path|
          raw = @store.get_if_exists(path)
          next unless raw && !raw.empty?
          found_any = false
          parse_segment(raw) do |entry|
            found_any = true
            max_seq = entry.seq if entry.seq > max_seq
          end
          break if found_any
        end

        @next_seq = max_seq + 1_u64
        @next_segment_num = max_seg_num + 1_u64
      end

      # Encodes a v1 (`QWAL`) or v2 (`QWA2`, multi-tenant) entry with trailing IEEE CRC32 into `io`.
      private def encode_qwal_entry(
        io : IO::Memory,
        seq : UInt64,
        tag : String,
        timestamp_ns : Int64,
        payload : Bytes,
        tenant_id : String = "default",
      ) : Nil
        tag_bytes = tag.to_slice
        if tenant_id == "default"
          frame_len = HEADER_SIZE + tag_bytes.size + payload.size
          frame_io = IO::Memory.new(frame_len)
          frame_io.write_bytes(ENTRY_MAGIC, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(seq, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(timestamp_ns, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(tag_bytes.size.to_u32, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(payload.size.to_u32, IO::ByteFormat::LittleEndian)
          frame_io.write(tag_bytes) if tag_bytes.size > 0
          frame_io.write(payload) if payload.size > 0
        else
          tenant_bytes = tenant_id.to_slice
          frame_len = HEADER_SIZE_V2 + tag_bytes.size + tenant_bytes.size + payload.size
          frame_io = IO::Memory.new(frame_len)
          frame_io.write_bytes(ENTRY_MAGIC_V2, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(seq, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(timestamp_ns, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(tag_bytes.size.to_u32, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(tenant_bytes.size.to_u32, IO::ByteFormat::LittleEndian)
          frame_io.write_bytes(payload.size.to_u32, IO::ByteFormat::LittleEndian)
          frame_io.write(tag_bytes) if tag_bytes.size > 0
          frame_io.write(tenant_bytes) if tenant_bytes.size > 0
          frame_io.write(payload) if payload.size > 0
        end

        frame_slice = frame_io.to_slice
        crc = Digest::CRC32.checksum(frame_slice)

        io.write(frame_slice)
        io.write_bytes(crc, IO::ByteFormat::LittleEndian)
      end

      # Encodes Sequins bincode entry:
      # - v3 multi-tenant checksummed (`tenant_id != "default"`):
      #   `[u64 LE entry_len = 25 + proto_len + 8 + tenant_len + 4][u64 seq][u64 ts][u8 tag][u64 proto_len][proto][u32 "TEN3"][u32 tenant_len][tenant][u32 LE crc32]`
      # - v2 checksummed (`@bincode_checksum == true`, `tenant_id == "default"`):
      #   `[u64 LE entry_len = 25 + proto_len + 4][u64 seq][u64 ts][u8 tag][u64 proto_len][proto][u32 LE crc32]`
      # - legacy v1 (`@bincode_checksum == false`, `tenant_id == "default"`):
      #   `[u64 LE entry_len = 25 + proto_len][u64 seq][u64 ts][u8 tag][u64 proto_len][proto]`
      private def encode_bincode_entry(
        io : IO::Memory,
        seq : UInt64,
        tag : String,
        timestamp_ns : Int64,
        payload : Bytes,
        tenant_id : String = "default",
      ) : Nil
        has_tenant = tenant_id != "default"
        tenant_bytes = has_tenant ? tenant_id.to_slice : Bytes.empty
        body_len = BINCODE_FIXED_HEADER + payload.size + (has_tenant ? (8 + tenant_bytes.size) : 0)
        body_io = IO::Memory.new(body_len)
        body_io.write_bytes(seq, IO::ByteFormat::LittleEndian)
        body_io.write_bytes(timestamp_ns.to_u64!, IO::ByteFormat::LittleEndian)
        body_io.write_byte(ObjectWal.tag_to_bincode_u8(tag))
        body_io.write_bytes(payload.size.to_u64, IO::ByteFormat::LittleEndian)
        body_io.write(payload) unless payload.empty?
        if has_tenant
          body_io.write_bytes(BINCODE_TENANT_MAGIC, IO::ByteFormat::LittleEndian)
          body_io.write_bytes(tenant_bytes.size.to_u32, IO::ByteFormat::LittleEndian)
          body_io.write(tenant_bytes) unless tenant_bytes.empty?
        end
        body_slice = body_io.to_slice

        if @bincode_checksum || has_tenant
          entry_len = (body_len + CRC_SIZE).to_u64
          crc = Digest::CRC32.checksum(body_slice)
          io.write_bytes(entry_len, IO::ByteFormat::LittleEndian)
          io.write(body_slice)
          io.write_bytes(crc, IO::ByteFormat::LittleEndian)
        else
          io.write_bytes(body_len.to_u64, IO::ByteFormat::LittleEndian)
          io.write(body_slice)
        end
      end

      # Detects the segment wire format from its leading bytes and yields each valid `WalEntry`.
      private def parse_segment(bytes : Bytes, &block : WalEntry ->) : Nil
        return if bytes.empty?
        if bytes.size < 4
          @corrupt_entries_count.add(1_i64)
          return
        end
        first_u32 = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4])
        if first_u32 == ENTRY_MAGIC || first_u32 == ENTRY_MAGIC_V2
          parse_qwal_segment(bytes) { |e| yield e }
        else
          parse_bincode_segment(bytes) { |e| yield e }
        end
      end

      # Parses a `QWAL`/`QWA2` segment, validating CRC32 checksums and stopping on corruption.
      private def parse_qwal_segment(bytes : Bytes, &block : WalEntry ->) : Nil
        pos = 0
        total = bytes.size

        while pos < total
          if pos + 4 > total
            @corrupt_entries_count.add(1_i64)
            break
          end

          magic = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos, 4])
          if magic == ENTRY_MAGIC
            if pos + HEADER_SIZE + CRC_SIZE > total
              @corrupt_entries_count.add(1_i64)
              break
            end

            seq = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos + 4, 8])
            timestamp_ns = IO::ByteFormat::LittleEndian.decode(Int64, bytes[pos + 12, 8])
            tag_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 20, 4]).to_i64
            payload_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 24, 4]).to_i64

            if tag_len < 0 || payload_len < 0
              @corrupt_entries_count.add(1_i64)
              break
            end

            frame_len_i64 = HEADER_SIZE.to_i64 + tag_len + payload_len
            if pos.to_i64 + frame_len_i64 + CRC_SIZE.to_i64 > total.to_i64
              @corrupt_entries_count.add(1_i64)
              break
            end

            frame_len = frame_len_i64.to_i32
            frame_slice = bytes[pos, frame_len]
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + frame_len, CRC_SIZE])
            actual_crc = Digest::CRC32.checksum(frame_slice)
            unless stored_crc == actual_crc
              @corrupt_entries_count.add(1_i64)
              break
            end

            tag_start = pos + HEADER_SIZE
            tag = tag_len > 0 ? String.new(bytes[tag_start, tag_len.to_i32]) : ""

            payload_start = tag_start + tag_len.to_i32
            payload_copy = Bytes.new(payload_len.to_i32)
            if payload_len > 0
              bytes[payload_start, payload_len.to_i32].copy_to(payload_copy)
            end

            yield WalEntry.new(seq, tag, timestamp_ns, payload_copy, tenant_id: "default")
            pos += frame_len + CRC_SIZE
          elsif magic == ENTRY_MAGIC_V2
            if pos + HEADER_SIZE_V2 + CRC_SIZE > total
              @corrupt_entries_count.add(1_i64)
              break
            end

            seq = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos + 4, 8])
            timestamp_ns = IO::ByteFormat::LittleEndian.decode(Int64, bytes[pos + 12, 8])
            tag_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 20, 4]).to_i64
            tenant_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 24, 4]).to_i64
            payload_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 28, 4]).to_i64

            if tag_len < 0 || tenant_len < 0 || payload_len < 0
              @corrupt_entries_count.add(1_i64)
              break
            end

            frame_len_i64 = HEADER_SIZE_V2.to_i64 + tag_len + tenant_len + payload_len
            if pos.to_i64 + frame_len_i64 + CRC_SIZE.to_i64 > total.to_i64
              @corrupt_entries_count.add(1_i64)
              break
            end

            frame_len = frame_len_i64.to_i32
            frame_slice = bytes[pos, frame_len]
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + frame_len, CRC_SIZE])
            actual_crc = Digest::CRC32.checksum(frame_slice)
            unless stored_crc == actual_crc
              @corrupt_entries_count.add(1_i64)
              break
            end

            tag_start = pos + HEADER_SIZE_V2
            tag = tag_len > 0 ? String.new(bytes[tag_start, tag_len.to_i32]) : ""

            tenant_start = tag_start + tag_len.to_i32
            tid = tenant_len > 0 ? String.new(bytes[tenant_start, tenant_len.to_i32]) : "default"

            payload_start = tenant_start + tenant_len.to_i32
            payload_copy = Bytes.new(payload_len.to_i32)
            if payload_len > 0
              bytes[payload_start, payload_len.to_i32].copy_to(payload_copy)
            end

            yield WalEntry.new(seq, tag, timestamp_ns, payload_copy, tenant_id: tid)
            pos += frame_len + CRC_SIZE
          else
            @corrupt_entries_count.add(1_i64)
            break
          end
        end
      end

      # Parses a `SequinsBincode` (v1/v2/v3) segment, validating bounds and CRC32 trailers.
      private def parse_bincode_segment(bytes : Bytes, &block : WalEntry ->) : Nil
        pos = 0
        total = bytes.size

        while pos < total
          if pos + 8 > total
            @corrupt_entries_count.add(1_i64)
            break
          end

          entry_len_u64 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos, 8])
          remaining_u64 = (total - pos - 8).to_u64
          if entry_len_u64 < BINCODE_FIXED_HEADER.to_u64 || entry_len_u64 > remaining_u64
            @corrupt_entries_count.add(1_i64)
            break
          end

          entry_start = pos + 8
          entry_len = entry_len_u64.to_i32

          seq = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[entry_start, 8])
          ts_u64 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[entry_start + 8, 8])
          tag_code = bytes[entry_start + 16]
          proto_len_u64 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[entry_start + 17, 8])

          # Bounds-check proto_len_u64 before any arithmetic or slicing to prevent
          # UInt64 OverflowError / IndexError on corrupted WAL bytes.
          max_proto_len_u64 = entry_len_u64 - BINCODE_FIXED_HEADER.to_u64
          if proto_len_u64 > max_proto_len_u64
            @corrupt_entries_count.add(1_i64)
            break
          end

          body_len_u64 = BINCODE_FIXED_HEADER.to_u64 + proto_len_u64
          trailer_len_u64 = entry_len_u64 - body_len_u64
          tenant_id = "default"
          if trailer_len_u64 == CRC_SIZE.to_u64
            # Checksummed v2 SequinsBincode entry: verify IEEE CRC32 trailer
            body_len = body_len_u64.to_i32
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[entry_start + body_len, CRC_SIZE])
            actual_crc = Digest::CRC32.checksum(bytes[entry_start, body_len])
            unless stored_crc == actual_crc
              @corrupt_entries_count.add(1_i64)
              break
            end
          elsif trailer_len_u64 == 0_u64
            # Legacy v1 unchecksummed SequinsBincode entry (backward-compatible)
          elsif trailer_len_u64 >= 12_u64
            # Checksummed v3 SequinsBincode entry with tenant_id extension
            ext_off = entry_start + body_len_u64.to_i32
            ext_magic = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[ext_off, 4])
            unless ext_magic == BINCODE_TENANT_MAGIC
              @corrupt_entries_count.add(1_i64)
              break
            end
            tenant_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[ext_off + 4, 4]).to_u64
            if tenant_len > trailer_len_u64 - 12_u64 || trailer_len_u64 != 8_u64 + tenant_len + CRC_SIZE.to_u64
              @corrupt_entries_count.add(1_i64)
              break
            end
            expected_body_u64 = body_len_u64 + 8_u64 + tenant_len
            full_body_len = expected_body_u64.to_i32
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[entry_start + full_body_len, CRC_SIZE])
            actual_crc = Digest::CRC32.checksum(bytes[entry_start, full_body_len])
            unless stored_crc == actual_crc
              @corrupt_entries_count.add(1_i64)
              break
            end
            tenant_id = tenant_len > 0_u64 ? String.new(bytes[ext_off + 8, tenant_len.to_i32]) : "default"
          else
            @corrupt_entries_count.add(1_i64)
            break
          end

          proto_len = proto_len_u64.to_i32
          payload_copy = Bytes.new(proto_len)
          if proto_len > 0
            bytes[entry_start + BINCODE_FIXED_HEADER, proto_len].copy_to(payload_copy)
          end

          yield WalEntry.new(seq, ObjectWal.bincode_u8_to_tag(tag_code), ts_u64.to_i64!, payload_copy, tenant_id: tenant_id)
          pos = entry_start + entry_len
        end
      end
    end
  end
end
