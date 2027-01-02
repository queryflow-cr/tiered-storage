require "arrow-parquet"

module QueryFlow
  # Generalized hot/cold tiered columnar storage engine combining an in-memory
  # `BatchChain` hot tier, durable `ObjectWal`, transactional `TableManifest`,
  # and immutable cold Parquet/Vortex files with co-located Bloom/Trigram
  # (`CompanionIndex`) and BM25 full-text skip indexes.
  #
  # ```
  # require "queryflow-tiered-storage"
  #
  # store = IOStore::MemoryObjectStore.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
  # ])
  # config = QueryFlow::Tiered::TieredConfig.new(
  #   table_name: "logs",
  #   cold_root: "logs",
  #   time_column: "ts",
  #   bloom_columns: ["service"],
  # )
  # table = QueryFlow::Tiered::TieredTable.new(schema, store, config)
  # table.release
  # ```
  module Tiered
    # Controls which storage tiers a query scans.
    #
    # ```
    # hot_view = table.scoped(QueryFlow::Tiered::QueryScope::HotOnly)
    # cold_view = table.scoped(QueryFlow::Tiered::QueryScope::ColdOnly)
    # ```
    enum QueryScope : UInt8
      # Scan both the in-memory hot `BatchChain` and immutable cold files.
      All
      # Scan only the in-memory hot `BatchChain` tier.
      HotOnly
      # Scan only immutable cold Parquet/Vortex files.
      ColdOnly
    end

    # Point-in-time snapshot of a `TieredTable`'s hot, cold, and WAL state.
    #
    # ```
    # stats = table.stats
    # stats.hot_rows          # => 1024
    # stats.cold_files        # => 4
    # stats.durable_watermark # => 12_u64
    # ```
    struct StorageStats
      # Number of unflushed batches currently held in the hot `BatchChain`.
      getter hot_batches : Int32

      # Total logical rows across all unflushed hot batches.
      getter hot_rows : Int64

      # Number of immutable cold Parquet/Vortex files tracked for the table.
      getter cold_files : Int32

      # Total size in bytes of all tracked immutable cold files.
      getter cold_bytes : Int64

      # Number of WAL segment objects currently persisted in object storage.
      getter wal_segments : Int32

      # Highest WAL sequence number durably flushed to cold storage.
      getter durable_watermark : UInt64

      # Creates a new `StorageStats` snapshot.
      def initialize(
        @hot_batches : Int32 = 0,
        @hot_rows : Int64 = 0_i64,
        @cold_files : Int32 = 0,
        @cold_bytes : Int64 = 0_i64,
        @wal_segments : Int32 = 0,
        @durable_watermark : UInt64 = 0_u64,
      )
      end
    end

    # Summary of work performed during a tiered storage maintenance pass.
    #
    # ```
    # stats = table.run_maintenance(pool)
    # stats.flushed_rows          # => 50_000
    # stats.compacted_files       # => 3
    # stats.deleted_expired_files # => 1
    # ```
    struct MaintenanceStats
      # Number of hot batches flushed to cold storage during the maintenance pass.
      getter flushed_batches : Int32

      # Total logical rows flushed from hot to cold storage.
      getter flushed_rows : Int64

      # Number of cold files compacted into larger merged files.
      getter compacted_files : Int32

      # Number of expired cold files deleted by retention enforcement.
      getter deleted_expired_files : Int32

      # Creates a new `MaintenanceStats` summary.
      def initialize(
        @flushed_batches : Int32 = 0,
        @flushed_rows : Int64 = 0_i64,
        @compacted_files : Int32 = 0,
        @deleted_expired_files : Int32 = 0,
      )
      end
    end

    # Cross-backend `ObjectStore` path listing helper supporting both
    # hierarchical (`LocalObjectStore`) and flat prefix (`MemoryObjectStore`,
    # `S3ObjectStore`) object stores uniformly.
    #
    # ```
    # key = QueryFlow::Tiered::StorePaths.join("logs", "node-1", "cold")
    # key # => "logs/node-1/cold"
    #
    # store = IOStore::MemoryObjectStore.new
    # store.put("logs/a.parquet", Bytes[1])
    # QueryFlow::Tiered::StorePaths.list_recursive(store, "logs/") # => ["logs/a.parquet"]
    # ```
    module StorePaths
      extend self

      # Joins non-empty path segments with `'/'`, stripping leading and trailing slashes
      # from each segment.
      def join(*parts : String) : String
        cleaned = [] of String
        parts.each do |part|
          s = part.strip('/')
          cleaned << s unless s.empty?
        end
        cleaned.join('/')
      end

      # Returns full relative object keys under `prefix` in sorted order.
      def list_recursive(store : IOStore::ObjectStore, prefix : String = "") : Array(String)
        clean = prefix.lstrip('/')
        if store.is_a?(IOStore::LocalObjectStore)
          results = [] of String
          walk_local(store, clean, results)
          results.sort!
          results
        else
          entries = store.list(clean)
          entries.sort!
          entries
        end
      end

      # Recursively collects relative keys under `prefix` from a `LocalObjectStore`.
      private def walk_local(
        store : IOStore::LocalObjectStore,
        prefix : String,
        out_paths : Array(String),
      ) : Nil
        trimmed = prefix.rstrip('/')
        base_fs = store.resolve(trimmed)
        if Dir.exists?(base_fs)
          collect_dir(base_fs, trimmed, out_paths)
        elsif !trimmed.empty?
          parent_rel = File.dirname(trimmed)
          parent_rel = "" if parent_rel == "."
          parent_fs = store.resolve(parent_rel)
          if Dir.exists?(parent_fs)
            all = [] of String
            collect_dir(parent_fs, parent_rel, all)
            all.each do |p|
              out_paths << p if p.starts_with?(prefix)
            end
          end
        end
      end

      # Recursively traverses `dir_fs` and appends relative file paths to `out_paths`.
      private def collect_dir(dir_fs : String, rel_prefix : String, out_paths : Array(String)) : Nil
        Dir.children(dir_fs).each do |child|
          child_fs = File.join(dir_fs, child)
          child_rel = rel_prefix.empty? ? child : "#{rel_prefix}/#{child}"
          if File.directory?(child_fs)
            collect_dir(child_fs, child_rel, out_paths)
          else
            out_paths << child_rel
          end
        end
      end
    end
  end
end
