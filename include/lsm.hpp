#pragma once

#include "bloom.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace kvlog {

struct LsmStats {
    std::size_t memtable_entries = 0;
    std::size_t sstable_count = 0;
    std::size_t compactions = 0;
    std::uint64_t disk_bytes = 0;
    std::uint64_t logical_bytes_written = 0;
    std::uint64_t physical_bytes_written = 0;
    std::size_t sstable_disk_reads = 0;
    std::size_t bloom_skips = 0;
    std::size_t bloom_false_positives = 0;
};

// Minimal LevelDB/RocksDB-inspired LSM-tree engine:
//   - Write-Ahead Log (CRC32-framed) for durability across crashes
//   - Sorted Memtable (std::map) flushed into immutable sorted SSTables
//   - Sparse index (every 16 keys) + optional per-SSTable Bloom filter
//   - K-way sorted compaction dropping stale overwrites and tombstones
class MiniLsmStore {
public:
    struct Config {
        std::size_t memtable_flush_bytes = 16 * 1024;
        std::size_t compact_trigger_tables = 4;
        bool use_bloom = true;
        std::size_t bloom_bits_per_key = 10;
    };

    explicit MiniLsmStore(std::filesystem::path dir);
    MiniLsmStore(std::filesystem::path dir, Config cfg);
    ~MiniLsmStore() = default;

    MiniLsmStore(const MiniLsmStore&) = delete;
    MiniLsmStore& operator=(const MiniLsmStore&) = delete;

    void put(const std::string& key, const std::string& value);
    std::optional<std::string> get(const std::string& key) const;
    void remove(const std::string& key);
    std::vector<std::pair<std::string, std::string>> scan(const std::string& lo, const std::string& hi) const;
    void flush();
    void compact();
    LsmStats stats() const;

private:
    struct SparseEntry {
        std::string key;
        std::uint64_t offset = 0;
    };

    struct SSTableMeta {
        std::uint64_t id = 0;
        std::filesystem::path path;
        std::string min_key;
        std::string max_key;
        std::uint64_t file_bytes = 0;
        std::vector<SparseEntry> sparse_index;
        BloomFilter bloom;
    };

    void replay_wal();
    void append_wal(const std::string& key, const std::string& value, std::uint8_t flag);
    void close_wal_writer();
    void clear_wal();
    SSTableMeta write_sstable(const std::map<std::string, std::optional<std::string>>& entries);
    std::vector<std::pair<std::string, std::optional<std::string>>> read_all_sstable(const SSTableMeta& meta) const;
    std::optional<std::optional<std::string>> lookup_sstable(const SSTableMeta& meta, const std::string& key) const;

    std::filesystem::path dir_;
    std::filesystem::path wal_path_;
    std::ofstream wal_writer_;
    bool wal_write_failed_ = false;
    Config cfg_;
    std::uint64_t next_id_ = 1;
    std::map<std::string, std::optional<std::string>> memtable_;
    std::size_t memtable_bytes_ = 0;
    std::vector<SSTableMeta> sstables_;  // oldest -> newest

    std::uint64_t logical_bytes_written_ = 0;
    std::uint64_t physical_bytes_written_ = 0;
    std::size_t compactions_ = 0;
    mutable std::size_t sstable_disk_reads_ = 0;
    mutable std::size_t bloom_skips_ = 0;
    mutable std::size_t bloom_false_positives_ = 0;
};

}  // namespace kvlog
