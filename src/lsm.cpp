#include "lsm.hpp"
#include "kvlog.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace kvlog {
namespace {

constexpr std::uint8_t kMagic = 0x4C;  // 'L'
constexpr std::uint8_t kFlagPut = 0x00;
constexpr std::uint8_t kFlagTombstone = 0x01;
constexpr std::size_t kWalHdr = 14;
constexpr std::size_t kSparseStride = 16;

void put_u32(std::uint8_t* dst, std::uint32_t v) {
    dst[0] = static_cast<std::uint8_t>(v & 0xFF);
    dst[1] = static_cast<std::uint8_t>((v >> 8) & 0xFF);
    dst[2] = static_cast<std::uint8_t>((v >> 16) & 0xFF);
    dst[3] = static_cast<std::uint8_t>((v >> 24) & 0xFF);
}

std::uint32_t get_u32(const std::uint8_t* src) {
    return static_cast<std::uint32_t>(src[0]) |
           (static_cast<std::uint32_t>(src[1]) << 8) |
           (static_cast<std::uint32_t>(src[2]) << 16) |
           (static_cast<std::uint32_t>(src[3]) << 24);
}

}  // namespace

MiniLsmStore::MiniLsmStore(std::filesystem::path dir) : MiniLsmStore(std::move(dir), Config{}) {}

MiniLsmStore::MiniLsmStore(std::filesystem::path dir, Config cfg)
    : dir_(std::move(dir)), wal_path_(dir_ / "wal.log"), cfg_(cfg) {
    std::filesystem::create_directories(dir_);
    // Load any existing SSTable files in sorted numeric order.
    std::vector<std::filesystem::path> found;
    for (const auto& ent : std::filesystem::directory_iterator(dir_)) {
        if (ent.is_regular_file() && ent.path().extension() == ".sst") {
            found.push_back(ent.path());
        }
    }
    std::sort(found.begin(), found.end());
    for (const auto& p : found) {
        SSTableMeta meta;
        meta.path = p;
        std::string stem = p.stem().string();
        if (stem.rfind("sst_", 0) == 0) {
            meta.id = std::stoull(stem.substr(4));
            next_id_ = std::max(next_id_, meta.id + 1);
        }
        auto all = read_all_sstable(meta);
        if (!all.empty()) {
            meta.min_key = all.front().first;
            meta.max_key = all.back().first;
            meta.file_bytes = std::filesystem::file_size(p);
            if (cfg_.use_bloom) {
                meta.bloom = BloomFilter(all.size(), cfg_.bloom_bits_per_key);
                for (const auto& [k, _] : all) meta.bloom.add(k);
            }
            // Rebuild sparse index cleanly from disk.
            std::uint64_t off = 0;
            for (std::size_t i = 0; i < all.size(); ++i) {
                if (i % kSparseStride == 0) meta.sparse_index.push_back({all[i].first, off});
                const auto& val = all[i].second;
                off += 9 + all[i].first.size() + (val.has_value() ? val->size() : 0);
            }
            sstables_.push_back(std::move(meta));
        }
    }
    replay_wal();
}

void MiniLsmStore::replay_wal() {
    if (!std::filesystem::exists(wal_path_)) return;
    std::ifstream in(wal_path_, std::ios::binary);
    if (!in) throw std::runtime_error("Failed to open WAL for recovery: " + wal_path_.string());
    const std::uint64_t fsize = std::filesystem::file_size(wal_path_);
    std::uint64_t off = 0;
    std::array<std::uint8_t, kWalHdr> hdr{};
    while (fsize - off >= kWalHdr) {
        in.seekg(static_cast<std::streamoff>(off));
        if (!in.read(reinterpret_cast<char*>(hdr.data()), static_cast<std::streamsize>(kWalHdr))) break;
        if (hdr[0] != kMagic) break;
        const std::uint32_t stored_crc = get_u32(hdr.data() + 1);
        const std::uint32_t klen = get_u32(hdr.data() + 5);
        const std::uint32_t vlen = get_u32(hdr.data() + 9);
        const std::uint8_t flag = hdr[13];
        const auto record_size = static_cast<std::uint64_t>(kWalHdr) + klen + vlen;
        if (klen == 0 || (flag != kFlagPut && flag != kFlagTombstone) || record_size > fsize - off) break;

        std::string key(klen, '\0');
        std::string val(vlen, '\0');
        if (!in.read(key.data(), static_cast<std::streamsize>(klen))) break;
        if (vlen > 0 && !in.read(val.data(), static_cast<std::streamsize>(vlen))) break;

        std::string buf;
        buf.reserve(9 + static_cast<std::size_t>(klen) + vlen);
        buf.append(reinterpret_cast<const char*>(hdr.data() + 5), 9);
        buf.append(key);
        buf.append(val);
        if (Store::crc32(reinterpret_cast<const std::uint8_t*>(buf.data()), buf.size()) != stored_crc) break;

        if (flag == kFlagPut) {
            memtable_[key] = val;
            memtable_bytes_ += key.size() + val.size();
        } else {
            memtable_[key] = std::nullopt;
            memtable_bytes_ += key.size();
        }
        off += record_size;
    }
    if (in.bad()) throw std::runtime_error("Failed reading WAL during recovery: " + wal_path_.string());
    in.close();
    // Appending after an invalid tail would hide future records on the next
    // replay. Keep the CRC-validated prefix, as Bitcask recovery does.
    if (off < fsize) std::filesystem::resize_file(wal_path_, off);
}

void MiniLsmStore::append_wal(const std::string& key, const std::string& value, std::uint8_t flag) {
    if (wal_write_failed_) throw std::runtime_error("WAL write failed; reopen the store before retrying");
    if (key.empty()) throw std::invalid_argument("Key must not be empty");
    if (key.size() > std::numeric_limits<std::uint32_t>::max() ||
        value.size() > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("WAL record key or value is too large");
    }
    std::array<std::uint8_t, kWalHdr> hdr{};
    hdr[0] = kMagic;
    put_u32(hdr.data() + 5, static_cast<std::uint32_t>(key.size()));
    put_u32(hdr.data() + 9, static_cast<std::uint32_t>(value.size()));
    hdr[13] = flag;

    std::string buf;
    buf.reserve(9 + key.size() + value.size());
    buf.append(reinterpret_cast<const char*>(hdr.data() + 5), 9);
    buf.append(key);
    buf.append(value);
    put_u32(hdr.data() + 1, Store::crc32(reinterpret_cast<const std::uint8_t*>(buf.data()), buf.size()));

    if (!wal_writer_.is_open()) {
        wal_writer_.clear();
        wal_writer_.open(wal_path_, std::ios::binary | std::ios::app);
        if (!wal_writer_) throw std::runtime_error("Failed opening WAL: " + wal_path_.string());
    }
    wal_writer_.write(reinterpret_cast<const char*>(hdr.data()), static_cast<std::streamsize>(kWalHdr));
    wal_writer_.write(key.data(), static_cast<std::streamsize>(key.size()));
    if (!value.empty()) wal_writer_.write(value.data(), static_cast<std::streamsize>(value.size()));
    // Preserve the old per-mutation flush (to the OS, not fsync) before
    // updating counters and the memtable.
    wal_writer_.flush();
    if (!wal_writer_) {
        // A partial frame may be on disk. Do not append more records after
        // it until replay has repaired the tail.
        wal_write_failed_ = true;
        wal_writer_.close();
        throw std::runtime_error("Failed writing WAL: " + wal_path_.string());
    }
    physical_bytes_written_ += kWalHdr + key.size() + value.size();
}

void MiniLsmStore::close_wal_writer() {
    if (wal_write_failed_) throw std::runtime_error("WAL write failed; reopen the store before retrying");
    if (wal_writer_.is_open()) {
        wal_writer_.close();
        if (!wal_writer_) {
            wal_write_failed_ = true;
            throw std::runtime_error("Failed closing WAL: " + wal_path_.string());
        }
    }
}

void MiniLsmStore::clear_wal() {
    // Closing first is essential: an open stream could still refer to an
    // unlinked inode (POSIX), or prevent removal altogether (Windows).
    close_wal_writer();
    std::filesystem::remove(wal_path_);
}

MiniLsmStore::SSTableMeta MiniLsmStore::write_sstable(
    const std::map<std::string, std::optional<std::string>>& entries) {
    SSTableMeta meta;
    meta.id = next_id_++;
    std::ostringstream oss;
    oss << "sst_" << std::setw(6) << std::setfill('0') << meta.id << ".sst";
    meta.path = dir_ / oss.str();

    if (cfg_.use_bloom) {
        meta.bloom = BloomFilter(entries.size(), cfg_.bloom_bits_per_key);
    }

    auto temp_path = meta.path;
    temp_path += ".tmp";
    std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
    if (!out) throw std::runtime_error("Failed opening SSTable: " + temp_path.string());
    std::uint64_t off = 0;
    // Publish a table only when its complete contents have reached the OS.
    // In particular, a failed flush must leave the WAL recoverable.
    try {
        std::size_t idx = 0;
        for (const auto& [k, v] : entries) {
            if (idx == 0) meta.min_key = k;
            meta.max_key = k;
            if (idx % kSparseStride == 0) meta.sparse_index.push_back({k, off});
            if (cfg_.use_bloom) meta.bloom.add(k);

            std::uint8_t rec_hdr[9]{};
            const std::uint32_t klen = static_cast<std::uint32_t>(k.size());
            const std::uint32_t vlen = v.has_value() ? static_cast<std::uint32_t>(v->size()) : 0;
            const std::uint8_t flag = v.has_value() ? kFlagPut : kFlagTombstone;
            put_u32(rec_hdr, klen);
            put_u32(rec_hdr + 4, vlen);
            rec_hdr[8] = flag;

            out.write(reinterpret_cast<const char*>(rec_hdr), 9);
            out.write(k.data(), static_cast<std::streamsize>(klen));
            if (v.has_value() && vlen > 0) {
                out.write(v->data(), static_cast<std::streamsize>(vlen));
            }
            off += 9 + klen + vlen;
            ++idx;
        }
        out.close();
        if (!out) throw std::runtime_error("Failed writing SSTable: " + temp_path.string());
        std::filesystem::rename(temp_path, meta.path);
    } catch (...) {
        if (out.is_open()) out.close();
        std::error_code ignored;
        std::filesystem::remove(temp_path, ignored);
        throw;
    }
    meta.file_bytes = off;
    physical_bytes_written_ += off;
    return meta;
}

std::vector<std::pair<std::string, std::optional<std::string>>> MiniLsmStore::read_all_sstable(
    const SSTableMeta& meta) const {
    std::vector<std::pair<std::string, std::optional<std::string>>> out;
    std::ifstream in(meta.path, std::ios::binary);
    if (!in) return out;
    std::uint8_t hdr[9]{};
    while (in.read(reinterpret_cast<char*>(hdr), 9)) {
        const std::uint32_t klen = get_u32(hdr);
        const std::uint32_t vlen = get_u32(hdr + 4);
        const std::uint8_t flag = hdr[8];
        std::string key(klen, '\0');
        if (!in.read(key.data(), static_cast<std::streamsize>(klen))) break;
        if (flag == kFlagPut) {
            std::string val(vlen, '\0');
            if (vlen > 0 && !in.read(val.data(), static_cast<std::streamsize>(vlen))) break;
            out.emplace_back(std::move(key), std::move(val));
        } else {
            out.emplace_back(std::move(key), std::nullopt);
        }
    }
    return out;
}

std::optional<std::optional<std::string>> MiniLsmStore::lookup_sstable(
    const SSTableMeta& meta, const std::string& key) const {
    if (key < meta.min_key || key > meta.max_key) return std::nullopt;
    if (cfg_.use_bloom && !meta.bloom.may_contain(key)) {
        ++bloom_skips_;
        return std::nullopt;
    }

    // Binary search sparse index to seek near target key.
    std::uint64_t seek_off = 0;
    if (!meta.sparse_index.empty()) {
        auto it = std::upper_bound(
            meta.sparse_index.begin(), meta.sparse_index.end(), key,
            [](const std::string& k, const SparseEntry& se) { return k < se.key; });
        if (it != meta.sparse_index.begin()) {
            seek_off = std::prev(it)->offset;
        }
    }

    std::ifstream in(meta.path, std::ios::binary);
    if (!in) return std::nullopt;
    in.seekg(static_cast<std::streamoff>(seek_off));
    ++sstable_disk_reads_;

    std::uint8_t hdr[9]{};
    while (in.read(reinterpret_cast<char*>(hdr), 9)) {
        const std::uint32_t klen = get_u32(hdr);
        const std::uint32_t vlen = get_u32(hdr + 4);
        const std::uint8_t flag = hdr[8];
        std::string cur_key(klen, '\0');
        if (!in.read(cur_key.data(), static_cast<std::streamsize>(klen))) break;
        if (cur_key == key) {
            if (flag == kFlagTombstone) return std::optional<std::string>{std::nullopt};
            std::string val(vlen, '\0');
            if (vlen > 0 && !in.read(val.data(), static_cast<std::streamsize>(vlen))) break;
            return std::optional<std::string>{std::move(val)};
        }
        if (cur_key > key) {
            if (cfg_.use_bloom) ++bloom_false_positives_;
            return std::nullopt;
        }
        if (vlen > 0) in.seekg(static_cast<std::streamoff>(vlen), std::ios::cur);
    }
    if (cfg_.use_bloom) ++bloom_false_positives_;
    return std::nullopt;
}

void MiniLsmStore::put(const std::string& key, const std::string& value) {
    append_wal(key, value, kFlagPut);
    logical_bytes_written_ += key.size() + value.size();
    memtable_[key] = value;
    memtable_bytes_ += key.size() + value.size();
    if (memtable_bytes_ >= cfg_.memtable_flush_bytes) {
        flush();
    }
}

void MiniLsmStore::remove(const std::string& key) {
    append_wal(key, "", kFlagTombstone);
    logical_bytes_written_ += key.size();
    memtable_[key] = std::nullopt;
    memtable_bytes_ += key.size();
    if (memtable_bytes_ >= cfg_.memtable_flush_bytes) {
        flush();
    }
}

std::optional<std::string> MiniLsmStore::get(const std::string& key) const {
    if (auto it = memtable_.find(key); it != memtable_.end()) {
        return it->second;
    }
    for (auto it = sstables_.rbegin(); it != sstables_.rend(); ++it) {
        auto found = lookup_sstable(*it, key);
        if (found.has_value()) {
            return *found;
        }
    }
    return std::nullopt;
}

std::vector<std::pair<std::string, std::string>> MiniLsmStore::scan(
    const std::string& lo, const std::string& hi) const {
    std::map<std::string, std::optional<std::string>> merged;
    // Apply oldest -> newest so newer SSTables & memtable override older entries.
    for (const auto& sst : sstables_) {
        if (sst.max_key < lo || sst.min_key > hi) continue;
        ++sstable_disk_reads_;
        for (const auto& [k, v] : read_all_sstable(sst)) {
            if (k >= lo && k <= hi) merged[k] = v;
        }
    }
    for (auto it = memtable_.lower_bound(lo); it != memtable_.end() && it->first <= hi; ++it) {
        merged[it->first] = it->second;
    }
    std::vector<std::pair<std::string, std::string>> out;
    for (auto& [k, v] : merged) {
        if (v.has_value()) out.emplace_back(k, *v);
    }
    return out;
}

void MiniLsmStore::flush() {
    if (memtable_.empty()) return;
    close_wal_writer();
    sstables_.push_back(write_sstable(memtable_));
    clear_wal();
    memtable_.clear();
    memtable_bytes_ = 0;
    if (sstables_.size() >= cfg_.compact_trigger_tables) {
        compact();
    }
}

void MiniLsmStore::compact() {
    if (sstables_.empty()) return;
    std::map<std::string, std::optional<std::string>> merged;
    for (const auto& sst : sstables_) {
        for (auto& [k, v] : read_all_sstable(sst)) {
            merged[std::move(k)] = std::move(v);
        }
    }
    // Drop tombstones during full compaction.
    for (auto it = merged.begin(); it != merged.end();) {
        if (!it->second.has_value()) it = merged.erase(it);
        else ++it;
    }
    // A failed replacement write must not discard the existing tables.
    // Remove old tables oldest-first only after publishing the replacement.
    const auto old_count = sstables_.size();
    if (!merged.empty()) sstables_.push_back(write_sstable(merged));
    std::size_t removed = 0;
    try {
        for (; removed < old_count; ++removed) {
            std::filesystem::remove(sstables_[removed].path);
        }
    } catch (...) {
        sstables_.erase(sstables_.begin(), sstables_.begin() + removed);
        throw;
    }
    sstables_.erase(sstables_.begin(), sstables_.begin() + old_count);
    ++compactions_;
}

LsmStats MiniLsmStore::stats() const {
    std::uint64_t bytes = std::filesystem::exists(wal_path_) ? std::filesystem::file_size(wal_path_) : 0;
    for (const auto& sst : sstables_) bytes += sst.file_bytes;
    return LsmStats{
        .memtable_entries = memtable_.size(),
        .sstable_count = sstables_.size(),
        .compactions = compactions_,
        .disk_bytes = bytes,
        .logical_bytes_written = logical_bytes_written_,
        .physical_bytes_written = physical_bytes_written_,
        .sstable_disk_reads = sstable_disk_reads_,
        .bloom_skips = bloom_skips_,
        .bloom_false_positives = bloom_false_positives_,
    };
}

}  // namespace kvlog
