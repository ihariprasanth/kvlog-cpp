#include "lsm.hpp"

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>

namespace fs = std::filesystem;

static void require(bool cond, const char* msg) {
    if (!cond) throw std::runtime_error(msg);
}

struct TempDir {
    fs::path path;
    TempDir() {
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        for (int i = 0; i < 100; ++i) {
            path = fs::temp_directory_path() /
                ("kvlog_wal_" + std::to_string(stamp) + "_" + std::to_string(i));
            if (fs::create_directory(path)) return;
        }
        throw std::runtime_error("could not create test directory");
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

template <class F>
static bool fails(F action) {
    try {
        action();
    } catch (const std::runtime_error&) {
        return true;
    }
    return false;
}

static kvlog::MiniLsmStore::Config config() {
    kvlog::MiniLsmStore::Config cfg;
    cfg.memtable_flush_bytes = 4096;
    cfg.compact_trigger_tables = 100;
    return cfg;
}

static void check_snapshot(const fs::path& source, const fs::path& copy,
                           const kvlog::MiniLsmStore::Config& cfg,
                           const std::string& value) {
    // Copy only after the mutations returned, while their writer remains open.
    fs::copy(source, copy, fs::copy_options::recursive);
    kvlog::MiniLsmStore recovered(copy, cfg);
    require(recovered.get("alpha") == value, "active WAL did not persist latest PUT");
    require(!recovered.get("deleted"), "active WAL lost a tombstone");
}

static void test_rotation() {
    TempDir temp;
    const auto dir = temp.path / "db";
    auto cfg = config();
    {
        kvlog::MiniLsmStore store(dir, cfg);
        store.put("alpha", "first");
        store.put("deleted", "old");
        store.put("alpha", "second");
        store.remove("deleted");
        check_snapshot(dir, temp.path / "first_snapshot", cfg, "second");
        store.flush();
        require(!fs::exists(dir / "wal.log"), "WAL not removed after flush");
        store.put("alpha", "third");
        store.put("deleted", "new");
        store.remove("deleted");
        check_snapshot(dir, temp.path / "second_snapshot", cfg, "third");
        store.flush();
        require(!fs::exists(dir / "wal.log"), "rotated WAL not removed");
        store.compact();
        store.put("alpha", "after_compact");
        check_snapshot(dir, temp.path / "third_snapshot", cfg, "after_compact");
    }
    {
        kvlog::MiniLsmStore reopened(dir, cfg);
        require(reopened.get("alpha") == "after_compact", "destructor/reopen lost WAL");
        require(!reopened.get("deleted"), "destructor/reopen lost deletion");
    }

    // Force several automatic rotations; the final unflushed PUT must open
    // the new WAL, not append to a deleted file.
    cfg.memtable_flush_bytes = 15;
    const auto auto_dir = temp.path / "auto_db";
    {
        kvlog::MiniLsmStore store(auto_dir, cfg);
        for (int i = 0; i < 12; ++i) store.put("k" + std::to_string(i), "value");
        store.put("final", "x");
        require(store.stats().sstable_count > 1, "automatic rotations not exercised");
        require(fs::exists(auto_dir / "wal.log"), "final PUT should remain in WAL");
    }
    {
        kvlog::MiniLsmStore reopened(auto_dir, cfg);
        for (int i = 0; i < 12; ++i)
            require(reopened.get("k" + std::to_string(i)) == "value", "automatic rotation lost record");
        require(reopened.get("final") == "x", "last WAL generation not recoverable");
    }
}

static void test_tail() {
    TempDir temp;
    const auto dir = temp.path / "db";
    auto cfg = config();
    std::uintmax_t good_size = 0, full_size = 0;
    {
        kvlog::MiniLsmStore store(dir, cfg);
        store.put("keep", "safe");
        store.put("deleted", "old");
        store.remove("deleted");
        good_size = fs::file_size(dir / "wal.log");
        store.put("partial", "torn frame");
        full_size = fs::file_size(dir / "wal.log");
    }
    for (auto cut = good_size; cut <= full_size; ++cut) {
        const auto copy = temp.path / ("tail_" + std::to_string(cut));
        fs::copy(dir, copy, fs::copy_options::recursive);
        const auto wal = copy / "wal.log";
        if (cut < full_size) {
            fs::resize_file(wal, cut);
        } else {
            // A complete frame with a damaged CRC must be discarded too.
            std::fstream out(wal, std::ios::in | std::ios::out | std::ios::binary);
            out.seekp(static_cast<std::streamoff>(full_size - 1));
            out.put('X');
            out.close();
            require(static_cast<bool>(out), "could not inject CRC corruption");
        }
        {
            kvlog::MiniLsmStore reopened(copy, cfg);
            require(reopened.get("keep") == "safe", "valid WAL prefix lost");
            require(!reopened.get("deleted"), "tombstone lost while replaying");
            require(!reopened.get("partial"), "torn frame recovered");
            require(fs::file_size(wal) == good_size, "bad WAL tail left in file");
            reopened.put("new", "later");
        }
        {
            kvlog::MiniLsmStore reopened(copy, cfg);
            require(reopened.get("new") == "later", "new write hidden by bad WAL tail");
            require(reopened.get("keep") == "safe", "valid prefix lost after new write");
        }
    }
}

static void test_open_error() {
    TempDir temp;
    const auto dir = temp.path / "db";
    kvlog::MiniLsmStore store(dir, config());
    const auto wal = dir / "wal.log";
    bool rejected_empty = false;
    try {
        store.put("", "invalid");
    } catch (const std::invalid_argument&) {
        rejected_empty = true;
    }
    require(rejected_empty && !fs::exists(wal), "empty WAL key accepted");
    fs::create_directory(wal);
    require(fails([&] { store.put("key", "not committed"); }), "WAL open failure not reported");
    require(!store.get("key"), "failed PUT visible");
    fs::remove(wal);
    require(store.stats().logical_bytes_written == 0 && store.stats().physical_bytes_written == 0,
            "failed PUT counted as committed");
    store.put("key", "committed");
    require(store.get("key") == "committed", "retry after open failure failed");
    const auto copy = temp.path / "snapshot";
    fs::copy(dir, copy, fs::copy_options::recursive);
    kvlog::MiniLsmStore recovered(copy, config());
    require(recovered.get("key") == "committed", "retry not persisted");
}

static void test_rotation_error() {
    TempDir temp;
    const auto dir = temp.path / "db";
    auto cfg = config();
    {
        kvlog::MiniLsmStore store(dir, cfg);
        store.put("alpha", "first");
        fs::create_directory(dir / "sst_000001.sst");
        require(fails([&] { store.flush(); }), "SSTable publication failure not reported");
        require(fs::exists(dir / "wal.log"), "failed flush discarded WAL");
        require(store.get("alpha") == "first", "failed flush lost memtable value");
        fs::remove(dir / "sst_000001.sst");
        check_snapshot(dir, temp.path / "failed_flush_snapshot", cfg, "first");
        store.flush();
        store.put("alpha", "second");
    }
    {
        kvlog::MiniLsmStore recovered(dir, cfg);
        require(recovered.get("alpha") == "second", "rotation retry not recoverable");
    }
#if defined(__linux__)
    if (fs::exists("/dev/full")) {
        const auto other_dir = temp.path / "failed_sst";
        kvlog::MiniLsmStore store(other_dir, cfg);
        store.put("alpha", "first");
        fs::create_symlink("/dev/full", other_dir / "sst_000001.sst.tmp");
        require(fails([&] { store.flush(); }), "SSTable write failure not reported");
        require(fs::exists(other_dir / "wal.log") &&
                !fs::exists(other_dir / "sst_000001.sst"), "failed SST published or WAL discarded");
        check_snapshot(other_dir, temp.path / "failed_sst_snapshot", cfg, "first");
        store.flush();
        require(!fs::exists(other_dir / "wal.log"), "SSTable flush retry failed");
    }
#endif
}

static void test_compact_error() {
    TempDir temp;
    const auto dir = temp.path / "db";
    auto cfg = config();
    {
        kvlog::MiniLsmStore store(dir, cfg);
        store.put("old", "value");
        store.flush();
        store.put("new", "other");
        store.flush();
        fs::create_directory(dir / "sst_000003.sst");
        require(fails([&] { store.compact(); }), "compaction output failure not reported");
        require(store.get("old") == "value" && store.get("new") == "other",
                "failed replacement discarded existing tables");
        fs::remove(dir / "sst_000003.sst");
    }
    {
        kvlog::MiniLsmStore recovered(dir, cfg);
        require(recovered.get("old") == "value" && recovered.get("new") == "other",
                "failed replacement not recoverable");
    }
}

#if defined(__linux__)
static void test_write_error() {
    TempDir temp;
    const auto dir = temp.path / "db";
    {
        kvlog::MiniLsmStore store(dir, config());
        store.put("keep", "safe");
        store.flush();
        const auto before = store.stats();
        const auto wal = dir / "wal.log";
        fs::create_symlink("/dev/full", wal);
        require(fails([&] { store.remove("keep"); }), "WAL flush failure not reported");
        require(store.get("keep") == "safe", "failed tombstone visible");
        fs::remove(wal);
        require(fails([&] { store.put("new", "not committed"); }),
                "writer resumed after uncertain I/O");
        const auto after = store.stats();
        require(after.logical_bytes_written == before.logical_bytes_written &&
                after.physical_bytes_written == before.physical_bytes_written,
                "failed mutations counted as committed");
    }
    {
        kvlog::MiniLsmStore recovered(dir, config());
        require(recovered.get("keep") == "safe", "committed record lost after write failure");
        recovered.put("new", "committed");
    }
    {
        kvlog::MiniLsmStore recovered(dir, config());
        require(recovered.get("new") == "committed", "write after reopening not recoverable");
    }
}
#endif

int main(int argc, char** argv) {
    try {
        require(argc == 2, "specify a test case");
        const std::string test = argv[1];
        if (test == "rotation") test_rotation();
        else if (test == "tail") test_tail();
        else if (test == "open_error") test_open_error();
        else if (test == "rotation_error") test_rotation_error();
        else if (test == "compact_error") test_compact_error();
#if defined(__linux__)
        else if (test == "write_error") test_write_error();
#endif
        else throw std::runtime_error("unknown test case");
        std::cout << test << ": PASS\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& e) {
        std::cerr << "TEST FAILURE: " << e.what() << "\n";
        return EXIT_FAILURE;
    }
}
