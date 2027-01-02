/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// benchmarks/smoke/engine_recovery_smoke_test.cpp
#include "akk/engine/detail/ProtocolBulkWriter.hpp"
#include "akk/engine/AkkEngine.hpp"
#include "akk/core/record/KeyFingerprint.hpp"
#include "akk/engine/blob/BlobManager.hpp"
#include "akk/engine/manifest/Manifest.hpp"
#include "akk/engine/memtable/SkipListMemTable.hpp"
#include "akk/engine/wal/WalFraming.hpp"
#include "akk/engine/wal/WalRecovery.hpp"
#include "akk/engine/wal/WalWriter.hpp"
#include "akk/engine/wal/detail/WalCheckpoint.hpp"
#include "akk/cpu/CRC32C.hpp"

#include "TestErrorHandlers.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

namespace {
    namespace fs = std::filesystem;

    void require(bool condition, const char* message) {
        if (!condition) { throw std::runtime_error(message); }
    }

#ifdef _WIN32
    void runWalCheckpointReplacementRegression() {
        const auto dir = fs::current_path() / "wal-checkpoint-replacement";
        fs::create_directories(dir);
        const auto source = dir / "new", destination = dir / "checkpoint";
        { std::ofstream out{source, std::ios::binary}; out << "new"; }
        { std::ofstream out{destination, std::ios::binary}; out << "old"; }
        const auto reader = ::CreateFileW(destination.c_str(), GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        require(reader != INVALID_HANDLE_VALUE, "cannot open checkpoint reader");
        std::atomic<bool> started{false};
        std::exception_ptr failure;
        std::thread publisher{[&] {
            started.store(true, std::memory_order_release);
            try { akkaradb::engine::wal::detail::replaceCheckpoint(source, destination); }
            catch (...) { failure = std::current_exception(); }
        }};
        while (!started.load(std::memory_order_acquire)) { std::this_thread::yield(); }
        std::this_thread::sleep_for(std::chrono::milliseconds{50});
        char previous[3]{}; DWORD read = 0;
        const bool oldReadable = ::ReadFile(reader, previous, sizeof(previous), &read, nullptr) && read == sizeof(previous);
        ::CloseHandle(reader);
        publisher.join();
        if (failure) { std::rethrow_exception(failure); }
        require(oldReadable && std::string_view{previous, sizeof(previous)} == "old", "old checkpoint reader changed");
        std::ifstream input{destination, std::ios::binary};
        const std::string contents{std::istreambuf_iterator<char>{input}, std::istreambuf_iterator<char>{}};
        require(contents == "new", "checkpoint replacement did not publish the new image");
    }
#endif

    template <typename Operation>
    void requireRuntimeError(Operation&& operation, const char* message) {
        try {
            operation();
        }
        catch (const std::runtime_error&) { return; }
        throw std::runtime_error(message);
    }

    [[nodiscard]] std::span<const uint8_t> bytes(const std::vector<uint8_t>& value) noexcept {
        return {value.data(), value.size()};
    }

    [[nodiscard]] std::span<const uint8_t> bytes(std::string_view value) noexcept {
        return {reinterpret_cast<const uint8_t*>(value.data()), value.size()};
    }

    void flipByte(const fs::path& path, std::streamoff offset) {
        std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
        require(static_cast<bool>(file), "test setup must open file for byte flip");
        file.seekg(offset);
        char byte = 0;
        file.read(&byte, 1);
        require(file.gcount() == 1, "test setup must read byte before flip");
        byte ^= static_cast<char>(0x5a);
        file.seekp(offset);
        file.write(&byte, 1);
        require(static_cast<bool>(file), "test setup must write flipped byte");
    }

    template <typename Predicate>
    [[nodiscard]] bool waitUntil(Predicate predicate, std::chrono::milliseconds timeout = std::chrono::milliseconds{5000}) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (predicate()) { return true; }
            std::this_thread::sleep_for(std::chrono::milliseconds{25});
        }
        return predicate();
    }

    [[nodiscard]] akkaradb::engine::AkkEngineOptions persistentOptions(const fs::path& dir) {
        namespace memtable = akkaradb::engine::memtable;
        namespace sst = akkaradb::engine::sst;

        akkaradb::engine::AkkEngineOptions options;
        options.paths.dataDir = dir;
        options.components.walEnabled = true;
        options.components.blobEnabled = false;
        options.components.manifestEnabled = true;
        options.components.sstEnabled = true;
        options.components.versionLogEnabled = false;
        options.memtable.shardCount = 1;
        options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
        options.memtable.thresholdBytesPerShard = 0;
        options.sst.compactThreads = 0;
        options.sst.compactionMode = sst::SSTCompactionMode::DISABLED;
        options.runtime.forceFlushOnClose = true;
        options.runtime.forceSyncOnClose = true;
        return options;
    }

    [[nodiscard]] akkaradb::engine::AkkEngineOptions parallelWalOptions(
        const fs::path& dir,
        akkaradb::engine::AkkEngineOptions::WriteVisibilityMode visibility =
            akkaradb::engine::AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER,
        akkaradb::engine::wal::WalExecutionMode walExecution = akkaradb::engine::wal::WalExecutionMode::ASYNC
    ) {
        namespace wal = akkaradb::engine::wal;

        auto options = persistentOptions(dir);
        options.runtime.writePolicy = akkaradb::engine::AkkEngineOptions::WritePolicyPreset::CUSTOM;
        options.runtime.writeDurability = walExecution == wal::WalExecutionMode::ASYNC
                                              ? akkaradb::engine::AkkEngineOptions::WriteDurabilityMode::WRITTEN
                                              : akkaradb::engine::AkkEngineOptions::WriteDurabilityMode::SYNCED;
        options.runtime.writeVisibility = visibility;
        options.runtime.visibility.readVisibility = visibility == akkaradb::engine::AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER
                                                        ? akkaradb::engine::AkkEngineOptions::ReadVisibilityMode::COMMIT_ORDER
                                                        : akkaradb::engine::AkkEngineOptions::ReadVisibilityMode::APPLIED;
        options.wal.execution = walExecution;
        options.wal.syncPolicy = walExecution == wal::WalExecutionMode::ASYNC ? wal::WalSyncPolicy::ON_SYNC_ACK : wal::WalSyncPolicy::ALWAYS;
        options.wal.backpressure = wal::WalBackpressureMode::BLOCK;
        options.wal.groupN = 64;
        options.wal.groupMicros = 100;
        return options;
    }

    struct MatrixData {
        std::vector<uint8_t> alphaKey{'m', 'a', 't', 'r', 'i', 'x', '-', 'a'};
        std::vector<uint8_t> betaKey{'m', 'a', 't', 'r', 'i', 'x', '-', 'b'};
        std::vector<uint8_t> gammaKey{'m', 'a', 't', 'r', 'i', 'x', '-', 'c'};
        std::vector<uint8_t> alphaOld{'a', 'l', 'p', 'h', 'a', '-', 'o', 'l', 'd'};
        std::vector<uint8_t> alphaNew{'a', 'l', 'p', 'h', 'a', '-', 'n', 'e', 'w'};
        std::vector<uint8_t> betaValue{'b', 'e', 't', 'a'};
        std::vector<uint8_t> gammaValue{'g', 'a', 'm', 'm', 'a'};
    };

    void writeMatrixRecords(akkaradb::engine::AkkEngine& engine, const MatrixData& data) {
        engine.put(bytes(data.alphaKey), bytes(data.alphaOld));
        const std::vector<akkaradb::engine::detail::BulkPutEntry> batch{
            akkaradb::engine::detail::BulkPutEntry{bytes(data.betaKey), bytes(data.betaValue)},
            akkaradb::engine::detail::BulkPutEntry{bytes(data.gammaKey), bytes(data.gammaValue)},
        };
        akkaradb::engine::detail::ProtocolBulkWriter::put(engine, batch);
        engine.remove(bytes(data.gammaKey));
        engine.put(bytes(data.alphaKey), bytes(data.alphaNew));
    }

    void requireMatrixRecords(akkaradb::engine::AkkEngine& engine, const MatrixData& data) {
        const auto alpha = engine.get(bytes(data.alphaKey));
        require(alpha.has_value() && *alpha == data.alphaNew, "parallel WAL recovery did not preserve overwritten value");
        const auto beta = engine.get(bytes(data.betaKey));
        require(beta.has_value() && *beta == data.betaValue, "parallel WAL recovery did not preserve batch value");
        const auto gamma = engine.get(bytes(data.gammaKey));
        require(!gamma.has_value(), "parallel WAL recovery did not preserve remove tombstone");
        require(engine.stats().currentSeq == 5, "parallel WAL recovery did not restore commit-order sequence");
    }

    int runCrashWriter(const fs::path& dir) {
        const auto engine = akkaradb::engine::AkkEngine::open(persistentOptions(dir));
        const std::vector<uint8_t> key{'c', 'r', 'a', 's', 'h', '-', 'k', 'e', 'y'};
        const std::vector<uint8_t> value{'c', 'r', 'a', 's', 'h', '-', 'v', 'a', 'l', 'u', 'e'};
        engine->put(bytes(key), bytes(value));
        engine->forceSync();
        std::quick_exit(0);
    }

    int runParallelWalCrashWriter(const fs::path& dir) {
        const auto engine = akkaradb::engine::AkkEngine::open(parallelWalOptions(dir));
        const MatrixData data;
        writeMatrixRecords(*engine, data);
        engine->forceSync();
        std::quick_exit(0);
    }

    [[nodiscard]] std::string quoteArgument(const fs::path& value) {
        return '\"' + value.string() + '\"';
    }

    [[nodiscard]] std::string quoteArgument(const std::string& value) {
        return '\"' + value + '\"';
    }

    void setCrashPoint(const std::string& point) {
#ifdef _WIN32
        if (_putenv_s("AKKARADB_TEST_CRASH_POINT", point.c_str()) != 0) {
            throw std::runtime_error("failed to set crash point");
        }
#else
        if (::setenv("AKKARADB_TEST_CRASH_POINT", point.c_str(), 1) != 0) {
            throw std::runtime_error("failed to set crash point");
        }
#endif
    }

    void setTestWalSegmentBytes(uint64_t bytes) {
        const std::string value = std::to_string(bytes);
#ifdef _WIN32
        if (_putenv_s("AKKARADB_TEST_WAL_SEGMENT_BYTES", value.c_str()) != 0) {
            throw std::runtime_error("failed to set test WAL segment size");
        }
#else
        if (::setenv("AKKARADB_TEST_WAL_SEGMENT_BYTES", value.c_str(), 1) != 0) {
            throw std::runtime_error("failed to set test WAL segment size");
        }
#endif
    }

    void clearTestWalSegmentBytes() {
#ifdef _WIN32
        (void)_putenv_s("AKKARADB_TEST_WAL_SEGMENT_BYTES", "");
#else
        (void)::unsetenv("AKKARADB_TEST_WAL_SEGMENT_BYTES");
#endif
    }

    [[nodiscard]] std::vector<fs::path> findWalSegments(const fs::path& dir) {
        std::vector<fs::path> segments;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.is_regular_file() && entry.path().extension() == ".akwal") { segments.push_back(entry.path()); }
        }
        std::sort(segments.begin(), segments.end());
        return segments;
    }

    [[nodiscard]] int expectedCrashStatus() noexcept {
#ifdef _WIN32
        return 86;
#else
        return 86 << 8;
#endif
    }

    [[nodiscard]] std::string crashChildCommand(
        const fs::path& executable,
        const std::string& mode,
        const std::string& point,
        const fs::path& dir
    ) {
#ifdef _WIN32
        return "\"\"" + executable.string() + "\" " + mode + " " + quoteArgument(point) + " " + quoteArgument(dir) + "\"";
#else
        return quoteArgument(executable) + " " + mode + " " + quoteArgument(point) + " " + quoteArgument(dir);
#endif
    }

    void verifySingleFlushRecovery(const fs::path& dir, bool expectLiveSst, uint64_t expectedSeq, bool expectPrunedWalSegment) {
        const std::vector<uint8_t> key{'b', 'o', 'u', 'n', 'd', 'a', 'r', 'y', '-', 'k', 'e', 'y'};
        const std::vector<uint8_t> value{'b', 'o', 'u', 'n', 'd', 'a', 'r', 'y', '-', 'v', 'a', 'l', 'u', 'e'};
        const fs::path sstDir = dir / "sstable";
        auto options = persistentOptions(dir);
        if (expectPrunedWalSegment) { options.wal.shardCount = 1; }
        auto engine = akkaradb::engine::AkkEngine::open(std::move(options));
        const auto recovered = engine->get(bytes(key));
        require(recovered.has_value() && *recovered == value, "flush-boundary crash lost a durable record");
        require(engine->stats().currentSeq == expectedSeq, "flush-boundary recovery reused the durable sequence");

        size_t sstCount = 0;
        for (const auto& entry : fs::directory_iterator(sstDir)) {
            require(entry.path().extension() != ".tmp", "recovery did not remove an interrupted SST temporary file");
            if (entry.path().extension() == ".aksst") { ++sstCount; }
        }
        require(
            expectLiveSst ? sstCount == 1 : sstCount == 0,
            "recovery retained the wrong SST set for the interrupted flush boundary"
        );
        if (expectPrunedWalSegment) {
            size_t walCount = 0;
            std::string walName;
            for (const auto& entry : fs::directory_iterator(dir / "wal")) {
                if (entry.path().extension() == ".akwal") {
                    ++walCount;
                    walName = entry.path().filename().string();
                }
            }
            require(walCount == 1 && walName.ends_with("0001.akwal"), "WAL prune boundary did not remove the sealed segment");
        }
        engine->close();
    }

    std::string partialFlushKey(bool shardOne, size_t ordinal) {
        for (size_t n = ordinal * 1000; ; ++n) {
            auto key = "partial-flush-" + std::to_string(n);
            uint64_t hash = akkaradb::core::computeKeyFp64(bytes(key)) ^ (static_cast<uint64_t>(key.size()) * 0xbf58476d1ce4e5b9ULL);
            hash ^= hash >> 33; hash *= 0xff51afd7ed558ccdULL;
            hash ^= hash >> 33; hash *= 0xc4ceb9fe1a85ec53ULL; hash ^= hash >> 33;
            if (static_cast<bool>(hash & 1u) == shardOne) { return key; }
        }
    }

    auto partialFlushOptions(const fs::path& dir, const std::string& mode) {
        auto options = persistentOptions(dir);
        options.memtable.shardCount = 2;
        options.memtable.flushMode = akkaradb::engine::memtable::MemTableFlushMode::BYTES_PER_SHARD;
        options.memtable.thresholdBytesPerShard = 4096;
        options.wal.shardCount = 1;
        options.manifest.fastMode = mode.find("fast") != std::string::npos;
        options.runtime.writeVisibility = mode.find("applied") != std::string::npos
            ? akkaradb::engine::AkkEngineOptions::WriteVisibilityMode::APPLIED
            : akkaradb::engine::AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER;
        options.runtime.pruneWalOnFlush = mode.find("no-prune") == std::string::npos;
        return options;
    }

    int runPartialShardCrashWriter(const std::string& mode, const fs::path& dir) {
        setTestWalSegmentBytes(16384);
        auto engine = akkaradb::engine::AkkEngine::open(partialFlushOptions(dir, mode));
        const auto cold = partialFlushKey(false, 0);
        engine->put(bytes(cold), bytes("old")); engine->forceFlush();
        require(engine->stats().manifest.lastCheckpointSeq == 1, "complete flush must advance the initial checkpoint");
        if (mode.starts_with("tombstone")) { engine->remove(bytes(cold)); }
        else { engine->put(bytes(cold), bytes("new")); }
        const auto initialFlushes = engine->stats().memtable.flushesCompleted;
        const std::vector<uint8_t> value(8192, 'h');
        for (size_t i = 1; i <= 3; ++i) { engine->put(bytes(partialFlushKey(true, i)), value); }
        require(waitUntil([&] { return engine->stats().memtable.flushesCompleted >= initialFlushes + 3; }),
            "hot shard did not complete its automatic SST flushes");
        engine->forceSync();
        require(engine->stats().manifest.lastCheckpointSeq <= 1, "partial shard flush advanced past an unpersisted earlier mutation");
        std::quick_exit(86);
    }

    void runPartialShardCrashRecoveryTests(const fs::path& executable) {
        for (const std::string mode : {"value-commit-sync", "tombstone-commit-fast", "value-applied-fast-no-prune", "tombstone-applied-sync"}) {
            const auto dir = fs::temp_directory_path() / ("akkaradb_partial_shard_" + mode);
            std::error_code ec; fs::remove_all(dir, ec); fs::create_directories(dir);
            const auto status = std::system(crashChildCommand(executable, "--partial-shard-crash-writer", mode, dir).c_str());
            require(status == expectedCrashStatus(), "partial-shard writer did not reach its verified crash boundary");
            auto options = partialFlushOptions(dir, mode);
            options.memtable.flushMode = akkaradb::engine::memtable::MemTableFlushMode::MANUAL_ONLY;
            for (int pass = 0; pass < 2; ++pass) {
                auto engine = akkaradb::engine::AkkEngine::open(options);
                const auto actual = engine->get(bytes(partialFlushKey(false, 0)));
                if (mode.starts_with("tombstone")) { require(!actual, "partial shard checkpoint resurrected a deleted key"); }
                else { require(actual == std::optional<std::vector<uint8_t>>{{'n', 'e', 'w'}}, "partial shard checkpoint lost an earlier durable WAL mutation"); }
                const std::vector<uint8_t> expected(8192, 'h');
                for (size_t i = 1; i <= 3; ++i) {
                    require(engine->get(bytes(partialFlushKey(true, i))) == std::optional<std::vector<uint8_t>>{expected}, "hot shard SST was lost");
                }
                engine->forceFlush();
                require(engine->stats().manifest.lastCheckpointSeq == 5, "checkpoint did not advance after every shard became durable");
                engine->close();
            }
            fs::remove_all(dir, ec);
        }
    }

    int runFlushCrashWriter(const std::string& point, const fs::path& dir) {
        setCrashPoint(point);
        const bool exerciseWalPrune = point == "engine.flush.after_wal_prune";
        if (exerciseWalPrune) { setTestWalSegmentBytes(2000); }
        auto options = persistentOptions(dir);
        if (exerciseWalPrune) { options.wal.shardCount = 1; }
        const auto engine = akkaradb::engine::AkkEngine::open(std::move(options));
        const std::vector<uint8_t> key{'b', 'o', 'u', 'n', 'd', 'a', 'r', 'y', '-', 'k', 'e', 'y'};
        const std::vector<uint8_t> value{'b', 'o', 'u', 'n', 'd', 'a', 'r', 'y', '-', 'v', 'a', 'l', 'u', 'e'};
        if (exerciseWalPrune) {
            const std::vector<uint8_t> preludeKey{'p', 'r', 'u', 'n', 'e', '-', 'p', 'r', 'e', 'l', 'u', 'd', 'e'};
            const std::vector<uint8_t> preludeValue(1880, static_cast<uint8_t>('p'));
            engine->put(bytes(preludeKey), bytes(preludeValue));
        }
        engine->put(bytes(key), bytes(value));
        engine->forceFlush();
        return 42;
    }

    int runCompactionCrashWriter(const std::string& point, const fs::path& dir) {
        namespace sst = akkaradb::engine::sst;

        setCrashPoint(point);
        auto options = persistentOptions(dir);
        options.sst.compactionMode = sst::SSTCompactionMode::BACKGROUND;
        options.sst.compactThreads = 1;
        options.sst.maxL0Files = 2;
        const auto engine = akkaradb::engine::AkkEngine::open(options);

        const std::vector<uint8_t> alphaKey{'c', 'o', 'm', 'p', 'a', 'c', 't', '-', 'a'};
        const std::vector<uint8_t> betaKey{'c', 'o', 'm', 'p', 'a', 'c', 't', '-', 'b'};
        const std::vector<uint8_t> alphaValue{'a', 'l', 'p', 'h', 'a'};
        const std::vector<uint8_t> betaValue{'b', 'e', 't', 'a'};
        engine->put(bytes(alphaKey), bytes(alphaValue));
        engine->forceFlush();
        engine->put(bytes(betaKey), bytes(betaValue));
        engine->forceFlush();

        std::this_thread::sleep_for(std::chrono::seconds{5});
        return 42;
    }

    void runFlushBoundaryCrashRecoveryTests(const fs::path& executable) {
        struct Case { const char* point; bool expectLiveSst; uint64_t expectedSeq; bool expectPrunedWalSegment; };
        constexpr std::array cases{
            Case{"sst.flush.after_tmp_write", false, 1, false},
            Case{"sst.flush.after_rename", false, 1, false},
            Case{"sst.flush.after_manifest_seal", true, 1, false},
            Case{"engine.flush.after_sst_flush", true, 1, false},
            Case{"engine.flush.after_wal_prune", true, 2, true},
            Case{"engine.flush.after_manifest_checkpoint", true, 1, false},
        };

        for (const auto& test : cases) {
            const fs::path dir = fs::temp_directory_path() / ("akkaradb_flush_crash_" + std::string{test.point});
            std::error_code ec;
            fs::remove_all(dir, ec);
            fs::create_directories(dir, ec);
            require(!ec, "failed to create flush crash test directory");
            const int status = std::system(crashChildCommand(executable, "--flush-crash-writer", test.point, dir).c_str());
            require(status == expectedCrashStatus(), "flush crash writer did not terminate at the requested persistence boundary");
            verifySingleFlushRecovery(dir, test.expectLiveSst, test.expectedSeq, test.expectPrunedWalSegment);
            fs::remove_all(dir, ec);
        }
    }

    void runCompactionCrashRecoveryTests(const fs::path& executable) {
        struct Case { const char* point; bool expectCompactedOutput; };
        constexpr std::array cases{
            Case{"sst.compaction.after_output_tmp_write", false},
            Case{"sst.compaction.after_output_rename", false},
            Case{"sst.compaction.after_manifest_commit", true},
            Case{"sst.compaction.after_input_delete", true},
        };

        const std::vector<uint8_t> alphaKey{'c', 'o', 'm', 'p', 'a', 'c', 't', '-', 'a'};
        const std::vector<uint8_t> betaKey{'c', 'o', 'm', 'p', 'a', 'c', 't', '-', 'b'};
        const std::vector<uint8_t> alphaValue{'a', 'l', 'p', 'h', 'a'};
        const std::vector<uint8_t> betaValue{'b', 'e', 't', 'a'};

        for (const auto& test : cases) {
            const fs::path dir = fs::temp_directory_path() / ("akkaradb_compaction_crash_" + std::string{test.point});
            std::error_code ec;
            fs::remove_all(dir, ec);
            fs::create_directories(dir, ec);
            require(!ec, "failed to create compaction crash test directory");
            const int status = std::system(crashChildCommand(executable, "--compaction-crash-writer", test.point, dir).c_str());
            require(status == expectedCrashStatus(), "compaction crash writer did not terminate at the requested persistence boundary");

            auto options = persistentOptions(dir);
            options.sst.compactionMode = akkaradb::engine::sst::SSTCompactionMode::DISABLED;
            options.sst.compactThreads = 0;
            auto engine = akkaradb::engine::AkkEngine::open(options);
            const auto alpha = engine->get(bytes(alphaKey));
            const auto beta = engine->get(bytes(betaKey));
            require(alpha.has_value() && *alpha == alphaValue, "compaction crash recovery lost alpha");
            require(beta.has_value() && *beta == betaValue, "compaction crash recovery lost beta");
            require(engine->stats().currentSeq == 2, "compaction crash recovery reused a durable sequence");

            size_t l0Count = 0;
            size_t l1Count = 0;
            for (const auto& entry : fs::directory_iterator(dir / "sstable")) {
                require(entry.path().extension() != ".tmp", "compaction recovery did not remove temporary output");
                const std::string filename = entry.path().filename().string();
                if (filename.rfind("L0_", 0) == 0) { ++l0Count; }
                if (filename.rfind("L1_", 0) == 0) { ++l1Count; }
            }
            require(
                test.expectCompactedOutput ? l0Count == 0 && l1Count == 1 : l0Count == 2 && l1Count == 0,
                "compaction recovery retained the wrong manifest-selected SST set"
            );
            engine->close();
            fs::remove_all(dir, ec);
        }
    }

    akkaradb::engine::AkkEngineOptions blobRecoveryOptions(const fs::path& dir) {
        auto options = persistentOptions(dir);
        options.components.blobEnabled = true;
        options.components.versionLogEnabled = true;
        options.blob.thresholdBytes = 8;
        return options;
    }

    int runBlobCrashWriter(const std::string& point, const fs::path& dir) {
        auto engine = akkaradb::engine::AkkEngine::open(blobRecoveryOptions(dir));
        engine->put(bytes("stable"), bytes("stable blob value"));
        engine->forceSync();
        setCrashPoint(point);
        engine->put(bytes("lost"), bytes("orphan blob value"));
        return 1;
    }

    void runBlobSequenceRecoveryTest(const fs::path& executable) {
        using akkaradb::engine::AkkEngine;
        using akkaradb::engine::blob::BlobManager;
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        const auto dir = fs::temp_directory_path() / ("akkaradb_blob_sequence_recovery_" + std::to_string(stamp));
        auto options = blobRecoveryOptions(dir);
        const auto command = crashChildCommand(executable, "--blob-crash-writer", "blob.after_write_before_reference", dir);
        require(std::system(command.c_str()) == expectedCrashStatus(), "writer did not crash after creating the orphan Blob");

        fs::path orphan;
        {
            auto blobs = BlobManager::create(dir / "blobs", options.blob);
            orphan = blobs->blobPath(2);
            require(fs::is_regular_file(orphan), "crash must leave Blob ID 2 on disk");
            // A Raft Blob ID in the same directory must not move the local sequence.
            blobs->write((uint64_t{1} << 62) | 7, bytes("raft blob value"));
        }

        const std::vector<uint8_t> replacement(32, 'n');
        {
            auto engine = AkkEngine::open(options);
            require(engine->get(bytes("stable")).has_value(), "recovery lost the preceding durable Blob");
            require(!engine->get(bytes("lost")) && !engine->getAt(bytes("lost"), 2), "recovery exposed the orphan Blob");
            engine->put(bytes("replacement"), replacement);
            require(engine->get(bytes("replacement")) == std::optional{replacement}, "new write reused an existing Blob ID");
            require(engine->stats().currentSeq == 3, "recovery must advance past the local orphan ID only");
            require(engine->getAt(bytes("replacement"), 3) == std::optional{replacement}, "VersionLog did not publish beyond the orphan ID");
        }
        {
            auto engine = AkkEngine::open(options);
            require(engine->get(bytes("replacement")) == std::optional{replacement}, "replacement Blob did not survive a second reopen");
            require(fs::is_regular_file(orphan), "sequence recovery must leave orphan cleanup to Blob GC");
        }
        options.components.versionLogEnabled = false;
        using EngineOptions = akkaradb::engine::AkkEngineOptions;
        options.runtime.visibility.readVisibility = EngineOptions::ReadVisibilityMode::APPLIED;
        options.runtime.sequence.allocation = EngineOptions::SequenceAllocationMode::THREAD_LOCAL_RANGES;
        options.runtime.sequence.threadLocalRangeSize = 8;
        {
            auto engine = AkkEngine::open(options);
            engine->put(bytes("range"), replacement);
        }
        {
            auto blobs = BlobManager::create(dir / "blobs", options.blob);
            require(fs::is_regular_file(blobs->blobPath(4)), "a fresh range must start after the last recovered sequence");
            blobs->write(5, bytes("second orphan blob"));
        }
        {
            auto engine = AkkEngine::open(options);
            engine->put(bytes("new range"), replacement);
            require(engine->get(bytes("new range")) == std::optional{replacement}, "reopen reused an old thread-local sequence range");
        }
        std::error_code ec;
        fs::remove_all(dir, ec);
    }

    void runRecoveryTest(const fs::path& executable) {
        const fs::path dir = fs::temp_directory_path() / "akkaradb_engine_recovery_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create recovery test directory");

        // std::system uses cmd.exe on Windows. Its /c parser requires an outer
        // quote pair when the executable path itself is quoted.
#ifdef _WIN32
        const std::string command = "\"\"" + executable.string() + "\" --crash-writer " + quoteArgument(dir) + "\"";
#else
        const std::string command = quoteArgument(executable) + " --crash-writer " + quoteArgument(dir);
#endif
        require(std::system(command.c_str()) == 0, "crash-writer subprocess failed");

        const std::vector<uint8_t> key{'c', 'r', 'a', 's', 'h', '-', 'k', 'e', 'y'};
        const std::vector<uint8_t> value{'c', 'r', 'a', 's', 'h', '-', 'v', 'a', 'l', 'u', 'e'};
        {
            auto engine = akkaradb::engine::AkkEngine::open(persistentOptions(dir));
            const auto recovered = engine->get(bytes(key));
            require(recovered.has_value() && *recovered == value, "WAL recovery did not restore crash-writer data");
            engine->forceFlush();
            engine->close();
        }

        // A stale temporary SST is expected after interruption before the rename.
        const fs::path sstDir = dir / "sstable";
        const fs::path staleTmp = sstDir / "L0_interrupted.aksst.tmp";
        std::ofstream tmp{staleTmp, std::ios::binary | std::ios::trunc};
        tmp << "partial SST";
        tmp.close();
        require(fs::exists(staleTmp), "failed to create stale SST temporary file");

        fs::path sealedSst;
        for (const auto& entry : fs::directory_iterator(sstDir)) {
            if (entry.path().extension() == ".aksst") {
                sealedSst = entry.path();
                break;
            }
        }
        require(!sealedSst.empty(), "flush did not create an SST");
        // This models an SST rename that completed before the corresponding
        // manifest seal was durable. Recovery must not treat it as live.
        fs::copy_file(sealedSst, sstDir / "L0_unsealed_after_crash.aksst", fs::copy_options::overwrite_existing, ec);
        require(!ec, "failed to create unsealed SST crash artifact");

        // Remove the WAL after a successful flush. The next open must use the
        // manifest-selected SST rather than a retained WAL record.
        fs::remove_all(dir / "wal", ec);
        require(!ec, "failed to remove test WAL after SST flush");

        {
            auto engine = akkaradb::engine::AkkEngine::open(persistentOptions(dir));
            const auto recovered = engine->get(bytes(key));
            require(recovered.has_value() && *recovered == value, "SST/manifest recovery did not restore flushed data");
            require(engine->stats().currentSeq == 1, "SST recovery did not restore the visible sequence");
            const std::vector<uint8_t> nextKey{'n', 'e', 'x', 't', '-', 'k', 'e', 'y'};
            const std::vector<uint8_t> nextValue{'n', 'e', 'x', 't', '-', 'v', 'a', 'l', 'u', 'e'};
            engine->put(bytes(nextKey), bytes(nextValue));
            require(engine->stats().currentSeq == 2, "writes after SST recovery reused a sequence number");
            const auto nextRecovered = engine->get(bytes(nextKey));
            require(nextRecovered.has_value() && *nextRecovered == nextValue, "post-recovery write was not visible");
            engine->close();
        }
        require(!fs::exists(staleTmp), "SST recovery did not remove stale temporary output");

        fs::remove_all(dir, ec);
    }

    void runManifestCheckpointSkipsCoveredWalRecoveryTest() {
        namespace wal = akkaradb::engine::wal;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_manifest_checkpoint_wal_skip_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create manifest checkpoint WAL skip test directory");

        const std::vector<uint8_t> key{'m', 'a', 'n', 'i', 'f', 'e', 's', 't', '-', 'w', 'a', 'l', '-', 'k', 'e', 'y'};
        const std::vector<uint8_t> flushedValue{'f', 'l', 'u', 's', 'h', 'e', 'd'};
        const std::vector<uint8_t> staleWalValue{'s', 't', 'a', 'l', 'e', '-', 'w', 'a', 'l'};

        {
            auto engine = akkaradb::engine::AkkEngine::open(persistentOptions(dir));
            engine->put(bytes(key), bytes(flushedValue));
            engine->forceFlush();
            engine->close();
        }

        {
            wal::WalOptions wopts;
            wopts.shardCount = 1;
            wopts.execution = wal::WalExecutionMode::INLINE;
            wopts.syncPolicy = wal::WalSyncPolicy::ALWAYS;
            auto writer = wal::WalWriter::create(dir / "wal", wopts);
            writer->append(bytes(key), bytes(staleWalValue), 1, 0, 0, wal::WalAppendAck::SYNCED);
            writer->close();
        }

        {
            auto options = persistentOptions(dir);
            options.runtime.pruneWalOnFlush = false;
            auto engine = akkaradb::engine::AkkEngine::open(std::move(options));
            const auto recovered = engine->get(bytes(key));
            require(recovered.has_value() && *recovered == flushedValue, "manifest checkpoint did not suppress covered WAL replay");
            require(engine->stats().currentSeq == 1, "manifest checkpoint WAL skip restored the wrong sequence");
            engine->close();
        }

        fs::remove_all(dir, ec);
    }

    void runVersionLogSupplementsCorruptWalRecoveryTest() {
        namespace engine_ns = akkaradb::engine;
        namespace memtable = engine_ns::memtable;
        namespace wal = engine_ns::wal;
        namespace vlog = engine_ns::vlog;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_vlog_supplements_corrupt_wal_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create VersionLog/WAL recovery test directory");

        const std::vector<uint8_t> key1{'v', 'l', 'o', 'g', '-', '1'};
        const std::vector<uint8_t> key2{'v', 'l', 'o', 'g', '-', '2'};
        const std::vector<uint8_t> key3{'v', 'l', 'o', 'g', '-', '3'};
        const std::vector<uint8_t> value1{'o', 'n', 'e'};
        const std::vector<uint8_t> value2{'t', 'w', 'o'};
        const std::vector<uint8_t> value3{'t', 'h', 'r', 'e', 'e'};

        const auto makeOptions = [&] {
            engine_ns::AkkEngineOptions options;
            options.paths.dataDir = dir;
            options.components.walEnabled = true;
            options.components.blobEnabled = false;
            options.components.manifestEnabled = false;
            options.components.sstEnabled = false;
            options.components.versionLogEnabled = true;
            options.memtable.shardCount = 1;
            options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
            options.runtime.forceFlushOnClose = false;
            options.runtime.forceSyncOnClose = true;
            options.runtime.writeDurability = engine_ns::AkkEngineOptions::WriteDurabilityMode::SYNCED;
            options.runtime.truncateCorruptWalOnRecovery = true;
            options.wal.shardCount = 1;
            options.wal.execution = wal::WalExecutionMode::INLINE;
            options.wal.syncPolicy = wal::WalSyncPolicy::ALWAYS;
            options.vlog.syncMode = vlog::VLogSyncMode::SYNC;
            return options;
        };

        setTestWalSegmentBytes(120);
        try {
            {
                auto engine = engine_ns::AkkEngine::open(makeOptions());
                engine->put(bytes(key1), bytes(value1));
                engine->put(bytes(key2), bytes(value2));
                engine->put(bytes(key3), bytes(value3));
                engine->forceSync();
                engine->close();
            }

            const auto segments = findWalSegments(dir / "wal");
            require(segments.size() >= 3, "test expected at least three WAL segments");
            {
                std::ofstream out(segments[1], std::ios::binary | std::ios::app);
                require(static_cast<bool>(out), "failed to append corrupt WAL segment tail");
                const std::vector<uint8_t> garbage{0xff, 0x7f, 0x01, 0x02, 0x03};
                out.write(reinterpret_cast<const char*>(garbage.data()), static_cast<std::streamsize>(garbage.size()));
                require(static_cast<bool>(out), "failed to write corrupt WAL segment tail");
            }

            {
                auto engine = engine_ns::AkkEngine::open(makeOptions());
                const auto recovered1 = engine->get(bytes(key1));
                const auto recovered2 = engine->get(bytes(key2));
                const auto recovered3 = engine->get(bytes(key3));
                require(recovered1.has_value() && *recovered1 == value1, "VersionLog supplement lost prefix WAL entry");
                require(recovered2.has_value() && *recovered2 == value2, "VersionLog supplement lost corrupt-segment entry");
                require(recovered3.has_value() && *recovered3 == value3, "VersionLog supplement did not restore post-corruption entry");
                require(engine->stats().currentSeq == 3, "VersionLog supplement did not restore the recovered sequence");
                engine->close();
            }
        }
        catch (...) {
            clearTestWalSegmentBytes();
            throw;
        }
        clearTestWalSegmentBytes();
        fs::remove_all(dir, ec);
    }

    akkaradb::engine::AkkEngineOptions shardedVlogRecoveryOptions(const fs::path& dir) {
        namespace engine = akkaradb::engine;
        namespace wal = engine::wal;
        engine::AkkEngineOptions options;
        options.paths.dataDir = dir;
        options.components.blobEnabled = false;
        options.components.manifestEnabled = false;
        options.components.sstEnabled = false;
        options.components.versionLogEnabled = true;
        options.memtable.shardCount = 1;
        options.memtable.flushMode = engine::memtable::MemTableFlushMode::MANUAL_ONLY;
        options.runtime.forceFlushOnClose = false;
        options.runtime.forceSyncOnClose = true;
        options.runtime.writeDurability = engine::AkkEngineOptions::WriteDurabilityMode::SYNCED;
        options.runtime.truncateCorruptWalOnRecovery = true;
        options.wal.shardCount = 2;
        options.wal.execution = wal::WalExecutionMode::INLINE;
        options.wal.syncPolicy = wal::WalSyncPolicy::ALWAYS;
        options.vlog.syncMode = engine::vlog::VLogSyncMode::SYNC;
        return options;
    }

    #include "detail/vlog_startup_failure_regression.inc"
    #include "detail/vlog_rollback_recovery_regression.inc"

    void runVersionLogSupplementMarkerIntegrityTest() {
        namespace engine = akkaradb::engine;
        const fs::path dir = fs::temp_directory_path() / "akkaradb_vlog_supplement_marker_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        auto options = shardedVlogRecoveryOptions(dir);
        { auto db = engine::AkkEngine::open(options); db->close(); }
        const auto path = dir / "wal" / "versionlog-supplement.pending";
        const auto writeMarker = [&](std::span<const uint8_t> bytes) {
            std::ofstream out{path, std::ios::binary | std::ios::trunc};
            out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
            require(static_cast<bool>(out), "failed to write test supplement marker");
        };
        std::array<uint8_t, 9> marker{'A', 'K', 'V', 'R', '2', 0, 0, 0, 0};
        const auto crc = akkaradb::cpu::CRC32C(reinterpret_cast<const std::byte*>(marker.data()), 5);
        for (size_t i = 0; i < 4; ++i) { marker[5 + i] = static_cast<uint8_t>(crc >> (8 * i)); }
        marker[3] = 'C';
        writeMarker(marker);
        requireRuntimeError([&] { (void)engine::AkkEngine::open(options); }, "corrupt supplement marker must fail open");
        const std::array<uint8_t, 5> legacy{'A', 'K', 'V', 'R', '1'};
        writeMarker(legacy);
        { auto db = engine::AkkEngine::open(options); db->close(); }
        require(!fs::exists(path), "legacy pending supplement marker was not completed");
        fs::remove_all(dir, ec);
    }

    void runVersionLogSupplementsCorruptWalAcrossShardsTest(const fs::path& executable, const std::string& crashPoint, bool noWalSync = false) {
        namespace engine = akkaradb::engine;
        namespace wal = engine::wal;
        const fs::path dir = fs::temp_directory_path() / "akkaradb_vlog_wal_shards_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create sharded WAL recovery test directory");

        const std::string lostKey = "lost-key";
        std::string updatedKey = "updated-key";
        std::string deletedKey = "deleted-key";
        const auto shard = [](std::string_view key) { return akkaradb::core::computeKeyFp64(bytes(key)) % 2; };
        while (shard(updatedKey) == shard(lostKey)) { updatedKey += 'x'; }
        while (shard(deletedKey) == shard(lostKey)) { deletedKey += 'x'; }
        auto options = shardedVlogRecoveryOptions(dir);
        if (noWalSync) {
            options.wal.syncPolicy = wal::WalSyncPolicy::NEVER;
            options.runtime.writeDurability = engine::AkkEngineOptions::WriteDurabilityMode::WRITTEN;
        }
        {
            auto db = engine::AkkEngine::open(options);
            db->put(bytes(lostKey), bytes("lost-value"));
            db->put(bytes(updatedKey), bytes("old-value"));
            db->put(bytes(deletedKey), bytes("deleted-value"));
            db->close();
        }
        // These WAL-only records model a history log that does not contain the
        // latest durable mutation, including a tombstone.
        {
            auto writer = wal::WalWriter::create(dir / "wal", options.wal);
            const auto ack = noWalSync ? wal::WalAppendAck::WRITTEN : wal::WalAppendAck::SYNCED;
            writer->append(bytes(updatedKey), bytes("new-value"), 4, 0, 0, ack);
            writer->append(bytes(deletedKey), {}, 5, akkaradb::core::MemHdr16::FLAG_TOMBSTONE, 0, ack);
            writer->close();
        }
        fs::path damaged;
        for (const auto& path : findWalSegments(dir / "wal")) {
            std::ifstream in(path, std::ios::binary);
            std::array<uint8_t, wal::WalSegmentHeader::SIZE> data{};
            in.read(reinterpret_cast<char*>(data.data()), static_cast<std::streamsize>(data.size()));
            require(static_cast<bool>(in), "failed to read WAL segment header");
            const auto header = wal::WalSegmentHeader::deserialize(data.data());
            if (header.shardId == shard(lostKey) && fs::file_size(path) > data.size()) { damaged = path; break; }
        }
        require(!damaged.empty(), "failed to find WAL segment for damaged shard");
        flipByte(damaged, static_cast<std::streamoff>(fs::file_size(damaged) - 1));
        if (!crashPoint.empty()) {
            require(std::system(crashChildCommand(executable, "--vlog-wal-crash", crashPoint, dir).c_str()) == expectedCrashStatus(),
                    "VersionLog WAL repair crash point was not reached");
        }
        {
            auto db = engine::AkkEngine::open(options);
            const auto restored = db->get(bytes(lostKey));
            const auto updated = db->get(bytes(updatedKey));
            require(restored == std::optional<std::vector<uint8_t>>{{'l','o','s','t','-','v','a','l','u','e'}},
                    "VersionLog did not restore the missing earlier shard record");
            require(updated == std::optional<std::vector<uint8_t>>{{'n','e','w','-','v','a','l','u','e'}},
                    "VersionLog replaced a newer WAL value");
            require(!db->get(bytes(deletedKey)), "VersionLog replaced a newer WAL tombstone");
            require(db->stats().currentSeq == 5, "sharded recovery restored the wrong sequence");
            db->close();
        }
        {
            auto db = engine::AkkEngine::open(options);
            const auto restored = db->get(bytes(lostKey));
            require(restored == std::optional<std::vector<uint8_t>>{{'l','o','s','t','-','v','a','l','u','e'}},
                    "VersionLog-supplemented record did not survive a second reopen");
            require(!db->get(bytes(deletedKey)), "WAL tombstone did not survive a second reopen");
            db->close();
        }
        fs::remove_all(dir, ec);
    }

    void runVersionLogSupplementsOrderedMutationSuffixTest() {
        namespace engine_ns = akkaradb::engine;
        namespace memtable = engine_ns::memtable;
        namespace wal = engine_ns::wal;
        namespace vlog = engine_ns::vlog;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_vlog_supplements_ordered_mutation_suffix_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create ordered VersionLog supplement test directory");

        const std::vector<uint8_t> key{'v', 'l', 'o', 'g', '-', 'o', 'r', 'd', 'e', 'r', 'e', 'd'};
        const std::vector<uint8_t> value1{'x'};
        const std::vector<uint8_t> value2{'y'};

        const auto makeOptions = [&] {
            engine_ns::AkkEngineOptions options;
            options.paths.dataDir = dir;
            options.components.walEnabled = true;
            options.components.blobEnabled = false;
            options.components.manifestEnabled = false;
            options.components.sstEnabled = false;
            options.components.versionLogEnabled = true;
            options.memtable.shardCount = 1;
            options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
            options.runtime.forceFlushOnClose = false;
            options.runtime.forceSyncOnClose = true;
            options.runtime.writeDurability = engine_ns::AkkEngineOptions::WriteDurabilityMode::SYNCED;
            options.runtime.truncateCorruptWalOnRecovery = true;
            options.wal.shardCount = 1;
            options.wal.execution = wal::WalExecutionMode::INLINE;
            options.wal.syncPolicy = wal::WalSyncPolicy::ALWAYS;
            options.vlog.syncMode = vlog::VLogSyncMode::SYNC;
            return options;
        };

        setTestWalSegmentBytes(120);
        try {
            {
                auto engine = engine_ns::AkkEngine::open(makeOptions());
                engine->put(bytes(key), bytes(value1));
                engine->put(bytes(key), bytes(value2));
                engine->remove(bytes(key));
                engine->forceSync();
                engine->close();
            }

            const auto segments = findWalSegments(dir / "wal");
            require(segments.size() >= 3, "ordered supplement test expected at least three WAL segments");
            {
                std::ofstream out(segments[0], std::ios::binary | std::ios::app);
                require(static_cast<bool>(out), "failed to append corrupt prefix WAL segment tail");
                const std::vector<uint8_t> garbage{0xff, 0x7f, 0x01, 0x02, 0x03};
                out.write(reinterpret_cast<const char*>(garbage.data()), static_cast<std::streamsize>(garbage.size()));
                require(static_cast<bool>(out), "failed to write corrupt prefix WAL segment tail");
            }

            {
                auto engine = engine_ns::AkkEngine::open(makeOptions());
                const auto recovered = engine->get(bytes(key));
                require(!recovered.has_value(), "VersionLog supplement did not replay same-key delete suffix");
                require(engine->stats().currentSeq == 3, "VersionLog ordered supplement did not advance to suffix max sequence");
                engine->close();
            }
        }
        catch (...) {
            clearTestWalSegmentBytes();
            throw;
        }
        clearTestWalSegmentBytes();
        fs::remove_all(dir, ec);
    }

    void runVersionLogSupplementErrorCanBeIgnoredTest() {
        namespace engine_ns = akkaradb::engine;
        namespace memtable = engine_ns::memtable;
        namespace wal = engine_ns::wal;
        namespace vlog = engine_ns::vlog;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_vlog_supplement_ignore_error_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create ignored VersionLog supplement error test directory");

        const std::vector<uint8_t> key1{'i', 'g', 'n', '-', '1'};
        const std::vector<uint8_t> key2{'i', 'g', 'n', '-', '2'};
        const std::vector<uint8_t> key3{'i', 'g', 'n', '-', '3'};
        const std::vector<uint8_t> value1{'o', 'n', 'e'};
        const std::vector<uint8_t> value2{'t', 'w', 'o'};
        const std::vector<uint8_t> value3{'t', 'h', 'r', 'e', 'e'};

        const auto makeOptions = [&](bool ignoreSupplementErrors) {
            engine_ns::AkkEngineOptions options;
            options.paths.dataDir = dir;
            options.components.walEnabled = true;
            options.components.blobEnabled = false;
            options.components.manifestEnabled = false;
            options.components.sstEnabled = false;
            options.components.versionLogEnabled = true;
            options.memtable.shardCount = 1;
            options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
            options.runtime.forceFlushOnClose = false;
            options.runtime.forceSyncOnClose = true;
            options.runtime.writeDurability = engine_ns::AkkEngineOptions::WriteDurabilityMode::SYNCED;
            options.runtime.truncateCorruptWalOnRecovery = ignoreSupplementErrors;
            options.runtime.ignoreVersionLogSupplementErrors = ignoreSupplementErrors;
            options.wal.shardCount = 1;
            options.wal.execution = wal::WalExecutionMode::INLINE;
            options.wal.syncPolicy = wal::WalSyncPolicy::ALWAYS;
            options.vlog.syncMode = vlog::VLogSyncMode::SYNC;
            return options;
        };

        setTestWalSegmentBytes(120);
        try {
            {
                auto engine = engine_ns::AkkEngine::open(makeOptions(false));
                engine->put(bytes(key1), bytes(value1));
                engine->put(bytes(key2), bytes(value2));
                engine->put(bytes(key3), bytes(value3));
                engine->forceSync();
                engine->close();
            }

            const auto segments = findWalSegments(dir / "wal");
            require(segments.size() >= 3, "test expected at least three WAL segments");
            {
                std::ofstream out(segments[1], std::ios::binary | std::ios::app);
                require(static_cast<bool>(out), "failed to append corrupt WAL tail for ignored supplement test");
                const std::vector<uint8_t> garbage{0xff, 0x7f, 0x01, 0x02, 0x03};
                out.write(reinterpret_cast<const char*>(garbage.data()), static_cast<std::streamsize>(garbage.size()));
                require(static_cast<bool>(out), "failed to write corrupt WAL tail for ignored supplement test");
            }
            flipByte(dir / "history.akvlog", 48);

            requireRuntimeError(
                [&] { (void)engine_ns::AkkEngine::open(makeOptions(false)); },
                "corrupt VersionLog supplement must fail open unless ignored"
            );

            {
                auto engine = engine_ns::AkkEngine::open(makeOptions(true));
                const auto recovered1 = engine->get(bytes(key1));
                const auto recovered2 = engine->get(bytes(key2));
                const auto recovered3 = engine->get(bytes(key3));
                require(recovered1.has_value() && *recovered1 == value1, "ignored VersionLog supplement lost first WAL prefix entry");
                require(recovered2.has_value() && *recovered2 == value2, "ignored VersionLog supplement lost second WAL prefix entry");
                require(!recovered3.has_value(), "ignored VersionLog supplement unexpectedly restored post-corruption entry");
                require(!engine->stats().vlog.enabled, "ignored corrupt VersionLog must be disabled for the opened engine");
                require(engine->stats().currentSeq == 2, "ignored VersionLog supplement restored the wrong sequence");
                engine->close();
            }
        }
        catch (...) {
            clearTestWalSegmentBytes();
            throw;
        }
        clearTestWalSegmentBytes();
        fs::remove_all(dir, ec);
    }

    void runManifestCheckpointIntegrityRejectsMissingSstTest() {
        namespace manifest = akkaradb::engine::manifest;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_manifest_checkpoint_integrity_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create manifest checkpoint integrity test directory");

        {
            auto mf = manifest::Manifest::create(dir / "manifest.akmf", false);
            mf->checkpoint(std::optional<std::string>{"corrupt"}, std::nullopt, 10);
            mf->close();
        }

        bool rejected = false;
        try {
            (void)akkaradb::engine::AkkEngine::open(persistentOptions(dir));
        }
        catch (const std::runtime_error&) {
            rejected = true;
        }
        require(rejected, "engine accepted a manifest checkpoint beyond recovered SST state");

        fs::remove_all(dir, ec);
    }

    void runManifestStatsExposeRecoveryMetadataTest() {
        const fs::path dir = fs::temp_directory_path() / "akkaradb_manifest_stats_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create manifest stats test directory");

        const std::vector<uint8_t> key{'m', 'a', 'n', 'i', 'f', 'e', 's', 't', '-', 's', 't', 'a', 't', 's'};
        const std::vector<uint8_t> value{'v', 'a', 'l', 'u', 'e'};
        {
            auto engine = akkaradb::engine::AkkEngine::open(persistentOptions(dir));
            engine->put(bytes(key), bytes(value));
            engine->forceFlush();
            const auto stats = engine->stats();
            require(stats.manifest.enabled, "manifest stats did not report enabled manifest");
            require(stats.manifest.hasCheckpoint, "manifest stats did not expose checkpoint presence");
            require(stats.manifest.lastCheckpointSeq == 1, "manifest stats exposed the wrong checkpoint sequence");
            require(stats.manifest.liveSstCount == 1, "manifest stats exposed the wrong live SST count");
            require(stats.manifest.sstSealCount == 1, "manifest stats exposed the wrong SST seal count");
            engine->close();
        }

        fs::remove_all(dir, ec);
    }

    void runManifestStatsExposeBlobLifecycleTest() {
        const fs::path dir = fs::temp_directory_path() / "akkaradb_manifest_blob_lifecycle_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create manifest blob lifecycle test directory");

        auto options = persistentOptions(dir);
        options.components.blobEnabled = true;
        options.blob.thresholdBytes = 8;

        const std::string key = "blob-manifest-key";
        const std::vector<uint8_t> value(64, 'b');

        auto engine = akkaradb::engine::AkkEngine::open(options);
        engine->put(bytes(key), bytes(value));
        engine->forceFlush();
        auto stats = engine->stats();
        require(stats.manifest.blobPutCount == 1, "manifest stats must count blob put records");
        require(stats.manifest.liveBlobCount == 1, "manifest stats must expose live blob count");
        require(stats.manifest.deletedBlobCount == 0, "manifest stats must not mark live blob as deleted");
        require(stats.manifest.sstBlobRefsComplete, "manifest stats must mark flushed SST blob refs complete");
        require(stats.manifest.sstReferencedBlobCount == 1, "manifest stats must expose SST-referenced blob count");

        engine->remove(bytes(key));
        engine->runBlobGc();
        require(
            waitUntil([&] {
                const auto current = engine->stats();
                return current.blob.blobsDeleted == 1 && current.manifest.blobDeleteCount == 1 &&
                    current.manifest.liveBlobCount == 0 && current.manifest.deletedBlobCount == 1;
            }),
            "manifest stats must reflect blob GC delete records"
        );
        engine->close();

        auto reopened = akkaradb::engine::AkkEngine::open(options);
        stats = reopened->stats();
        require(stats.manifest.blobPutCount == 1, "manifest replay must retain blob put records");
        require(stats.manifest.blobDeleteCount == 1, "manifest replay must retain blob delete records");
        require(stats.manifest.liveBlobCount == 0, "manifest replay must retain live blob count");
        require(stats.manifest.deletedBlobCount == 1, "manifest replay must retain deleted blob count");
        require(stats.manifest.sstBlobRefsComplete, "manifest replay must retain SST blob ref completeness");
        require(stats.manifest.sstReferencedBlobCount == 0, "manifest replay must account for tombstones in SST blob refs");
        reopened->close();

        fs::remove_all(dir, ec);
    }

    void runParallelWalMatrixRecoveryTest(const fs::path& executable) {
        const fs::path dir = fs::temp_directory_path() / "akkaradb_parallel_wal_matrix_recovery_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create parallel WAL matrix recovery test directory");

#ifdef _WIN32
        const std::string command = "\"\"" + executable.string() + "\" --parallel-wal-crash-writer " + quoteArgument(dir) + "\"";
#else
        const std::string command = quoteArgument(executable) + " --parallel-wal-crash-writer " + quoteArgument(dir);
#endif
        require(std::system(command.c_str()) == 0, "parallel WAL crash-writer subprocess failed");

        const MatrixData data;
        {
            auto engine = akkaradb::engine::AkkEngine::open(parallelWalOptions(dir));
            requireMatrixRecords(*engine, data);
            engine->forceFlush();
            engine->close();
        }

        fs::remove_all(dir / "wal", ec);
        require(!ec, "failed to remove parallel WAL matrix test WAL after flush");

        {
            auto engine = akkaradb::engine::AkkEngine::open(parallelWalOptions(dir));
            requireMatrixRecords(*engine, data);
            const std::vector<uint8_t> nextKey{'m', 'a', 't', 'r', 'i', 'x', '-', 'n', 'e', 'x', 't'};
            const std::vector<uint8_t> nextValue{'n', 'e', 'x', 't'};
            engine->put(bytes(nextKey), bytes(nextValue));
            require(engine->stats().currentSeq == 6, "post-SST matrix recovery write reused a sequence number");
            engine->close();
        }

        fs::remove_all(dir, ec);
    }

    void runParallelWalSstCorrectnessTest() {
        using EngineOptions = akkaradb::engine::AkkEngineOptions;
        using WalExecutionMode = akkaradb::engine::wal::WalExecutionMode;

        struct Case {
            const char* name;
            EngineOptions::WriteVisibilityMode visibility;
            WalExecutionMode walExecution;
        };
        constexpr std::array cases{
            Case{"commit-async", EngineOptions::WriteVisibilityMode::COMMIT_ORDER, WalExecutionMode::ASYNC},
            Case{"applied-async", EngineOptions::WriteVisibilityMode::APPLIED, WalExecutionMode::ASYNC},
            Case{"commit-inline", EngineOptions::WriteVisibilityMode::COMMIT_ORDER, WalExecutionMode::INLINE},
            Case{"applied-inline", EngineOptions::WriteVisibilityMode::APPLIED, WalExecutionMode::INLINE},
        };

        constexpr size_t writerCount = 4;
        constexpr size_t operationsPerWriter = 32;
        constexpr uint64_t writesPerOperation = 5; // put + two batch entries + put/remove tombstone

        for (const auto& test : cases) {
            const fs::path dir = fs::temp_directory_path() / ("akkaradb_parallel_wal_sst_" + std::string{test.name});
            std::error_code ec;
            fs::remove_all(dir, ec);
            fs::create_directories(dir, ec);
            require(!ec, "failed to create parallel WAL/SST correctness test directory");

            auto options = parallelWalOptions(dir, test.visibility, test.walExecution);
            auto engine = akkaradb::engine::AkkEngine::open(options);
            const std::string stableKey{"parallel-stable-key"};
            const std::string stableValue{"parallel-stable-value"};
            engine->put(bytes(stableKey), bytes(stableValue));
            engine->forceFlush();
            const uint64_t baselineSeq = engine->stats().currentSeq;

            std::atomic<size_t> writersReady{0};
            std::atomic<size_t> writersRemaining{writerCount};
            std::atomic<bool> start{false};
            std::atomic<bool> readerRunning{true};
            std::atomic<bool> flushActive{false};
            std::atomic<uint64_t> readsDuringFlush{0};
            std::mutex failureMutex;
            std::exception_ptr failure;
            const auto recordFailure = [&](std::exception_ptr error) {
                std::lock_guard lock{failureMutex};
                if (!failure) { failure = std::move(error); }
            };

            std::thread reader([&] {
                try {
                    while (!start.load(std::memory_order_acquire)) { std::this_thread::yield(); }
                    while (readerRunning.load(std::memory_order_acquire)) {
                        const auto value = engine->get(bytes(stableKey));
                        require(value.has_value() && *value == std::vector<uint8_t>(stableValue.begin(), stableValue.end()),
                                "read during parallel SST flush lost a stable value");
                        if (flushActive.load(std::memory_order_acquire)) {
                            readsDuringFlush.fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                }
                catch (...) { recordFailure(std::current_exception()); }
            });

            std::thread flusher([&] {
                try {
                    while (!start.load(std::memory_order_acquire)) { std::this_thread::yield(); }
                    size_t flushes = 0;
                    while (writersRemaining.load(std::memory_order_acquire) != 0 || flushes < 16) {
                        flushActive.store(true, std::memory_order_release);
                        std::this_thread::yield();
                        engine->forceFlush();
                        flushActive.store(false, std::memory_order_release);
                        ++flushes;
                        std::this_thread::yield();
                    }
                }
                catch (...) { recordFailure(std::current_exception()); }
            });

            std::vector<std::thread> writers;
            writers.reserve(writerCount);
            for (size_t writer = 0; writer < writerCount; ++writer) {
                writers.emplace_back([&, writer] {
                    try {
                        writersReady.fetch_add(1, std::memory_order_release);
                        while (!start.load(std::memory_order_acquire)) { std::this_thread::yield(); }
                        for (size_t operation = 0; operation < operationsPerWriter; ++operation) {
                            const std::string base = "parallel/" + std::string{test.name} + "/" + std::to_string(writer) + "/" + std::to_string(operation);
                            const std::string putKey = base + "/put";
                            const std::string putValue = "value/" + std::to_string(writer) + "/" + std::to_string(operation);
                            const std::string batchFirstKey = base + "/batch-first";
                            const std::string batchSecondKey = base + "/batch-second";
                            const std::string batchFirstValue = "batch-first/" + std::to_string(operation);
                            const std::string batchSecondValue = "batch-second/" + std::to_string(operation);
                            const std::string removedKey = base + "/removed";

                            engine->put(bytes(putKey), bytes(putValue));
                            const std::array batch{
                                akkaradb::engine::detail::BulkPutEntry{bytes(batchFirstKey), bytes(batchFirstValue)},
                                akkaradb::engine::detail::BulkPutEntry{bytes(batchSecondKey), bytes(batchSecondValue)},
                            };
                            akkaradb::engine::detail::ProtocolBulkWriter::put(*engine, batch);
                            engine->put(bytes(removedKey), bytes("removed"));
                            engine->remove(bytes(removedKey));
                            if ((operation & 3U) == 0) { std::this_thread::yield(); }
                        }
                    }
                    catch (...) { recordFailure(std::current_exception()); }
                    writersRemaining.fetch_sub(1, std::memory_order_release);
                });
            }

            while (writersReady.load(std::memory_order_acquire) != writerCount) { std::this_thread::yield(); }
            start.store(true, std::memory_order_release);
            for (auto& writer : writers) { writer.join(); }
            flusher.join();
            readerRunning.store(false, std::memory_order_release);
            reader.join();
            if (failure) { std::rethrow_exception(failure); }

            require(readsDuringFlush.load(std::memory_order_relaxed) > 0, "reader did not run while SST flush was active");
            engine->forceFlush();
            engine->forceSync();
            const uint64_t expectedSeq = baselineSeq + writerCount * operationsPerWriter * writesPerOperation;
            const uint64_t currentSeq = engine->stats().currentSeq;
            require(
                currentSeq == expectedSeq,
                (std::string{"parallel writes did not publish every reserved sequence in "} + test.name + " (expected " + std::to_string(expectedSeq) +
                 ", got " + std::to_string(currentSeq) + ")").c_str()
            );

            const auto verify = [&](akkaradb::engine::AkkEngine& target) {
                const auto requireValue = [&](std::string_view key, std::string_view expected, const char* message) {
                    const auto actual = target.get(bytes(key));
                    require(actual.has_value() && *actual == std::vector<uint8_t>(expected.begin(), expected.end()), message);
                };
                const auto stable = target.get(bytes(stableKey));
                require(stable.has_value() && *stable == std::vector<uint8_t>(stableValue.begin(), stableValue.end()),
                        "parallel WAL/SST recovery lost the stable value");
                for (size_t writer = 0; writer < writerCount; ++writer) {
                    for (size_t operation = 0; operation < operationsPerWriter; ++operation) {
                        const std::string base = "parallel/" + std::string{test.name} + "/" + std::to_string(writer) + "/" + std::to_string(operation);
                        const std::string putKey = base + "/put";
                        const std::string putValue = "value/" + std::to_string(writer) + "/" + std::to_string(operation);
                        const std::string batchFirstKey = base + "/batch-first";
                        const std::string batchSecondKey = base + "/batch-second";
                        const std::string batchFirstValue = "batch-first/" + std::to_string(operation);
                        const std::string batchSecondValue = "batch-second/" + std::to_string(operation);
                        requireValue(putKey, putValue, "parallel put was lost or corrupted");
                        requireValue(batchFirstKey, batchFirstValue, "parallel batch first entry was lost or corrupted");
                        requireValue(batchSecondKey, batchSecondValue, "parallel batch second entry was lost or corrupted");
                        require(!target.get(bytes(base + "/removed")).has_value(), "parallel remove tombstone was lost");
                    }
                }
                require(target.stats().currentSeq == expectedSeq, "parallel WAL/SST recovery reused a sequence");
            };

            verify(*engine);
            engine->close();
            auto reopened = akkaradb::engine::AkkEngine::open(options);
            verify(*reopened);
            reopened->close();
            fs::remove_all(dir, ec);
        }
    }

    void runRollbackExecutionModeRecoveryTest() {
        namespace engine = akkaradb::engine;
        const fs::path dir = fs::temp_directory_path() / "akkaradb_rollback_execution_modes";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create rollback execution-mode test directory");

        auto options = persistentOptions(dir);
        options.components.versionLogEnabled = true;
        const auto key = bytes("rollback-key");
        auto database = engine::AkkEngine::open(options);
        database->put(key, bytes("v1"));
        const uint64_t v1 = database->stats().currentSeq;
        database->put(key, bytes("v2"));
        const auto immediate = database->rollbackKey(key, v1);
        require(immediate.complete() && immediate.appliedCount() == 1, "immediate rollback did not report success");
        require(database->get(key) == std::optional<std::vector<uint8_t>>{{'v', '1'}}, "immediate rollback restored the wrong value");

        database->put(key, bytes("v3"));
        const auto deferred = database->rollbackKey(
            key, v1, engine::RollbackOptions{.execution = engine::RollbackExecutionMode::NEXT_STARTUP}
        );
        require(deferred.deferredCount() == 1, "next-startup rollback was not durably deferred");
        require(database->get(key) == std::optional<std::vector<uint8_t>>{{'v', '3'}}, "next-startup rollback ran too early");
        database->close();

        database = engine::AkkEngine::open(options);
        require(waitUntil([&] {
            return database->get(key) == std::optional<std::vector<uint8_t>>{{'v', '1'}};
        }), "next-startup rollback was not recovered");

        const uint64_t conflictTarget = database->stats().currentSeq;
        database->put(key, bytes("v4"));
        (void)database->rollbackKey(
            key, conflictTarget, engine::RollbackOptions{.execution = engine::RollbackExecutionMode::NEXT_STARTUP}
        );
        database->put(key, bytes("v5"));
        database->close();
        database = engine::AkkEngine::open(options);
        std::this_thread::sleep_for(std::chrono::milliseconds{1250});
        require(database->get(key) == std::optional<std::vector<uint8_t>>{{'v', '5'}}, "FAIL_IF_CHANGED overwrote a newer value");

        const uint64_t overwriteTarget = database->stats().currentSeq;
        database->put(key, bytes("v6"));
        (void)database->rollbackKey(
            key,
            overwriteTarget,
            engine::RollbackOptions{
                .execution = engine::RollbackExecutionMode::NEXT_STARTUP,
                .conflict = engine::RollbackConflictPolicy::OVERWRITE_LATEST,
            }
        );
        database->put(key, bytes("v7"));
        database->close();
        database = engine::AkkEngine::open(options);
        require(waitUntil([&] {
            return database->get(key) == std::optional<std::vector<uint8_t>>{{'v', '5'}};
        }), "OVERWRITE_LATEST did not apply the deferred rollback");
        database->close();
        fs::remove_all(dir, ec);
    }
    #include "detail/sst_integrity_regressions.inc"
}

int main(int argc, char** argv) {
    akkaradb::test::installMsvcTestErrorHandlers();
    try {
#ifdef _WIN32
        if (argc == 2 && std::string_view{argv[1]} == "--wal-checkpoint-replace") {
            runWalCheckpointReplacementRegression(); return 0;
        }
#endif
        if (argc == 2 && std::string_view{argv[1]} == "--blob-sequence-recovery") {
            runBlobSequenceRecoveryTest(fs::absolute(fs::path{argv[0]}));
            return 0;
        }
        if (argc == 2 && std::string_view{argv[1]} == "--sst-close-flush") {
            runSstCloseFlushRegression();
            return 0;
        }
        if (argc == 2 && std::string_view{argv[1]} == "--sst-memtable-frontier") {
            runSstMemtableFrontierRegression();
            return 0;
        }
        if (argc == 2 && std::string_view{argv[1]} == "--sst-promotion") {
            runSstPromotionRegression();
            return 0;
        }
        if (argc == 2 && std::string_view{argv[1]} == "--sst-scan-gc") {
            runSstScanBlobGcRegression();
            return 0;
        }
        if (argc == 2 && std::string_view{argv[1]} == "--sst-integrity") {
            runSstIntegrityRegressions();
            return 0;
        }
        if (argc == 2 && std::string_view{argv[1]} == "--vlog-wal-recovery") {
            runVersionLogStartupFailurePreservesWalRecoveryTest();
            runVersionLogSupplementsRollbackTest();
            runVersionLogSupplementMarkerIntegrityTest();
            runVersionLogSupplementsCorruptWalRecoveryTest();
            runVersionLogSupplementsCorruptWalAcrossShardsTest(fs::absolute(fs::path{argv[0]}), "");
            runVersionLogSupplementsCorruptWalAcrossShardsTest(fs::absolute(fs::path{argv[0]}), "engine.wal_supplement.after_recovery");
            runVersionLogSupplementsCorruptWalAcrossShardsTest(fs::absolute(fs::path{argv[0]}), "engine.wal_supplement.after_append");
            runVersionLogSupplementsCorruptWalAcrossShardsTest(fs::absolute(fs::path{argv[0]}), "", true);
            runVersionLogSupplementsOrderedMutationSuffixTest();
            runVersionLogSupplementErrorCanBeIgnoredTest();
            return 0;
        }
        if (argc == 4 && std::string_view{argv[1]} == "--vlog-wal-crash") {
            setCrashPoint(argv[2]);
            auto db = akkaradb::engine::AkkEngine::open(shardedVlogRecoveryOptions(argv[3]));
            return 1;
        }
        if (argc == 3 && std::string{argv[1]} == "--crash-writer") { return runCrashWriter(fs::path{argv[2]}); }
        if (argc == 3 && std::string{argv[1]} == "--parallel-wal-crash-writer") { return runParallelWalCrashWriter(fs::path{argv[2]}); }
        if (argc == 4 && std::string{argv[1]} == "--partial-shard-crash-writer") { return runPartialShardCrashWriter(argv[2], fs::path{argv[3]}); }
        if (argc == 4 && std::string{argv[1]} == "--flush-crash-writer") { return runFlushCrashWriter(argv[2], fs::path{argv[3]}); }
        if (argc == 4 && std::string{argv[1]} == "--compaction-crash-writer") { return runCompactionCrashWriter(argv[2], fs::path{argv[3]}); }
        if (argc == 4 && std::string_view{argv[1]} == "--blob-crash-writer") { return runBlobCrashWriter(argv[2], fs::path{argv[3]}); }
        if (argc != 1) { throw std::invalid_argument("unexpected command line"); }
        runRecoveryTest(fs::absolute(fs::path{argv[0]}));
        runBlobSequenceRecoveryTest(fs::absolute(fs::path{argv[0]}));
        runManifestCheckpointSkipsCoveredWalRecoveryTest();
        runVersionLogSupplementsCorruptWalRecoveryTest();
        runVersionLogStartupFailurePreservesWalRecoveryTest();
        runVersionLogSupplementsRollbackTest();
        runVersionLogSupplementMarkerIntegrityTest();
        runVersionLogSupplementsCorruptWalAcrossShardsTest(fs::absolute(fs::path{argv[0]}), "");
        runVersionLogSupplementsOrderedMutationSuffixTest();
        runVersionLogSupplementErrorCanBeIgnoredTest();
        runManifestCheckpointIntegrityRejectsMissingSstTest();
        runManifestStatsExposeRecoveryMetadataTest();
        runManifestStatsExposeBlobLifecycleTest();
        runSstIntegrityRegressions();
        runParallelWalMatrixRecoveryTest(fs::absolute(fs::path{argv[0]}));
        runParallelWalSstCorrectnessTest();
        runPartialShardCrashRecoveryTests(fs::absolute(fs::path{argv[0]}));
        runFlushBoundaryCrashRecoveryTests(fs::absolute(fs::path{argv[0]}));
        runCompactionCrashRecoveryTests(fs::absolute(fs::path{argv[0]}));
        runRollbackExecutionModeRecoveryTest();
        return 0;
    }
    catch (const std::exception& ex) {
        std::fprintf(stderr, "engine recovery smoke failed: %s\n", ex.what());
        return 1;
    }
}
