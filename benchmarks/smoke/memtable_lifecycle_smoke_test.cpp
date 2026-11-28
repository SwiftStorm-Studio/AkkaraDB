/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// benchmarks/smoke/memtable_lifecycle_smoke_test.cpp
#include "akk/engine/AkkEngine.hpp"
#include "akk/engine/memtable/MemTable.hpp"

#include "TestErrorHandlers.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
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

    [[nodiscard]] std::span<const uint8_t> bytes(const std::vector<uint8_t>& value) noexcept {
        return {value.data(), value.size()};
    }

    void testFlushFailurePropagation() {
        namespace memtable = akkaradb::engine::memtable;

        std::atomic<uint32_t> callbackAttempts{0};
        memtable::MemTable::Options options;
        options.shardCount = 1;
        options.flushMode = memtable::MemTableFlushMode::BYTES_PER_SHARD;
        options.thresholdBytesPerShard = 1;
        options.onFlush = [&callbackAttempts](std::span<const memtable::MemTable::RecordView>) {
            callbackAttempts.fetch_add(1, std::memory_order_relaxed);
            throw std::runtime_error("injected immutable flush failure");
        };

        auto table = memtable::MemTable::create(options);
        const std::vector<uint8_t> key{'k', 'e', 'y'};
        const std::vector<uint8_t> value{'v', 'a', 'l', 'u', 'e'};
        table->throwIfFlushFailed();
        table->put(bytes(key), bytes(value), 1);

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        for (;;) {
            try { table->throwIfFlushFailed(); }
            catch (const std::runtime_error& error) {
                require(std::string_view{error.what()} == "injected immutable flush failure", "flush must report the original exception");
                break;
            }
            require(std::chrono::steady_clock::now() < deadline, "flush failure must be visible without draining workers");
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }

        bool forceFlushFailed = false;
        try { table->forceFlush(); }
        catch (const std::runtime_error&) { forceFlushFailed = true; }
        require(forceFlushFailed, "forceFlush must report an asynchronous flush failure");
        require(callbackAttempts.load(std::memory_order_relaxed) == 1, "flush callback must run exactly once");

        bool subsequentWriteFailed = false;
        try { table->put(bytes(key), bytes(value), 2); }
        catch (const std::runtime_error&) { subsequentWriteFailed = true; }
        require(subsequentWriteFailed, "writes after a failed immutable flush must be rejected");
    }

    void testStreamingFlushCallback() {
        namespace memtable = akkaradb::engine::memtable;

        std::atomic<uint32_t> callbackAttempts{0};
        memtable::MemTable::Options options;
        options.shardCount = 1;
        options.flushMode = memtable::MemTableFlushMode::BYTES_PER_SHARD;
        options.thresholdBytesPerShard = 1;
        options.flushInputMode = memtable::MemTableFlushInputMode::STREAMING;
        options.onFlushStream = [&callbackAttempts](size_t estimatedRecords, akkaradb::core::ArenaGenerator<memtable::MemTable::RecordView> records) {
            require(estimatedRecords >= 1, "streaming flush must receive an estimated record count");
            size_t observed = 0;
            for (const auto& record : records) {
                require(!record.key().empty(), "streaming flush must expose record keys");
                ++observed;
            }
            require(observed == 1, "streaming flush callback must stream each immutable record once");
            callbackAttempts.fetch_add(1, std::memory_order_relaxed);
        };

        auto table = memtable::MemTable::create(options);
        const std::vector<uint8_t> key{'s', 't', 'r', 'e', 'a', 'm'};
        const std::vector<uint8_t> value{'v'};
        table->put(bytes(key), bytes(value), 1);
        table->forceFlush();

        require(callbackAttempts.load(std::memory_order_relaxed) == 1, "streaming flush callback must run exactly once");
    }

    void testSealedSnapshotDoesNotBlockOrDriftWithConcurrentWrites() {
        namespace memtable = akkaradb::engine::memtable;

        memtable::MemTable::Options options;
        options.shardCount = 1;
        options.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
        options.backendOptions.maxVersionsPerKey = 2;
        options.onFlush = [](std::span<const memtable::MemTable::RecordView>) {};

        auto table = memtable::MemTable::create(options);
        const std::vector<uint8_t> key{'s', 'n', 'a', 'p'};
        const std::vector<uint8_t> original{'o', 'l', 'd'};
        table->put(bytes(key), bytes(original), 1);

        memtable::MemTable::KeyRange range;
        auto snapshot = table->sealAndPinIterator(range, 1);
        for (uint64_t seq = 2; seq <= 16; ++seq) {
            const std::vector<uint8_t> current{
                'n', 'e', 'w', static_cast<uint8_t>(seq)
            };
            table->put(bytes(key), bytes(current), seq);
        }

        require(snapshot.hasNext(), "sealed snapshot lost its original record");
        const auto record = snapshot.next();
        require(record.has_value(), "sealed snapshot returned no record");
        require(std::vector<uint8_t>{record->key().begin(), record->key().end()} == key,
                "sealed snapshot returned the wrong key");
        require(std::vector<uint8_t>{record->value().begin(), record->value().end()} == original,
                "sealed snapshot drifted to a concurrent update");
        require(!snapshot.hasNext(), "sealed snapshot returned a duplicate record");
    }

    [[nodiscard]] akkaradb::engine::AkkEngineOptions memoryOptions() {
        akkaradb::engine::AkkEngineOptions options;
        options.components.walEnabled = false;
        options.components.blobEnabled = false;
        options.components.manifestEnabled = false;
        options.components.sstEnabled = false;
        options.components.versionLogEnabled = false;
        options.runtime.forceFlushOnClose = false;
        options.runtime.forceSyncOnClose = false;
        options.memtable.shardCount = 1;
        options.memtable.flushMode = akkaradb::engine::memtable::MemTableFlushMode::MANUAL_ONLY;
        options.memtable.thresholdBytesPerShard = 0;
        return options;
    }

    void testConcurrentOperationsAndClose() {
        auto engine = akkaradb::engine::AkkEngine::open(memoryOptions());
        std::atomic<uint32_t> ready{0};
        std::atomic<uint32_t> completed{0};
        std::atomic<uint32_t> rejected{0};
        std::atomic<bool> unexpectedFailure{false};

        constexpr uint32_t workerCount = 4;
        std::vector<std::thread> workers;
        workers.reserve(workerCount);
        for (uint32_t i = 0; i < workerCount; ++i) {
            workers.emplace_back([&, i] {
                const std::vector<uint8_t> key{'k', static_cast<uint8_t>('0' + i)};
                const std::vector<uint8_t> value{'v', static_cast<uint8_t>('0' + i)};
                ready.fetch_add(1, std::memory_order_release);
                for (;;) {
                    try {
                        engine->put(bytes(key), bytes(value));
                        (void)engine->get(bytes(key));
                        completed.fetch_add(1, std::memory_order_relaxed);
                    }
                    catch (const std::runtime_error&) {
                        rejected.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    catch (...) {
                        unexpectedFailure.store(true, std::memory_order_release);
                        return;
                    }
                }
            });
        }

        while (ready.load(std::memory_order_acquire) != workerCount) { std::this_thread::yield(); }
        std::this_thread::sleep_for(std::chrono::milliseconds{20});
        engine->close();
        for (auto& worker : workers) { worker.join(); }

        require(completed.load(std::memory_order_relaxed) > 0, "workers must complete operations before close");
        require(rejected.load(std::memory_order_relaxed) == workerCount, "each worker must observe the closed engine");
        require(!unexpectedFailure.load(std::memory_order_acquire), "close must not expose invalid storage to concurrent operations");
    }

    void testShardedPointReadStats() {
        auto options = memoryOptions();
        options.memtable.shardCount = 64;
        auto engine = akkaradb::engine::AkkEngine::open(options);
        constexpr size_t workerCount = 4;
        constexpr size_t repeats = 64;
        for (size_t i = 0; i < workerCount; ++i) {
            const std::array<uint8_t, 1> key{static_cast<uint8_t>(i)};
            engine->put(key, key);
        }

        std::atomic<bool> failed{false};
        std::vector<std::jthread> workers;
        for (size_t i = 0; i < workerCount; ++i) {
            workers.emplace_back([&, i] {
                try {
                    const std::array<uint8_t, 1> present{static_cast<uint8_t>(i)}, absent{static_cast<uint8_t>(i + workerCount)};
                    const std::array<uint8_t, 1> other{static_cast<uint8_t>((i + 1) % workerCount)};
                    const std::array<std::span<const uint8_t>, 4> keys{present, absent, other, present};
                    std::vector<akkaradb::engine::AkkEngine::BatchGetResult> batch(keys.size());
                    for (auto& row : batch) {
                        row.value.assign(32, 0xff);
                        row.found = true;
                    }
                    const auto* const rows = batch.data();
                    const auto* const firstValue = batch[0].value.data();
                    const auto missCapacity = batch[1].value.capacity();
                    for (size_t n = 0; n < repeats; ++n) {
                        const auto single = engine->get(present);
                        engine->getBatchInto(keys, batch);
                        require(single && batch.size() == keys.size() && batch[0].found && !batch[1].found &&
                                batch[2].found && batch[3].found && batch[0].value == *single &&
                                std::ranges::equal(batch[2].value, other) && batch[3].value == *single,
                                "sharded batch lost input order, a duplicate, or a miss");
                        require(batch.data() == rows && batch[0].value.data() == firstValue &&
                                batch[1].value.empty() && batch[1].value.capacity() == missCapacity,
                                "sharded batch must reuse output storage and clear a prior value on a miss");
                    }
                    const auto capacity = batch.capacity();
                    engine->getBatchInto({}, batch);
                    require(batch.empty() && batch.capacity() == capacity, "empty batch must clear the result vector");

                    std::array<std::span<const uint8_t>, 256> wideKeys;
                    for (size_t index = 0; index < wideKeys.size(); ++index) {
                        wideKeys[index] = keys[index % keys.size()];
                    }
                    engine->getBatchInto(wideKeys, batch);
                    require(batch.size() == wideKeys.size(), "wide batch returned the wrong size");
                    for (size_t index = 0; index < batch.size(); ++index) {
                        const bool found = index % keys.size() != 1;
                        require(batch[index].found == found &&
                                (found ? std::ranges::equal(batch[index].value, wideKeys[index]) : batch[index].value.empty()),
                                "wide batch changed result order or miss handling");
                    }

                    std::vector<uint8_t> value(32, 0xff);
                    const auto* const buffer = value.data();
                    require(engine->getInto(present, value) && std::ranges::equal(value, present) && value.data() == buffer,
                            "RAM getInto must reuse the value buffer");
                    require(!engine->getInto(absent, value) && std::ranges::equal(value, present),
                            "RAM getInto must leave the output intact on a miss");
                } catch (...) { failed.store(true, std::memory_order_relaxed); }
            });
        }
        workers.clear();
        require(!failed.load(std::memory_order_relaxed), "parallel point reads failed");

        const auto stats = engine->stats();
        require(stats.getsTotal == workerCount * (repeats * 5 + 256 + 2), "sharded reads must count each requested key");
        require(stats.getsMemtableHit == workerCount * (repeats * 4 + 192 + 1) && stats.getsSstHit == 0, "sharded reads lost hit counts");
        require(stats.getsMiss == workerCount * (repeats + 64 + 1), "sharded reads lost miss counts");
    }

    void testCloseWaitsForActiveScan() {
        auto engine = akkaradb::engine::AkkEngine::open(memoryOptions());
        const std::vector<uint8_t> key{'s', 'c', 'a', 'n'};
        const std::vector<uint8_t> value{'v', 'a', 'l', 'u', 'e'};
        engine->put(bytes(key), bytes(value));

        akkaradb::core::BufferArena arena;
        auto scan = engine->scan(arena);
        std::atomic<bool> closeFinished{false};
        std::thread closer([&] {
            engine->close();
            closeFinished.store(true, std::memory_order_release);
        });

        std::this_thread::sleep_for(std::chrono::milliseconds{20});
        require(!closeFinished.load(std::memory_order_acquire), "close must wait for an active scan");
        scan = {};
        closer.join();
        require(closeFinished.load(std::memory_order_acquire), "close did not complete after the scan was released");
    }

    void testSstBackpressureFailFast() {
        namespace engine = akkaradb::engine;
        namespace memtable = akkaradb::engine::memtable;
        namespace sst = akkaradb::engine::sst;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_sst_backpressure_fail_fast_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create backpressure smoke directory");

        auto options = memoryOptions();
        options.paths.dataDir = dir;
        options.components.sstEnabled = true;
        options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
        options.memtable.thresholdBytesPerShard = 0;
        options.sst.compactionMode = sst::SSTCompactionMode::DISABLED;
        options.sst.compactThreads = 0;
        options.runtime.backpressure.maxSstL0Files = 1;
        options.runtime.backpressure.sstCompactionBacklog = engine::AkkEngineOptions::BackpressureMode::FAIL_FAST;

        {
            auto akkaradb = engine::AkkEngine::open(options);
            const std::vector<uint8_t> firstKey{'b', 'p', '-', '1'};
            const std::vector<uint8_t> secondKey{'b', 'p', '-', '2'};
            const std::vector<uint8_t> value{'v'};

            akkaradb->put(bytes(firstKey), bytes(value));
            akkaradb->forceFlush();

            bool rejected = false;
            try { akkaradb->put(bytes(secondKey), bytes(value)); }
            catch (const std::runtime_error&) { rejected = true; }
            require(rejected, "SST L0 fail-fast backpressure must reject a write when the backlog limit is reached");
            const auto stats = akkaradb->stats().backpressure;
            require(stats.rejectedWrites == 1, "fail-fast backpressure must count its rejected write");
            require(stats.timedOutWrites == 0, "fail-fast backpressure must not be reported as a timeout");
            require(stats.sstStalls == 1, "fail-fast backpressure must identify the SST stall source");
            akkaradb->close();
        }

        fs::remove_all(dir, ec);
    }

    void testEngineStreamingSstFlush() {
        namespace engine = akkaradb::engine;
        namespace memtable = akkaradb::engine::memtable;
        namespace sst = akkaradb::engine::sst;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_streaming_sst_flush_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create streaming flush smoke directory");

        auto options = memoryOptions();
        options.paths.dataDir = dir;
        options.components.sstEnabled = true;
        options.memtable.shardCount = 4;
        options.runtime.sstPromoteReads = false;
        options.memtable.flushInputMode = memtable::MemTableFlushInputMode::STREAMING;
        options.sst.compactionMode = sst::SSTCompactionMode::DISABLED;
        options.sst.compactThreads = 0;

        {
            auto akkaradb = engine::AkkEngine::open(options);
            const std::vector<uint8_t> key{'s', 's', 't', '-', 's', 't', 'r', 'e', 'a', 'm'};
            const std::vector<uint8_t> value{'v'};
            akkaradb->put(bytes(key), bytes(value));
            std::vector<uint8_t> beforeFlush;
            require(akkaradb->getInto(bytes(key), beforeFlush) && beforeFlush == value, "expected a MemTable hit before flush");
            akkaradb->forceFlush();
            const auto found = akkaradb->get(bytes(key));
            require(found.has_value() && *found == value, "streaming SST flush must preserve flushed values");
            const auto stats = akkaradb->stats();
            require(stats.getsTotal == 2 && stats.getsMemtableHit == 1 && stats.getsSstHit == 1 && stats.getsMiss == 0,
                    "sharded read counts must survive a flush and distinguish MemTable from SST hits");
            akkaradb->close();
        }

        fs::remove_all(dir, ec);
    }

    void testBlockedBackpressureWriterObservesClose() {
        namespace engine = akkaradb::engine;
        namespace memtable = akkaradb::engine::memtable;
        namespace sst = akkaradb::engine::sst;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_backpressure_close_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create backpressure close smoke directory");

        auto options = memoryOptions();
        options.paths.dataDir = dir;
        options.components.sstEnabled = true;
        options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
        options.memtable.thresholdBytesPerShard = 0;
        options.sst.compactionMode = sst::SSTCompactionMode::BACKGROUND;
        options.sst.compactThreads = 1;
        options.runtime.backpressure.maxSstL0Files = 1;
        options.runtime.backpressure.waitMicros = 1000;
        options.runtime.backpressure.sstCompactionBacklog = engine::AkkEngineOptions::BackpressureMode::BLOCK;

        auto akkaradb = engine::AkkEngine::open(options);
        const std::vector<uint8_t> firstKey{'b', 'l', 'k', '-', '1'};
        const std::vector<uint8_t> secondKey{'b', 'l', 'k', '-', '2'};
        const std::vector<uint8_t> value{'v'};
        akkaradb->put(bytes(firstKey), bytes(value));
        akkaradb->forceFlush();

        std::atomic<bool> writerStarted{false};
        std::atomic<bool> writerReturned{false};
        std::atomic<bool> writerRejected{false};
        std::thread writer([&] {
            writerStarted.store(true, std::memory_order_release);
            try { akkaradb->put(bytes(secondKey), bytes(value)); }
            catch (const std::runtime_error&) { writerRejected.store(true, std::memory_order_release); }
            writerReturned.store(true, std::memory_order_release);
        });

        while (!writerStarted.load(std::memory_order_acquire)) { std::this_thread::yield(); }
        std::this_thread::sleep_for(std::chrono::milliseconds{20});
        require(!writerReturned.load(std::memory_order_acquire), "writer must block on SST L0 backpressure before close");
        akkaradb->close();
        writer.join();
        require(writerRejected.load(std::memory_order_acquire), "blocked backpressure writer must observe close and reject");

        fs::remove_all(dir, ec);
    }

    void testBlockedBackpressureTimesOutAndReportsStats() {
        namespace engine = akkaradb::engine;
        namespace memtable = akkaradb::engine::memtable;
        namespace sst = akkaradb::engine::sst;

        const fs::path dir = fs::temp_directory_path() / "akkaradb_backpressure_timeout_smoke";
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir, ec);
        require(!ec, "failed to create backpressure timeout smoke directory");

        auto options = memoryOptions();
        options.paths.dataDir = dir;
        options.components.sstEnabled = true;
        options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
        options.memtable.thresholdBytesPerShard = 0;
        options.sst.compactionMode = sst::SSTCompactionMode::BACKGROUND;
        options.sst.compactThreads = 1;
        options.runtime.backpressure.maxSstL0Files = 1;
        options.runtime.backpressure.waitMicros = 1000;
        options.runtime.backpressure.timeoutMs = 20;
        options.runtime.backpressure.sstCompactionBacklog = engine::AkkEngineOptions::BackpressureMode::BLOCK;

        auto akkaradb = engine::AkkEngine::open(options);
        const std::vector<uint8_t> firstKey{'t', 'i', 'm', 'e', 'o', 'u', 't', '-', '1'};
        const std::vector<uint8_t> secondKey{'t', 'i', 'm', 'e', 'o', 'u', 't', '-', '2'};
        const std::vector<uint8_t> value{'v'};
        akkaradb->put(bytes(firstKey), bytes(value));
        akkaradb->forceFlush();

        const auto started = std::chrono::steady_clock::now();
        bool timedOut = false;
        try { akkaradb->put(bytes(secondKey), bytes(value)); }
        catch (const std::runtime_error&) { timedOut = true; }
        const auto elapsed = std::chrono::steady_clock::now() - started;
        require(timedOut, "blocking SST backpressure must time out when no progress is possible");
        require(elapsed >= std::chrono::milliseconds{15}, "backpressure timeout returned too early");
        require(elapsed < std::chrono::seconds{1}, "backpressure timeout exceeded its bounded wait");

        const auto stats = akkaradb->stats().backpressure;
        require(stats.blockedWrites == 1, "timed-out backpressure must count the blocked write once");
        require(stats.rejectedWrites == 1 && stats.timedOutWrites == 1, "timed-out backpressure counters are incorrect");
        require(stats.sstStalls == 1, "timed-out backpressure must identify the SST stall source");
        require(stats.waitMicrosTotal >= 15'000 && stats.waitMicrosMax >= 15'000, "backpressure wait duration was not recorded");
        akkaradb->close();
        fs::remove_all(dir, ec);
    }
}

int main() {
    akkaradb::test::installMsvcTestErrorHandlers();
    try {
        testFlushFailurePropagation();
        testStreamingFlushCallback();
        testSealedSnapshotDoesNotBlockOrDriftWithConcurrentWrites();
        testConcurrentOperationsAndClose();
        testShardedPointReadStats();
        testCloseWaitsForActiveScan();
        testSstBackpressureFailFast();
        testEngineStreamingSstFlush();
        testBlockedBackpressureWriterObservesClose();
        testBlockedBackpressureTimesOutAndReportsStats();
        return 0;
    }
    catch (const std::exception& ex) {
        std::fprintf(stderr, "memtable/lifecycle smoke failed: %s\n", ex.what());
        return 1;
    }
}
