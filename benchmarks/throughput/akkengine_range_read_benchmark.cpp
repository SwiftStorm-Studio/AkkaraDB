/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "akk/engine/AkkEngine.hpp"
#include "akk/engine/memtable/ARTMemTable.hpp"
#include "akk/engine/memtable/BPTreeMemTable.hpp"
#include "akk/engine/memtable/SkipListMemTable.hpp"
#include "akk/engine/memtable/WormholeMemTable.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <ctime>
#include <exception>
#include <filesystem>
#include <future>
#include <iostream>
#include <latch>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <psapi.h>
#endif

namespace {
    using namespace akkaradb::engine;
    using namespace akkaradb::engine::memtable;
    using akkaradb::core::BufferArena;
    using Clock = std::chrono::steady_clock;
    using Key = std::array<uint8_t, 16>;
    using Bytes = std::span<const uint8_t>;
    constexpr size_t KeyCount = 131072;
    constexpr uint64_t Seed = 0xA44A5EED;

    uint64_t ns(Clock::duration duration) {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count();
    }

    double cpuSeconds() {
#ifdef _WIN32
        FILETIME created{}, exited{}, kernel{}, user{};
        if (!GetProcessTimes(GetCurrentProcess(), &created, &exited, &kernel, &user)) { return 0; }
        const auto ticks = [](FILETIME time) { return (uint64_t{time.dwHighDateTime} << 32) | time.dwLowDateTime; };
        return (ticks(kernel) + ticks(user)) * 1e-7;
#else
        return double(std::clock()) / CLOCKS_PER_SEC;
#endif
    }

    uint64_t peakBytes() {
#ifdef _WIN32
        PROCESS_MEMORY_COUNTERS info{};
        if (K32GetProcessMemoryInfo(GetCurrentProcess(), &info, sizeof(info))) { return info.PeakWorkingSetSize; }
#endif
        return 0;
    }

    struct Sample { uint64_t start, first, total; };

    struct Worker {
        std::vector<Sample> samples;
        uint64_t scans = 0, records = 0, physicalVersions = 0, checksum = 0;
        Clock::time_point end;
        std::exception_ptr error;
    };

    struct Fixture {
        std::vector<Key> keys = std::vector<Key>(KeyCount + 1);
        std::array<uint8_t, 128> value{};
        std::unique_ptr<IMemTable> backend;
        std::unique_ptr<MemTable> memory;
        // Destroying the promise releases the flush worker before memory is destroyed.
        std::optional<std::promise<void>> releaseFlush;
        std::unique_ptr<AkkEngine> engine;

        Fixture(std::string_view layer, std::string_view name, size_t shards, const std::filesystem::path& path,
            std::string_view operation) {
            for (size_t i = 0; i <= KeyCount; ++i) {
                const auto ordinal = i * 2;
                keys[i][0] = 0x80;
                keys[i][13] = static_cast<uint8_t>(ordinal >> 16);
                keys[i][14] = static_cast<uint8_t>(ordinal >> 8);
                keys[i][15] = static_cast<uint8_t>(ordinal);
            }
            value.fill(0x5a);
            const auto factory = [name]() -> std::unique_ptr<IMemTable> {
                if (name == "art") { return std::make_unique<ARTMemTable>(); }
                if (name == "skiplist") { return std::make_unique<SkipListMemTable>(); }
                if (name == "bptree") { return std::make_unique<BPTreeMemTable>(); }
                if (name == "wormhole") { return std::make_unique<WormholeMemTable>(); }
                throw std::invalid_argument("unknown backend");
            };
            const bool wal = layer == "wal" || layer == "wal-sst-memory";
            const bool disk = layer == "sst" || layer == "mixed" || layer == "sst-memory" || layer == "wal-sst-memory" ||
                              layer == "sst-cold" || layer == "l0" || layer == "versions";
            if (layer == "backend") { backend = factory(); }
            else if (layer == "memtable" || layer == "immutables") {
                MemTable::Options options;
                options.shardCount = shards;
                options.backendFactory = factory;
                if (layer == "immutables") {
                    releaseFlush.emplace();
                    options.flushMode = MemTableFlushMode::BYTES_PER_SHARD;
                    options.thresholdBytesPerShard = 4 * 1024 * 1024;
                    options.onFlush = [release = releaseFlush->get_future().share()](auto) { release.wait(); };
                }
                memory = MemTable::create(options);
            } else {
                if (!disk && !wal && layer != "ram") { throw std::invalid_argument("unknown layer"); }
                AkkEngineOptions options;
                options.paths.dataDir = path;
                options.components.walEnabled = wal;
                options.components.sstEnabled = options.components.manifestEnabled = disk;
                options.components.blobEnabled = options.components.versionLogEnabled = false;
                options.runtime.forceFlushOnClose = options.runtime.forceSyncOnClose = false;
                options.runtime.writeDurability = wal ? AkkEngineOptions::WriteDurabilityMode::WRITTEN
                                                      : AkkEngineOptions::WriteDurabilityMode::MEMORY;
                if (wal) {
                    options.wal.execution = wal::WalExecutionMode::INLINE;
                    options.wal.syncPolicy = wal::WalSyncPolicy::ON_SYNC_ACK;
                }
                // Permit the benchmark's concurrent transactions to pin the seeded dataset.
                if (operation == "tx") { options.transactions.maxPinnedBytes = 2ULL * 1024 * 1024 * 1024; }
                options.memtable.shardCount = shards;
                options.memtable.backendFactory = factory;
                options.memtable.flushMode = MemTableFlushMode::MANUAL_ONLY;
                options.sst.compactionMode = sst::SSTCompactionMode::DISABLED;
                if (layer == "sst-cold") { options.sst.blockCacheBytes = 0; }
                engine = AkkEngine::open(options);
            }
            std::vector<size_t> order(KeyCount);
            std::iota(order.begin(), order.end(), 0);
            std::mt19937 random{static_cast<uint32_t>(Seed)};
            std::shuffle(order.begin(), order.end(), random);
            uint64_t sequence = 0;
            const size_t phases = layer == "mixed" || layer == "versions" ? 2 : layer == "l0" ? 4 : 1;
            for (size_t phase = 0; phase < phases; ++phase) {
                for (const auto i : order) {
                    if (layer == "versions" ? (phase == 1 && i % 4 == 3) : (i % phases != phase)) { continue; }
                    if (engine) {
                        if (layer == "versions" && phase == 1 && i % 4 == 0) { engine->remove(keys[i]); }
                        else { engine->put(keys[i], value); }
                    } else if (memory) { memory->put(keys[i], value, ++sequence); }
                    else if (!backend->put(std::as_bytes(Bytes{keys[i]}), std::as_bytes(Bytes{value}), ++sequence, 0).ok()) {
                        throw std::runtime_error("backend seed failed");
                    }
                }
                if (layer == "sst" || layer == "sst-cold" || layer == "l0" ||
                    ((layer == "mixed" || layer == "versions") && phase == 0)) { engine->forceFlush(); }
            }
            if (layer == "immutables" && memory->snapshot().immutableTables < 2) {
                throw std::runtime_error("fixture did not retain multiple immutable MemTables");
            }
            if (wal) { engine->forceSync(); }
        }
    };

    uint64_t percentile(std::vector<uint64_t>& values, size_t percent) {
        if (values.empty()) { return 0; }
        const auto index = (values.size() * percent + 99) / 100 - 1;
        std::nth_element(values.begin(), values.begin() + index, values.end());
        return values[index];
    }

    void measure(Fixture& fixture, std::string_view layer, std::string_view backend, size_t shards, size_t threads,
        size_t rows, std::string_view operation, std::string_view pattern, int millis) {
        using namespace std::chrono_literals;
        const bool scan = operation == "view" || operation == "copy";
        for (size_t round = 0; round < 7; ++round) {
            if (operation == "flush" && round != 0) {
                for (size_t i = 0; i < KeyCount; ++i) { fixture.engine->put(fixture.keys[i], fixture.value); }
            }
            std::latch ready(threads), start(1);
            std::vector<Worker> workers(threads);
            std::vector<std::jthread> pool;
            Clock::time_point begun;
            Worker writerStats;
            std::latch writerReady(pattern == "writer" ? 1 : 0);
            std::optional<std::jthread> writer;
            std::atomic<bool> stopWriter = false;
            if (pattern == "writer") {
                writer.emplace([&] {
                    auto key = fixture.keys.front();
                    key.front() = 0x81;
                    writerStats.samples.reserve(4096);
                    writerReady.count_down();
                    start.wait();
                    try {
                        while (!stopWriter.load(std::memory_order_relaxed)) {
                            key.back() = static_cast<uint8_t>(writerStats.scans);
                            const bool sample = writerStats.scans % 16 == 0 && writerStats.samples.size() < 4096;
                            const auto before = sample ? Clock::now() : Clock::time_point{};
                            fixture.engine->put(key, fixture.value);
                            if (sample) { writerStats.samples.push_back({0, 0, ns(Clock::now() - before)}); }
                            ++writerStats.scans;
                        }
                    } catch (...) { writerStats.error = std::current_exception(); }
                    writerStats.end = Clock::now();
                });
            }
            for (size_t thread = 0; thread < threads; ++thread) {
                pool.emplace_back([&, thread] {
                    auto& worker = workers[thread];
                    worker.samples.reserve(4096);
                    BufferArena arena(4096, 65536);
                    std::vector<uint8_t> output;
                    std::vector<uint8_t> materialized;
                    if (operation == "copy") { materialized.reserve(rows * 144); }
                    std::mt19937_64 random{Seed + thread};
                    const size_t width = pattern == "disjoint" ? KeyCount / threads : KeyCount;
                    const size_t offset = pattern == "disjoint" ? thread * width : 0;
                    std::uniform_int_distribution<size_t> select(0, width - std::max(size_t{1}, rows));
                    const auto one = [&](bool sample) {
                        const size_t index = pattern == "same" ? 0 : offset + select(random);
                        auto missing = fixture.keys[index];
                        missing.back() |= 1;
                        const Bytes lo = scan || operation == "count"
                            ? (rows == KeyCount && pattern == "full" ? Bytes{} : rows == 0 && pattern != "empty" ? Bytes{missing} : Bytes{fixture.keys[index]})
                            : Bytes{fixture.keys[std::min(index, KeyCount - 1)]};
                        const Bytes hi = rows == KeyCount && pattern == "full" ? Bytes{} : Bytes{fixture.keys[index + (pattern == "empty" ? 0 : std::max(size_t{1}, rows))]};
                        const auto begin = sample ? Clock::now() : Clock::time_point{};
                        Clock::time_point created = begin, first = begin;
                        const auto started = [&] { if (sample) { created = Clock::now(); } };
                        size_t found = 0;
                        uint64_t checksum = 0;
                        const auto consume = [&](Bytes key, Bytes value) {
                            if (sample && found == 0) { first = Clock::now(); }
                            ++found;
                            checksum += key.back() + value.front() + value.back() + value.size();
                            if (operation == "copy") {
                                materialized.insert(materialized.end(), key.begin(), key.end());
                                materialized.insert(materialized.end(), value.begin(), value.end());
                            }
                        };
                        if (scan) {
                            if (fixture.backend) {
                                auto range = fixture.backend->iterator(std::as_bytes(lo), std::as_bytes(hi), UINT64_MAX);
                                started();
                                for (const auto& row : range) { consume(row.key(), row.value()); }
                            } else if (fixture.memory) {
                                auto range = fixture.memory->iterator({{lo.begin(), lo.end()}, {hi.begin(), hi.end()}}, UINT64_MAX);
                                started();
                                while (auto row = range.next()) { consume(row->key(), row->value()); }
                            } else {
                                auto range = fixture.engine->scan(arena, lo, hi);
                                started();
                                for (const auto& row : range) { consume(row.key, row.value); }
                            }
                            arena.reset();
                            if (!materialized.empty()) {
                                checksum += materialized[materialized.size() / 2] + materialized.back();
                                materialized.clear();
                            }
                        } else if (operation == "count") { found = fixture.engine->count(lo, hi); }
                        else if (operation == "get") {
                            const auto value = fixture.engine->get(lo);
                            if (value) { found = 1; checksum = value->front(); }
                        } else if (operation == "getInto") {
                            if (fixture.engine->getInto(lo, output)) { found = 1; checksum = output.front(); }
                        } else if (operation == "put") { fixture.engine->put(lo, fixture.value); found = 1; }
                        else if (operation == "tx") { fixture.engine->begin().commit(); found = 1; }
                        else if (operation == "flush") { fixture.engine->forceFlush(); found = KeyCount; }
                        else { throw std::invalid_argument("unknown operation"); }
                        if (sample) {
                            worker.samples.push_back({ns(created - begin), found && scan ? ns(first - begin) : 0, ns(Clock::now() - begin)});
                        }
                        if (scan || operation == "count") {
                            size_t expected = rows;
                            size_t physicalVersions = rows;
                            if (layer == "versions" && rows) {
                                expected -= (index + rows + 3) / 4 - (index + 3) / 4;
                                physicalVersions += rows - ((index + rows) / 4 - index / 4);
                            }
                            if (found != expected) { throw std::runtime_error("wrong scan cardinality"); }
                            worker.physicalVersions += physicalVersions;
                        }
                        worker.records += found;
                        worker.checksum += checksum;
                    };
                    try {
                        if (operation != "put" && operation != "tx" && operation != "flush") {
                            const auto warmUntil = Clock::now() + 25ms;
                            do { one(false); } while (Clock::now() < warmUntil);
                        }
                    } catch (...) { worker.error = std::current_exception(); }
                    worker.records = worker.physicalVersions = worker.checksum = 0;
                    ready.count_down();
                    start.wait();
                    if (!worker.error) {
                        try {
                            const auto deadline = begun + std::chrono::milliseconds{millis};
                            const size_t sampleEvery = rows >= 256 ? 1 : 16;
                            do {
                                one(worker.samples.size() < 4096 && worker.scans % sampleEvery == 0);
                                ++worker.scans;
                            } while (operation != "flush" && Clock::now() < deadline);
                        } catch (...) { worker.error = std::current_exception(); }
                    }
                    worker.end = Clock::now();
                });
            }
            ready.wait();
            writerReady.wait();
            const auto cpu = cpuSeconds();
            begun = Clock::now();
            start.count_down();
            for (auto& thread : pool) { thread.join(); }
            stopWriter.store(true, std::memory_order_relaxed);
            if (writer) { writer->join(); }
            if (writerStats.error) { std::rethrow_exception(writerStats.error); }
            const auto consumedCpu = cpuSeconds() - cpu;
            std::vector<uint64_t> starts, firsts, totals;
            uint64_t scans = 0, records = 0, physicalVersions = 0, checksum = 0;
            auto end = begun;
            for (const auto& worker : workers) {
                if (worker.error) { std::rethrow_exception(worker.error); }
                end = std::max(end, worker.end);
                scans += worker.scans;
                records += worker.records;
                physicalVersions += worker.physicalVersions;
                checksum += worker.checksum;
                for (const auto sample : worker.samples) {
                    starts.push_back(sample.start);
                    if (sample.first) { firsts.push_back(sample.first); }
                    totals.push_back(sample.total);
                }
            }
            const auto seconds = std::chrono::duration<double>(end - begun).count();
            const auto rate = records / seconds;
            std::vector<uint64_t> writeLatencies;
            for (const auto sample : writerStats.samples) { writeLatencies.push_back(sample.total); }
            const auto writeRate = writer ? writerStats.scans / std::chrono::duration<double>(writerStats.end - begun).count() : 0;
            std::cout << layer << ',' << backend << ',' << shards << ',' << threads << ',' << rows << ',' << operation << ','
                      << pattern << ',' << round << ',' << seconds << ',' << scans << ',' << records << ',' << scans / seconds
                      << ',' << rate << ',' << (records ? 1e9 / rate : 0) << ',' << (scan ? rate * 144 / 1048576 : 0)
                      << ',' << percentile(starts, 50) << ',' << percentile(firsts, 50) << ',' << percentile(totals, 50) << ','
                      << percentile(totals, 95) << ',' << percentile(totals, 99) << ',' << consumedCpu / seconds * 100
                      << ',' << peakBytes() << ',' << totals.size() << ',' << checksum << ',' << writeRate << ','
                      << percentile(writeLatencies, 50) << ',' << percentile(writeLatencies, 99) << ',' << physicalVersions << std::endl;
        }
    }
}

int main(int argc, char** argv) {
    try {
        if (argc < 10) { throw std::invalid_argument("expected layer backend shards threads milliseconds view|copy|count|get|getInto|put|tx|flush random|same|disjoint|full|empty|writer fresh-db-path rows..."); }
        const std::string_view layer = argv[1], backend = argv[2], op = argv[6], pattern = argv[7];
        const auto shards = std::stoull(argv[3]), threads = std::stoull(argv[4]);
        const int millis = std::stoi(argv[5]);
        if (!shards || !threads || millis < 1 || (pattern != "random" && pattern != "same" && pattern != "disjoint" &&
            pattern != "full" && pattern != "empty" && pattern != "writer")) {
            throw std::invalid_argument("invalid measurement configuration");
        }
        const std::filesystem::path path = argv[8];
        if (std::filesystem::exists(path)) { throw std::invalid_argument("database path already exists"); }
        Fixture fixture(layer, backend, shards, path, op);
        if ((!fixture.engine && op != "view" && op != "copy") || (pattern == "writer" && layer != "ram") ||
            (op == "flush" && (layer != "sst-memory" || threads != 1 || argc != 10))) {
            throw std::invalid_argument("operation or pattern requires a compatible engine");
        }
        std::cout << "layer,backend,shards,threads,range_rows,operation,pattern,round,seconds,scans,logical_records,scans_s,records_s,ns_record,logical_mib_s,start_p50_ns,first_p50_ns,total_p50_ns,total_p95_ns,total_p99_ns,cpu_percent,peak_working_set_bytes,latency_samples,checksum,writer_puts_s,writer_p50_ns,writer_p99_ns,physical_versions_in_range\n";
        for (int i = 9; i < argc; ++i) {
            const auto rows = std::stoull(argv[i]);
            if (rows > KeyCount || (pattern == "disjoint" && rows > KeyCount / threads) || (pattern == "empty" && rows != 0)) {
                throw std::invalid_argument("range exceeds key domain");
            }
            measure(fixture, layer, backend, shards, threads, rows, op, pattern, millis);
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
