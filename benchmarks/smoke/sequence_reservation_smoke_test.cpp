/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "TestErrorHandlers.hpp"

#include "akk/core/record/KeyFingerprint.hpp"
#include "akk/engine/AkkEngine.hpp"
#include "akk/engine/blob/BlobFraming.hpp"
#include "akk/engine/detail/ProtocolBulkWriter.hpp"
#include "akk/engine/memtable/SkipListMemTable.hpp"
#include "akk/engine/sstable/SSTManager.hpp"

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
    using namespace akkaradb::engine;
    using namespace akkaradb::core;
    using namespace std::chrono_literals;
    using Options = AkkEngineOptions;
    namespace fs = std::filesystem;

    constexpr std::array<uint8_t, 1> first{'a'}, failed{'b'}, unused{'c'}, later{'d'}, value{'x'};

    void require(bool condition, const char* message) {
        if (!condition) { throw std::runtime_error(message); }
    }

    template<class Error = std::runtime_error, class Function>
    void expectFailure(Function&& operation, std::string_view message = {}) {
        try { operation(); }
        catch (const Error& ex) {
            require(std::string_view{ex.what()}.find(message) != std::string_view::npos, ex.what());
            return;
        }
        throw std::runtime_error("operation unexpectedly succeeded");
    }

    void setAbortSequence(const char* value) {
        constexpr const char* name = "AKKARADB_TEST_ABORT_WRITE_SEQUENCE";
#ifdef _WIN32
        require(_putenv_s(name, value) == 0, "could not set abort injection");
#else
        require((*value ? ::setenv(name, value, 1) : ::unsetenv(name)) == 0, "could not set abort injection");
#endif
    }

    std::unique_ptr<AkkEngine> openWithAbort(const Options& options, const char* seq) {
        setAbortSequence(seq);
        try {
            auto engine = AkkEngine::open(options);
            setAbortSequence("");
            return engine;
        }
        catch (...) {
            setAbortSequence("");
            throw;
        }
    }

    Options memoryOptions(bool sharded, bool keySequence = false) {
        Options options;
        options.components.walEnabled = options.components.blobEnabled = false;
        options.components.manifestEnabled = options.components.sstEnabled = options.components.versionLogEnabled = false;
        options.runtime.forceFlushOnClose = options.runtime.forceSyncOnClose = false;
        if (keySequence) { options.runtime.parallelWriteOrder = Options::ParallelWriteOrderMode::KEY_SEQUENCE; }
        options.memtable.shardCount = sharded ? 16 : 1;
        options.memtable.flushMode = memtable::MemTableFlushMode::MANUAL_ONLY;
        return options;
    }

    Options durableOptions(const fs::path& path, bool sharded) {
        auto options = memoryOptions(sharded, sharded);
        options.paths.dataDir = path;
        options.components.walEnabled = options.components.versionLogEnabled = true;
        options.runtime.forceSyncOnClose = true;
        options.runtime.writeDurability = Options::WriteDurabilityMode::SYNCED;
        options.wal.shardCount = 1;
        options.wal.execution = wal::WalExecutionMode::INLINE;
        options.wal.syncPolicy = wal::WalSyncPolicy::ALWAYS;
        options.vlog.syncMode = vlog::VLogSyncMode::SYNC;
        return options;
    }

    struct TempDir {
        fs::path path = fs::temp_directory_path() /
            ("akkaradb-sequence-reservation-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        ~TempDir() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    };

    void verifySingleWrites(bool sharded, bool keySequence) {
        auto engine = openWithAbort(memoryOptions(sharded, keySequence), "2");
        const std::vector<uint8_t> tooLarge(65'536);
        engine->put(first, value);
        expectFailure<std::length_error>([&] { engine->put(failed, tooLarge); });
        require(engine->stats().currentSeq == 1, "validation must precede reservation");
        expectFailure([&] { engine->put(failed, value); }, "injected");
        require(engine->stats().currentSeq == 2, "safe abort must advance the frontier");
        engine->put(later, value);
        require(engine->stats().currentSeq == 3 && engine->get(first) && !engine->get(failed) && engine->get(later),
                "writes after a safe abort must be visible");
        const std::array invalidBatch{
            akkaradb::engine::detail::BulkPutEntry{failed, value},
            akkaradb::engine::detail::BulkPutEntry{unused, tooLarge},
            akkaradb::engine::detail::BulkPutEntry{unused, value}
        };
        expectFailure<std::length_error>([&] { akkaradb::engine::detail::ProtocolBulkWriter::put(*engine, invalidBatch); });
        require(engine->stats().currentSeq == 4 && engine->get(failed) && !engine->get(unused),
                "input validation must preserve the successful batch prefix without reserving the invalid suffix");
    }

    void verifyBatchAndVersionLog(bool sharded) {
        const TempDir dir;
        auto options = durableOptions(dir.path, sharded);
        options.runtime.sequence.commitWindowSize = 64;
        {
            auto engine = openWithAbort(options, "2");
            std::vector<akkaradb::engine::detail::BulkPutEntry> entries(140, {unused, value});
            entries[0] = {first, value};
            entries[1] = {failed, value};
            expectFailure([&] { akkaradb::engine::detail::ProtocolBulkWriter::put(*engine, entries); }, "injected");
            require(engine->stats().currentSeq == entries.size(), "batch must resolve the unused range");
            engine->put(later, value);
            require(engine->get(first) && !engine->get(failed) && !engine->get(unused) && engine->get(later),
                    "non-transactional bulk must retain only its successful prefix");
            require(engine->getAt(first, 1) && !engine->getAt(failed, 2) &&
                    engine->getAt(later, entries.size() + 1), "VersionLog must resolve the batch's safe gaps");
        }
        auto engine = AkkEngine::open(options);
        require(engine->stats().currentSeq == 141 && engine->get(first) && !engine->get(failed) && !engine->get(unused) &&
                engine->get(later) && engine->getAt(later, 141), "WAL recovery must preserve the gap and later writes");
    }

    void verifyExternalizedSizeValidation() {
        const TempDir dir;
        auto options = memoryOptions(false);
        options.paths.dataDir = dir.path;
        options.components.blobEnabled = true;
        options.blob.thresholdBytes = 4'096;
        auto engine = AkkEngine::open(options);
        const std::vector<uint8_t> largeValue(65'536, 1);
        const std::vector<uint8_t> tooLargeKey(UINT16_MAX - blob::BLOB_REF_SIZE + 1, 2);
        expectFailure<std::length_error>([&] { engine->put(tooLargeKey, largeValue); });
        require(engine->stats().currentSeq == 0, "BlobRef bounds must be checked before reserving");
        engine->put(first, largeValue);
        require(engine->stats().currentSeq == 1 && engine->get(first) == largeValue, "large Blob values must remain legal");
    }

    struct WriteGate {
        std::mutex mutex;
        std::condition_variable ready;
        bool entered{};
        bool released{};
        bool fail{};
        bool afterPut{};
        uint64_t seq{};
        std::atomic<const void*> lastBackend{};
        std::atomic<uint64_t> lastApplied{};

        void pause() {
            std::unique_lock lock{mutex};
            entered = true;
            ready.notify_all();
            require(ready.wait_for(lock, 5s, [&] { return released; }), "timed out waiting for test writer release");
        }

        void waitUntilEntered() {
            std::unique_lock lock{mutex};
            require(ready.wait_for(lock, 5s, [&] { return entered; }), "test writer never reached MemTable");
        }

        void release() {
            std::lock_guard lock{mutex};
            released = true;
            ready.notify_all();
        }
    };

    class GatedMemTable final : public memtable::IMemTable {
        public:
            explicit GatedMemTable(WriteGate& gate) : gate_(gate) {}
            void useSequenceOrder() override { table_.useSequenceOrder(); }
            void retainAllVersions() override { table_.retainAllVersions(); }
            Status put(ByteView key, ByteView value, uint64_t seq, uint8_t flags, uint64_t fp, uint64_t mini) override {
                gate_.lastBackend.store(this, std::memory_order_relaxed);
                if (seq == gate_.seq && !gate_.afterPut) { fault(); }
                auto result = table_.put(key, value, seq, flags, fp, mini);
                gate_.lastApplied.store(seq, std::memory_order_release);
                if (seq == gate_.seq && gate_.afterPut) { fault(); }
                return result;
            }
            bool get(ByteView key, uint64_t seq, RecordView* out) const override { return table_.get(key, seq, out); }
            ArenaGenerator<RecordView> iterator(ByteView start, ByteView end, uint64_t seq) const override {
                return table_.iterator(start, end, seq);
            }
            ArenaGenerator<RecordView> flushIterator() const override { return table_.flushIterator(); }
            void freeze() override { table_.freeze(); }
            size_t sizeBytes() const override { return table_.sizeBytes(); }
            size_t entryCount() const override { return table_.entryCount(); }

        private:
            WriteGate& gate_;
            memtable::SkipListMemTable table_;

            void fault() {
                gate_.pause();
                if (gate_.fail) { throw std::runtime_error("injected MemTable failure"); }
            }
    };

    void verifyCloseWaitsForPointWrite() {
        const TempDir dir;
        auto recovery = durableOptions(dir.path, false);
        recovery.components.sstEnabled = true;
        recovery.runtime.forceFlushOnClose = true;
        recovery.memtable.flushInputMode = memtable::MemTableFlushInputMode::STREAMING;
        WriteGate gate;
        gate.seq = 1;
        gate.afterPut = true;
        auto options = recovery;
        options.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
        auto engine = AkkEngine::open(options);
        auto writer = std::async(std::launch::async, [&] { engine->put(first, value); });
        std::future<void> closer;
        try {
            gate.waitUntilEntered();
            closer = std::async(std::launch::async, [&] { engine->close(); });
            const auto deadline = std::chrono::steady_clock::now() + 3s;
            bool closing = false;
            while (!closing && std::chrono::steady_clock::now() < deadline) {
                try { (void)engine->get(later); }
                catch (const std::runtime_error& failure) {
                    if (std::string_view{failure.what()}.find("engine is closed") == std::string_view::npos) { throw; }
                    closing = true;
                }
                std::this_thread::yield();
            }
            require(closing, "close did not stop accepting operations");
            require(closer.wait_for(0ms) == std::future_status::timeout, "close did not wait for the admitted writer");
            expectFailure([&] { engine->put(later, value); }, "engine is closed");
            expectFailure([&] { engine->remove(first); }, "engine is closed");
        }
        catch (...) {
            gate.release();
            throw;
        }
        gate.release();
        writer.get();
        closer.get();
        engine = AkkEngine::open(recovery);
        require(engine->get(first).has_value() && !engine->get(later) && engine->stats().sst.fileCount != 0,
                "admitted write must reach SST during close and survive reopening");
    }

    void verifyTransactionWaitsForPointWrite() {
        WriteGate gate;
        gate.seq = 2;
        auto options = memoryOptions(true);
        options.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
        auto engine = AkkEngine::open(options);
        // Give this thread a stripe before admitting the separate point writer.
        engine->put(later, value);
        auto transaction = engine->begin();
        auto writer = std::async(std::launch::async, [&] { engine->put(first, value); });
        std::future<void> committer;
        std::promise<void> commitStarting;
        auto started = commitStarting.get_future();
        try {
            gate.waitUntilEntered();
            committer = std::async(std::launch::async, [tx = std::move(transaction), &commitStarting]() mutable {
                commitStarting.set_value();
                tx.commit();
            });
            require(started.wait_for(3s) == std::future_status::ready, "transaction worker did not start");
            require(committer.wait_for(100ms) == std::future_status::timeout,
                    "exclusive mutation admission did not wait for the writer stripe");
        }
        catch (...) {
            gate.release();
            throw;
        }
        gate.release();
        writer.get();
        committer.get();
        require(engine->get(first).has_value(), "point write was lost across transaction admission");
    }

    void verifyAtomicPutPublication() {
        using akkaradb::engine::detail::BulkPutEntry;
        using akkaradb::engine::detail::ProtocolBulkWriter;
        WriteGate gate;
        gate.seq = 17;
        gate.afterPut = true;
        auto options = memoryOptions(true);
        options.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
        auto engine = AkkEngine::open(options);
        engine->put(first, value);
        const auto* firstShard = gate.lastBackend.load();
        std::array<uint8_t, 2> other{};
        for (uint8_t i = 1; i < 16; ++i) {
            const std::array<uint8_t, 2> key{'x', i};
            engine->put(key, value);
            if (gate.lastBackend.load() != firstShard) { other = key; }
        }
        require(other[0] != 0, "parallel test keys must be on different shards");
        const std::array<uint8_t, 1> changed{'y'};
        const std::array group{
            BulkPutEntry{first, changed},
            BulkPutEntry{failed, changed},
            BulkPutEntry{unused, changed}
        };
        const std::array<std::span<const uint8_t>, 3> keys{first, failed, unused};
        auto early = std::async(std::launch::async, [&] { ProtocolBulkWriter::putAtomic(*engine, group); });
        std::future<void> late;
        try {
            gate.waitUntilEntered();
            late = std::async(std::launch::async, [&] {
                const BulkPutEntry entry{other, changed};
                ProtocolBulkWriter::putAtomic(*engine, std::span{&entry, 1});
            });
            const auto deadline = std::chrono::steady_clock::now() + 3s;
            while (gate.lastApplied.load(std::memory_order_acquire) < 18 && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            require(gate.lastApplied.load() == 18, "atomic groups on independent shards could not apply in parallel");
            require(late.wait_for(0ms) == std::future_status::timeout, "later group returned before publication");
            const auto before = engine->getBatch(keys);
            require(before[0].found && before[0].value[0] == value[0] && !before[1].found && !before[2].found,
                    "read observed a partially applied atomic group");
        }
        catch (...) {
            gate.release();
            throw;
        }
        gate.release();
        early.get();
        late.get();
        for (const auto& result : engine->getBatch(keys)) {
            require(result.found && result.value[0] == changed[0], "committed group is missing a record");
        }
    }

    void verifyOutOfOrder(bool historyEnabled) {
        const TempDir dir;
        WriteGate gate;
        gate.seq = 17;
        auto options = memoryOptions(true);
        options.paths.dataDir = dir.path;
        options.components.versionLogEnabled = historyEnabled;
        options.vlog.syncMode = vlog::VLogSyncMode::ASYNC;
        options.vlog.readVisibility = vlog::VLogReadVisibilityMode::APPLIED;
        options.runtime.sequence.commitWindowSize = 64;
        options.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
        auto engine = openWithAbort(options, "18");
        engine->put(first, value);
        const void* firstShard = gate.lastBackend.load(std::memory_order_relaxed);
        std::array<uint8_t, 2> other{};
        for (uint8_t i = 1; i < 16; ++i) {
            const std::array<uint8_t, 2> key{'z', i};
            engine->put(key, value);
            if (gate.lastBackend.load(std::memory_order_relaxed) != firstShard) { other = key; }
        }
        require(other[0] != 0, "test keys must route to different shards");
        auto early = std::async(std::launch::async, [&] { engine->put(first, value); });
        gate.waitUntilEntered();
        try {
            expectFailure([&] { engine->put(failed, value); }, "injected");
            for (int i = 0; i < 130; ++i) { engine->put(other, value); }
            require(engine->stats().currentSeq == 16, "out-of-order commits and aborts must wait for the gap");
            if (historyEnabled) {
                require(engine->getAt(other, 148).has_value(), "APPLIED history must include resolved writes across the gap");
                uint64_t latest = 0;
                for (const auto& entry : engine->history(other)) { latest = entry.seq; }
                require(latest == 148, "APPLIED history must preserve the out-of-order successes");
            }
        }
        catch (...) {
            gate.release();
            throw;
        }
        gate.release();
        early.get();
        require(engine->stats().currentSeq == 148 && !engine->get(failed) && engine->get(other),
                "resolving the gap must drain the ring and overflow");
    }

    void verifyConcurrentCompletions() {
        auto options = memoryOptions(true);
        options.memtable.shardCount = 64;
        options.runtime.sequence.commitWindowSize = 64;
        auto engine = openWithAbort(options, "513");
        constexpr size_t workers = 8, writesPerWorker = 4096;
        std::barrier start{static_cast<std::ptrdiff_t>(workers)};
        std::atomic<size_t> aborted{0};
        std::vector<std::future<void>> writers;
        for (size_t worker = 0; worker < workers; ++worker) {
            writers.push_back(std::async(std::launch::async, [&, worker] {
                start.arrive_and_wait();
                for (size_t write = 0; write < writesPerWorker; ++write) {
                    std::array<uint8_t, 3> key{static_cast<uint8_t>(worker), static_cast<uint8_t>(write >> 8u), static_cast<uint8_t>(write)};
                    try { engine->put(key, value); }
                    catch (const std::runtime_error& failure) {
                        if (std::string_view{failure.what()}.find("injected write abort") == std::string_view::npos) { throw; }
                        ++aborted;
                    }
                }
            }));
        }
        for (auto& writer : writers) { writer.get(); }
        require(aborted == 1 && engine->stats().currentSeq == workers * writesPerWorker,
                "parallel commits and abort must publish through repeated ring wraparound");
        require(engine->count() == workers * writesPerWorker - 1, "parallel publication lost a committed record");
    }

    void verifyParallelBlobWrites() {
        const TempDir dir;
        WriteGate gate;
        gate.seq = 17;
        auto options = durableOptions(dir.path, true);
        options.runtime.parallelWriteOrder = Options::ParallelWriteOrderMode::APPLY_ORDER;
        options.components.versionLogEnabled = false;
        options.components.blobEnabled = true;
        options.blob.thresholdBytes = 8;
        options.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
        auto engine = AkkEngine::open(options);
        engine->put(first, value);
        const void* firstShard = gate.lastBackend.load(std::memory_order_relaxed);
        std::array<uint8_t, 1> other{};
        for (uint8_t i = 1; i < 16; ++i) {
            const std::array<uint8_t, 1> key{static_cast<uint8_t>('j' + i)};
            engine->put(key, value);
            // Equal-length keys with different low fingerprint bytes use different stripes.
            if (gate.lastBackend.load(std::memory_order_relaxed) != firstShard &&
                static_cast<uint8_t>(computeKeyFp64(key)) != static_cast<uint8_t>(computeKeyFp64(first))) {
                other = key;
            }
        }
        require(other[0] != 0, "test keys must use different write stripes and MemTable shards");

        const std::array<uint8_t, 8> firstBlob{'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'};
        const std::array<uint8_t, 8> secondBlob{'b', 'b', 'b', 'b', 'b', 'b', 'b', 'b'};
        auto early = std::async(std::launch::async, [&] { engine->put(first, firstBlob); });
        gate.waitUntilEntered();
        auto late = std::async(std::launch::async, [&] { engine->put(other, secondBlob); });
        const bool completedAcrossGap = late.wait_for(3s) == std::future_status::ready;
        gate.release();
        early.get();
        late.get();
        require(completedAcrossGap, "a pending Blob write must allow another shard to complete");
        require(engine->get(first) == std::optional{std::vector<uint8_t>(firstBlob.begin(), firstBlob.end())} &&
                engine->get(other) == std::optional{std::vector<uint8_t>(secondBlob.begin(), secondBlob.end())},
                "both parallel writes must publish readable Blob references");
    }

    void verifyFailStop(bool afterPut) {
        const TempDir dir;
        WriteGate gate;
        gate.seq = 2;
        gate.fail = true;
        gate.afterPut = afterPut;
        auto recovery = durableOptions(dir.path, true);
        if (afterPut) {
            recovery.components.sstEnabled = true;
            recovery.memtable.flushInputMode = memtable::MemTableFlushInputMode::STREAMING;
            recovery.runtime.forceFlushOnClose = true;
            recovery.vlog.readVisibility = vlog::VLogReadVisibilityMode::APPLIED;
        }
        {
            auto options = recovery;
            options.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
            auto engine = AkkEngine::open(options);
            engine->put(first, value);
            auto writer = std::async(std::launch::async, [&] {
                expectFailure([&] { engine->put(failed, value); }, "injected MemTable");
            });
            gate.waitUntilEntered();
            require(!engine->getAt(failed, 2), "a deferred VersionLog entry must remain hidden while its mutation is pending");
            auto history = engine->history(failed);
            require(history.begin() == history.end(), "deferred VersionLog history must stay hidden");
            history = {};
            auto reader = std::async(std::launch::async, [&] {
                expectFailure([&] { (void)engine->get(first); }, "write outcome is uncertain");
            });
            std::future<void> flusher;
            if (afterPut) {
                flusher = std::async(std::launch::async, [&] {
                    expectFailure([&] { engine->forceFlush(); }, "write outcome is uncertain");
                });
            }
            const auto blocked = reader.wait_for(100ms);
            gate.release();
            writer.get();
            require(blocked == std::future_status::timeout, "KEY_SEQUENCE reader must wait for the pending write");
            if (reader.wait_for(5s) != std::future_status::ready) {
                std::fprintf(stderr, "fail-stop did not wake publication waiters\n");
                std::abort();
            }
            reader.get();
            if (flusher.valid()) { flusher.get(); }
            require(engine->stats().currentSeq == 1, "uncertain sequence must remain outside the publication frontier");
            expectFailure([&] { engine->put(later, value); }, "write outcome is uncertain");
            expectFailure([&] { (void)engine->getAt(failed, 2); }, "write outcome is uncertain");
            expectFailure([&] { engine->forceFlush(); }, "write outcome is uncertain");
        }
        if (afterPut) {
            auto manager = sst::SSTManager::create(dir.path / "sstable", recovery.sst, nullptr);
            manager->recover();
            require(!manager->get(failed), "the uncertain record must not have reached SST");
        }
        auto engine = AkkEngine::open(recovery);
        require(engine->get(first) && engine->get(failed) && !engine->get(later) && engine->getAt(failed, 2),
                "recovery must retain the complete WAL record for an uncertain write");
        engine->put(later, value);
        require(engine->stats().currentSeq == 3 && engine->get(later), "recovered engine must accept new writes");
    }

    void verifyRecoveryRefusesUnverifiedRedo() {
        const TempDir dir;
        WriteGate gate;
        gate.seq = 1;
        gate.fail = gate.released = true;
        auto options = memoryOptions(false);
        options.paths.dataDir = dir.path;
        options.components.versionLogEnabled = true;
        options.vlog.syncMode = vlog::VLogSyncMode::SYNC;
        {
            auto faultingOptions = options;
            faultingOptions.memtable.backendFactory = [&] { return std::make_unique<GatedMemTable>(gate); };
            auto engine = AkkEngine::open(faultingOptions);
            expectFailure([&] { engine->put(failed, value); }, "injected MemTable");
            require(engine->stats().currentSeq == 0, "failed VersionLog write must stay unpublished");
        }
        expectFailure([&] { (void)AkkEngine::open(options); }, "complete WAL redo is missing");
    }
}

int main() {
    try {
        akkaradb::test::installMsvcTestErrorHandlers();
        verifySingleWrites(false, false);
        verifySingleWrites(true, false);
        verifySingleWrites(true, true);
        verifyBatchAndVersionLog(false);
        verifyBatchAndVersionLog(true);
        verifyExternalizedSizeValidation();
        verifyCloseWaitsForPointWrite();
        verifyTransactionWaitsForPointWrite();
        verifyAtomicPutPublication();
        verifyOutOfOrder(false);
        verifyOutOfOrder(true);
        verifyConcurrentCompletions();
        verifyParallelBlobWrites();
        verifyFailStop(false);
        verifyFailStop(true);
        verifyRecoveryRefusesUnverifiedRedo();
    }
    catch (const std::exception& ex) {
        std::fprintf(stderr, "%s\n", ex.what());
        return 1;
    }
    return 0;
}
