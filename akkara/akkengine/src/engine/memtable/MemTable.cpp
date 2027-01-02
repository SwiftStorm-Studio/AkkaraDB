/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/memtable/MemTable.cpp
#include "akk/core/memory/AtomicSharedPtr.hpp"
#include "akk/engine/memtable/MemTable.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "akk/core/record/KeyFingerprint.hpp"
#include "akk/engine/memtable/SkipListMemTable.hpp"

namespace akkaradb::engine::memtable {
    namespace {
        struct alignas(64) PointReadHazard {
            std::atomic_flag claimed;
            std::atomic<const void*> source{nullptr};
        };

        constinit std::array<PointReadHazard, 128> pointReadHazards;

        struct ThreadPointReadHazard {
            PointReadHazard* slot = nullptr;

            ThreadPointReadHazard() noexcept {
                for (auto& candidate : pointReadHazards) {
                    if (!candidate.claimed.test_and_set(std::memory_order_acquire)) { slot = &candidate; break; }
                }
            }

            ~ThreadPointReadHazard() { if (slot) { slot->claimed.clear(std::memory_order_release); } }
        };

        // Retired-state maintenance never holds this lock while using a backend.
        class RetirementMutex {
            public:
                void lock() noexcept {
                    while (locked_.test_and_set(std::memory_order_acquire)) { locked_.wait(true, std::memory_order_relaxed); }
                }
                void unlock() noexcept {
                    locked_.clear(std::memory_order_release);
                    locked_.notify_one();
                }
            private:
                std::atomic_flag locked_;
        };

        // Keep all unpublished versions and the visible baseline while merging
        // memory-only generations. A normal range iterator collapses too early.
        core::ArenaGenerator<RecordView> retainedFlushRecords(std::vector<std::shared_ptr<const IMemTable>> tables, uint64_t frontier, bool sequenceOrdered) {
            struct Cursor {
                core::ArenaGenerator<RecordView> records;
                core::ArenaGenerator<RecordView>::iterator it;
            };
            std::vector<Cursor> cursors;
            cursors.reserve(tables.size());
            // Sources are newest-generation first. Application-ordered backends
            // also emit each key's newest-applied version first.
            const auto later = [&](size_t a, size_t b) {
                const auto order = cursors[a].it->compareKey(*cursors[b].it);
                return order != 0 ? order > 0 : a > b;
            };
            std::priority_queue<size_t, std::vector<size_t>, decltype(later)> heap{later};
            for (const auto& table : tables) {
                auto rows = table->flushIterator();
                auto it = rows.begin();
                cursors.push_back({std::move(rows), it});
                if (it != std::default_sentinel) { heap.push(cursors.size() - 1); }
            }
            std::vector<RecordView> retained;
            while (!heap.empty()) {
                const auto key = cursors[heap.top()].it->key();
                std::optional<RecordView> visible;
                retained.clear();
                do {
                    const auto index = heap.top();
                    heap.pop();
                    auto& cursor = cursors[index];
                    const auto record = *cursor.it;
                    if (record.seq() > frontier) { retained.push_back(record); }
                    else if (!visible || (sequenceOrdered && record.seq() > visible->seq())) {
                        visible = record;
                        if (!sequenceOrdered) { retained.push_back(record); }
                    }
                    ++cursor.it;
                    if (cursor.it != std::default_sentinel) { heap.push(index); }
                } while (!heap.empty() && cursors[heap.top()].it->compareKey(key) == 0);
                if (sequenceOrdered) {
                    if (visible) { retained.push_back(*visible); }
                    std::stable_sort(retained.begin(), retained.end(), [](const auto& a, const auto& b) { return a.seq() < b.seq(); });
                    for (size_t i = 0; i < retained.size(); ++i) { if (i == 0 || retained[i].seq() != retained[i - 1].seq()) { co_yield retained[i]; } }
                }
                else {
                    // Reapply oldest first so rebuilding does not change which
                    // version is visible when application and sequence order differ.
                    for (auto it = retained.rbegin(); it != retained.rend(); ++it) { co_yield *it; }
                }
            }
        }

        [[nodiscard]] core::ByteView toByteView(std::span<const uint8_t> bytes) noexcept {
            return {reinterpret_cast<const std::byte*>(bytes.data()), bytes.size()};
        }

        [[nodiscard]] uint64_t computeFp64(std::span<const uint8_t> key, uint64_t precomputedFp64) noexcept {
            if (precomputedFp64 != 0) { return precomputedFp64; }
            if (key.empty()) { return 0; }
            return core::computeKeyFp64(key.data(), key.size());
        }

        [[nodiscard]] uint64_t computeMini(std::span<const uint8_t> key, uint64_t precomputedMk) noexcept {
            if (precomputedMk != 0) { return precomputedMk; }
            if (key.empty()) { return 0; }
            return core::buildMiniKey(key.data(), key.size());
        }

        [[nodiscard]] uint64_t avalanche64(uint64_t x) noexcept {
            x ^= x >> 33;
            x *= 0xff51afd7ed558ccdULL;
            x ^= x >> 33;
            x *= 0xc4ceb9fe1a85ec53ULL;
            x ^= x >> 33;
            return x;
        }

        [[nodiscard]] uint64_t shardRouteHash(uint64_t fp64, size_t keySize) noexcept {
            return avalanche64(fp64 ^ (static_cast<uint64_t>(keySize) * 0xbf58476d1ce4e5b9ULL));
        }

        [[nodiscard]] uint32_t nextPow2Clamped(uint64_t n, uint32_t minValue, uint32_t maxValue) noexcept {
            uint32_t p = 1;
            while (p < n && p < maxValue) { p <<= 1; }
            if (p < minValue) { p = minValue; }
            if (p > maxValue) { p = maxValue; }
            return p;
        }

        [[nodiscard]] uint32_t resolveShardCount(size_t requested, size_t expectedConcurrentWriters, size_t autoCap) {
            if (requested == 1) { return 1; }

            if (requested > 1) { return nextPow2Clamped(static_cast<uint64_t>(requested), 2, 256); }

            const uint32_t effectiveCap = nextPow2Clamped(static_cast<uint64_t>(autoCap == 0 ? 128 : autoCap), 2, 256);

            const size_t n = expectedConcurrentWriters > 0
                                 ? expectedConcurrentWriters
                                 : std::max<size_t>(2, std::thread::hardware_concurrency());

            const uint64_t target = n <= 1 ? 1ULL : static_cast<uint64_t>(n) * 4ULL;
            return nextPow2Clamped(target, 2, effectiveCap);
        }

        [[nodiscard]] uint32_t resolveFlushWorkerCount(uint32_t shardCount) noexcept {
            const uint32_t hardware = std::max(1u, std::thread::hardware_concurrency());
            const uint32_t target = std::max(1u, hardware / 2u);
            return std::min(std::max(1u, shardCount), target);
        }

        [[nodiscard]] uint32_t shardForHash(uint64_t hash, uint32_t shardCount) noexcept {
            if (shardCount <= 1) { return 0; }
            return static_cast<uint32_t>(hash & static_cast<uint64_t>(shardCount - 1));
        }

        [[nodiscard]] uint32_t readShardForKey(std::span<const uint8_t> key, uint32_t shardCount, uint64_t precomputedFp64 = 0) noexcept {
            // Backend lookups receive the full key and compute any fingerprint they need.
            // With one shard, the coordinator needs no fingerprint for routing.
            if (shardCount <= 1) { return 0; }
            return shardForHash(shardRouteHash(computeFp64(key, precomputedFp64), key.size()), shardCount);
        }

        [[nodiscard]] MemTableFlushMode resolveFlushMode(MemTableFlushMode mode, size_t thresholdBytesPerShard) noexcept {
            if (mode != MemTableFlushMode::AUTO) { return mode; }
            return thresholdBytesPerShard > 0 ? MemTableFlushMode::BYTES_PER_SHARD : MemTableFlushMode::MANUAL_ONLY;
        }

        [[noreturn]] void throwStatusError(const char* op, const core::Status& st) {
            std::string msg = op;
            msg += " failed";
            if (!st.message().empty()) {
                msg += ": ";
                msg.append(st.message().begin(), st.message().end());
            }
            throw std::runtime_error(msg);
        }
    } // namespace

    class MemTable::RangeIterator::Impl {
        public:
            explicit Impl(
                std::vector<std::shared_lock<std::shared_mutex>> scanLocks,
                std::vector<std::shared_ptr<const IMemTable>> sources,
                std::vector<uint8_t> start,
                std::vector<uint8_t> end,
                uint64_t snapshotSeq,
                bool sequenceOrderedVersions,
                std::shared_ptr<void> lifetime = {},
                bool sealedSnapshot = false
            )
                : lifetime_{std::move(lifetime)},
                  scanLocks_{std::move(scanLocks)},
                  sources_{std::move(sources)},
                  start_{std::move(start)},
                  end_{std::move(end)},
                  snapshotSeq_{snapshotSeq},
                  sequenceOrderedVersions_{sequenceOrderedVersions},
                  sealedSnapshot_{sealedSnapshot},
                  heap_{CursorCompare{&cursors_, sequenceOrderedVersions}} {
                const core::ByteView startView{reinterpret_cast<const std::byte*>(start_.data()), start_.size()};
                const core::ByteView endView{reinterpret_cast<const std::byte*>(end_.data()), end_.size()};

                cursors_.reserve(sources_.size());
                for (const auto& table : sources_) {
                    cursors_.emplace_back();
                    SourceCursor& cursor = cursors_.back();
                    cursor.generator = table->iterator(startView, endView, snapshotSeq);
                    cursor.it = cursor.generator.begin();
                    if (!advance(cursor, false)) {
                        cursors_.pop_back();
                        continue;
                    }
                }

                if (cursors_.size() > 1) {
                    for (size_t index = 0; index < cursors_.size(); ++index) { heap_.push(index); }
                    sameKeyIndices_.reserve(cursors_.size());
                }
            }

            [[nodiscard]] bool hasNext() const noexcept { return const_cast<Impl*>(this)->fillPending(); }
            [[nodiscard]] uint64_t snapshotSeq() const noexcept { return snapshotSeq_; }

            [[nodiscard]] std::optional<RecordView> next() noexcept {
                if (!fillPending()) { return std::nullopt; }
                const RecordView out = *pending_;
                pending_.reset();
                return out;
            }

            [[nodiscard]] std::optional<RecordView> get(std::span<const uint8_t> key) const {
                if (!sealedSnapshot_) { throw std::logic_error("MemTable: point lookup requires a sealed snapshot"); }
                const core::ByteView view{reinterpret_cast<const std::byte*>(key.data()), key.size()};
                std::optional<RecordView> result;
                for (const auto& table : sources_) {
                    RecordView record;
                    if (table->get(view, snapshotSeq_, &record)) {
                        if (!sequenceOrderedVersions_) { return record; }
                        if (!result || record.seq() > result->seq()) { result = record; }
                    }
                }
                return result;
            }
            [[nodiscard]] std::unique_ptr<Impl> fork(const KeyRange& range) const {
                if (!sealedSnapshot_) { throw std::logic_error("MemTable: iterator fork requires a sealed snapshot"); }
                return std::make_unique<Impl>(std::vector<std::shared_lock<std::shared_mutex>>{}, sources_,
                    range.start,
                    range.end,
                    snapshotSeq_,
                    sequenceOrderedVersions_,
                    lifetime_,
                    true
                );
            }

        private:
            struct SourceCursor {
                core::ArenaGenerator<RecordView> generator;
                core::ArenaGenerator<RecordView>::iterator it{};
                RecordView current{};
            };

            struct CursorCompare {
                const std::vector<SourceCursor>* cursors{nullptr};
                bool sequenceOrderedVersions = false;

                [[nodiscard]] bool operator()(size_t lhs, size_t rhs) const noexcept {
                    const RecordView& a = (*cursors)[lhs].current;
                    const RecordView& b = (*cursors)[rhs].current;
                    const int keyCmp = a.compareKey(b);
                    if (keyCmp != 0) { return keyCmp > 0; }
                    if (sequenceOrderedVersions && a.seq() != b.seq()) { return a.seq() < b.seq(); }
                    return lhs > rhs;
                }
            };

            [[nodiscard]] bool advance(SourceCursor& cursor, bool consumeCurrent) {
                if (consumeCurrent) { ++cursor.it; }
                if (cursor.it == cursor.generator.end()) { return false; }
                cursor.current = *cursor.it;
                return true;
            }

            [[nodiscard]] bool fillPending() {
                if (pending_.has_value()) { return true; }
                if (cursors_.size() == 1) {
                    auto& cursor = cursors_.front();
                    if (cursor.it == cursor.generator.end()) { return false; }
                    pending_ = cursor.current;
                    (void)advance(cursor, true);
                    return true;
                }
                if (heap_.empty()) { return false; }

                sameKeyIndices_.clear();

                const size_t firstIdx = heap_.top();
                heap_.pop();

                const RecordView best = cursors_[firstIdx].current;
                sameKeyIndices_.push_back(firstIdx);

                while (!heap_.empty()) {
                    const size_t idx = heap_.top();
                    if (cursors_[idx].current.compareKey(best) != 0) { break; }
                    heap_.pop();
                    sameKeyIndices_.push_back(idx);
                }

                for (const size_t idx : sameKeyIndices_) { if (advance(cursors_[idx], true)) { heap_.push(idx); } }

                pending_ = best;
                return true;
            }

            // Declare lifetime first so generators and source ownership are
            // released before a snapshot-generation release callback runs.
            std::shared_ptr<void> lifetime_;
            std::vector<std::shared_lock<std::shared_mutex>> scanLocks_;
            std::vector<std::shared_ptr<const IMemTable>> sources_;
            std::vector<uint8_t> start_;
            std::vector<uint8_t> end_;
            uint64_t snapshotSeq_ = 0;
            bool sequenceOrderedVersions_ = false;
            bool sealedSnapshot_ = false;
            std::vector<SourceCursor> cursors_;
            std::priority_queue<size_t, std::vector<size_t>, CursorCompare> heap_;
            std::vector<size_t> sameKeyIndices_;
            std::optional<RecordView> pending_;
    };

    struct MemTable::ReadState {
        std::shared_ptr<const IMemTable> active;
        std::vector<std::shared_ptr<const IMemTable>> immutables;
        bool sequenceOrderedVersions = false;
        mutable std::shared_ptr<const ReadState> retiredNext;

        [[nodiscard]] bool get(core::ByteView key, uint64_t snapshotSeq, RecordView* out) const {
            RecordView best;
            bool found = active && active->get(key, snapshotSeq, &best);
            for (const auto& immutable : immutables) {
                if (found && !sequenceOrderedVersions) { break; }
                RecordView candidate;
                if (immutable && immutable->get(key, snapshotSeq, &candidate) && (!found || candidate.seq() > best.seq())) {
                    best = candidate;
                    found = true;
                }
            }
            if (found) { *out = best; }
            return found;
        }
    };

    class MemTable::Impl : public std::enable_shared_from_this<MemTable::Impl> {
        public:
            struct Shard {
                mutable std::shared_mutex mutex;
                std::shared_ptr<IMemTable> active;
                std::atomic<uint32_t> immutableCount{0};

                struct Immutable {
                    uint64_t id;
                    std::shared_ptr<IMemTable> table;
                    size_t bytes;
                    uint64_t minSeq = UINT64_MAX;
                };

                using PublishedTables = ReadState;

                std::deque<Immutable> immutables;
                akkaradb::core::AtomicSharedPtr<const PublishedTables> published;
                std::atomic<const PublishedTables*> pointReadSource{nullptr};
                mutable RetirementMutex retirementMutex;
                mutable std::shared_ptr<const PublishedTables> retired;
                std::atomic<size_t> approxBytes{0};
                std::atomic<uint64_t> putsApplied{0};
                std::atomic<uint64_t> removesApplied{0};
                size_t activeBytes{0};
                uint64_t activeMinSeq = UINT64_MAX;
                uint64_t nextImmutableId{1};
                PointReadCounters pointReads;
            };

            struct MemorySnapshotLease {
                std::shared_ptr<Impl> owner;
                uint64_t bytes = 0;
                ~MemorySnapshotLease() { if (owner) { owner->releaseMemorySnapshot(bytes); } }
            };

            class FlushPool {
                public:
                    struct Item {
                        uint32_t shardIndex;
                        uint64_t id;
                        std::shared_ptr<IMemTable> table;
                    };

                    using FlushDone = std::function<void(uint32_t, uint64_t)>;
                    using Pending = std::list<Item>;

                    FlushPool(
                        uint32_t workerCount,
                        MemTableFlushInputMode inputMode,
                        FlushCallback callback,
                        StreamingFlushCallback streamingCallback,
                        FlushDone done
                    )
                        : inputMode_{inputMode},
                          callback_{std::move(callback)},
                          streamingCallback_{std::move(streamingCallback)},
                          onDone_{std::move(done)},
                          running_{true} {
                        workers_.reserve(workerCount);
                        for (uint32_t i = 0; i < workerCount; ++i) { workers_.emplace_back([this]() { run(); }); }
                    }

                    ~FlushPool() {
                        {
                            std::lock_guard<std::mutex> lock{mutex_};
                            running_ = false;
                        }
                        cv_.notify_all();
                        for (auto& worker : workers_) { if (worker.joinable()) { worker.join(); } }
                    }

                    FlushPool(const FlushPool&) = delete;
                    FlushPool& operator=(const FlushPool&) = delete;

                    void enqueue(Item item) {
                        enqueue(prepare(std::move(item)));
                    }

                    [[nodiscard]] static Pending prepare(Item item) {
                        Pending pending;
                        pending.push_back(std::move(item));
                        return pending;
                    }

                    void enqueue(Pending&& pending) {
                        {
                            std::lock_guard<std::mutex> lock{mutex_};
                            queue_.splice(queue_.end(), pending);
                        }
                        cv_.notify_one();
                    }

                    void drain() {
                        std::unique_lock<std::mutex> lock{mutex_};
                        cv_.wait(lock, [this]() { return queue_.empty() && inFlight_ == 0; });
                        rethrowFailureLocked();
                    }

                    void throwIfFailed() {
                        if (!failed_.load(std::memory_order_acquire)) { return; }
                        std::lock_guard<std::mutex> lock{mutex_};
                        rethrowFailureLocked();
                    }

                private:
                    void recordFailure(std::exception_ptr failure) noexcept {
                        std::lock_guard<std::mutex> lock{mutex_};
                        if (!failure_) {
                            failure_ = std::move(failure);
                            failed_.store(true, std::memory_order_release);
                        }
                    }

                    void rethrowFailureLocked() const { if (failure_) { std::rethrow_exception(failure_); } }

                    void run() {
                        for (;;) {
                            Item item;
                            {
                                std::unique_lock<std::mutex> lock{mutex_};
                                cv_.wait(lock, [this]() { return !queue_.empty() || !running_; });
                                if (!running_ && queue_.empty()) { break; }
                                item = std::move(queue_.front());
                                queue_.pop_front();
                                ++inFlight_;
                            }

                            try {
                                auto records = item.table->flushIterator();
                                if (streamingCallback_ && (inputMode_ == MemTableFlushInputMode::STREAMING || !callback_)) {
                                    streamingCallback_(item.table->entryCount(), std::move(records));
                                }
                                else if (callback_) {
                                    std::vector<RecordView> materialized;
                                    materialized.reserve(item.table->entryCount());
                                    for (const RecordView& rec : records) { materialized.push_back(rec); }
                                    callback_(std::span<const RecordView>{materialized});
                                }
                                else { throw std::logic_error("MemTable: flush has no persistence callback"); }
                                if (onDone_) { onDone_(item.shardIndex, item.id); }
                            }
                            catch (...) {
                                // Failed persistence keeps the immutable published. A completion
                                // notification can fail after persistence; latch either failure
                                // so subsequent callers cannot silently continue.
                                recordFailure(std::current_exception());
                            }

                            {
                                std::lock_guard<std::mutex> lock{mutex_};
                                --inFlight_;
                            }
                            cv_.notify_all();
                        }
                    }

                    MemTableFlushInputMode inputMode_;
                    FlushCallback callback_;
                    StreamingFlushCallback streamingCallback_;
                    FlushDone onDone_;
                    std::mutex mutex_;
                    std::condition_variable cv_;
                    Pending queue_;
                    bool running_;
                    size_t inFlight_{0};
                    std::exception_ptr failure_;
                    std::atomic<bool> failed_{false};
                    std::vector<std::thread> workers_;
            };

            Impl(Options options, std::function<uint64_t()> retentionVisibilitySeq)
                : options_{std::move(options)},
                  retentionVisibilitySeq_{std::move(retentionVisibilitySeq)},
                  shardCount_{resolveShardCount(options_.shardCount, options_.expectedConcurrentWriters, options_.autoShardCountCap)},
                  flushMode_{resolveFlushMode(options_.flushMode, options_.thresholdBytesPerShard)},
                  thresholdBytesPerShard_{options_.thresholdBytesPerShard},
                  seqGen_{1} {
                if (flushMode_ == MemTableFlushMode::BYTES_PER_SHARD && thresholdBytesPerShard_ == 0) {
                    throw std::invalid_argument("MemTable: BYTES_PER_SHARD flush mode requires thresholdBytesPerShard > 0");
                }

                shards_.resize(shardCount_);
                for (uint32_t i = 0; i < shardCount_; ++i) {
                    shards_[i] = std::make_unique<Shard>();
                    auto table = makeBackend();
                    if (!table) { throw std::invalid_argument("MemTable backend factory returned null"); }
                    shards_[i]->active = std::shared_ptr<IMemTable>{std::move(table)};
                    shards_[i]->activeBytes = shards_[i]->active->sizeBytes();
                    shards_[i]->approxBytes.store(shards_[i]->activeBytes, std::memory_order_relaxed);
                    publishTablesLocked(*shards_[i]);
                }

                if (options_.onFlush || options_.onFlushStream) {
                    setFlushCallbacks(options_.onFlush, options_.onFlushStream, options_.flushInputMode);
                }
            }

            ~Impl() { stopMemorySnapshotMaintenance(); }
            void stopMaintenance() { stopMemorySnapshotMaintenance(); }

            [[nodiscard]] std::unique_ptr<IMemTable> makeBackend() const {
                std::unique_ptr<IMemTable> table;
                if (options_.backendFactoryWithOptions) { table = options_.backendFactoryWithOptions(options_.backendOptions); }
                else if (options_.backendFactory) { table = options_.backendFactory(); }
                else {
                    table = std::make_unique<SkipListMemTable>(
                        core::BufferArena::DEFAULT_INITIAL_BLOCK_SIZE,
                        core::BufferArena::DEFAULT_MAX_BLOCK_SIZE,
                        0,
                        2 * 1024 * 1024,
                        options_.backendOptions
                    );
                }
                if (table && retentionVisibilitySeq_) { table->retainAllVersions(); }
                if (table && options_.sequenceOrderedVersions) { table->useSequenceOrder(); }
                return table;
            }

            void put(
                std::span<const uint8_t> key,
                std::span<const uint8_t> value,
                uint64_t seq,
                uint8_t flags,
                uint64_t precomputedFp64,
                uint64_t precomputedMk,
                bool onlyIfAbsent = false
            ) {
                throwIfFlushFailed();
                const uint64_t fp64 = computeFp64(key, precomputedFp64);
                const uint64_t mini = computeMini(key, precomputedMk);
                const uint32_t shardIndex = shardForHash(shardRouteHash(fp64, key.size()), shardCount_);

                auto& shard = *shards_[shardIndex];
                bool shouldFlush = false;

                {
                    std::unique_lock<std::shared_mutex> lock{shard.mutex};
                    if (onlyIfAbsent) {
                        RecordView current;
                        if (shard.published.load(std::memory_order_acquire)->get(toByteView(key), UINT64_MAX, &current)) { return; }
                    }
                    const core::Status st = shard.active->put(toByteView(key), toByteView(value), seq, flags, fp64, mini);
                    if (!st.ok()) { throwStatusError("MemTable::put", st); }
                    const size_t newActiveBytes = shard.active->sizeBytes();
                    const size_t previousActiveBytes = shard.activeBytes;
                    shard.activeBytes = newActiveBytes;
                    shard.activeMinSeq = std::min(shard.activeMinSeq, seq);

                    size_t totalBytes = shard.approxBytes.load(std::memory_order_relaxed);
                    totalBytes = totalBytes - previousActiveBytes + newActiveBytes;
                    shard.approxBytes.store(totalBytes, std::memory_order_relaxed);
                    shouldFlush = flushMode_ == MemTableFlushMode::BYTES_PER_SHARD && newActiveBytes > thresholdBytesPerShard_;
                }

                shard.putsApplied.fetch_add(1, std::memory_order_relaxed);
                advanceSeq(seq);
                if (shouldFlush) { triggerFlush(shardIndex); }
            }

            void remove(std::span<const uint8_t> key, uint64_t seq, uint64_t precomputedFp64, uint64_t precomputedMk) {
                const uint64_t fp64 = computeFp64(key, precomputedFp64);
                const uint64_t mini = computeMini(key, precomputedMk);
                const uint32_t shardIndex = shardForHash(shardRouteHash(fp64, key.size()), shardCount_);

                put(key, {}, seq, RecordView::FLAG_TOMBSTONE, fp64, mini);
                shards_[shardIndex]->putsApplied.fetch_sub(1, std::memory_order_relaxed);
                shards_[shardIndex]->removesApplied.fetch_add(1, std::memory_order_relaxed);
            }

            [[nodiscard]] bool get(std::span<const uint8_t> key, uint64_t snapshotSeq, RecordView* out, uint64_t precomputedFp64, std::shared_ptr<const void>* lifetime = nullptr) const {
                if (out == nullptr) { return false; }

                const uint32_t shardIndex = readShardForKey(key, shardCount_, precomputedFp64);
                if (!lifetime) {
                    const auto read = borrowPointRead(shardIndex);
                    return read.get(key, snapshotSeq, out);
                }
                const core::ByteView keyView = toByteView(key);
                const auto& shard = *shards_[shardIndex];

                auto published = shard.published.load(std::memory_order_acquire);
                if (!published) { return false; }
                const bool found = published->get(keyView, snapshotSeq, out);
                if (lifetime) { *lifetime = std::move(published); }
                return found;
            }

            [[nodiscard]] PointReadGuard borrowPointRead(uint32_t index) const noexcept {
                thread_local ThreadPointReadHazard threadHazard;
                const auto& shard = *shards_[index];
                PointReadGuard read;
                auto* hazard = threadHazard.slot;
                if (!hazard || hazard->source.load(std::memory_order_relaxed) != nullptr) {
                    read.fallback_ = shard.published.load(std::memory_order_acquire);
                    read.source_ = read.fallback_.get();
                    return read;
                }
                read.owner_ = this;
                read.shard_ = index;
                read.hazard_ = hazard;
                do {
                    read.source_ = shard.pointReadSource.load(std::memory_order_seq_cst);
                    hazard->source.store(read.source_, std::memory_order_seq_cst);
                    // Do not dereference a source that may have been retired before
                    // our hazard became visible.
                } while (read.source_ != shard.pointReadSource.load(std::memory_order_seq_cst));
                return read;
            }

            void releasePointRead(uint32_t index, PointReadHazard& hazard, const ReadState* source) const noexcept {
                // If publication already replaced this source, the last reader
                // can reclaim it even if the shard never publishes again.
                hazard.source.store(nullptr, std::memory_order_seq_cst);
                const auto& shard = *shards_[index];
                if (source != shard.pointReadSource.load(std::memory_order_seq_cst)) { reclaimRetired(shard); }
            }

            template <typename Source>
            [[nodiscard]] static std::optional<PinnedRecord> readPinned(
                Source&& source, std::span<const uint8_t> key, uint64_t snapshotSeq) {
                PinnedRecord record;
                if (!source || !source->get(toByteView(key), snapshotSeq, &record.view)) { return std::nullopt; }
                record.lifetime = std::forward<Source>(source);
                return record;
            }

            [[nodiscard]] PointReadShard pointReadShard(std::span<const uint8_t> key) const noexcept {
                const auto index = readShardForKey(key, shardCount_);
                return {index, &shards_[index]->pointReads};
            }

            [[nodiscard]] uint32_t pointReadShardCount() const noexcept { return shardCount_; }

            [[nodiscard]] std::optional<PinnedRecord> getPinnedOnShardWithSnapshot(
                std::span<const uint8_t> key, uint32_t index, const std::function<uint64_t()>& snapshotSeqProvider) const {
                const auto& shard = *shards_[index];
                auto source = shard.published.load(std::memory_order_acquire);
                const uint64_t seq = snapshotSeqProvider();
                return readPinned(std::move(source), key, seq);
            }

            [[nodiscard]] ReadSnapshot readSnapshot(const std::function<uint64_t()>& snapshotSeqProvider) const {
                ReadSnapshot result;
                result.shards_.reserve(shards_.size());
                for (const auto& shard : shards_) { result.shards_.push_back(shard->published.load(std::memory_order_acquire)); }
                result.snapshotSeq_ = snapshotSeqProvider();
                return result;
            }

            [[nodiscard]] ReadSnapshot readPointSnapshot(
                std::span<const std::span<const uint8_t>> keys, std::span<PointReadShard> routes,
                const std::function<uint64_t()>& snapshotSeqProvider) const {
                ReadSnapshot result;
                result.shards_.resize(shardCount_);
                for (size_t i = 0; i < keys.size(); ++i) {
                    const auto route = pointReadShard(keys[i]);
                    routes[i] = route;
                    auto& source = result.shards_[route.index];
                    if (!source) { source = shards_[route.index]->published.load(std::memory_order_acquire); }
                }
                result.snapshotSeq_ = snapshotSeqProvider();
                return result;
            }

            [[nodiscard]] std::optional<bool> getInto(std::span<const uint8_t> key, uint64_t snapshotSeq, std::vector<uint8_t>& out) const {
                RecordView view;
                std::shared_ptr<const void> lifetime;
                if (!get(key, snapshotSeq, &view, 0, &lifetime)) { return std::nullopt; }
                if (view.isTombstone()) { return false; }
                const auto value = view.value();
                out.assign(value.begin(), value.end());
                return true;
            }

            [[nodiscard]] std::optional<bool> contains(std::span<const uint8_t> key, uint64_t snapshotSeq) const {
                RecordView view;
                std::shared_ptr<const void> lifetime;
                if (!get(key, snapshotSeq, &view, 0, &lifetime)) { return std::nullopt; }
                return !view.isTombstone();
            }

            [[nodiscard]] RangeIterator makeIterator(
                const KeyRange& range,
                const std::function<uint64_t()>& snapshotSeqProvider,
                std::vector<std::shared_lock<std::shared_mutex>> scanLocks = {}
            ) const {
                std::vector<std::shared_ptr<const IMemTable>> sources;
                sources.reserve(shardCount_ * 2);

                for (const auto& shardPtr : shards_) {
                    const auto published = shardPtr->published.load(std::memory_order_acquire);
                    if (!published) { continue; }
                    if (published->active) { sources.push_back(published->active); }
                    for (const auto& immutable : published->immutables) { if (immutable) { sources.push_back(immutable); } }
                }

                const auto snapshotSeq = snapshotSeqProvider();
                return RangeIterator{
                    std::make_unique<RangeIterator::Impl>(
                        std::move(scanLocks),
                        std::move(sources),
                        range.start,
                        range.end,
                        snapshotSeq,
                        options_.sequenceOrderedVersions
                    )
                };
            }

            [[nodiscard]] RangeIterator iterator(const KeyRange& range, uint64_t snapshotSeq) const {
                return makeIterator(range, [snapshotSeq] { return snapshotSeq; });
            }

            [[nodiscard]] RangeIterator iteratorWithSnapshot(
                const KeyRange& range, const std::function<uint64_t()>& snapshotSeqProvider) const {
                return makeIterator(range, snapshotSeqProvider);
            }

            [[nodiscard]] RangeIterator pinnedIterator(const KeyRange& range, const std::function<uint64_t()>& snapshotSeqProvider) const {
                std::vector<std::shared_lock<std::shared_mutex>> scanLocks;
                scanLocks.reserve(shards_.size());
                for (const auto& shard : shards_) { scanLocks.emplace_back(shard->mutex); }
                return makeIterator(range, snapshotSeqProvider, std::move(scanLocks));
            }

            [[nodiscard]] RangeIterator sealAndPinIterator(const KeyRange& range, uint64_t snapshotSeq) {
                throwIfFlushFailed();
                if (!flushPool_) { throw std::logic_error("MemTable: sealed snapshot requires an installed flush callback"); }

                // Construct replacement backends outside the all-shard barrier.
                // If a previously empty shard receives its first write before
                // the barrier is acquired, retry only that shard.
                std::vector<std::shared_ptr<IMemTable>> replacements(shards_.size());
                std::vector<bool> needsReplacement(shards_.size(), false);
                std::vector<std::unique_lock<std::shared_mutex>> locks;
                locks.reserve(shards_.size());
                FlushPool::Pending flushItems;
                std::vector<std::shared_ptr<const IMemTable>> sources;
                while (true) {
                    locks.clear();
                    for (const auto& shard : shards_) { locks.emplace_back(shard->mutex); }

                    std::fill(needsReplacement.begin(), needsReplacement.end(), false);
                    bool retry = false;
                    size_t sourceCount = shards_.size();
                    for (size_t i = 0; i < shards_.size(); ++i) {
                        const auto& shard = *shards_[i];
                        const bool nonEmpty = shard.active->entryCount() != 0;
                        if (nonEmpty && !replacements[i]) {
                            needsReplacement[i] = true;
                            retry = true;
                        }
                        sourceCount += shard.immutables.size() + static_cast<size_t>(nonEmpty);
                    }
                    if (sources.capacity() < sourceCount) { retry = true; }
                    if (!retry) { break; }

                    locks.clear();
                    sources.reserve(sourceCount);
                    for (size_t i = 0; i < shards_.size(); ++i) {
                        if (!needsReplacement[i]) { continue; }
                        auto replacement = makeBackend();
                        if (!replacement) { throw std::invalid_argument("MemTable backend factory returned null"); }
                        replacements[i] = std::shared_ptr<IMemTable>{std::move(replacement)};
                    }
                }

                std::unique_ptr<RangeIterator::Impl> result;
                try {
                    for (size_t i = 0; i < shards_.size(); ++i) {
                        auto& shard = *shards_[i];
                        if (shard.active->entryCount() != 0) {
                            auto pending = FlushPool::prepare({static_cast<uint32_t>(i), shard.nextImmutableId, shard.active});
                            rotateActiveLocked(shard, std::move(replacements[i]));
                            flushItems.splice(flushItems.end(), pending);
                        }

                        // Keep successfully sealed generations readable even if a
                        // later shard or iterator allocation fails.
                        for (auto it = shard.immutables.rbegin(); it != shard.immutables.rend(); ++it) {
                            if (it->table) { sources.push_back(std::const_pointer_cast<const IMemTable>(it->table)); }
                        }
                    }
                    result = std::make_unique<RangeIterator::Impl>(
                        std::vector<std::shared_lock<std::shared_mutex>>{},
                        std::move(sources),
                        range.start,
                        range.end,
                        snapshotSeq,
                        options_.sequenceOrderedVersions,
                        std::shared_ptr<void>{},
                        true
                    );
                }
                catch (...) {
                    locks.clear();
                    flushPool_->enqueue(std::move(flushItems));
                    throw;
                }
                locks.clear();
                flushPool_->enqueue(std::move(flushItems));
                return RangeIterator{std::move(result)};
            }

            [[nodiscard]] std::optional<RangeIterator> sealAndPinMemoryIterator(
                const KeyRange& range,
                uint64_t snapshotSeq,
                bool completionFirst,
                uint64_t maxPinnedBytes,
                uint32_t maxPinnedGenerations,
                bool waitForAdmission,
                bool waitForCapacity
            ) {
                throwIfFlushFailed();
                std::unique_lock snapshotLock{memorySnapshotMutex_, std::defer_lock};
                if (waitForCapacity && (completionFirst || waitForAdmission)) { snapshotLock.lock(); }
                else if (!snapshotLock.try_lock()) { return std::nullopt; }
                startMemorySnapshotMaintenanceLocked();

                const auto hasCapacity = [&](uint64_t bytes) {
                    if (memorySnapshotPins_ >= maxPinnedGenerations) { return false; }
                    if (maxPinnedBytes == 0) { return true; }
                    if (bytes > maxPinnedBytes) { return completionFirst && memorySnapshotPins_ == 0; }
                    return memorySnapshotPinnedBytes_ <= maxPinnedBytes - bytes;
                };
                auto lease = std::make_shared<MemorySnapshotLease>();
                try {
                    std::vector<std::shared_ptr<IMemTable>> replacements(shards_.size());
                    std::vector<bool> needsReplacement(shards_.size(), false);
                    std::vector<std::unique_lock<std::shared_mutex>> locks;
                    locks.reserve(shards_.size());
                    std::vector<std::shared_ptr<const IMemTable>> sources;
                    while (true) {
                        if (memorySnapshotMaintenanceStopping_) { throw std::runtime_error("MemTable: snapshot capture cancelled by close"); }
                        locks.clear();
                        for (const auto& shard : shards_) {
                            locks.emplace_back(shard->mutex, std::defer_lock);
                            if (waitForCapacity) { locks.back().lock(); }
                            else if (!locks.back().try_lock()) {
                                locks.clear(); snapshotLock.unlock(); lease.reset(); return std::nullopt;
                            }
                        }

                        std::fill(needsReplacement.begin(), needsReplacement.end(), false);
                        bool retry = false;
                        size_t sourceCount = 0;
                        uint64_t bytes = 0;
                        for (size_t i = 0; i < shards_.size(); ++i) {
                            const auto& shard = *shards_[i];
                            const bool nonEmpty = shard.active->entryCount() != 0;
                            if (nonEmpty && !replacements[i]) {
                                needsReplacement[i] = true;
                                retry = true;
                            }
                            sourceCount += shard.immutables.size() + static_cast<size_t>(nonEmpty);
                            if (nonEmpty) { bytes += shard.activeBytes; }
                            for (const auto& immutable : shard.immutables) { bytes += immutable.bytes; }
                        }
                        if (sources.capacity() < sourceCount) { retry = true; }
                        if (!retry) {
                            // Charge exactly the sources being sealed, while all
                            // shard locks exclude growth or generation replacement.
                            if (hasCapacity(bytes)) {
                                lease->owner = shared_from_this();
                                lease->bytes = bytes;
                                ++memorySnapshotPins_;
                                memorySnapshotPinnedBytes_ += bytes;
                                break;
                            }
                            locks.clear();
                            if (!completionFirst || !waitForCapacity) { return std::nullopt; }
                            memorySnapshotCv_.wait(snapshotLock);
                            continue;
                        }

                        locks.clear();
                        sources.reserve(sourceCount);
                        for (size_t i = 0; i < shards_.size(); ++i) {
                            if (!needsReplacement[i]) { continue; }
                            auto replacement = makeBackend();
                            if (!replacement) { throw std::invalid_argument("MemTable backend factory returned null"); }
                            replacements[i] = std::shared_ptr<IMemTable>{std::move(replacement)};
                        }
                    }

                    for (size_t i = 0; i < shards_.size(); ++i) {
                        auto& shard = *shards_[i];
                        if (shard.active->entryCount() != 0) { rotateActiveLocked(shard, std::move(replacements[i])); }
                        for (auto it = shard.immutables.rbegin(); it != shard.immutables.rend(); ++it) {
                            if (it->table) { sources.push_back(std::const_pointer_cast<const IMemTable>(it->table)); }
                        }
                    }

                    locks.clear();
                    snapshotLock.unlock();
                    auto result = std::make_unique<RangeIterator::Impl>(
                        std::vector<std::shared_lock<std::shared_mutex>>{}, std::move(sources), range.start, range.end,
                        snapshotSeq,
                        options_.sequenceOrderedVersions,
                        std::move(lease),
                        true
                    );
                    return RangeIterator{std::move(result)};
                }
                catch (...) {
                    if (snapshotLock.owns_lock()) { snapshotLock.unlock(); }
                    lease.reset();
                    throw;
                }
            }

            [[nodiscard]] uint64_t nextSeq() noexcept { return seqGen_.fetch_add(1, std::memory_order_relaxed); }

            [[nodiscard]] uint64_t reserveSeq(uint64_t count) {
                if (count == 0) { return seqGen_.load(std::memory_order_relaxed); }
                return seqGen_.fetch_add(count, std::memory_order_relaxed);
            }

            [[nodiscard]] uint64_t lastSeq() const noexcept { return seqGen_.load(std::memory_order_relaxed); }

            void advanceSeq(uint64_t observedSeq) noexcept {
                uint64_t current = seqGen_.load(std::memory_order_relaxed);
                while (current <= observedSeq) {
                    if (seqGen_.compare_exchange_weak(current, observedSeq + 1, std::memory_order_relaxed, std::memory_order_relaxed)) {
                        break;
                    }
                }
            }

            [[nodiscard]] uint64_t minimumUnflushedSequence() const {
                uint64_t result = UINT64_MAX;
                for (const auto& shard : shards_) {
                    std::shared_lock lock{shard->mutex};
                    result = std::min(result, shard->activeMinSeq);
                    for (const auto& table : shard->immutables) { result = std::min(result, table.minSeq); }
                }
                return result;
            }

            void flushHint() {
                throwIfFlushFailed();
                if (flushMode_ != MemTableFlushMode::BYTES_PER_SHARD) { return; }
                for (uint32_t i = 0; i < shardCount_; ++i) {
                    bool overThreshold = false;
                    {
                        std::shared_lock<std::shared_mutex> lock{shards_[i]->mutex};
                        overThreshold = shards_[i]->activeBytes > thresholdBytesPerShard_;
                    }
                    if (overThreshold) { triggerFlush(i); }
                }
            }

            void forceFlush() {
                throwIfFlushFailed();
                for (uint32_t i = 0; i < shardCount_; ++i) { triggerFlush(i); }
                if (flushPool_) { flushPool_->drain(); }
                if (options_.onFlushComplete) { options_.onFlushComplete(); }
            }

            void drainFlushes() { if (flushPool_) { flushPool_->drain(); } }

            void throwIfFlushFailed() const { if (flushPool_) { flushPool_->throwIfFailed(); } }

            void setFlushCallback(const FlushCallback& cb) { setFlushCallbacks(cb, nullptr, MemTableFlushInputMode::MATERIALIZE_VECTOR); }

            void setStreamingFlushCallback(const StreamingFlushCallback& cb) {
                setFlushCallbacks(nullptr, cb, MemTableFlushInputMode::STREAMING);
            }

            void setFlushCallbacks(FlushCallback callback, StreamingFlushCallback streamingCallback, MemTableFlushInputMode inputMode) {
                if (inputMode != MemTableFlushInputMode::MATERIALIZE_VECTOR && inputMode != MemTableFlushInputMode::STREAMING) {
                    throw std::invalid_argument("MemTable: invalid flush input mode");
                }
                if (flushPool_) { flushPool_->drain(); }

                flushPool_.reset();

                if (!callback && !streamingCallback) {
                    return;
                }

                flushPool_ = std::make_unique<FlushPool>(
                    resolveFlushWorkerCount(shardCount_),
                    inputMode,
                    std::move(callback),
                    std::move(streamingCallback),
                    [this](uint32_t shardIndex, uint64_t immutableId) { onFlushed(shardIndex, immutableId); }
                );
            }

            [[nodiscard]] size_t approxSize() const noexcept {
                size_t total = 0;
                for (const auto& shard : shards_) { total += shard->approxBytes.load(std::memory_order_relaxed); }
                return total;
            }

            [[nodiscard]] MemTableSnapshot snapshot(PointReadStats* pointReadStats = nullptr) const noexcept {
                uint64_t puts = 0;
                uint64_t removes = 0;
                uint64_t immutables = 0;
                for (const auto& shard : shards_) {
                    puts += shard->putsApplied.load(std::memory_order_relaxed);
                    removes += shard->removesApplied.load(std::memory_order_relaxed);
                    immutables += shard->immutableCount.load(std::memory_order_relaxed);
                    if (pointReadStats) { shard->pointReads.accumulate(*pointReadStats); }
                }
                return {
                    shardCount_,
                    static_cast<uint64_t>(thresholdBytesPerShard_),
                    static_cast<uint64_t>(approxSize()),
                    puts,
                    removes,
                    flushesCompleted_.load(std::memory_order_relaxed),
                    immutables,
                    memorySnapshotCompactionsCompleted_.load(std::memory_order_relaxed),
                    memorySnapshotCompactionFailures_.load(std::memory_order_relaxed),
                    memorySnapshotCompactionLastFailureAtUs_.load(std::memory_order_relaxed),
                    memorySnapshotCompactionPendingStat_.load(std::memory_order_acquire),
                };
            }

        private:
            static uint64_t maintenanceNowUs() noexcept {
                return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()
                ).count());
            }

            void startMemorySnapshotMaintenanceLocked() {
                if (memorySnapshotMaintenanceThread_.joinable()) { return; }
                if (memorySnapshotMaintenanceStopping_) {
                    throw std::runtime_error("MemTable: memory snapshot maintenance is stopping");
                }
                memorySnapshotMaintenanceThread_ = std::thread([this] { memorySnapshotMaintenanceLoop(); });
            }

            void stopMemorySnapshotMaintenance() noexcept {
                {
                    std::lock_guard lock{memorySnapshotMutex_};
                    memorySnapshotMaintenanceStopping_ = true;
                }
                memorySnapshotCv_.notify_all();
                if (memorySnapshotMaintenanceThread_.joinable()) { memorySnapshotMaintenanceThread_.join(); }
            }

            void memorySnapshotMaintenanceLoop() noexcept {
                auto retryDelay = std::chrono::milliseconds{25};
                std::unique_lock lock{memorySnapshotMutex_};
                while (true) {
                    memorySnapshotCv_.wait(lock, [this] {
                        return memorySnapshotMaintenanceStopping_ ||
                            (memorySnapshotCompactionPending_ && memorySnapshotPins_ == 0);
                    });
                    if (memorySnapshotMaintenanceStopping_) { return; }

                    memorySnapshotCompactionPending_ = false;
                    lock.unlock();
                    bool succeeded = false;
                    try {
                        compactMemoryOnlyGenerations();
                        succeeded = true;
                        memorySnapshotCompactionsCompleted_.fetch_add(1, std::memory_order_relaxed);
                    }
                    catch (...) {
                        memorySnapshotCompactionFailures_.fetch_add(1, std::memory_order_relaxed);
                        memorySnapshotCompactionLastFailureAtUs_.store(maintenanceNowUs(), std::memory_order_relaxed);
                    }
                    lock.lock();

                    if (succeeded) {
                        retryDelay = std::chrono::milliseconds{25};
                    }
                    else {
                        memorySnapshotCompactionPending_ = true;
                        memorySnapshotCompactionPendingStat_.store(true, std::memory_order_release);
                        memorySnapshotCv_.wait_for(lock, retryDelay, [this] {
                            return memorySnapshotMaintenanceStopping_ || memorySnapshotPins_ != 0;
                        });
                        retryDelay = std::min(retryDelay * 2, std::chrono::milliseconds{1000});
                    }

                    if (!memorySnapshotCompactionPending_) {
                        memorySnapshotCompactionPendingStat_.store(false, std::memory_order_release);
                    }
                    memorySnapshotCv_.notify_all();
                }
            }

            void releaseMemorySnapshot(uint64_t bytes) noexcept {
                {
                    std::lock_guard lock{memorySnapshotMutex_};
                    if (memorySnapshotPins_ != 0) { --memorySnapshotPins_; }
                    memorySnapshotPinnedBytes_ = memorySnapshotPinnedBytes_ >= bytes ? memorySnapshotPinnedBytes_ - bytes : 0;
                    memorySnapshotCompactionPending_ = true;
                    memorySnapshotCompactionPendingStat_.store(true, std::memory_order_release);
                }
                memorySnapshotCv_.notify_all();
            }

            void compactMemoryOnlyGenerations() {
                for (const auto& shardPtr : shards_) {
                    auto& shard = *shardPtr;
                    std::vector<uint64_t> capturedIds;
                    std::vector<std::shared_ptr<const IMemTable>> capturedSources;
                    size_t capturedBytes = 0;
                    {
                        std::shared_ptr<IMemTable> replacement = makeBackend();
                        if (!replacement) { throw std::invalid_argument("MemTable backend factory returned null"); }
                        std::unique_lock shardLock{shard.mutex};
                        if (shard.active->entryCount() != 0) { rotateActiveLocked(shard, std::move(replacement)); }
                        capturedIds.reserve(shard.immutables.size());
                        capturedSources.reserve(shard.immutables.size());
                        for (const auto& item : shard.immutables) {
                            capturedIds.push_back(item.id);
                            capturedSources.push_back(std::const_pointer_cast<const IMemTable>(item.table));
                            capturedBytes += item.bytes;
                        }
                    }
                    if (capturedSources.size() <= 1) { continue; }
                    std::reverse(capturedSources.begin(), capturedSources.end());

                    auto compacted = makeBackend();
                    if (!compacted) { throw std::invalid_argument("MemTable backend factory returned null"); }
                    uint64_t compactedMinSeq = UINT64_MAX;
                    const auto append = [&](const RecordView& record) {
                        compactedMinSeq = std::min(compactedMinSeq, record.seq());
                        const auto status = compacted->put(
                            toByteView(record.key()), toByteView(record.value()), record.seq(), record.flags(),
                            record.keyFp64(), record.miniKey()
                        );
                        if (!status.ok()) { throwStatusError("MemTable memory generation compaction", status); }
                    };
                    if (retentionVisibilitySeq_) {
                        for (const auto& record : retainedFlushRecords(
                                 std::move(capturedSources),
                                 retentionVisibilitySeq_(),
                                 options_.sequenceOrderedVersions
                             )) { append(record); }
                    }
                    else {
                        RangeIterator::Impl merged{{}, std::move(capturedSources), {}, {}, UINT64_MAX, options_.sequenceOrderedVersions};
                        while (merged.hasNext()) { if (const auto record = merged.next()) { append(*record); } }
                    }
                    compacted->freeze();
                    auto compactedShared = std::shared_ptr<IMemTable>{std::move(compacted)};
                    const size_t compactedBytes = compactedShared->sizeBytes();
                    const bool hasCompactedRecords = compactedShared->entryCount() != 0;

                    std::unique_lock shardLock{shard.mutex};
                    const uint64_t lastCapturedId = capturedIds.empty()
                                                        ? 0
                                                        : *std::ranges::max_element(capturedIds);
                    std::erase_if(shard.immutables, [&](const Shard::Immutable& item) {
                        return std::ranges::find(capturedIds, item.id) != capturedIds.end();
                    });
                    if (hasCompactedRecords) {
                        // Snapshot sealing can append a newer generation while this
                        // compaction runs without the shard lock. Keep those newer
                        // generations after the compacted prefix; point reads and
                        // future scans must not treat the old compacted values as
                        // newer than writes made during compaction.
                        const auto insertAt = std::ranges::find_if(
                            shard.immutables,
                            [&](const Shard::Immutable& item) { return item.id > lastCapturedId; }
                        );
                        shard.immutables.insert(insertAt, Shard::Immutable{
                            shard.nextImmutableId++, std::move(compactedShared), compactedBytes, compactedMinSeq
                        });
                    }
                    size_t totalBytes = shard.approxBytes.load(std::memory_order_relaxed);
                    totalBytes = totalBytes >= capturedBytes ? totalBytes - capturedBytes : 0;
                    if (hasCompactedRecords) { totalBytes += compactedBytes; }
                    shard.approxBytes.store(totalBytes, std::memory_order_relaxed);
                    publishTablesLocked(shard);
                }
            }

            [[nodiscard]] std::shared_ptr<const ReadState> prepareTablesLocked(const Shard& shard, std::shared_ptr<const IMemTable> active) const {
                auto published = std::make_shared<Shard::PublishedTables>();
                published->active = std::move(active);
                published->sequenceOrderedVersions = options_.sequenceOrderedVersions;
                published->immutables.reserve(shard.immutables.size());
                for (auto it = shard.immutables.rbegin(); it != shard.immutables.rend(); ++it) {
                    published->immutables.push_back(std::const_pointer_cast<const IMemTable>(it->table));
                }
                return published;
            }

            static void reclaimRetired(const Shard& shard, std::shared_ptr<const ReadState> previous = {}) noexcept {
                std::shared_ptr<const ReadState> released;
                {
                    const std::lock_guard lock{shard.retirementMutex};
                    if (previous) {
                        previous->retiredNext = std::move(shard.retired);
                        shard.retired = std::move(previous);
                    }
                    auto* link = &shard.retired;
                    while (*link) {
                        const auto* source = link->get();
                        if (std::ranges::any_of(pointReadHazards, [source](const auto& hazard) {
                            return hazard.source.load(std::memory_order_seq_cst) == source;
                        })) {
                            link = &source->retiredNext;
                        } else {
                            auto state = std::move(*link);
                            *link = std::move(state->retiredNext);
                            state->retiredNext = std::move(released);
                            released = std::move(state);
                        }
                    }
                }
                while (released) {
                    auto next = std::move(released->retiredNext);
                    released = std::move(next);
                }
            }

            static void publishReadState(Shard& shard, std::shared_ptr<const ReadState> next) noexcept {
                const auto* source = next.get();
                // Keep the old owner alive through the raw publication and the
                // scan of hazards. A reader either observes the replacement or
                // has made its hazard visible before this scan.
                auto previous = shard.published.exchange(std::move(next), std::memory_order_acq_rel);
                shard.pointReadSource.store(source, std::memory_order_seq_cst);
                if (previous) { reclaimRetired(shard, std::move(previous)); }
            }

            void publishTablesLocked(Shard& shard) const {
                auto published = prepareTablesLocked(shard, shard.active);
                shard.immutableCount.store(static_cast<uint32_t>(published->immutables.size()), std::memory_order_release);
                publishReadState(shard, std::move(published));
            }

            void rotateActiveLocked(Shard& shard, std::shared_ptr<IMemTable> replacement) {
                const auto replacementBytes = replacement->sizeBytes();
                shard.immutables.emplace_back(Shard::Immutable{
                    shard.nextImmutableId, shard.active, shard.activeBytes, shard.activeMinSeq
                });
                std::shared_ptr<const ReadState> published;
                try {
                    // No allocation or backend accounting may fail after freeze.
                    published = prepareTablesLocked(shard, replacement);
                    shard.active->freeze();
                }
                catch (...) {
                    shard.immutables.pop_back();
                    throw;
                }
                ++shard.nextImmutableId;
                shard.active = std::move(replacement);
                shard.activeBytes = replacementBytes;
                shard.activeMinSeq = UINT64_MAX;
                shard.approxBytes.fetch_add(replacementBytes, std::memory_order_relaxed);
                shard.immutableCount.store(static_cast<uint32_t>(published->immutables.size()), std::memory_order_release);
                publishReadState(shard, std::move(published));
            }

            void triggerFlush(uint32_t shardIndex) {
                if (!flushPool_) { return; }

                auto& shard = *shards_[shardIndex];
                FlushPool::Pending pending;

                {
                    std::unique_lock<std::shared_mutex> lock{shard.mutex};
                    if (shard.active->entryCount() == 0) { return; }

                    std::shared_ptr<IMemTable> newActive = makeBackend();
                    if (!newActive) { throw std::invalid_argument("MemTable backend factory returned null"); }
                    const auto immutableId = shard.nextImmutableId;
                    pending = FlushPool::prepare({shardIndex, immutableId, shard.active});
                    rotateActiveLocked(shard, std::move(newActive));
                }

                flushPool_->enqueue(std::move(pending));
            }

            void onFlushed(uint32_t shardIndex, uint64_t immutableId) {
                auto& shard = *shards_[shardIndex];
                std::unique_lock<std::shared_mutex> lock{shard.mutex};
                std::erase_if(
                    shard.immutables,
                    [&](const Shard::Immutable& item) {
                        if (item.id != immutableId) { return false; }
                        const size_t total = shard.approxBytes.load(std::memory_order_relaxed);
                        shard.approxBytes.store(total >= item.bytes ? total - item.bytes : 0, std::memory_order_relaxed);
                        return true;
                    }
                );
                publishTablesLocked(shard);
                flushesCompleted_.fetch_add(1, std::memory_order_relaxed);
                lock.unlock();
                if (options_.onFlushComplete) { options_.onFlushComplete(); }
            }

            Options options_;
            std::function<uint64_t()> retentionVisibilitySeq_;
            uint32_t shardCount_;
            MemTableFlushMode flushMode_;
            size_t thresholdBytesPerShard_;
            std::vector<std::unique_ptr<Shard>> shards_;
            std::unique_ptr<FlushPool> flushPool_;

            std::atomic<uint64_t> seqGen_;
            std::atomic<uint64_t> flushesCompleted_{0};
            std::mutex memorySnapshotMutex_;
            std::condition_variable memorySnapshotCv_;
            uint32_t memorySnapshotPins_ = 0;
            uint64_t memorySnapshotPinnedBytes_ = 0;
            bool memorySnapshotCompactionPending_ = false;
            bool memorySnapshotMaintenanceStopping_ = false;
            std::thread memorySnapshotMaintenanceThread_;
            std::atomic<bool> memorySnapshotCompactionPendingStat_{false};
            std::atomic<uint64_t> memorySnapshotCompactionsCompleted_{0};
            std::atomic<uint64_t> memorySnapshotCompactionFailures_{0};
            std::atomic<uint64_t> memorySnapshotCompactionLastFailureAtUs_{0};
    };

    MemTable::RangeIterator::RangeIterator(std::unique_ptr<Impl> impl) : impl_{std::move(impl)} {}

    MemTable::RangeIterator::~RangeIterator() = default;
    MemTable::RangeIterator::RangeIterator(RangeIterator&&) noexcept = default;
    MemTable::RangeIterator& MemTable::RangeIterator::operator=(RangeIterator&&) noexcept = default;

    bool MemTable::RangeIterator::hasNext() const noexcept { return impl_ && impl_->hasNext(); }

    std::optional<RecordView> MemTable::RangeIterator::next() noexcept {
        if (!impl_) { return std::nullopt; }
        return impl_->next();
    }

    std::optional<MemTable::RecordView> MemTable::RangeIterator::get(std::span<const uint8_t> key) const {
        return impl_ ? impl_->get(key) : std::nullopt;
    }
    MemTable::RangeIterator MemTable::RangeIterator::fork(const KeyRange& range) const {
        if (!impl_) { throw std::logic_error("MemTable: empty snapshot"); }
        return RangeIterator{impl_->fork(range)};
    }

    uint64_t MemTable::RangeIterator::snapshotSeq() const noexcept { return impl_ ? impl_->snapshotSeq() : 0; }

    std::unique_ptr<MemTable> MemTable::create() { return create(Options{}); }

    std::unique_ptr<MemTable> MemTable::create(const Options& options) { return create(options, {}); }

    std::unique_ptr<MemTable> MemTable::create(const Options& options, std::function<uint64_t()> retentionVisibilitySeq) {
        return std::unique_ptr<MemTable>{new MemTable(options, std::move(retentionVisibilitySeq))};
    }

    MemTable::MemTable(const Options& options, std::function<uint64_t()> retentionVisibilitySeq)
        : impl_{std::make_shared<Impl>(options, std::move(retentionVisibilitySeq))} {}

    MemTable::~MemTable() { impl_->stopMaintenance(); }

    void MemTable::put(
        std::span<const uint8_t> key,
        std::span<const uint8_t> value,
        uint64_t seq,
        uint8_t flags,
        uint64_t precomputedFp64,
        uint64_t precomputedMk
    ) { impl_->put(key, value, seq, flags, precomputedFp64, precomputedMk); }

    void MemTable::remove(std::span<const uint8_t> key, uint64_t seq, uint64_t precomputedFp64, uint64_t precomputedMk) {
        impl_->remove(key, seq, precomputedFp64, precomputedMk);
    }

    void MemTable::promote(const RecordView& record) {
        impl_->put(record.key(), record.value(), record.seq(), record.flags(), record.keyFp64(), record.miniKey(), true);
    }

    void MemTable::advanceSeq(uint64_t seq) noexcept { impl_->advanceSeq(seq); }

    std::optional<MemTable::PinnedRecord> MemTable::getPinned(std::span<const uint8_t> key, uint64_t snapshotSeq) const {
        PinnedRecord record;
        if (!impl_->get(key, snapshotSeq, &record.view, 0, &record.lifetime)) { return std::nullopt; }
        return record;
    }

    std::optional<MemTable::PinnedRecord> MemTable::getPinnedWithSnapshot(
        std::span<const uint8_t> key, const std::function<uint64_t()>& snapshotSeqProvider) const {
        return impl_->getPinnedOnShardWithSnapshot(key, impl_->pointReadShard(key).index, snapshotSeqProvider);
    }

    MemTable::PointReadShard MemTable::pointReadShard(std::span<const uint8_t> key) const noexcept {
        return impl_->pointReadShard(key);
    }

    uint32_t MemTable::pointReadShardCount() const noexcept { return impl_->pointReadShardCount(); }

    MemTable::ReadSnapshot MemTable::readPointSnapshot(
        std::span<const std::span<const uint8_t>> keys, std::span<PointReadShard> routes,
        const std::function<uint64_t()>& snapshotSeqProvider) const {
        return impl_->readPointSnapshot(keys, routes, snapshotSeqProvider);
    }

    MemTable::PointReadGuard::~PointReadGuard() { reset(); }

    MemTable::PointReadGuard::PointReadGuard(PointReadGuard&& other) noexcept
        : owner_{std::exchange(other.owner_, nullptr)}, shard_{other.shard_},
          source_{std::exchange(other.source_, nullptr)}, hazard_{std::exchange(other.hazard_, nullptr)},
          fallback_{std::move(other.fallback_)} {}

    MemTable::PointReadGuard& MemTable::PointReadGuard::operator=(PointReadGuard&& other) noexcept {
        if (this == &other) { return *this; }
        reset();
        owner_ = std::exchange(other.owner_, nullptr);
        shard_ = other.shard_;
        source_ = std::exchange(other.source_, nullptr);
        hazard_ = std::exchange(other.hazard_, nullptr);
        fallback_ = std::move(other.fallback_);
        return *this;
    }

    void MemTable::PointReadGuard::reset() noexcept {
        if (hazard_) { owner_->releasePointRead(shard_, *static_cast<PointReadHazard*>(hazard_), source_); }
        fallback_.reset();
    }

    bool MemTable::PointReadGuard::get(std::span<const uint8_t> key, uint64_t seq, RecordView* out) const {
        return source_ && source_->get(toByteView(key), seq, out);
    }

    MemTable::PointReadGuard MemTable::borrowPointRead(uint32_t shard) const noexcept {
        return impl_->borrowPointRead(shard);
    }

    MemTable::ReadSnapshot MemTable::readSnapshot(const std::function<uint64_t()>& snapshotSeqProvider) const {
        return impl_->readSnapshot(snapshotSeqProvider);
    }

    std::optional<MemTable::PinnedRecord> MemTable::ReadSnapshot::getPinned(std::span<const uint8_t> key) const {
        if (shards_.empty()) { return std::nullopt; }
        return getPinnedOnShard(key, readShardForKey(key, static_cast<uint32_t>(shards_.size())));
    }

    std::optional<MemTable::PinnedRecord> MemTable::ReadSnapshot::getPinnedOnShard(std::span<const uint8_t> key, uint32_t shard) const {
        return Impl::readPinned(shards_[shard], key, snapshotSeq_);
    }

    std::optional<MemTable::RecordView> MemTable::ReadSnapshot::getBorrowed(std::span<const uint8_t> key) const {
        if (shards_.empty()) { return std::nullopt; }
        return getBorrowedOnShard(key, readShardForKey(key, static_cast<uint32_t>(shards_.size())));
    }

    std::optional<MemTable::RecordView> MemTable::ReadSnapshot::getBorrowedOnShard(std::span<const uint8_t> key, uint32_t shard) const {
        const auto* source = shards_[shard].get();
        RecordView view;
        if (!source || !source->get(toByteView(key), snapshotSeq_, &view)) { return std::nullopt; }
        return view;
    }

    bool MemTable::get(std::span<const uint8_t> key, uint64_t snapshotSeq, RecordView* out) const {
        return impl_->get(key, snapshotSeq, out, 0);
    }

    bool MemTable::get(std::span<const uint8_t> key, uint64_t snapshotSeq, RecordView* out, uint64_t precomputedFp64) const {
        return impl_->get(key, snapshotSeq, out, precomputedFp64);
    }

    std::optional<bool> MemTable::getInto(std::span<const uint8_t> key, uint64_t snapshotSeq, std::vector<uint8_t>& out) const {
        return impl_->getInto(key, snapshotSeq, out);
    }

    std::optional<bool> MemTable::contains(std::span<const uint8_t> key, uint64_t snapshotSeq) const {
        return impl_->contains(key, snapshotSeq);
    }

    MemTable::RangeIterator MemTable::iterator(const KeyRange& range, uint64_t snapshotSeq) const {
        return impl_->iterator(range, snapshotSeq);
    }

    MemTable::RangeIterator MemTable::iteratorWithSnapshot(
        const KeyRange& range, const std::function<uint64_t()>& snapshotSeqProvider) const {
        return impl_->iteratorWithSnapshot(range, snapshotSeqProvider);
    }

    MemTable::RangeIterator MemTable::pinnedIterator(const KeyRange& range, const std::function<uint64_t()>& snapshotSeqProvider) const {
        return impl_->pinnedIterator(range, snapshotSeqProvider);
    }

    MemTable::RangeIterator MemTable::sealAndPinIterator(const KeyRange& range, uint64_t snapshotSeq) {
        return impl_->sealAndPinIterator(range, snapshotSeq);
    }

    std::optional<MemTable::RangeIterator> MemTable::sealAndPinMemoryIterator(
        const KeyRange& range,
        uint64_t snapshotSeq,
        bool completionFirst,
        uint64_t maxPinnedBytes,
        uint32_t maxPinnedGenerations,
        bool waitForAdmission,
        bool waitForCapacity
    ) {
        return impl_->sealAndPinMemoryIterator(
            range, snapshotSeq, completionFirst, maxPinnedBytes, maxPinnedGenerations, waitForAdmission, waitForCapacity
        );
    }

    uint64_t MemTable::nextSeq() noexcept { return impl_->nextSeq(); }

    uint64_t MemTable::reserveSeq(uint64_t count) { return impl_->reserveSeq(count); }

    uint64_t MemTable::lastSeq() const noexcept { return impl_->lastSeq(); }

    uint64_t MemTable::minimumUnflushedSequence() const { return impl_->minimumUnflushedSequence(); }

    void MemTable::flushHint() { impl_->flushHint(); }

    void MemTable::forceFlush() { impl_->forceFlush(); }

    void MemTable::drainFlushes() { impl_->drainFlushes(); }

    void MemTable::throwIfFlushFailed() const { impl_->throwIfFlushFailed(); }

    void MemTable::setFlushCallback(const FlushCallback& cb) { impl_->setFlushCallback(cb); }

    void MemTable::setStreamingFlushCallback(const StreamingFlushCallback& cb) { impl_->setStreamingFlushCallback(cb); }

    size_t MemTable::approxSize() const noexcept { return impl_->approxSize(); }

    MemTable::MemTableSnapshot MemTable::snapshot() const noexcept { return impl_->snapshot(); }

    MemTable::MemTableSnapshot MemTable::snapshot(PointReadStats& readStats) const noexcept { return impl_->snapshot(&readStats); }
} // namespace akkaradb::engine::memtable
