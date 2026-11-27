/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/engine/memtable/MemTable.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "akk/core/record/MemHdr16.hpp"
#include "akk/core/record/RecordView.hpp"
#include "akk/engine/memtable/IMemTable.hpp"

namespace akkaradb::engine { class AkkEngine; }

namespace akkaradb::engine::memtable {
    enum class MemTableFlushMode : uint8_t {
        AUTO = 0, BYTES_PER_SHARD = 1, MANUAL_ONLY = 2,
    };

    enum class MemTableFlushInputMode : uint8_t {
        MATERIALIZE_VECTOR = 0, STREAMING = 1,
    };

    class AKDB_API MemTable {
        private:
            class Impl;
            struct ReadState;

        public:
            using RecordView = core::RecordView;
            using FlushCallback = std::function<void(std::span<const RecordView>)>;
            using StreamingFlushCallback = std::function<void(size_t, core::ArenaGenerator<RecordView>)>;
            using MemTableFactory = std::function<std::unique_ptr<IMemTable>()>;
            using ConfiguredMemTableFactory = std::function<std::unique_ptr<IMemTable>(const MemTableBackendOptions &)>;

            struct Options {
                // Physical write/read partitioning. 0 selects a writer-count based shard count.
                size_t shardCount = 0;
                size_t expectedConcurrentWriters = 0;
                size_t autoShardCountCap = 128;
                // Controls active MemTable rotation into immutable tables.
                // AUTO maps to BYTES_PER_SHARD when thresholdBytesPerShard > 0, otherwise MANUAL_ONLY.
                MemTableFlushMode flushMode = MemTableFlushMode::AUTO;
                size_t thresholdBytesPerShard = 64ULL * 1024 * 1024;
                // Preferred callback when both are installed. A sole callback is
                // always used, regardless of this preference.
                MemTableFlushInputMode flushInputMode = MemTableFlushInputMode::MATERIALIZE_VECTOR;
                // Backend construction policy. BPTree uses mutableScanMode;
                // SkipList and ART accept it as a no-op.
                MemTableBackendOptions backendOptions{};
                // Match SST version precedence. Enabled by SST-backed engines.
                bool sequenceOrderedVersions = false;
                // Physical in-memory index implementation and optional immutable flush sink.
                // backendFactoryWithOptions takes precedence when supplied.
                MemTableFactory backendFactory = nullptr;
                ConfiguredMemTableFactory backendFactoryWithOptions = nullptr;
                FlushCallback onFlush = nullptr;
                StreamingFlushCallback onFlushStream = nullptr;
                // Runs after unpublishing a persisted generation or draining forceFlush.
                std::function<void()> onFlushComplete = nullptr;
            };

            struct KeyRange {
                std::vector<uint8_t> start;
                std::vector<uint8_t> end;
            };

            struct MemTableSnapshot {
                uint32_t shardCount = 0;
                uint64_t thresholdBytesPerShard = 0;
                uint64_t approxBytes = 0;
                uint64_t putsApplied = 0;
                uint64_t removesApplied = 0;
                uint64_t flushesCompleted = 0;
                uint64_t immutableTables = 0;
                uint64_t memorySnapshotCompactionsCompleted = 0;
                uint64_t memorySnapshotCompactionFailures = 0;
                uint64_t memorySnapshotCompactionLastFailureAtUs = 0;
                bool memorySnapshotCompactionPending = false;
            };

            class AKDB_API RangeIterator {
                public:
                    ~RangeIterator();
                    RangeIterator(RangeIterator&&) noexcept;
                    RangeIterator& operator=(RangeIterator&&) noexcept;

                    RangeIterator(const RangeIterator&) = delete;
                    RangeIterator& operator=(const RangeIterator&) = delete;

                    [[nodiscard]] bool hasNext() const noexcept;
                    [[nodiscard]] std::optional<RecordView> next() noexcept;
                    [[nodiscard]] uint64_t snapshotSeq() const noexcept;
                    // Only sealed snapshots can be queried/forked repeatedly.
                    [[nodiscard]] std::optional<RecordView> get(std::span<const uint8_t> key) const;
                    [[nodiscard]] RangeIterator fork(const KeyRange& range) const;

                private:
                    friend class MemTable;
                    class Impl;
                    explicit RangeIterator(std::unique_ptr<Impl> impl);
                    std::unique_ptr<Impl> impl_;
            };

            [[nodiscard]] static std::unique_ptr<MemTable> create();
            [[nodiscard]] static std::unique_ptr<MemTable> create(const Options& options);
            // Enables unbounded retention within each generation. Memory-only
            // compaction retains the visible version at this monotonic frontier
            // under the configured version order and every higher-sequence version.
            // The provider must be thread-safe and
            // remain valid until this MemTable is destroyed.
            [[nodiscard]] static std::unique_ptr<MemTable> create(
                const Options& options, std::function<uint64_t()> retentionVisibilitySeq);

            ~MemTable();

            MemTable(const MemTable&) = delete;
            MemTable& operator=(const MemTable&) = delete;
            MemTable(MemTable&&) = delete;
            MemTable& operator=(MemTable&&) = delete;

            void put(
                std::span<const uint8_t> key,
                std::span<const uint8_t> value,
                uint64_t seq,
                uint8_t flags = core::MemHdr16::FLAG_NORMAL,
                uint64_t precomputedFp64 = 0,
                uint64_t precomputedMk = 0
            );

            void remove(std::span<const uint8_t> key, uint64_t seq, uint64_t precomputedFp64 = 0, uint64_t precomputedMk = 0);

            // Cache insertion: atomically skip keys already present in memory.
            void promote(const RecordView& record);

            void advanceSeq(uint64_t seq) noexcept;

            // Retain the published generations until the borrowed view has been copied.
            struct PinnedRecord { RecordView view; std::shared_ptr<const void> lifetime; };
            [[nodiscard]] std::optional<PinnedRecord> getPinned(std::span<const uint8_t> key, uint64_t snapshotSeq) const;
            // Pins the key's published sources before invoking the provider,
            // so it can capture SST state before any record lookup starts.
            [[nodiscard]] std::optional<PinnedRecord> getPinnedWithSnapshot(
                std::span<const uint8_t> key, const std::function<uint64_t()>& snapshotSeqProvider) const;

            class AKDB_API ReadSnapshot {
                public:
                    [[nodiscard]] std::optional<PinnedRecord> getPinned(std::span<const uint8_t> key) const;
                    [[nodiscard]] uint64_t snapshotSeq() const noexcept { return snapshotSeq_; }

                private:
                    friend class Impl;
                    friend class akkaradb::engine::AkkEngine;
                    [[nodiscard]] std::optional<PinnedRecord> getPinnedOnShard(std::span<const uint8_t> key, uint32_t shard) const;
                    [[nodiscard]] std::optional<RecordView> getBorrowed(std::span<const uint8_t> key) const;
                    [[nodiscard]] std::optional<RecordView> getBorrowedOnShard(std::span<const uint8_t> key, uint32_t shard) const;
                    uint64_t snapshotSeq_ = 0;
                    std::vector<std::shared_ptr<const ReadState>> shards_;
            };

            // Pins all published sources before sampling the sequence. Like
            // point reads, this does not exclude concurrent ordinary writers.
            [[nodiscard]] ReadSnapshot readSnapshot(const std::function<uint64_t()>& snapshotSeqProvider) const;
            // Borrowed result: use getPinned when the view must survive concurrent
            // flush/unpublication or memory-generation compaction after this call.
            [[nodiscard]] bool get(std::span<const uint8_t> key, uint64_t snapshotSeq, RecordView* out) const;
            [[nodiscard]] bool get(std::span<const uint8_t> key, uint64_t snapshotSeq, RecordView* out, uint64_t precomputedFp64) const;

            [[nodiscard]] std::optional<bool> getInto(std::span<const uint8_t> key, uint64_t snapshotSeq, std::vector<uint8_t>& out) const;

            [[nodiscard]] std::optional<bool> contains(std::span<const uint8_t> key, uint64_t snapshotSeq) const;

            [[nodiscard]] RangeIterator iterator(const KeyRange& range, uint64_t snapshotSeq) const;
            // Retains all published sources before invoking the provider, then
            // constructs backend iterators after the SST state/cut can be pinned.
            [[nodiscard]] RangeIterator iteratorWithSnapshot(
                const KeyRange& range, const std::function<uint64_t()>& snapshotSeqProvider) const;
            // Acquires all shard read locks before invoking snapshotSeqProvider.
            // The returned iterator retains those locks until it is destroyed.
            [[nodiscard]] RangeIterator pinnedIterator(const KeyRange& range, const std::function<uint64_t()>& snapshotSeqProvider) const;
            // Atomically rotates every non-empty active shard into an immutable
            // table and returns an iterator that owns those fixed sources.
            // Requires an installed flush callback.
            [[nodiscard]] RangeIterator sealAndPinIterator(const KeyRange& range, uint64_t snapshotSeq);
            // Rotates active shards without an SST sink and pins an immutable,
            // point-in-time view. THROUGHPUT_FIRST returns nullopt instead of
            // waiting for snapshot capacity; COMPLETION_FIRST waits.
            [[nodiscard]] std::optional<RangeIterator> sealAndPinMemoryIterator(
                const KeyRange& range,
                uint64_t snapshotSeq,
                bool completionFirst,
                uint64_t maxPinnedBytes,
                uint32_t maxPinnedGenerations,
                bool waitForAdmission = false,
                bool waitForCapacity = true
            );

            [[nodiscard]] uint64_t nextSeq() noexcept;
            [[nodiscard]] uint64_t reserveSeq(uint64_t count);
            [[nodiscard]] uint64_t lastSeq() const noexcept;

            // Conservative lower bound across all generations not yet persisted.
            // UINT64_MAX means no unflushed records remain.
            [[nodiscard]] uint64_t minimumUnflushedSequence() const;

            void flushHint();
            void forceFlush();
            // Waits for already queued flushes without rotating active tables.
            // Drains all workers before reporting a latched persistence failure.
            void drainFlushes();
            // Rethrows the first asynchronous immutable-flush failure, if any.
            void throwIfFlushFailed() const;
            void setFlushCallback(const FlushCallback& cb);
            void setStreamingFlushCallback(const StreamingFlushCallback& cb);

            [[nodiscard]] size_t approxSize() const noexcept;
            [[nodiscard]] MemTableSnapshot snapshot() const noexcept;

        private:
            friend class akkaradb::engine::AkkEngine;

            struct PointReadStats {
                uint64_t total = 0;
                uint64_t memtableHit = 0;
                uint64_t sstHit = 0;
                uint64_t miss = 0;
            };

            struct alignas(64) PointReadCounters {
                std::atomic<uint64_t> total{0};
                std::atomic<uint64_t> memtableHit{0};
                std::atomic<uint64_t> sstHit{0};
                std::atomic<uint64_t> miss{0};

                void accumulate(PointReadStats& stats) const noexcept {
                    stats.total += total.load(std::memory_order_relaxed);
                    stats.memtableHit += memtableHit.load(std::memory_order_relaxed);
                    stats.sstHit += sstHit.load(std::memory_order_relaxed);
                    stats.miss += miss.load(std::memory_order_relaxed);
                }
            };

            struct PointReadShard {
                uint32_t index = 0;
                PointReadCounters* counters = nullptr;
            };

            // Thread-bound lease for synchronous reads. Longer-lived views keep
            // using PinnedRecord or ReadSnapshot.
            class PointReadGuard {
                public:
                    PointReadGuard() = default;
                    ~PointReadGuard();
                    PointReadGuard(PointReadGuard&&) noexcept;
                    PointReadGuard& operator=(PointReadGuard&&) noexcept;
                    [[nodiscard]] bool get(std::span<const uint8_t> key, uint64_t seq, RecordView* out) const;

                private:
                    friend class Impl;
                    void reset() noexcept;
                    const Impl* owner_ = nullptr;
                    uint32_t shard_ = 0;
                    const ReadState* source_ = nullptr;
                    void* hazard_ = nullptr;
                    std::shared_ptr<const ReadState> fallback_;
            };

            [[nodiscard]] PointReadShard pointReadShard(std::span<const uint8_t> key) const noexcept;
            [[nodiscard]] uint32_t pointReadShardCount() const noexcept;
            [[nodiscard]] ReadSnapshot readPointSnapshot(
                std::span<const std::span<const uint8_t>> keys, std::span<PointReadShard> routes,
                const std::function<uint64_t()>& snapshotSeqProvider) const;
            [[nodiscard]] PointReadGuard borrowPointRead(uint32_t shard) const noexcept;
            [[nodiscard]] MemTableSnapshot snapshot(PointReadStats& readStats) const noexcept;

            MemTable(const Options& options, std::function<uint64_t()> retentionVisibilitySeq);
            std::shared_ptr<Impl> impl_;
    };
} // namespace akkaradb::engine::memtable
