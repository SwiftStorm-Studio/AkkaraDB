/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/AkkEngineRead.cpp
#include "akk/engine/detail/AkkEngineImpl.hpp"
#include "akk/engine/detail/QueryIndexReader.hpp"

namespace akkaradb::engine {
    #include "detail/DistributedModuleRead.inc"

    std::optional<std::vector<uint8_t>> AkkEngine::Impl::get(std::span<const uint8_t> key) {
        PointReadAdmission read{*this};
        // Standalone lookups without a recovery barrier check in getValueInternal.
        if (opts.components.clusterEnabled || versionLog) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        read.lockClusterVisibility(*this, clusterReadMustRoute());
        // Local lookup rechecks after recovery in getValueInternal.
        if (opts.components.clusterEnabled) { throwIfBackgroundFailed(); }
        return getValueClusterAware(key);
    }

    void AkkEngine::Impl::getBatchInto(std::span<const std::span<const uint8_t>> keys, std::vector<BatchGetResult>& out) {
        PointReadAdmission read{*this};
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        const bool mustRoute = clusterReadMustRoute();
        read.lockClusterVisibility(*this, mustRoute);
        throwIfBackgroundFailed();
        if (!mustRoute) { waitForKeySequenceReadVisibility(); }
        if (usesPartitionRaft() && !mustRoute) {
            out.resize(keys.size());
            std::map<uint16_t, std::vector<size_t>> grouped;
            for (size_t i = 0; i < keys.size(); ++i) { grouped[partitionIndex(keys[i])].push_back(i); }
            for (const auto& [partition, indexes] : grouped) {
                const auto children = partitionSnapshot();
                if (!children[partition]) {
                    for (const auto index : indexes) {
                        out[index].found = false;
                        out[index].value.clear();
                    }
                    continue;
                }
                std::vector<std::span<const uint8_t>> batch;
                batch.reserve(indexes.size());
                std::vector<BatchGetResult> values(indexes.size());
                for (const auto& [index, value] : std::views::zip(indexes, values)) {
                    batch.push_back(keys[index]);
                    value.value = std::move(out[index].value);
                }
                children[partition]->getBatchInto(batch, values);
                for (const auto& [index, value] : std::views::zip(indexes, values)) { out[index] = std::move(value); }
            }
            return;
        }
        if (mustRoute) {
            auto blobReadPin = blobManager ? blobManager->pinReads() : blob::BlobManager::ReadPin{};
            out.resize(keys.size());
            const auto readKey = [&](size_t index) {
                auto& result = out[index];
                result.found = getIntoClusterAware(keys[index], result.value);
                if (!result.found) { result.value.clear(); }
            };
            if (keys.size() <= 1) {
                if (!keys.empty()) { readKey(0); }
                return;
            }
            cluster::detail::BoundedExecutor* executor;
            {
                std::lock_guard lock{batchReadExecutorMu};
                if (!batchReadExecutor) {
                    batchReadExecutor = std::make_unique<cluster::detail::BoundedExecutor>(8, 64);
                }
                executor = batchReadExecutor.get();
            }
            const auto context = cluster::detail::ReconfigurationDeadline::current();
            executor->forEach(keys.size(), [&](size_t index) {
                cluster::detail::ReconfigurationDeadline scope{context};
                readKey(index);
            }, context.deadline);
            return;
        }

        if (keys.empty()) {
            out.clear();
            return;
        }
        using PointReadShard = memtable::MemTable::PointReadShard;
        std::array<PointReadShard, 32> inlineRoutes;
        std::vector<PointReadShard> largeRoutes;
        std::span<PointReadShard> routes;
        const auto shardCount = memtable->pointReadShardCount();
        // Large batches typically touch almost every shard, making the routing
        // workspace more expensive than retaining the full set of sources.
        if (!opts.components.clusterEnabled && shardCount > 1 && keys.size() < 4 * shardCount) {
            if (keys.size() <= inlineRoutes.size()) {
                routes = std::span{inlineRoutes}.first(keys.size());
            } else {
                largeRoutes.resize(keys.size());
                routes = largeRoutes;
            }
        }
        const auto snapshot = captureStoredReadSnapshot(keys, routes);

        out.resize(keys.size());
        // Aggregate only once repeated shard access pays for the per-shard workspace.
        if (!opts.components.clusterEnabled && keys.size() >= std::max(size_t{64}, size_t{4} * shardCount)) {
            getBatchIntoWithStats(keys, out, snapshot, shardCount);
            return;
        }
        for (size_t index = 0; index < keys.size(); ++index) {
            const auto key = keys[index];
            auto& result = out[index];
            const auto* route = routes.empty() ? nullptr : &routes[index];
            result.found = getIntoInternal(key, result.value, &snapshot, route);
            if (!result.found) { result.value.clear(); }
        }
    }

    void AkkEngine::Impl::getBatchIntoWithStats(
        std::span<const std::span<const uint8_t>> keys,
        std::vector<BatchGetResult>& out,
        const StoredReadSnapshot& snapshot,
        size_t shardCount
    ) {
        struct BatchCounters {
            struct Slot {
                memtable::MemTable::PointReadCounters* counters = nullptr;
                memtable::MemTable::PointReadStats counts;
            };

            std::span<Slot> slots;

            // Publish completed lookups and any counted attempt even if materialization throws.
            ~BatchCounters() {
                for (const auto& [counters, counts] : slots) {
                    if (counts.total == 0) { continue; }
                    counters->total.fetch_add(counts.total, std::memory_order_relaxed);
                    if (counts.memtableHit) { counters->memtableHit.fetch_add(counts.memtableHit, std::memory_order_relaxed); }
                    if (counts.sstHit) { counters->sstHit.fetch_add(counts.sstHit, std::memory_order_relaxed); }
                    if (counts.miss) { counters->miss.fetch_add(counts.miss, std::memory_order_relaxed); }
                }
            }
        };
        std::array<BatchCounters::Slot, 64> inlineCounters;
        std::vector<BatchCounters::Slot> largeCounters;
        BatchCounters stats;
        if (shardCount <= inlineCounters.size()) {
            stats.slots = std::span{inlineCounters}.first(shardCount);
        } else {
            largeCounters.resize(shardCount);
            stats.slots = largeCounters;
        }
        for (size_t index = 0; index < keys.size(); ++index) {
            const auto key = keys[index];
            auto& result = out[index];
            const auto route = memtable->pointReadShard(key);
            auto& slot = stats.slots[route.index];
            slot.counters = route.counters;
            result.found = getIntoInternal<true>(key, result.value, &snapshot, &route, &slot.counts);
            if (!result.found) { result.value.clear(); }
        }
    }

    bool AkkEngine::Impl::exists(std::span<const uint8_t> key) {
        PointReadAdmission read{*this};
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        const bool mustRoute = clusterReadMustRoute();
        read.lockClusterVisibility(*this, mustRoute);
        throwIfBackgroundFailed();
        if (mustRoute) {
            existsTotal.fetch_add(1, std::memory_order_relaxed);
            return getValueClusterAware(key, false).has_value();
        }
        waitForKeySequenceReadVisibility();
        existsTotal.fetch_add(1, std::memory_order_relaxed);
        if (usesPartitionRaft()) {
            auto* child = localPartition(key);
            return child && child->exists(key);
        }
        const auto record = readStoredPoint(key);
        return record && !record.view().isTombstone();
    }

    bool AkkEngine::Impl::getInto(std::span<const uint8_t> key, std::vector<uint8_t>& out) {
        PointReadAdmission read{*this};
        if (!opts.components.clusterEnabled && !opts.components.sstEnabled && !opts.components.blobEnabled &&
            !opts.components.walEnabled && !opts.components.versionLogEnabled) {
            throwIfBackgroundFailed();
            waitForKeySequenceReadVisibility();
            const auto shard = memtable->pointReadShard(key);
            shard.counters->total.fetch_add(1, std::memory_order_relaxed);
            const auto guard = memtable->borrowPointRead(shard.index);
            RecordView view;
            if (guard.get(key, snapshotSeq(), &view) && (view.flags() & (MemHdr16::FLAG_TOMBSTONE | MemHdr16::FLAG_BLOB)) == 0) {
                out.assign_range(view.value());
                shard.counters->memtableHit.fetch_add(1, std::memory_order_relaxed);
                return true;
            }
            shard.counters->miss.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        if (opts.components.clusterEnabled || versionLog) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        const bool mustRoute = clusterReadMustRoute();
        read.lockClusterVisibility(*this, mustRoute);
        if (opts.components.clusterEnabled) { throwIfBackgroundFailed(); }
        return mustRoute ? getIntoClusterAware(key, out) : getIntoInternal(key, out);
    }

    bool AkkEngine::Impl::getIntoArena(std::span<const uint8_t> key, BufferArena& arena, std::span<const uint8_t>& out) {
        PointReadAdmission read{*this};
        if (opts.components.clusterEnabled || versionLog) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        const bool mustRoute = clusterReadMustRoute();
        read.lockClusterVisibility(*this, mustRoute);
        if (opts.components.clusterEnabled) { throwIfBackgroundFailed(); }
        if (mustRoute) {
            auto value = getValueClusterAware(key);
            if (!value) {
                out = {};
                return false;
            }
            out = copySpanToArena(*value, arena);
            return true;
        }
        return getIntoArenaInternal(key, arena, out, true);
    }

    size_t AkkEngine::Impl::count(std::span<const uint8_t> startKey, std::span<const uint8_t> endKey) {
        OperationGuard operation{*this};
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        if (clusterRuntime) {
            size_t total = 0;
            const auto partition = queryReadPartition(startKey, endKey);
            if (opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT) {
                cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.forwardingTimeoutMs, [this] { return placementClosing(); }};
                auto readers = prepareGlobalQuery(startKey, endKey, true, 0, partition);
                const auto context = cluster::detail::ReconfigurationDeadline::current();
                std::vector<uint64_t> counts(readers.size());
                opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(readers.size(), [&](size_t slot) {
                    cluster::detail::ReconfigurationDeadline scope{context};
                    counts[slot] = readers[slot]->activate(true);
                }, context.deadline);
                for (const auto count : counts) {
                    if (count > SIZE_MAX - total) { throw std::overflow_error("AkkEngine: overflowing cluster count"); }
                    total += count;
                }
                cluster::detail::ReconfigurationDeadline::check();
                return total;
            }
            const auto targets = rangeQueryPlan(startKey, partition);
            const auto context = cluster::detail::ReconfigurationDeadline::current();
            std::vector<uint64_t> counts(targets.size());
            opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(targets.size(), [&](size_t slot) {
                cluster::detail::ReconfigurationDeadline scope{context};
                const auto& target = targets[slot];
                const auto response = sendReadQuery(
                    target.node,
                    openQueryRequest(QueryAction::COUNT, startKey, endKey, 0, target.partitions)
                );
                size_t cursor = 0;
                uint64_t count = 0;
                if (!pullU64(response.value, cursor, count) || cursor != response.value.size()) {
                    throw std::overflow_error("AkkEngine: invalid or overflowing cluster count");
                }
                counts[slot] = count;
            }, context.deadline);
            for (const auto count : counts) {
                if (count > SIZE_MAX - total) { throw std::overflow_error("AkkEngine: overflowing cluster count"); }
                total += count;
            }
            return total;
        }
        std::shared_lock transactionRead{transactionVisibilityMu};
        throwIfBackgroundFailed();
        waitForKeySequenceReadVisibility();

        memtable::MemTable::KeyRange range;
        range.start.assign_range(startKey);
        range.end.assign_range(endKey);
        auto sources = captureStoredRangeRead(
            range, opts.runtime.scanConsistency == AkkEngineOptions::ScanConsistencyMode::PINNED_SNAPSHOT, true);

        size_t n = 0;
        if (!sources.disk.hasNext()) {
            while (const auto row = sources.memory.next()) { n += !row->isTombstone(); }
            return n;
        }
        StoredScanCursor rows{std::move(sources.memory), std::move(sources.disk)};
        while (rows.next()) { ++n; }

        return n;
    }

    ArenaGenerator<AkkEngine::ScanRecordView> AkkEngine::Impl::scan(
        BufferArena& arena,
        std::span<const uint8_t> startKey,
        std::span<const uint8_t> endKey,
        bool keysOnly,
        size_t maxRows,
        detail::QueryIndexReader::OffsetProjection projection
    ) {
        if (maxRows == 0) { return {}; }
        auto operation = std::make_shared<OperationGuard>(*this);
        throwIfBackgroundFailed();
        if (clusterRuntime) {
            const uint64_t scanOptions = (keysOnly ? QUERY_KEYS_ONLY : 0) |
                (maxRows < QUERY_KEYS_ONLY ? static_cast<uint64_t>(maxRows) : 0);
            const auto partition = queryReadPartition(startKey, endKey);
            waitForVersionLogRecovery();
            std::vector<std::unique_ptr<QueryReader>> readers;
            if (opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT) {
                cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.forwardingTimeoutMs, [this] { return placementClosing(); }};
                readers = prepareGlobalQuery(startKey, endKey, false, scanOptions, partition, projection);
                const auto context = cluster::detail::ReconfigurationDeadline::current();
                opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(readers.size(), [&](size_t slot) {
                    cluster::detail::ReconfigurationDeadline scope{context};
                    (void)readers[slot]->activate(false);
                }, context.deadline);
                cluster::detail::ReconfigurationDeadline::check();
            }
            else {
                const auto targets = rangeQueryPlan(startKey, partition);
                const auto context = cluster::detail::ReconfigurationDeadline::current();
                readers.resize(targets.size());
                opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(targets.size(), [&](size_t slot) {
                    cluster::detail::ReconfigurationDeadline scope{context};
                    const auto& target = targets[slot];
                    readers[slot] = std::make_unique<QueryReader>(
                            *this,
                            target.node,
                            openQueryRequest(QueryAction::SCAN, startKey, endKey, scanOptions, target.partitions, projection),
                            projection
                        );
                }, context.deadline);
            }
            for (auto& reader : readers) { reader->operationLifetime = operation; }
            scansTotal.fetch_add(1, std::memory_order_relaxed);
            // Query terminals may rewind the returned row buffer between rows.
            return ArenaGenerator<ScanRecordView>::withHeap(
                [&] { return clusterScanGenerator(arena, std::move(readers), std::move(operation), maxRows); });
        }
        return scanLocalStorage(arena, startKey, endKey);
    }

    std::array<core::ArenaGenerator<AkkEngine::ScanRecordView>, 2> detail::QueryIndexReader::scanConsistentPair(
        AkkEngine& engine, const std::array<ReadRange, 2>& ranges) {
        auto& impl = *engine.impl_;
        auto operation = std::make_shared<AkkEngine::Impl::OperationGuard>(impl);
        if (!impl.clusterRuntime || impl.opts.cluster.runtime.queryConsistencyMode != cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT) {
            throw TransactionSnapshotUnavailable("AkkaraDB query: an enlisted global read cut is required");
        }
        if (&ranges[0].arena == &ranges[1].arena) {
            throw std::invalid_argument("AkkaraDB query: paired ranges require distinct arenas");
        }
        std::array<AkkEngine::Impl::GlobalQueryRange, 2> requests;
        for (size_t i = 0; i < ranges.size(); ++i) {
            const auto start = ranges[i].start;
            const auto end = ranges[i].end;
            if (!end.empty() && compareKey(start, end) > 0) {
                throw std::invalid_argument("AkkaraDB query: reversed range bounds");
            }
            requests[i] = {start, end, impl.queryReadPartition(start, end)};
        }
        impl.throwIfBackgroundFailed();
        impl.waitForVersionLogRecovery();
        cluster::detail::ReconfigurationDeadline budget{impl.opts.cluster.runtime.forwardingTimeoutMs,
            [&impl] { return impl.placementClosing(); }};
        const auto context = cluster::detail::ReconfigurationDeadline::current();
        auto readers = impl.prepareGlobalQueryRanges(requests);
        std::vector<AkkEngine::Impl::QueryReader*> pending;
        for (auto& group : readers) {
            for (auto& reader : group) {
                reader->operationLifetime = operation;
                pending.push_back(reader.get());
            }
        }
        impl.opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(pending.size(), [&](size_t slot) {
            cluster::detail::ReconfigurationDeadline scope{context};
            (void)pending[slot]->activate(false);
        }, context.deadline);
        cluster::detail::ReconfigurationDeadline::check();
        std::array<core::ArenaGenerator<AkkEngine::ScanRecordView>, 2> result;
        for (size_t i = 0; i < ranges.size(); ++i) {
            if (readers[i].empty()) { continue; }
            auto& arena = ranges[i].arena;
            result[i] = core::ArenaGenerator<AkkEngine::ScanRecordView>::withHeap([&] {
                return impl.clusterScanGenerator(arena, std::move(readers[i]), operation, SIZE_MAX);
            });
        }
        impl.scansTotal.fetch_add(result.size(), std::memory_order_relaxed);
        return result;
    }

    std::optional<size_t> detail::QueryIndexReader::countWithMarker(AkkEngine& engine,
        std::span<const uint8_t> markerKey, std::span<const uint8_t> markerValue,
        std::span<const uint8_t> start, std::span<const uint8_t> end) {
        if (!supportsDistributedIndexes(engine)) { return std::nullopt; }
        if (markerKey.empty() || (!end.empty() && compareKey(start, end) > 0)) {
            throw std::invalid_argument("Cluster query: invalid marker or count bounds");
        }
        auto& impl = *engine.impl_;
        AkkEngine::Impl::OperationGuard operation{impl};
        impl.throwIfBackgroundFailed();
        impl.waitForVersionLogRecovery();
        cluster::detail::ReconfigurationDeadline budget{impl.opts.cluster.runtime.forwardingTimeoutMs,
            [&impl] { return impl.placementClosing(); }};
        const auto context = cluster::detail::ReconfigurationDeadline::current();
        std::vector<uint8_t> markerEnd{markerKey.begin(), markerKey.end()};
        markerEnd.push_back(0);
        const std::array<AkkEngine::Impl::GlobalQueryRange, 2> requests{{
            {markerKey, markerEnd, impl.queryReadPartition(markerKey, markerEnd)},
            {start, end, impl.queryReadPartition(start, end), true},
        }};
        // Both ranges are pinned and validated before either is activated.
        auto readers = impl.prepareGlobalQueryRanges(requests);
        auto& marker = readers.front();
        if (marker.size() != 1) { throw std::runtime_error("Cluster query: expected one index marker reader"); }
        (void)marker.front()->activate(false);
        const auto record = marker.front()->nextRecord();
        if (!record || !std::ranges::equal(record->first, markerKey) || !std::ranges::equal(record->second, markerValue)) {
            return std::nullopt;
        }

        auto& postings = readers.back();
        std::vector<uint64_t> counts(postings.size());
        impl.opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(postings.size(), [&](size_t slot) {
            cluster::detail::ReconfigurationDeadline scope{context};
            counts[slot] = postings[slot]->activate(true);
        }, context.deadline);
        size_t total = 0;
        for (const auto count : counts) {
            if (count > SIZE_MAX - total) { throw std::overflow_error("AkkEngine: overflowing cluster count"); }
            total += count;
        }
        cluster::detail::ReconfigurationDeadline::check();
        return total;
    }

    ArenaGenerator<AkkEngine::ScanRecordView> AkkEngine::Impl::scanLocalStorage(
        BufferArena& arena,
        std::span<const uint8_t> startKey,
        std::span<const uint8_t> endKey
    ) {
        auto operation = std::make_shared<OperationGuard>(*this);
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        std::shared_lock transactionRead{transactionVisibilityMu};
        throwIfBackgroundFailed();
        waitForKeySequenceReadVisibility();
        scansTotal.fetch_add(1, std::memory_order_relaxed);
        if (usesPartitionRaft()) {
            return ArenaGenerator<ScanRecordView>::withArena(
                arena,
                [&] { return partitionPublicLocalScan({startKey.begin(), startKey.end()}, {endKey.begin(), endKey.end()}, std::move(operation)); }
            );
        }

        auto blobReadPin = blobManager ? blobManager->pinReads() : blob::BlobManager::ReadPin{};
        memtable::MemTable::KeyRange range;
        range.start.assign_range(startKey);
        range.end.assign_range(endKey);
        auto sources = captureStoredRangeRead(
            range, opts.runtime.scanConsistency == AkkEngineOptions::ScanConsistencyMode::PINNED_SNAPSHOT);
        return ArenaGenerator<ScanRecordView>::withArena(
            arena,
            [&arena, mt = std::move(sources.memory), st = std::move(sources.disk), blobManager = blobManager.get(),
                readPin = std::move(blobReadPin), operationLifetime = std::move(operation)]() mutable {
                return scanGenerator(arena, std::move(mt), std::move(st), blobManager, std::move(readPin), std::move(operationLifetime));
            }
        );
    }

    std::optional<std::vector<uint8_t>> AkkEngine::Impl::getAt(std::span<const uint8_t> key, uint64_t atSeq) {
        OperationGuard operation{*this};
        std::shared_lock transactionRead{transactionVisibilityMu, std::defer_lock};
        if (!clusterRuntime) { transactionRead.lock(); }
        throwIfBackgroundFailed();
        return getAtValue(key, atSeq);
    }

    std::optional<std::vector<uint8_t>> AkkEngine::Impl::getAt(std::span<const uint8_t> key, Revision revision) {
        OperationGuard operation{*this};
        if (!clusterRuntime) { throw std::logic_error("AkkEngine: Revision historical read requires cluster mode"); }
        const uint64_t stream = logicalStreamId(key);
        if (revision.streamId != stream) { throw std::invalid_argument("AkkEngine: revision stream does not own key"); }
        return getAtValue(key, revision.seq);
    }

    ArenaGenerator<VersionEntry> AkkEngine::Impl::history(std::span<const uint8_t> key) {
        auto operation = std::make_shared<OperationGuard>(*this);
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        std::shared_lock transactionRead{transactionVisibilityMu, std::defer_lock};
        if (!clusterRuntime) { transactionRead.lock(); }
        throwIfBackgroundFailed();
        ArenaGenerator<VersionEntry> local;
        std::unique_ptr<QueryReader> reader;
        if (!clusterRuntime) { local = publicHistoryLocal(key); }
        else {
            const auto target = queryTargets(key, false).front();
            reader = std::make_unique<QueryReader>(*this, target, openQueryRequest(QueryAction::HISTORY, key, {}, 0));
        }
        return ArenaGenerator<VersionEntry>::withOwnedArena(
            4096,
            65536,
            [&] { return publicHistoryGenerator(std::move(local), std::move(reader), std::move(operation)); }
        );
    }
}
