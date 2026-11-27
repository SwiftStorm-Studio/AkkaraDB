/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/AkkEngineRead.cpp
#include "detail/AkkEngineImpl.hpp"

namespace akkaradb::engine {
    std::optional<std::vector<uint8_t>> AkkEngine::Impl::get(std::span<const uint8_t> key) {
        PointReadAdmission read{*this};
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        read.lockClusterVisibility(*this, clusterReadMustRoute());
        throwIfBackgroundFailed();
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
            for (const auto& [i, key] : std::views::enumerate(keys)) { grouped[partitionIndex(key)].push_back(i); }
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
        for (const auto& [index, key] : std::views::enumerate(keys)) {
            auto& result = out[index];
            const auto* route = routes.empty() ? nullptr : &routes[index];
            result.found = getIntoInternal(key, result.value, true, &snapshot, route);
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
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        const bool mustRoute = clusterReadMustRoute();
        read.lockClusterVisibility(*this, mustRoute);
        throwIfBackgroundFailed();
        return mustRoute ? getIntoClusterAware(key, out) : getIntoInternal(key, out, true);
    }

    bool AkkEngine::Impl::getIntoArena(std::span<const uint8_t> key, BufferArena& arena, std::span<const uint8_t>& out) {
        PointReadAdmission read{*this};
        throwIfBackgroundFailed();
        waitForVersionLogRecovery();
        const bool mustRoute = clusterReadMustRoute();
        read.lockClusterVisibility(*this, mustRoute);
        throwIfBackgroundFailed();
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
            if (opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT) {
                cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.forwardingTimeoutMs, [this] { return placementClosing(); }};
                auto readers = prepareGlobalQuery(startKey, endKey, true);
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
            const auto targets = rangeQueryPlan(startKey);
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
            range, opts.runtime.scanConsistency == AkkEngineOptions::ScanConsistencyMode::PINNED_SNAPSHOT);

        size_t n = 0;
        for (const auto& record : storedScanGenerator(std::move(sources.memory), std::move(sources.disk))) {
            (void)record;
            ++n;
        }

        return n;
    }

    ArenaGenerator<AkkEngine::ScanRecordView> AkkEngine::Impl::scan(
        BufferArena& arena,
        std::span<const uint8_t> startKey,
        std::span<const uint8_t> endKey
    ) {
        auto operation = std::make_shared<OperationGuard>(*this);
        throwIfBackgroundFailed();
        if (clusterRuntime) {
            waitForVersionLogRecovery();
            std::vector<std::unique_ptr<QueryReader>> readers;
            if (opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT) {
                cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.forwardingTimeoutMs, [this] { return placementClosing(); }};
                readers = prepareGlobalQuery(startKey, endKey, false);
                const auto context = cluster::detail::ReconfigurationDeadline::current();
                opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(readers.size(), [&](size_t slot) {
                    cluster::detail::ReconfigurationDeadline scope{context};
                    (void)readers[slot]->activate(false);
                }, context.deadline);
                cluster::detail::ReconfigurationDeadline::check();
            }
            else {
                const auto targets = rangeQueryPlan(startKey);
                const auto context = cluster::detail::ReconfigurationDeadline::current();
                readers.resize(targets.size());
                opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(targets.size(), [&](size_t slot) {
                    cluster::detail::ReconfigurationDeadline scope{context};
                    const auto& target = targets[slot];
                    readers[slot] = std::make_unique<QueryReader>(
                            *this,
                            target.node,
                            openQueryRequest(QueryAction::SCAN, startKey, endKey, 0, target.partitions)
                        );
                }, context.deadline);
            }
            for (auto& reader : readers) { reader->operationLifetime = operation; }
            scansTotal.fetch_add(1, std::memory_order_relaxed);
            return ArenaGenerator<ScanRecordView>::withArena(
                arena,
                [&] { return clusterScanGenerator(arena, std::move(readers), std::move(operation)); }
            );
        }
        return scanLocalStorage(arena, startKey, endKey);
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
