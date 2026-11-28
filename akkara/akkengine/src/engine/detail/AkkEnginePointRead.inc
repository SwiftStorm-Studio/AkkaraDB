/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEnginePointRead.inc
// Included inside AkkEngine::Impl by AkkEngineImpl.hpp.
enum class PointReadCounting { NONE, OUTCOME, TOTAL_AND_OUTCOME };

struct StoredPointRead {
    memtable::MemTable::PointReadGuard memoryGuard;
    std::optional<RecordView> memory;
    std::optional<sst::SSTRecord> disk;
    memtable::MemTable::PointReadCounters* counters = nullptr;

    [[nodiscard]] explicit operator bool() const noexcept { return memory.has_value() || disk.has_value(); }
    [[nodiscard]] RecordView view() const noexcept {
        if (memory) { return *memory; }
        return {disk->key.data(), static_cast<uint16_t>(disk->key.size()), disk->value.data(),
            static_cast<uint16_t>(disk->value.size()), disk->seq, disk->flags, disk->keyFp64, disk->miniKey};
    }

    void countOutcome(bool found) const noexcept {
        auto& counter = found ? (disk ? counters->sstHit : counters->memtableHit) : counters->miss;
        counter.fetch_add(1, std::memory_order_relaxed);
    }
};

struct StoredReadSnapshot {
    blob::BlobManager::ReadPin blobPin;
    memtable::MemTable::ReadSnapshot memory;
    sst::SSTManager::ReadSnapshot disk;
};

void getBatchIntoWithStats(
    std::span<const std::span<const uint8_t>> keys,
    std::vector<BatchGetResult>& out,
    const StoredReadSnapshot& snapshot,
    size_t shardCount
);

[[nodiscard]] StoredReadSnapshot captureStoredReadSnapshot(
    std::span<const std::span<const uint8_t>> keys, std::span<memtable::MemTable::PointReadShard> routes) const {
    StoredReadSnapshot result;
    if (blobManager) { result.blobPin = blobManager->pinReads(); }
    const auto captureSequence = [&] {
        if (sstManager) { result.disk = sstManager->readSnapshot(); }
        return snapshotSeq();
    };
    result.memory = routes.empty() ? memtable->readSnapshot(captureSequence) : memtable->readPointSnapshot(keys, routes, captureSequence);
    return result;
}

struct StoredRangeRead {
    memtable::MemTable::RangeIterator memory;
    sst::SSTManager::Iterator disk;
};

[[nodiscard]] StoredRangeRead captureStoredRangeRead(
    const memtable::MemTable::KeyRange& range, bool pinWriters = false, bool keysOnly = false
) const {
    sst::SSTManager::ReadSnapshot disk;
    const auto captureSequence = [&] {
        if (sstManager) { disk = sstManager->readSnapshot(); }
        return snapshotSeq();
    };
    // Pin memory ownership, SST generation and visibility before a
    // backend iterator can pause while flush/compaction replaces files.
    auto memory = pinWriters ? memtable->pinnedIterator(range, captureSequence)
                             : memtable->iteratorWithSnapshot(range, captureSequence);
    auto iterator = keysOnly ? disk.scanKeys(range.start, range.end, memory.snapshotSeq())
                             : disk.scanIter(range.start, range.end, memory.snapshotSeq(), true);
    return {std::move(memory), std::move(iterator)};
}

[[nodiscard]] StoredPointRead readStoredPoint(
    std::span<const uint8_t> key,
    std::optional<uint64_t> requestedSnapshot = std::nullopt,
    const StoredReadSnapshot* snapshot = nullptr,
    PointReadCounting counting = PointReadCounting::NONE,
    const memtable::MemTable::PointReadShard* route = nullptr
) {
    StoredPointRead result;
    const auto shard = route ? *route : memtable->pointReadShard(key);
    if (counting != PointReadCounting::NONE) {
        result.counters = opts.components.clusterEnabled ? &clusterPointReads : shard.counters;
        if (counting == PointReadCounting::TOTAL_AND_OUTCOME) {
            result.counters->total.fetch_add(1, std::memory_order_relaxed);
        }
    }
    const auto readDiskIfNewer = [&](const auto& disk, uint64_t seq) {
        if (!result.memory || disk.maxSequence() > result.memory->seq()) { result.disk = disk.get(key, seq); }
    };
    if (snapshot) {
        const auto seq = snapshot->memory.snapshotSeq();
        result.memory = opts.components.clusterEnabled ? snapshot->memory.getBorrowed(key) : snapshot->memory.getBorrowedOnShard(key, shard.index);
        readDiskIfNewer(snapshot->disk, seq);
    }
    else {
        // Capture both sources and the sequence before a lookup can
        // pause. Pinning memory sources closes the flush/unpublish
        // gap; pinning the SST catalog retains pre-compaction versions.
        result.memoryGuard = memtable->borrowPointRead(shard.index);
        const auto readMemory = [&](uint64_t seq) {
            RecordView view;
            if (result.memoryGuard.get(key, seq, &view)) { result.memory = view; }
        };
        if (sstManager && sstManager->hasEverPublishedFiles()) {
            const auto disk = sstManager->borrowPointRead();
            const auto seq = requestedSnapshot.value_or(snapshotSeq());
            readMemory(seq);
            readDiskIfNewer(disk, seq);
        } else {
            readMemory(requestedSnapshot.value_or(snapshotSeq()));
        }
    }
    if (result.memory && result.disk && result.memory->seq() >= result.disk->seq) { result.disk.reset(); }
    if (result.disk) { result.memory.reset(); }
    return result;
}

void promoteStoredPoint(const StoredPointRead& record) {
    if (opts.runtime.sstPromoteReads && record.disk) {
        const auto view = record.view();
        memtable->promote(view);
    }
}

[[nodiscard]] std::optional<std::vector<uint8_t>> getValueInternal(
    std::span<const uint8_t> key,
    bool countStats,
    std::optional<uint64_t> requestedSnapshot = std::nullopt,
    const StoredReadSnapshot* snapshot = nullptr
) {
    if (usesPartitionRaft()) {
        auto* child = localPartition(key);
        return child ? child->impl_->getValueInternal(key, countStats, requestedSnapshot, snapshot) : std::nullopt;
    }
    throwIfBackgroundFailed();
    if (!requestedSnapshot.has_value()) { waitForKeySequenceReadVisibility(); }
    auto transactionRead = distributedReadAdmission(key, {}, true);
    auto blobReadPin = blobManager ? blobManager->pinReads() : blob::BlobManager::ReadPin{};
    const auto record = readStoredPoint(key, requestedSnapshot, snapshot,
        countStats ? PointReadCounting::TOTAL_AND_OUTCOME : PointReadCounting::OUTCOME);
    if (record && !record.view().isTombstone()) {
        promoteStoredPoint(record);
        const auto view = record.view();
        auto value = resolveValue(view.flags(), view.value());
        record.countOutcome(value.has_value());
        return value;
    }
    record.countOutcome(false);
    return std::nullopt;
}
