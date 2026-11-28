/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEnginePointAccess.inc
// Included inside AkkEngine::Impl by AkkEngineImpl.hpp.
void requireOwnsWriteBatch(std::span<const BatchPutEntry> entries) const { for (const auto& entry : entries) { requireOwnsWriteKey(entry.key); } }

template <bool BatchStats = false>
[[nodiscard]] bool getIntoInternal(
    std::span<const uint8_t> key,
    std::vector<uint8_t>& out,
    const StoredReadSnapshot* snapshot = nullptr,
    const memtable::MemTable::PointReadShard* route = nullptr,
    memtable::MemTable::PointReadStats* batchStats = nullptr
) {
    if (usesPartitionRaft()) {
        auto* child = localPartition(key);
        return child && child->impl_->getIntoInternal(key, out);
    }
    throwIfBackgroundFailed();
    if (!snapshot) { waitForKeySequenceReadVisibility(); }
    auto transactionRead = distributedReadAdmission(key, {}, true);
    auto blobReadPin = !snapshot && blobManager ? blobManager->pinReads() : blob::BlobManager::ReadPin{};
    if constexpr (BatchStats) { ++batchStats->total; }
    const auto record = readStoredPoint(key, std::nullopt, snapshot,
        BatchStats ? PointReadCounting::NONE : PointReadCounting::TOTAL_AND_OUTCOME, route);
    const auto countOutcome = [&](bool found) noexcept {
        if constexpr (BatchStats) {
            ++(found ? (record.disk ? batchStats->sstHit : batchStats->memtableHit) : batchStats->miss);
        } else {
            record.countOutcome(found);
        }
    };
    if (record && !record.view().isTombstone()) {
        promoteStoredPoint(record);
        const auto view = record.view();
        if ((view.flags() & MemHdr16::FLAG_BLOB) != 0) {
            auto value = resolveValue(view.flags(), view.value());
            if (!value) { countOutcome(false); return false; }
            out = std::move(*value);
        } else {
            out.assign_range(view.value());
        }
        countOutcome(true);
        return true;
    }
    countOutcome(false);
    return false;
}

[[nodiscard]] bool getIntoArenaInternal(std::span<const uint8_t> key, BufferArena& arena, std::span<const uint8_t>& out, bool countStats) {
    if (usesPartitionRaft()) {
        auto* child = localPartition(key);
        out = {};
        return child && child->impl_->getIntoArenaInternal(key, arena, out, countStats);
    }
    throwIfBackgroundFailed();
    waitForKeySequenceReadVisibility();
    out = {};
    if (blobManager) {
        auto value = getValueInternal(key, countStats);
        if (!value) { return false; }
        out = copySpanToArena(*value, arena);
        return true;
    }

    auto transactionRead = distributedReadAdmission(key, {}, true);
    const auto record = readStoredPoint(key, std::nullopt, nullptr,
        countStats ? PointReadCounting::TOTAL_AND_OUTCOME : PointReadCounting::OUTCOME);
    if (record && !record.view().isTombstone()) {
        promoteStoredPoint(record);
        out = copySpanToArena(record.view().value(), arena);
        record.countOutcome(true);
        return true;
    }
    record.countOutcome(false);
    return false;
}

[[nodiscard]] bool canRunBlobGc() const noexcept {
    return blobManager != nullptr && versionLog == nullptr && !transactionJournalPending.load(std::memory_order_acquire);
}

void waitForVersionLogRecovery() const { if (versionLog) { versionLog->waitUntilReady(); } }
