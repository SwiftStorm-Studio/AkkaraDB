/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/AkkEngineWrite.cpp
#include "akk/engine/detail/AkkEngineImpl.hpp"

namespace akkaradb::engine {
    void detail::ProtocolBulkWriter::put(AkkEngine& engine, std::span<const BulkPutEntry> entries) {
        engine.applyProtocolBulk(entries);
    }

    bool detail::ProtocolBulkWriter::supportsAtomicPut(const AkkEngine& engine) noexcept { return engine.supportsAtomicPut(); }

    void detail::ProtocolBulkWriter::putAtomic(AkkEngine& engine, std::span<const BulkPutEntry> entries) {
        engine.applyAtomicPut(entries);
    }

    bool AkkEngine::Impl::supportsAtomicPut() const noexcept {
        return !opts.components.clusterEnabled && !opts.components.versionLogEnabled &&
            opts.runtime.writeVisibility == AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER &&
            (opts.components.walEnabled
                ? opts.runtime.recoverWal && opts.wal.syncPolicy != wal::WalSyncPolicy::NEVER
                : !opts.components.sstEnabled && !opts.components.blobEnabled);
    }

    void AkkEngine::Impl::applyAtomicPut(std::span<const detail::BulkPutEntry> entries) {
        OperationGuard operation{*this};
        if (!supportsAtomicPut()) { throw std::logic_error("AkkEngine: atomic put group is unavailable for these storage options"); }
        if (entries.empty()) { return; }
        // A group has one sequence. Only its first value (the primary row) can
        // consume that sequence as a Blob ID.
        validatePutRecord(entries.front().key.size(), entries.front().value.size());
        for (const auto& [key, value] : entries.subspan(1)) { validateStoredRecord(key.size(), value.size()); }
        for (size_t i = 1; i < entries.size(); ++i) {
            for (size_t j = 0; j < i; ++j) {
                if (std::ranges::equal(entries[i].key, entries[j].key)) {
                    throw std::invalid_argument("AkkEngine: duplicate key in atomic put group");
                }
            }
        }
        std::shared_lock epochLock{mutationEpochMu};
        applyWriteBackpressure();
        SequenceReservation reservation{*this, 1};
        const auto seq = reservation.current();
        if (seq == abortWriteTestSeq) { throw std::runtime_error("AkkEngine: injected write abort before storage"); }
        uint8_t firstFlags = MemHdr16::FLAG_NORMAL;
        auto firstValue = entries.front().value;
        std::vector<uint8_t> externalized;
        if (externalizesValue(firstValue.size())) {
            externalized = externalizeReserved(reservation, firstValue, firstFlags);
            firstValue = externalized;
        }
        if (walWriter) {
            reservation.beginRangeEffects();
            if (entries.size() == 1) {
                walWriter->append(entries.front().key, firstValue, seq, firstFlags, 0, wal::WalAppendAck::SYNCED);
            } else {
                for (size_t i = 0; i < entries.size(); ++i) {
                    const auto value = i == 0 ? firstValue : entries[i].value;
                    const auto flags = i == 0 ? firstFlags : MemHdr16::FLAG_NORMAL;
                    walWriter->append(entries[i].key, value, seq,
                        flags | wal::WAL_FLAG_SNAPSHOT_RECORD | wal::WAL_FLAG_ATOMIC_PUT, 0, wal::WalAppendAck::SYNCED);
                }
                crashAtTestPoint("packed.insert.before_wal_commit");
                appendSnapshotWalCommit(seq, entries.size(), computeKeyFp64(entries.front().key));
                crashAtTestPoint("packed.insert.after_wal_commit");
            }
        }
        reservation.beginRangeEffects();
        for (size_t i = 0; i < entries.size(); ++i) {
            const auto value = i == 0 ? firstValue : entries[i].value;
            const auto flags = i == 0 ? firstFlags : MemHdr16::FLAG_NORMAL;
            memtable->put(entries[i].key, value, seq, flags);
            noteTransactionMutation(entries[i].key);
            if (walWriter && entries.size() > 1) { crashAtTestPoint("packed.insert.after_apply_record"); }
        }
        putsTotal.fetch_add(entries.size(), std::memory_order_relaxed);
        if ((firstFlags & MemHdr16::FLAG_BLOB) != 0) { blobPutsTotal.fetch_add(1, std::memory_order_relaxed); }
        reservation.commit(false);
        epochLock.unlock();
        waitForAtomicPutVisibility(seq);
    }

    void AkkEngine::Impl::put(std::span<const uint8_t> key, std::span<const uint8_t> value) {
        PointWriteAdmission operation{*this};
        if (clusterRuntime && opts.cluster.runtime.requests.enabled) {
            const auto id = newRequestId();
            const auto result = putWithRequest(id, key, value);
            if (result.status != cluster::ClusterRequestStatus::APPLIED) {
                throw cluster::ClusterRoutingError(
                    cluster::ClusterRoutingCode::OUTCOME_UNKNOWN,
                    {},
                    "AkkEngine: request is pending or expired; query the original ID before considering another write",
                    id
                );
            }
            return;
        }
        if (clusterRuntime) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        if (tryForwardPoint(cluster::ForwardOperation::PUT, key, value)) { return; }
        std::shared_lock epochLock{mutationEpochMu};
        writeCoordinator->put(key, value);
    }

    void AkkEngine::Impl::putHinted(std::span<const uint8_t> key, std::span<const uint8_t> value, uint64_t fp64, uint64_t miniKey) {
        PointWriteAdmission operation{*this};
        if (clusterRuntime && opts.cluster.runtime.requests.enabled) {
            const auto id = newRequestId();
            const auto result = putWithRequest(id, key, value);
            if (result.status != cluster::ClusterRequestStatus::APPLIED) {
                throw cluster::ClusterRoutingError(
                    cluster::ClusterRoutingCode::OUTCOME_UNKNOWN,
                    {},
                    "AkkEngine: request is pending or expired; query the original ID before considering another write",
                    id
                );
            }
            return;
        }
        if (clusterRuntime) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        if (tryForwardPoint(cluster::ForwardOperation::PUT, key, value)) { return; }
        std::shared_lock epochLock{mutationEpochMu};
        writeCoordinator->putHinted(key, value, fp64, miniKey);
    }

    void AkkEngine::Impl::applyProtocolBulk(std::span<const detail::BulkPutEntry> entries) {
        OperationGuard operation{*this};
        if (entries.empty()) {
            throwIfBackgroundFailed();
            return;
        }
        if (clusterRuntime) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        if (clusterRuntime && std::ranges::any_of(
            entries,
            [&](const detail::BulkPutEntry& entry) { return !clusterRuntime->ownsWriteKey(entry.key); }
        )) {
            if (const auto target = resolveForwardEntries(entries, true)) {
                size_t payloadSize = cluster::FORWARD_REQUEST_BASE_SIZE;
                if (entries.size() > 65536) { throw cluster::ClusterRoutingError(cluster::ClusterRoutingCode::PAYLOAD_TOO_LARGE, *target); }
                for (const auto& entry : entries) {
                    if (entry.key.size() > cluster::MAX_FORWARD_PAYLOAD || entry.value.size() > cluster::MAX_FORWARD_PAYLOAD) {
                        throw cluster::ClusterRoutingError(cluster::ClusterRoutingCode::PAYLOAD_TOO_LARGE, *target);
                    }
                    payloadSize += 8 + entry.key.size() + entry.value.size();
                    if (payloadSize > cluster::MAX_FORWARD_PAYLOAD) {
                        throw cluster::ClusterRoutingError(cluster::ClusterRoutingCode::PAYLOAD_TOO_LARGE, *target);
                    }
                }
                cluster::ForwardRequest request;
                request.operation = cluster::ForwardOperation::PUT_BATCH;
                request.entries.reserve(entries.size());
                for (const auto& entry : entries) {
                    request.entries.push_back({{entry.key.begin(), entry.key.end()}, {entry.value.begin(), entry.value.end()}});
                }
                if (tryForward(std::move(request))) { return; }
            }
        }
        std::shared_lock epochLock{mutationEpochMu};
        writeCoordinator->putBatch(entries);
    }

    void AkkEngine::Impl::remove(std::span<const uint8_t> key) {
        PointWriteAdmission operation{*this};
        if (clusterRuntime && opts.cluster.runtime.requests.enabled) {
            const auto id = newRequestId();
            const auto result = removeWithRequest(id, key);
            if (result.status != cluster::ClusterRequestStatus::APPLIED) {
                throw cluster::ClusterRoutingError(
                    cluster::ClusterRoutingCode::OUTCOME_UNKNOWN,
                    {},
                    "AkkEngine: request is pending or expired; query the original ID before considering another write",
                    id
                );
            }
            return;
        }
        if (clusterRuntime) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        if (tryForwardPoint(cluster::ForwardOperation::REMOVE, key)) { return; }
        std::shared_lock epochLock{mutationEpochMu};
        writeCoordinator->remove(key);
    }

    void AkkEngine::Impl::removeHinted(std::span<const uint8_t> key, uint64_t fp64, uint64_t miniKey) {
        PointWriteAdmission operation{*this};
        if (clusterRuntime && opts.cluster.runtime.requests.enabled) {
            const auto id = newRequestId();
            const auto result = removeWithRequest(id, key);
            if (result.status != cluster::ClusterRequestStatus::APPLIED) {
                throw cluster::ClusterRoutingError(
                    cluster::ClusterRoutingCode::OUTCOME_UNKNOWN,
                    {},
                    "AkkEngine: request is pending or expired; query the original ID before considering another write",
                    id
                );
            }
            return;
        }
        if (clusterRuntime) { throwIfBackgroundFailed(); }
        waitForVersionLogRecovery();
        if (tryForwardPoint(cluster::ForwardOperation::REMOVE, key)) { return; }
        std::shared_lock epochLock{mutationEpochMu};
        writeCoordinator->removeHinted(key, fp64, miniKey);
    }
}
