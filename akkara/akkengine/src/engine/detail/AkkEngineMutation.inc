/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEngineMutation.inc
// Included inside AkkEngine::Impl by AkkEngineImpl.hpp.
[[nodiscard]] static bool fitsStoredRecord(size_t keySize, size_t storedSize) noexcept {
    return keySize <= UINT16_MAX && storedSize <= UINT16_MAX - keySize;
}

[[noreturn]] static void rejectOversizedStoredRecord() {
    throw std::length_error("AkkEngine: key and stored value exceed the 65535-byte storage limit");
}

static void validateStoredRecord(size_t keySize, size_t storedSize) {
    if (!fitsStoredRecord(keySize, storedSize)) { rejectOversizedStoredRecord(); }
}

[[nodiscard]] bool externalizesValue(size_t valueSize) const noexcept {
    return blobManager && valueSize >= blobManager->threshold();
}

void validatePutRecord(size_t keySize, size_t valueSize) const {
    validateStoredRecord(keySize, externalizesValue(valueSize) ? blob::BLOB_REF_SIZE : valueSize);
}

[[nodiscard]] size_t validPutPrefix(std::span<const BatchPutEntry> entries) const {
    size_t count = 0;
    for (const auto& [key, value] : entries) {
        if (!fitsStoredRecord(key.size(), externalizesValue(value.size()) ? blob::BLOB_REF_SIZE : value.size())) { break; }
        ++count;
    }
    return count;
}

[[nodiscard]] std::vector<uint8_t> externalizeReserved(
    SequenceReservation& reservation, std::span<const uint8_t> value, uint8_t& flags
) {
    if (externalizesValue(value.size())) {
        if (reservation.current() >= LOCAL_BLOB_ID_LIMIT) {
            throw std::overflow_error("AkkEngine: local Blob sequence is outside encodable range");
        }
        reservation.beginPersistentEffects();
    }
    return maybeExternalize(reservation.current(), value, flags);
}

void appendAll(
    SequenceReservation& reservation,
    std::span<const uint8_t> key,
    std::span<const uint8_t> storedValue,
    uint8_t flags,
    uint64_t sourceNodeId,
    uint64_t precomputedFp64 = 0,
    uint64_t precomputedMiniKey = 0,
    uint8_t versionLogFlags = 0xFF,
    bool knownContiguousCommit = false,
    uint64_t timestampNs = 0,
    const LocalRequestApplication* request = nullptr
) {
    const uint64_t seq = reservation.current();
    throwIfBackgroundFailed();
    if (localRequestRecoveryRequired) { throw std::runtime_error("Local request: reopen is required after interrupted publication"); }
    waitForVersionLogRecovery();
    memtable->throwIfFlushFailed();
    if (seq == abortWriteTestSeq && reservation.ownsSequence()) {
        throw std::runtime_error("AkkEngine: injected write abort before storage");
    }
    const uint64_t fp64 = precomputedFp64 != 0 ? precomputedFp64 : computeKeyFp64(key);
    const uint64_t mini = precomputedMiniKey != 0 ? precomputedMiniKey : buildMiniKey(key);
    const bool replayingRaft = clusterConfig.usesDataConsensus() && seq <= snapshotSeq();
    const uint16_t walFlags = flags | (sourceNodeId == vlog::ROLLBACK_NODE ? wal::WAL_FLAG_ROLLBACK : 0);
    bool applyHead = true;
    if (replayingRaft) {
        // A crash can leave later KV heads durable before Raft records
        // completion of the batch. Replay must repair missing history
        // without replacing those heads with earlier mutations.
        const auto head = memtable->getPinned(key, UINT64_MAX);
        if (head && head->view.seq() >= seq) { applyHead = false; }
        if (applyHead && sstManager) {
            const auto diskHead = sstManager->get(key);
            if (diskHead && diskHead->seq >= seq) { applyHead = false; }
        }
    }
    if (request) {
        const auto metadata = localRequestMetadata(*request);
        std::vector<uint8_t> envelope{'A', 'K', 'L', 'A', '1'};
        envelope.append_range(metadata);
        envelope.append_range(storedValue);
        if (envelope.size() + key.size() + wal::WalEntryHeader::SIZE > 64ull * 1024 * 1024) {
            throw std::invalid_argument("Local request: mutation exceeds WAL recovery record limit");
        }
        reservation.beginEffects();
        reserveLocalRequest(*request);
        localRequestRecoveryRequired = true;
        walWriter->append(key, envelope, seq, walFlags | wal::WAL_FLAG_REQUEST_APPLICATION, fp64, wal::WalAppendAck::SYNCED);
        crashAtTestPoint("request.local.after_wal");
        recordLocalRequest(metadata, seq);
        crashAtTestPoint("request.local.after_checkpoint");
    }
    else if (walWriter && applyHead) {
        reservation.beginEffects();
        walWriter->append(key, storedValue, seq, walFlags, fp64, walAckForWriteDurability());
    }
    if (versionLog) {
        const uint8_t defaultVlogFlags = sourceNodeId == vlog::ROLLBACK_NODE ? flags | vlog::VLOG_FLAG_ROLLBACK : flags;
        const uint8_t vlogFlags = versionLogFlags == 0xFF ? defaultVlogFlags : versionLogFlags;
        const auto timestamp = timestampNs == 0 ? nowNs() : timestampNs;
        if (!replayingRaft || !versionLog->containsStoredRecord(key, seq, sourceNodeId, timestamp, vlogFlags)) {
            reservation.beginPersistentEffects();
            versionLog->appendDeferred(key, seq, sourceNodeId, timestamp, vlogFlags, storedValue);
        }
    }

    if (applyHead) {
        reservation.beginEffects();
        if ((flags & MemHdr16::FLAG_TOMBSTONE) != 0) { memtable->remove(key, seq, fp64, mini); }
        else { memtable->put(key, storedValue, seq, flags, fp64, mini); }
        noteTransactionMutation(key);
    }
    if (clusterReplicationMode == cluster::ReplicationMode::PARTITIONED && !clusterConfig.usesDataConsensus()) {
        replicationStorageSeq.store(std::max(replicationStorageSeq.load(std::memory_order_relaxed), seq), std::memory_order_release);
    }
    if (clusterConfig.usesDataConsensus()) {
        publishRaftAppliedSequence(seq);
        reservation.acknowledgePublished();
    }
    else { reservation.commit(knownContiguousCommit); }
    if (request) { localRequestRecoveryRequired = false; }
}

[[nodiscard]] wal::WalAppendAck snapshotCommitWalAck() const noexcept {
    return opts.wal.syncPolicy == wal::WalSyncPolicy::NEVER ? wal::WalAppendAck::WRITTEN : wal::WalAppendAck::SYNCED;
}

void appendSnapshotWalRecord(
    uint64_t seq,
    std::span<const uint8_t> key,
    std::span<const uint8_t> storedValue,
    uint8_t flags,
    uint64_t precomputedFp64
) {
    if (!walWriter) { return; }
    const uint64_t fp64 = precomputedFp64 != 0 ? precomputedFp64 : computeKeyFp64(key);
    walWriter->append(key, storedValue, seq, flags | wal::WAL_FLAG_SNAPSHOT_RECORD, fp64, wal::WalAppendAck::WRITTEN);
}

void appendSnapshotWalCommit(uint64_t seq, uint64_t recordCount, uint64_t routeFp64 = 0) {
    if (!walWriter) { return; }
    static constexpr std::array<uint8_t, 5> COMMIT_KEY = {'A', 'K', 'S', 'C', '1'};
    const std::vector<uint8_t> value = encodeSnapshotCommitValue(recordCount);
    walWriter->append(COMMIT_KEY, value, seq, wal::WAL_FLAG_SNAPSHOT_COMMIT, routeFp64, snapshotCommitWalAck());
}

void applySnapshotRecordMemory(
    uint64_t seq,
    std::span<const uint8_t> key,
    std::span<const uint8_t> storedValue,
    uint8_t flags,
    uint64_t precomputedFp64 = 0,
    uint64_t precomputedMiniKey = 0
) {
    ++querySnapshotGeneration;
    const uint64_t fp64 = precomputedFp64 != 0 ? precomputedFp64 : computeKeyFp64(key);
    const uint64_t mini = precomputedMiniKey != 0 ? precomputedMiniKey : buildMiniKey(key);
    if ((flags & MemHdr16::FLAG_TOMBSTONE) != 0) { memtable->remove(key, seq, fp64, mini); }
    else { memtable->put(key, storedValue, seq, flags, fp64, mini); }
    if (versionLog && !clusterConfig.usesDataConsensus()) {
        versionLog->appendDeferred(key, seq, 0, nowNs(), flags, storedValue);
    }
}

struct PreparedLocalReplicationWrite {
    std::span<const uint8_t> key;
    std::span<const uint8_t> value;
    cluster::ReplOpType op;
    uint64_t fp64;
    uint64_t miniKey;
};

[[nodiscard]] static PreparedLocalReplicationWrite prepareLocalReplicationKey(
    cluster::ReplOpType op,
    std::span<const uint8_t> key,
    std::span<const uint8_t> value,
    uint64_t fp64 = 0,
    uint64_t miniKey = 0
) noexcept {
    return {key, value, op, fp64 != 0 ? fp64 : computeKeyFp64(key), miniKey != 0 ? miniKey : buildMiniKey(key)};
}

[[nodiscard]] std::optional<PreparedLocalReplicationWrite> prepareLocalReplicationWrite(
    cluster::ReplOpType op,
    std::span<const uint8_t> key,
    std::span<const uint8_t> value,
    uint64_t fp64 = 0,
    uint64_t miniKey = 0
) const noexcept {
    const size_t storedSize = op == cluster::ReplOpType::REMOVE ? 0
        : (externalizesValue(value.size()) ? blob::BLOB_REF_SIZE : value.size());
    if (!fitsStoredRecord(key.size(), storedSize)) { return std::nullopt; }
    return prepareLocalReplicationKey(op, key, value, fp64, miniKey);
}

[[nodiscard]] std::vector<PreparedLocalReplicationWrite> prepareLocalReplicationBatch(
    std::span<const BatchPutEntry> entries
) const {
    const auto valid = entries.first(validPutPrefix(entries));
    std::vector<PreparedLocalReplicationWrite> prepared;
    prepared.reserve(valid.size());
    for (const auto& [key, value] : valid) {
        prepared.push_back(prepareLocalReplicationKey(cluster::ReplOpType::PUT, key, value));
    }
    return prepared;
}

[[nodiscard]] AppliedWrite appendLocalReplicationWrite(
    SequenceReservation& reservation,
    const PreparedLocalReplicationWrite& prepared,
    uint64_t sourceNodeId = 0,
    const LocalRequestApplication* request = nullptr
) {
    AppliedWrite write;
    write.seq = reservation.current();
    write.key = prepared.key;
    write.op = prepared.op;
    write.sourceNodeId = sourceNodeId == 0 ? nodeId : sourceNodeId;
    if (write.op == cluster::ReplOpType::REMOVE) {
        write.flags = MemHdr16::FLAG_TOMBSTONE;
        removesTotal.fetch_add(1, std::memory_order_relaxed);
    }
    else {
        write.stored = externalizeReserved(reservation, prepared.value, write.flags);
        putsTotal.fetch_add(1, std::memory_order_relaxed);
        if ((write.flags & MemHdr16::FLAG_BLOB) != 0) { blobPutsTotal.fetch_add(1, std::memory_order_relaxed); }
    }
    appendAll(reservation, write.key, write.stored, write.flags, write.sourceNodeId, prepared.fp64, prepared.miniKey, 0xFF, false, 0, request);
    return write;
}

[[nodiscard]] AppliedWrite applyLocalReplicationWrite(
    const std::optional<PreparedLocalReplicationWrite>& prepared,
    uint64_t sourceNodeId = 0,
    const LocalRequestApplication* request = nullptr
) {
    // Report validation errors under ordered admission to preserve the
    // ownership checks and outcome classification of the original write.
    if (!prepared) { rejectOversizedStoredRecord(); }
    applyWriteBackpressure();
    std::lock_guard lock(writeMu);
    SequenceReservation reservation{*this, 1};
    return appendLocalReplicationWrite(reservation, *prepared, sourceNodeId, request);
}

void applyLocalPutUnreplicated(
    std::span<const uint8_t> key,
    std::span<const uint8_t> value,
    uint64_t fp64 = 0,
    uint64_t miniKey = 0,
    uint64_t sourceNodeId = 0
) {
    const bool externalize = externalizesValue(value.size());
    validateStoredRecord(key.size(), externalize ? blob::BLOB_REF_SIZE : value.size());
    const uint64_t writeSourceNodeId = sourceNodeId == 0 ? nodeId : sourceNodeId;
    applyWriteBackpressure();
    const uint64_t resolvedFp64 = fp64 != 0 ? fp64 : computeKeyFp64(key);
    const uint64_t resolvedMiniKey = miniKey != 0 ? miniKey : buildMiniKey(key);
    auto keyLock = lockKeyWriteStripe(resolvedFp64, key.size());
    SequenceReservation reservation{*this, 1};
    putsTotal.fetch_add(1, std::memory_order_relaxed);
    if (externalize) {
        uint8_t flags = MemHdr16::FLAG_NORMAL;
        auto stored = externalizeReserved(reservation, value, flags);
        blobPutsTotal.fetch_add(1, std::memory_order_relaxed);
        appendAll(reservation, key, stored, flags, writeSourceNodeId, resolvedFp64, resolvedMiniKey);
    }
    else {
        appendAll(reservation, key, value, MemHdr16::FLAG_NORMAL, writeSourceNodeId, resolvedFp64, resolvedMiniKey);
    }
}

[[nodiscard]] std::vector<AppliedWrite> applyLocalReplicationBatch(
    std::span<const PreparedLocalReplicationWrite> prepared, size_t entryCount
) {
    std::vector<AppliedWrite> writes;
    writes.reserve(prepared.size());
    if (!prepared.empty()) { applyWriteBackpressure(); }

    std::lock_guard lock(writeMu);
    SequenceReservation reservation{*this, prepared.size()};
    for (const auto& write : prepared) {
        writes.push_back(appendLocalReplicationWrite(reservation, write));
    }
    if (prepared.size() != entryCount) { rejectOversizedStoredRecord(); }
    return writes;
}

void applyLocalPutBatchUnreplicated(std::span<const BatchPutEntry> entries) {
    const size_t prefix = validPutPrefix(entries);
    const auto valid = entries.first(prefix);
    if (!valid.empty()) { applyWriteBackpressure(); }
    const auto keyLocks = lockKeyWriteStripes(valid);
    SequenceReservation reservation{*this, valid.size()};
    for (const auto& [key, value] : valid) {
        putsTotal.fetch_add(1, std::memory_order_relaxed);
        if (externalizesValue(value.size())) {
            uint8_t flags = MemHdr16::FLAG_NORMAL;
            auto stored = externalizeReserved(reservation, value, flags);
            blobPutsTotal.fetch_add(1, std::memory_order_relaxed);
            appendAll(reservation, key, stored, flags, nodeId);
        }
        else {
            appendAll(reservation, key, value, MemHdr16::FLAG_NORMAL, nodeId);
        }
    }
    if (prefix != entries.size()) { validatePutRecord(entries[prefix].key.size(), entries[prefix].value.size()); }
}

void applyLocalRemoveUnreplicated(std::span<const uint8_t> key, uint64_t fp64 = 0, uint64_t miniKey = 0, uint64_t sourceNodeId = 0) {
    validateStoredRecord(key.size(), 0);
    const uint64_t writeSourceNodeId = sourceNodeId == 0 ? nodeId : sourceNodeId;
    applyWriteBackpressure();
    const uint64_t resolvedFp64 = fp64 != 0 ? fp64 : computeKeyFp64(key);
    const uint64_t resolvedMiniKey = miniKey != 0 ? miniKey : buildMiniKey(key);
    auto keyLock = lockKeyWriteStripe(resolvedFp64, key.size());
    SequenceReservation reservation{*this, 1};
    removesTotal.fetch_add(1, std::memory_order_relaxed);
    appendAll(reservation, key, {}, MemHdr16::FLAG_TOMBSTONE, writeSourceNodeId, resolvedFp64, resolvedMiniKey);
}

void replicateCommitted(const AppliedWrite& write) {
    if (clusterRuntime) { clusterRuntime->shipEntry(write.seq, write.op, write.key, write.stored, write.flags, write.sourceNodeId); }
}

[[nodiscard]] bool strictPrimaryAckFailWrite() const noexcept { return primaryAckTimeoutAction == cluster::AckTimeoutAction::FAIL_WRITE; }

void recordCommittedRaftMutationStats(cluster::ReplOpType op, uint8_t recordFlags) {
    const uint8_t flags = op == cluster::ReplOpType::REMOVE ? recordFlags | MemHdr16::FLAG_TOMBSTONE : recordFlags;
    if (op == cluster::ReplOpType::REMOVE) { removesTotal.fetch_add(1, std::memory_order_relaxed); }
    else {
        putsTotal.fetch_add(1, std::memory_order_relaxed);
        if ((flags & MemHdr16::FLAG_BLOB) != 0) { blobPutsTotal.fetch_add(1, std::memory_order_relaxed); }
    }
}

void forceClusterLocalDurable() {
    if (walWriter) { walWriter->forceSync(); }
    if (versionLog) { versionLog->forceSync(); }
}

void applyReplicaRecord(
    uint64_t seq,
    cluster::ReplOpType op,
    std::span<const uint8_t> key,
    std::span<const uint8_t> value,
    uint8_t recordFlags,
    uint64_t sourceNodeId,
    uint64_t timestampNs
) {
    validateStoredRecord(key.size(), value.size());
    std::lock_guard lock(writeMu);
    uint8_t flags = recordFlags;
    if (op == cluster::ReplOpType::REMOVE) { flags |= MemHdr16::FLAG_TOMBSTONE; }
    const uint8_t vlogFlags = sourceNodeId == vlog::ROLLBACK_NODE ? flags | vlog::VLOG_FLAG_ROLLBACK : flags;
    const bool partitionedRemote = (clusterReplicationMode == cluster::ReplicationMode::PARTITIONED || clusterReplicationMode ==
        cluster::ReplicationMode::STRIPE) && sourceNodeId != 0 && sourceNodeId != nodeId;
    if (clusterReplicationMode == cluster::ReplicationMode::STRIPE) {
        if (!isStripeInternalKey(key) || key[4] != 'S') { throw std::runtime_error("AkkEngine: invalid remote STRIPE key"); }
        size_t cursor = 6;
        uint64_t generation = 0;
        uint16_t index = 0;
        uint32_t keyLength = 0;
        if (!pullU64(key, cursor, generation) || !pullU16(key, cursor, index) || !pullU32(key, cursor, keyLength) || keyLength != key.size() -
            cursor) { throw std::runtime_error("AkkEngine: invalid remote STRIPE shard key"); }
        const auto accepts = [&](const cluster::ClusterConfig& placement) {
            const uint64_t originalOwner = stripeOwnerFor(placement, key.subspan(cursor));
            const bool fromOwner = sourceNodeId == originalOwner;
            const bool fromFailover = placement.isStripeFailoverNode(sourceNodeId);
            const auto ownerIds = stripeNodeIdsFor(placement, key.subspan(cursor));
            const uint8_t copiesPerShard = placement.stripe().copiesPerShard;
            const auto targetsShard = [&](const std::vector<uint64_t>& placements) {
                if (index >= placement.stripe().totalShards()) { return false; }
                const size_t firstPlacement = index * copiesPerShard;
                return std::ranges::any_of(
                    std::span<const uint64_t>{placements}.subspan(firstPlacement, copiesPerShard),
                    [&](uint64_t targetNodeId) { return targetNodeId == nodeId; }
                );
            };
            const bool ownerTarget = targetsShard(ownerIds);
            const bool hotSpareTarget = copiesPerShard == 2 && placement.isStripeFailoverNode(nodeId);
            bool failoverTarget = false;
            if (fromFailover && !fromOwner) {
                const auto failoverIds = stripeNodeIdsFor(placement, key.subspan(cursor), originalOwner, sourceNodeId);
                failoverTarget = targetsShard(failoverIds);
            }
            return (fromOwner || fromFailover) && (!fromOwner || ownerTarget || hotSpareTarget) && (!fromFailover || ownerTarget || failoverTarget
                || hotSpareTarget);
        };
        bool accepted = accepts(currentPlacement());
        if (!accepted && clusterRuntime) {
            const auto state = clusterRuntime->placementState(false);
            if (state.pendingGeneration != 0) { accepted = accepts(cluster::ClusterConfig::decode(state.pendingConfig)); }
        }
        if (!accepted) { throw std::runtime_error("AkkEngine: remote STRIPE write is not from its owner or targets the wrong shard"); }
    }
    const bool allocatedLocally = clusterReplicationMode == cluster::ReplicationMode::STRIPE || partitionedRemote;
    SequenceReservation reservation{*this, allocatedLocally ? 1u : 0u, seq};
    const uint64_t storageSeq = reservation.current();
    appendAll(reservation, key, value, flags, sourceNodeId, 0, 0, vlogFlags, false, timestampNs);
    memtable->advanceSeq(storageSeq);
}
