/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/detail/PTMutation.hpp
#pragma once

/**
 * Insert or replace a row using the primary key stored in the entity.
 * A replacement reuses the RowId and maintains the indexes and rules configured on this handle.
 */
void put(const Entity& entity) {
    detail::TableTransactionContext::MutationScope mutation{engine_};
    trackTableMutation();
    if (distributedIndexed_) { mutateDistributedRow(entity.*PrimaryKeyPtr, &entity); return; }
    const query::detail::QueryReadContext::Scope liveRefs{query::detail::QueryReadContext::Scope::Suspend{}};
    const bool grouped = canGroupRowInsert();
    QueryIndexWrite indexWrite{*this, grouped};
    resetTempBuffers();
    Entity workingEntity = entity;
    const PK& pk = entity.*PrimaryKeyPtr;
    // Hooks and foreign-key actions can re-enter another row or table.
    std::unique_lock<std::mutex> rowLock;
    if (grouped) {
        makePkKey(pk, pkKeyBuffer_);
        const auto stripe = computeKeyFp64(pkKeyBuffer_) & (detail::PackedTableWriters::stripeCount - 1);
        rowLock = std::unique_lock{writers_->stripes[stripe]};
    }
    const auto existingRowId = rowIdOf(pk);
    makePkKey(pk, pkKeyBuffer_);
    std::vector<uint8_t> pkKeyCopy{pkKeyBuffer_.begin(), pkKeyBuffer_.end()};
    std::optional<Entity> oldEntity;

    if (!indexes_.empty() || !prefixIndexes_.empty() || !updateFieldHooks_.empty()) {
        std::span<const uint8_t> oldBytes;
        if (readTableBytes(pkKeyBuffer_, *tempArena_, oldBytes)) {
            oldEntity = binpack::BinPack::decode<Entity>(oldBytes);
            attachRefBindings(*oldEntity);
            sealImmutableFields(*oldEntity);
        }
    }
    else if (existingRowId && (hasImmutableFields<Entity>() || !restrictUpdates_.empty() ||
                              !cascadeUpdates_.empty() || !setNullUpdates_.empty())) {
        oldEntity = get(pk);
    }

    if (oldEntity) {
        runUpdateFieldHooks(*oldEntity, workingEntity, pk);
        ensureImmutableFieldsUnchanged(*oldEntity, workingEntity);
        runRestrictUpdates(*oldEntity, workingEntity);
        runCascadeUpdates(*oldEntity, workingEntity, true);
    }
    attachRefBindings(workingEntity);
    flushDirtyRefs(workingEntity);
    validateForeignKeys(workingEntity);
    valueBuffer_.clear();
    valueBuffer_.reserve(binpack::BinPack::estimateSize(workingEntity));
    binpack::BinPack::encodeInto(workingEntity, valueBuffer_);

    if (grouped && !existingRowId && !oldEntity) {
        putNewRowAtomically(workingEntity, pkKeyCopy);
        sealImmutableFields(workingEntity);
        return;
    }

    const auto indexChanges = oldEntity ? collectIndexChanges(*oldEntity, workingEntity, pkKeyCopy) : std::vector<IndexChange>{};
    if (grouped && oldEntity && existingRowId && hasAdvancedIndex()) {
        auto tx = engine_->begin({engine::TransactionIsolation::SNAPSHOT_ISOLATION});
        for (const auto& change : indexChanges) {
            if (!change.oldKey.empty()) { tx.remove(change.oldKey); }
            if (!change.newKey.empty()) { tx.put(change.newKey, {}); }
        }
        tx.put(pkKeyCopy, valueBuffer_);
        tx.commit();
        sealImmutableFields(workingEntity);
        return;
    }
    for (const auto& change : indexChanges) {
        if (!change.oldKey.empty()) { removeHinted(change.oldKey); }
    }
    putHinted(pkKeyCopy, valueBuffer_);
    if (existingRowId) {
        ensureExistingRowIdMapping(pk, *existingRowId, std::span<const uint8_t>{pkKeyCopy}.subspan(pkPrefix_.size()));
    }
    else { writeRowIdMapping(pk, allocateRowId()); }
    if (oldEntity) {
        for (const auto& change : indexChanges) {
            if (!change.newKey.empty()) { putHinted(change.newKey, {}); }
        }
        runSetNullUpdates(*oldEntity, workingEntity);
        runCascadeUpdates(*oldEntity, workingEntity);
    }
    else {
        writeIndexEntries(workingEntity, pkKeyCopy);
        writePrefixIndexEntries(workingEntity, pkKeyCopy);
    }
    sealImmutableFields(workingEntity);
}

/** Read an owning entity by primary key, or return an empty optional when absent. */
[[nodiscard]] std::optional<Entity> get(const PK& pk) const {
    Entity out{};
    if (!getInto(pk, out)) { return std::nullopt; }
    return out;
}

/**
 * Read and decode into a caller-provided entity.
 * @return True on successful decoding, false if the key is absent or the decoder reports failure.
 */
[[nodiscard]] bool getInto(const PK& pk, Entity& out) const {
    resetTempBuffers();
    makePkKey(pk, pkKeyBuffer_);
    std::span<const uint8_t> bytes;
    if (!readTableBytes(pkKeyBuffer_, *tempArena_, bytes)) { return false; }
    const bool decoded = binpack::BinPack::decodeInto<Entity>(bytes, out);
    if (decoded) {
        attachRefBindings(out);
        sealImmutableFields(out);
    }
    return decoded;
}

/** Look up the stable RowId associated with a primary key, if present. */
[[nodiscard]] std::optional<StableRowId> rowIdOf(const PK& pk) const {
    resetTempBuffers();
    makePkToRowIdKey(pk, pkKeyBuffer_);
    std::span<const uint8_t> bytes;
    if (!readTableBytes(pkKeyBuffer_, *tempArena_, bytes)) { return std::nullopt; }
    return decodeRowId(bytes);
}

/** Resolve a RowId to its current primary key, if present. */
[[nodiscard]] std::optional<PK> primaryKeyOf(StableRowId rowId) const {
    resetTempBuffers();
    makeRowIdToPkKey(rowId, pkKeyBuffer_);
    std::span<const uint8_t> bytes;
    if (!readTableBytes(pkKeyBuffer_, *tempArena_, bytes)) { return std::nullopt; }
    return decodePrimaryKeyBytes(bytes);
}

/** Read an entity through its current RowId mapping. */
[[nodiscard]] std::optional<Entity> getByRowId(StableRowId rowId) const {
    Entity out{};
    if (!getIntoByRowId(rowId, out)) { return std::nullopt; }
    return out;
}

/** Decode a row into existing storage through its RowId mapping. */
[[nodiscard]] bool getIntoByRowId(StableRowId rowId, Entity& out) const {
    const auto pk = primaryKeyOf(rowId);
    if (!pk) { return false; }
    return getInto(*pk, out);
}

/** Remove a row by primary key and apply the configured index and foreign-key actions. */
void remove(const PK& pk) {
    detail::TableTransactionContext::MutationScope mutation{engine_};
    trackTableMutation();
    if (distributedIndexed_) { mutateDistributedRow(pk, nullptr); return; }
    const query::detail::QueryReadContext::Scope liveRefs{query::detail::QueryReadContext::Scope::Suspend{}};
    const bool grouped = canGroupIndexDelete();
    QueryIndexWrite indexWrite{*this, grouped};
    resetTempBuffers();
    std::unique_lock<std::mutex> rowLock;
    if (grouped) {
        makePkKey(pk, pkKeyBuffer_);
        const auto stripe = computeKeyFp64(pkKeyBuffer_) & (detail::PackedTableWriters::stripeCount - 1);
        rowLock = std::unique_lock{writers_->stripes[stripe]};
    }
    const auto stableRowId = rowIdOf(pk);
    makePkKey(pk, pkKeyBuffer_);
    std::vector<uint8_t> pkKeyCopy{pkKeyBuffer_.begin(), pkKeyBuffer_.end()};

    std::optional<Entity> oldEntity;
    if (!indexes_.empty() || !prefixIndexes_.empty() || !cascadeDeletes_.empty() || !restrictDeletes_.empty() || !setNullDeletes_.empty()) {
        std::span<const uint8_t> oldBytes;
        if (readTableBytes(pkKeyCopy, *tempArena_, oldBytes)) { oldEntity = binpack::BinPack::decode<Entity>(oldBytes); }
    }

    if (oldEntity) { runRestrictDeletes(*oldEntity); }
    if (oldEntity) { runSetNullDeletes(*oldEntity); }
    if (oldEntity) { runCascadeDeletes(*oldEntity); }
    if (grouped && hasAdvancedIndex()) {
        auto tx = engine_->begin({engine::TransactionIsolation::SNAPSHOT_ISOLATION});
        if (oldEntity) {
            removeIndexEntries(*oldEntity, pkKeyCopy, &tx);
            removePrefixIndexEntries(*oldEntity, pkKeyCopy, &tx);
        }
        tx.remove(pkKeyCopy);
        if (stableRowId) {
            makePkToRowIdKey(pk, pkKeyBuffer_);
            tx.remove(pkKeyBuffer_);
            makeRowIdToPkKey(*stableRowId, pkKeyBuffer_);
            tx.remove(pkKeyBuffer_);
        }
        tx.commit();
        return;
    }
    if (oldEntity && !indexes_.empty()) { removeIndexEntries(*oldEntity, pkKeyCopy); }
    if (oldEntity && !prefixIndexes_.empty()) { removePrefixIndexEntries(*oldEntity, pkKeyCopy); }
    removeHinted(pkKeyCopy);
    if (stableRowId) { removeRowIdMapping(pk, *stableRowId); }
}

/** Test primary-key presence without decoding the row. */
[[nodiscard]] bool exists(const PK& pk) const {
    resetTempBuffers();
    makePkKey(pk, pkKeyBuffer_);
    if (auto* tx = tableTransaction()) { return tx->exists(pkKeyBuffer_); }
    return engine_->exists(pkKeyBuffer_);
}

/**
 * Read or default-construct the entity, apply the callback, then put the result.
 * Synchronize externally if competing writers can modify the same row between the read and put.
 */
void upsert(const PK& pk, std::function<void(Entity &)> update) {
    detail::TableTransactionContext::MutationScope mutation{engine_};
    const query::detail::QueryReadContext::Scope liveRefs{query::detail::QueryReadContext::Scope::Suspend{}};
    Entity entity = get(pk).value_or(Entity{});
    entity.*PrimaryKeyPtr = pk;
    update(entity);
    put(entity);
}

/**
 * Move a row from the old key to the key in the replacement entity.
 * The move preserves the existing RowId. Passing the same key uses ordinary put semantics.
 */
void updatePrimaryKey(const PK& oldPk, const Entity& entity) {
    detail::TableTransactionContext::MutationScope mutation{engine_};
    trackTableMutation();
    const query::detail::QueryReadContext::Scope liveRefs{query::detail::QueryReadContext::Scope::Suspend{}};
    const PK& newPk = entity.*PrimaryKeyPtr;
    if (oldPk == newPk) {
        put(entity);
        return;
    }
    if (distributedIndexed_) { mutateDistributedRow(newPk, &entity, &oldPk); return; }

    const bool lockRows = canGroupIndexDelete();
    const bool grouped = lockRows && hasAdvancedIndex();
    QueryIndexWrite indexWrite{*this, grouped};
    resetTempBuffers();
    std::unique_lock<std::mutex> sourceLock, destinationLock;
    if (lockRows) {
        makePkKey(oldPk, pkKeyBuffer_);
        const auto source = computeKeyFp64(pkKeyBuffer_) & (detail::PackedTableWriters::stripeCount - 1);
        makePkKey(newPk, pkKeyBuffer_);
        const auto destination = computeKeyFp64(pkKeyBuffer_) & (detail::PackedTableWriters::stripeCount - 1);
        sourceLock = std::unique_lock{writers_->stripes[source], std::defer_lock};
        if (source == destination) { sourceLock.lock(); }
        else {
            destinationLock = std::unique_lock{writers_->stripes[destination], std::defer_lock};
            std::lock(sourceLock, destinationLock);
        }
    }
    const auto stableRowId = rowIdOf(oldPk);
    if (!stableRowId) { throw std::runtime_error("PackedTable::updatePrimaryKey: source entity was not found"); }

    auto oldEntity = get(oldPk);
    if (!oldEntity) { throw std::runtime_error("PackedTable::updatePrimaryKey: source entity was not found"); }
    if (exists(newPk)) { throw std::runtime_error("PackedTable::updatePrimaryKey: destination primary key already exists"); }
    Entity workingEntity = entity;
    runUpdateFieldHooks(*oldEntity, workingEntity, newPk);
    ensureImmutableFieldsUnchanged(*oldEntity, workingEntity);
    runRestrictUpdates(*oldEntity, workingEntity);
    runCascadeUpdates(*oldEntity, workingEntity, true);

    attachRefBindings(workingEntity);
    flushDirtyRefs(workingEntity);
    validateForeignKeys(workingEntity);

    makePkKey(oldPk, pkKeyBuffer_);
    std::vector<uint8_t> oldPkKeyCopy{pkKeyBuffer_.begin(), pkKeyBuffer_.end()};
    valueBuffer_.clear();
    valueBuffer_.reserve(binpack::BinPack::estimateSize(workingEntity));
    binpack::BinPack::encodeInto(workingEntity, valueBuffer_);

    scanStartBuffer_.clear();
    makePkKey(newPk, scanStartBuffer_);
    if (grouped) {
        auto tx = engine_->begin({engine::TransactionIsolation::SNAPSHOT_ISOLATION});
        tx.put(scanStartBuffer_, valueBuffer_);
        writeIndexEntries(workingEntity, scanStartBuffer_, &tx);
        writePrefixIndexEntries(workingEntity, scanStartBuffer_, &tx);
        removeIndexEntries(*oldEntity, oldPkKeyCopy, &tx);
        removePrefixIndexEntries(*oldEntity, oldPkKeyCopy, &tx);
        tx.remove(oldPkKeyCopy);
        makePkToRowIdKey(oldPk, pkKeyBuffer_);
        tx.remove(pkKeyBuffer_);
        makePkToRowIdKey(newPk, pkKeyBuffer_);
        encodeRowIdValue(*stableRowId, valueBuffer_);
        tx.put(pkKeyBuffer_, valueBuffer_);
        makeRowIdToPkKey(*stableRowId, pkKeyBuffer_);
        tx.put(pkKeyBuffer_, std::span<const uint8_t>{scanStartBuffer_}.subspan(pkPrefix_.size()));
        tx.commit();
        sealImmutableFields(workingEntity);
        return;
    }
    putHinted(scanStartBuffer_, valueBuffer_);
    if (!indexes_.empty()) { writeIndexEntries(workingEntity, scanStartBuffer_); }
    if (!prefixIndexes_.empty()) { writePrefixIndexEntries(workingEntity, scanStartBuffer_); }
    rewriteRowIdMapping(oldPk, newPk, *stableRowId);
    if (updateActionsNeedTargetWrite_) {
        runSetNullUpdates(*oldEntity, workingEntity);
        runCascadeUpdates(*oldEntity, workingEntity);
    }
    else {
        runCascadeUpdates(*oldEntity, workingEntity);
        runSetNullUpdates(*oldEntity, workingEntity);
    }
    if (!indexes_.empty()) { removeIndexEntries(*oldEntity, oldPkKeyCopy); }
    if (!prefixIndexes_.empty()) { removePrefixIndexEntries(*oldEntity, oldPkKeyCopy); }
    removeHinted(oldPkKeyCopy);
    sealImmutableFields(workingEntity);
}
