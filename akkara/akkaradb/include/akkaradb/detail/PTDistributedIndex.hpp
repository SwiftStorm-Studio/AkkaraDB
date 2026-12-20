/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

static constexpr std::array<uint8_t, 1> distributedIndexVersion{1};

[[nodiscard]] auto distributedIndexMarker() const {
    return makeMetaPrefix(tableName_, "distributed-index-ready");
}

[[nodiscard]] bool distributedIndexReady(const std::optional<std::vector<uint8_t>>& marker) const {
    return marker && std::ranges::equal(*marker, distributedIndexVersion);
}

[[nodiscard]] std::shared_ptr<query::detail::QueryReadContext> openDistributedIndexRead() const {
    auto read = std::make_shared<query::detail::QueryReadContext>(*engine_);
    read->useTransaction();
    if (!distributedIndexReady(read->get(distributedIndexMarker()))) { return {}; }
    return read;
}

[[nodiscard]] std::shared_ptr<query::detail::QueryReadContext> requireDistributedIndexRead() const {
    auto read = openDistributedIndexRead();
    if (!read) { throw engine::TransactionSnapshotUnavailable("PackedTable: distributed index is unpublished"); }
    return read;
}

void initializeDistributedIndex() {
    detail::TableTransactionContext::requireNoTransaction();
    const auto marker = distributedIndexMarker();
    if (distributedIndexReady(engine_->get(marker))) { return; }
    auto tx = engine_->begin({engine::TransactionIsolation::SERIALIZABLE});
    const auto existing = tx.get(marker);
    if (distributedIndexReady(existing)) { return; }
    core::BufferArena arena;
    auto rows = tx.scan(arena, pkPrefix_, nextKeyPrefix(pkPrefix_));
    if (existing || rows.begin() != rows.end()) {
        throw std::runtime_error("PackedTable: an unpublished distributed table must be imported into a fresh namespace");
    }
    rows = {};
    tx.put(marker, distributedIndexVersion);
    tx.commit();
}

void importDistributedIndex(const PackedTable& source) {
    detail::TableTransactionContext::requireNoTransaction();
    auto tx = engine_->begin({engine::TransactionIsolation::SERIALIZABLE});
    const auto marker = distributedIndexMarker();
    core::BufferArena targetArena, sourceArena;
    {
        auto targetRows = tx.scan(targetArena, pkPrefix_, nextKeyPrefix(pkPrefix_));
        if (tx.get(marker) || targetRows.begin() != targetRows.end()) {
            throw std::invalid_argument("PackedTable: distributed rebuild requires a fresh target");
        }
    }
    auto rows = tx.scan(sourceArena, source.pkPrefix_, nextKeyPrefix(source.pkPrefix_));
    for (const auto& row : rows) {
        if (row.key.size() != source.pkPrefix_.size() + sizeof(PK)) { throw std::runtime_error("PackedTable: invalid source key"); }
        const auto pk = decodePrimaryKeyBytes(row.key.subspan(source.pkPrefix_.size()));
        const auto entity = binpack::BinPack::decode<Entity>(row.value);
        if (entity.*PrimaryKeyPtr != pk) { throw std::runtime_error("PackedTable: source key does not match its row"); }
        resetTempBuffers();
        (void)stageDistributedRow(tx, pk, &entity, nullptr);
        sourceArena.reset();
    }
    rows = {};
    tx.put(marker, distributedIndexVersion);
    tx.commit();
}

[[nodiscard]] std::span<const uint8_t> indexPrimarySuffix(std::span<const uint8_t> key, size_t prefixSize) const {
    if (key.size() <= prefixSize) { return {}; }
    if (!distributedIndexed_) { return key.subspan(prefixSize); }
    const auto primary = engine::cluster::detail::colocatedIndexPrimaryKey(key);
    if (primary.size() <= pkPrefix_.size() || key.size() - primary.size() - 1 != prefixSize ||
        !std::ranges::equal(primary.first(pkPrefix_.size()), pkPrefix_)) {
        throw std::runtime_error("PackedTable: invalid distributed index posting");
    }
    return primary.subspan(pkPrefix_.size());
}

void requireDistributedMutationSchema() const {
    if (!prefixIndexes_.empty() || indexes_.size() != distributedIndexes_.size() || !refFields_.empty() ||
        refBindingLookup_ || !foreignKeys_.empty() || !updateFieldHooks_.empty() || !restrictUpdates_.empty() ||
        !cascadeUpdates_.empty() || !setNullUpdates_.empty() || !restrictDeletes_.empty() ||
        !cascadeDeletes_.empty() || !setNullDeletes_.empty()) {
        throw std::logic_error("PackedTable: distributed indexed tables use a fixed scalar index schema");
    }
}

// Reading the old row through this transaction reserves it before any index
// changes are derived. A concurrent writer cannot publish an older posting.
void mutateDistributedRow(const PK& pk, const Entity* replacement, const PK* movedFrom = nullptr) {
    requireDistributedMutationSchema();
    resetTempBuffers();
    if (auto* tx = tableTransaction()) { (void)stageDistributedRow(*tx, pk, replacement, movedFrom); return; }
    auto tx = engine_->begin({engine::TransactionIsolation::SERIALIZABLE});
    if (!stageDistributedRow(tx, pk, replacement, movedFrom)) { return; }
    tx.commit();
}

bool stageDistributedRow(engine::AkkEngine::Transaction& tx, const PK& pk, const Entity* replacement, const PK* movedFrom) {
    std::vector<uint8_t> destination, source;
    makePkKey(pk, destination);
    makePkKey(movedFrom ? *movedFrom : pk, source);
    const auto previous = tx.get(source);
    if (movedFrom && (!previous || tx.get(destination))) {
        throw std::runtime_error("PackedTable: invalid distributed primary-key move");
    }
    if (!previous && !replacement) { return false; }

    std::vector<uint8_t> forward, reverse;
    makePkToRowIdKey(movedFrom ? *movedFrom : pk, forward);
    const auto rowIdBytes = tx.get(forward);
    if (previous.has_value() != rowIdBytes.has_value()) {
        throw std::runtime_error("PackedTable: inconsistent distributed row-id mapping");
    }

    RowId rowId;
    if (rowIdBytes) { rowId = decodeRowId(*rowIdBytes); }
    else {
        const auto next = tx.get(nextRowIdKey_);
        rowId = next ? decodeRowId(*next) : 1;
        if (rowId == 0 || rowId == std::numeric_limits<RowId>::max()) {
            throw std::overflow_error("PackedTable: RowId exhausted");
        }
        const auto encodedNext = binpack::BinPack::encode(rowId + 1);
        tx.put(nextRowIdKey_, encodedNext);
    }
    makeRowIdToPkKey(rowId, reverse);
    if (previous) {
        const auto old = binpack::BinPack::decode<Entity>(*previous);
        if (replacement) { ensureImmutableFieldsUnchanged(old, *replacement); }
        removeIndexEntries(old, source, &tx);
    }
    if (!replacement || movedFrom) {
        tx.remove(source);
        tx.remove(forward);
    }
    if (replacement) {
        const auto encoded = binpack::BinPack::encode(*replacement);
        tx.put(destination, encoded);
        writeIndexEntries(*replacement, destination, &tx);
        if (!previous || movedFrom) {
            makePkToRowIdKey(pk, forward);
            const auto encodedId = binpack::BinPack::encode(rowId);
            tx.put(forward, encodedId);
            tx.put(reverse, std::span<const uint8_t>{destination}.subspan(pkPrefix_.size()));
        }
    }
    else { tx.remove(reverse); }
    return true;
}
