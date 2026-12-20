/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/detail/PTCodec.hpp
#pragma once

template <typename Field, typename Out>
static void encodeIndexFieldValue(const Field& value, Out& out) {
    using EncodedField = std::remove_cvref_t<Field>;
    if constexpr (isImmutableField<EncodedField>) { encodeIndexFieldValue(value.get(), out); }
    else if constexpr (isRef<EncodedField>) { encodeSortableIntegral(value.rowId(), out); }
    else if constexpr (std::is_integral_v<EncodedField> && !std::is_same_v<EncodedField, bool>) {
        using Unsigned = std::make_unsigned_t<EncodedField>;
        Unsigned sortable = static_cast<Unsigned>(value);
        if constexpr (std::is_signed_v<EncodedField>) { sortable ^= (Unsigned{1} << (sizeof(EncodedField) * 8 - 1)); }
        writeIndexBigEndian(sortable, out);
    }
    else if constexpr (std::is_same_v<EncodedField, float>) {
        uint32_t bits;
        std::memcpy(&bits, &value, sizeof(bits));
        const uint32_t sign = uint32_t{1} << 31;
        bits = (bits & sign) != 0 ? ~bits : bits ^ sign;
        writeIndexBigEndian(bits, out);
    }
    else if constexpr (std::is_same_v<EncodedField, double>) {
        uint64_t bits;
        std::memcpy(&bits, &value, sizeof(bits));
        const uint64_t sign = uint64_t{1} << 63;
        bits = (bits & sign) != 0 ? ~bits : bits ^ sign;
        writeIndexBigEndian(bits, out);
    }
    else { binpack::BinPack::encodeInto(value, out); }
}

template <auto FieldPtr, auto ElementMember = nullptr>
[[nodiscard]] static std::string collectionIndexName() {
    auto name = "collection-index:" + std::string(binpack::detail::memberName<FieldPtr>());
    if constexpr (ElementMember != nullptr) {
        name += '.';
        name += binpack::detail::memberName<ElementMember>();
    }
    return name;
}

template <typename Visit>
bool forEachSecondaryValue(const IndexDef& index, const Entity& entity, ArenaByteBuffer& field, Visit&& visit) const {
    if (!index.encodeElements) {
        index.encodeField(entity, field);
        return visit(std::span<const uint8_t>{field});
    }
    std::vector<std::vector<uint8_t>> values;
    index.encodeElements(entity, values);
    for (const auto& value : values) {
        if (!visit(std::span<const uint8_t>{value})) { return false; }
    }
    return true;
}

template <typename UInt, typename Out>
static void writeIndexBigEndian(UInt value, Out& out) {
    static_assert(std::is_unsigned_v<UInt>);
    for (size_t i = sizeof(UInt); i > 0; --i) { out.push_back(static_cast<uint8_t>(value >> ((i - 1) * 8))); }
}

template <typename Out>
void makePkKey(const PK& pk, Out& out) const {
    out.clear();
    out.insert(out.end(), pkPrefix_.begin(), pkPrefix_.end());
    encodePrimaryKeyBytes(pk, out);
}

template <typename Key, typename Out>
static void encodePrimaryKeyBytes(const Key& pk, Out& out) {
    if constexpr (std::is_integral_v<Key> && !std::is_same_v<Key, bool> && sizeof(Key) <= 8) { encodeSortableIntegral(pk, out); }
    else { binpack::BinPack::encodeInto(pk, out); }
}

[[nodiscard]] bool getByPkBytes(std::span<const uint8_t> pkBytes, Entry& out,
    query::detail::QueryReadContext* snapshot = nullptr) const {
    pkKeyBuffer_.clear();
    pkKeyBuffer_.reserve(8 + pkBytes.size());
    pkKeyBuffer_.insert(pkKeyBuffer_.end(), pkPrefix_.begin(), pkPrefix_.end());
    pkKeyBuffer_.insert(pkKeyBuffer_.end(), pkBytes.begin(), pkBytes.end());

    std::span<const uint8_t> valueSpan;
    std::optional<std::vector<uint8_t>> snapshotValue;
    if (snapshot) {
        snapshotValue = snapshot->get(pkKeyBuffer_);
        if (!snapshotValue) { throw std::runtime_error("PackedTable: distributed posting has no primary row"); }
        valueSpan = *snapshotValue;
    }
    else if (!readTableBytes(pkKeyBuffer_, *tempArena_, valueSpan)) { return false; }
    out = Entry{decodePrimaryKeyBytes(pkBytes), binpack::BinPack::decode<Entity>(valueSpan)};
    attachRefBindings(out.value);
    sealImmutableFields(out.value);
    return true;
}

[[nodiscard]] static PK decodePrimaryKeyBytes(std::span<const uint8_t> pkBytes) {
    if constexpr (std::is_integral_v<PK> && !std::is_same_v<PK, bool> && sizeof(PK) <= 8) { return decodeSortableIntegral<PK>(pkBytes); }
    else { return binpack::BinPack::decode<PK>(pkBytes); }
}

template <typename Integral, typename Out>
static void encodeSortableIntegral(Integral value, Out& out) {
    using Unsigned = std::make_unsigned_t<Integral>;
    Unsigned sortable = static_cast<Unsigned>(value);
    if constexpr (std::is_signed_v<Integral>) { sortable ^= (Unsigned{1} << (sizeof(Integral) * 8 - 1)); }
    writeIndexBigEndian(sortable, out);
}

template <typename Integral>
[[nodiscard]] static Integral decodeSortableIntegral(std::span<const uint8_t> bytes) {
    if (bytes.size() != sizeof(Integral)) { throw std::invalid_argument("PackedTable: malformed primary key"); }

    using Unsigned = std::make_unsigned_t<Integral>;
    Unsigned sortable = 0;
    for (uint8_t b : bytes) { sortable = static_cast<Unsigned>((sortable << 8) | static_cast<Unsigned>(b)); }
    if constexpr (std::is_signed_v<Integral>) { sortable ^= (Unsigned{1} << (sizeof(Integral) * 8 - 1)); }
    return std::bit_cast<Integral>(sortable);
}

void putHinted(std::span<const uint8_t> key, std::span<const uint8_t> value) {
    if (auto* tx = tableTransaction()) { tx->put(key, value); return; }
    engine_->putHinted(key, value, computeKeyFp64(key), buildMiniKey(key));
}

void removeHinted(std::span<const uint8_t> key) {
    if (auto* tx = tableTransaction()) { tx->remove(key); return; }
    engine_->removeHinted(key, computeKeyFp64(key), buildMiniKey(key));
}

static void encodeRowIdValue(RowId rowId, ArenaByteBuffer& out) {
    out.clear();
    binpack::BinPack::encodeInto(rowId, out);
}

[[nodiscard]] static RowId decodeRowId(std::span<const uint8_t> bytes) { return binpack::BinPack::decode<RowId>(bytes); }

static void makePrefixStartEnd(const std::array<uint8_t, 8>& prefix, ArenaByteBuffer& start, ArenaByteBuffer& end) {
    start.assign(prefix.begin(), prefix.end());
    end.assign(prefix.begin(), prefix.end());
    if (!detail::incrementLexicographicBytes(end.data(), end.size())) { end.clear(); }
}

static std::array<uint8_t, 8> makeTablePrefix(std::string_view name) {
    std::array<uint8_t, 8> out{};
    detail::writeLe64(detail::fnv1a64(name), out.data());
    return out;
}

static std::array<uint8_t, 8> makeMetaPrefix(std::string_view tableName, std::string_view suffix) {
    std::string input;
    input.reserve(tableName.size() + 6 + suffix.size());
    input.append(tableName);
    input.append(":sys:");
    input.append(suffix);
    std::array<uint8_t, 8> out{};
    detail::writeLe64(detail::fnv1a64(input), out.data());
    return out;
}

static std::array<uint8_t, 8> makeIndexPrefix(std::string_view tableName, std::string_view fieldName) {
    std::string input;
    input.reserve(tableName.size() + 5 + fieldName.size());
    input.append(tableName);
    input.append(":idx:");
    input.append(fieldName);
    std::array<uint8_t, 8> out{};
    detail::writeLe64(detail::fnv1a64(input), out.data());
    return out;
}

static std::array<uint8_t, 8> makePrefixIndexPrefix(std::string_view tableName, std::string_view fieldName) {
    std::string input;
    input.reserve(tableName.size() + 5 + fieldName.size());
    input.append(tableName);
    input.append(":pfx:");
    input.append(fieldName);
    std::array<uint8_t, 8> out{};
    detail::writeLe64(detail::fnv1a64(input), out.data());
    return out;
}

template <typename Out>
void makePkToRowIdKey(const PK& pk, Out& out) const {
    out.clear();
    out.insert(out.end(), pkToRowIdPrefix_.begin(), pkToRowIdPrefix_.end());
    encodePrimaryKeyBytes(pk, out);
}

template <typename Out>
void makeRowIdToPkKey(RowId rowId, Out& out) const {
    out.clear();
    out.insert(out.end(), rowIdToPkPrefix_.begin(), rowIdToPkPrefix_.end());
    encodeSortableIntegral(rowId, out);
}

[[nodiscard]] RowId reserveRowIds(RowId count, bool grouped) {
    std::lock_guard lock{writers_->rowIdMutex};
    if (auto* tx = tableTransaction()) {
        writers_->transactionalRowIds = true;
        const auto stored = tx->get(nextRowIdKey_);
        const auto next = stored ? decodeRowId(*stored) : RowId{1};
        if (next == 0 || count > std::numeric_limits<RowId>::max() - next) {
            throw std::overflow_error("PackedTable: RowId exhausted");
        }
        const auto encoded = binpack::BinPack::encode(next + count);
        tx->put(nextRowIdKey_, encoded);
        return next;
    }
    auto next = writers_->nextUnreserved;
    // A table transaction may have advanced the persisted counter.
    if (next == 0 || writers_->transactionalRowIds) {
        std::span<const uint8_t> stored;
        const auto persisted = engine_->getIntoArena(nextRowIdKey_, *tempArena_, stored) ? decodeRowId(stored) : RowId{1};
        next = std::max(next, persisted);
    }
    if (next == 0 || count > std::numeric_limits<RowId>::max() - next) {
        throw std::overflow_error("PackedTable: RowId exhausted");
    }
    ArenaByteBuffer encoded{tempArena_.get()};
    encodeRowIdValue(next + count, encoded);
    if (grouped) {
        const engine::detail::BulkPutEntry entry{nextRowIdKey_, encoded};
        engine::detail::ProtocolBulkWriter::putAtomic(*engine_, std::span{&entry, 1});
    } else { engine_->put(nextRowIdKey_, encoded); }
    writers_->nextUnreserved = next + count;
    return next;
}

[[nodiscard]] RowId allocateRowId() { return reserveRowIds(1, false); }

[[nodiscard]] RowId allocateGroupedRowId() {
    constexpr RowId rangeSize = 128;
    struct Range {
        std::weak_ptr<detail::PackedTableWriters> owner;
        RowId next = 0;
        RowId end = 0;
    };
    thread_local Range range;
    if (range.next == range.end || range.owner.owner_before(writers_) || writers_.owner_before(range.owner)) {
        const auto first = reserveRowIds(rangeSize, true);
        range = {writers_, first, first + rangeSize};
    }
    return range.next++;
}

[[nodiscard]] bool canGroupRowInsert() const noexcept {
    return !detail::TableTransactionContext::current() && atomicPutSupported_ && updateFieldHooks_.empty() && refFields_.empty() && foreignKeys_.empty() &&
        restrictUpdates_.empty() && cascadeUpdates_.empty() && setNullUpdates_.empty();
}

[[nodiscard]] bool hasAdvancedIndex() const {
    return std::ranges::any_of(indexes_, [](const IndexDef& index) { return index.encodeElements != nullptr; }) ||
        std::ranges::any_of(prefixIndexes_, [](const PrefixIndexDef& index) { return !index.compositeFields.empty(); });
}

[[nodiscard]] bool canGroupIndexDelete() const noexcept {
    return canGroupRowInsert() && restrictDeletes_.empty() && cascadeDeletes_.empty() && setNullDeletes_.empty();
}

void putNewRowAtomically(const Entity& entity, std::span<const uint8_t> pkKey) {
    const auto& pk = entity.*PrimaryKeyPtr;
    const auto rowId = allocateGroupedRowId();
    ArenaByteBuffer forwardKey{tempArena_.get()}, reverseKey{tempArena_.get()}, encodedRowId{tempArena_.get()};
    makePkToRowIdKey(pk, forwardKey);
    makeRowIdToPkKey(rowId, reverseKey);
    encodeRowIdValue(rowId, encodedRowId);
    const std::array required{
        engine::detail::BulkPutEntry{pkKey, valueBuffer_},
        engine::detail::BulkPutEntry{forwardKey, encodedRowId},
        engine::detail::BulkPutEntry{reverseKey, pkKey.subspan(pkPrefix_.size())}
    };
    if (indexes_.empty() && prefixIndexes_.empty()) {
        engine::detail::ProtocolBulkWriter::putAtomic(*engine_, required);
        return;
    }

    std::vector<engine::detail::BulkPutEntry> entries{required.begin(), required.end()};
    entries.reserve(required.size() + indexes_.size() + prefixIndexes_.size());
    const auto append = [&](const auto& indexes, auto makeKey) {
        for (const auto& index : indexes) {
            index.encodeField(entity, fieldBuffer_);
            ArenaByteBuffer key{tempArena_.get()};
            (this->*makeKey)(index.prefix, fieldBuffer_, pkKey, key);
            entries.push_back({key, {}});
        }
    };
    for (const auto& index : indexes_) {
        forEachSecondaryValue(index, entity, fieldBuffer_, [&](auto field) {
            ArenaByteBuffer key{tempArena_.get()};
            makeIndexKey(index.prefix, field, pkKey, key);
            entries.push_back({key, {}});
            return true;
        });
    }
    append(prefixIndexes_, &PackedTable::makePrefixIndexKey);
    engine::detail::ProtocolBulkWriter::putAtomic(*engine_, entries);
}

void writeRowIdMapping(const PK& pk, RowId rowId) {
    makePkToRowIdKey(pk, pkKeyBuffer_);
    encodeRowIdValue(rowId, valueBuffer_);
    putHinted(pkKeyBuffer_, valueBuffer_);

    makeRowIdToPkKey(rowId, pkKeyBuffer_);
    valueBuffer_.clear();
    encodePrimaryKeyBytes(pk, valueBuffer_);
    putHinted(pkKeyBuffer_, valueBuffer_);
}

void ensureExistingRowIdMapping(const PK& pk, RowId rowId, std::span<const uint8_t> pkBytes) {
    const auto putIfDifferent = [&](std::span<const uint8_t> expected) {
        std::span<const uint8_t> stored;
        if (!readTableBytes(pkKeyBuffer_, *tempArena_, stored) || !std::ranges::equal(stored, expected)) {
            putHinted(pkKeyBuffer_, expected);
        }
    };
    // User callbacks and Ref writes can re-enter the table after we read the forward mapping.
    if (!updateFieldHooks_.empty() || !refFields_.empty() || refBindingLookup_ != nullptr) {
        makePkToRowIdKey(pk, pkKeyBuffer_);
        encodeRowIdValue(rowId, valueBuffer_);
        putIfDifferent(valueBuffer_);
    }
    makeRowIdToPkKey(rowId, pkKeyBuffer_);
    putIfDifferent(pkBytes);
}

void rewriteRowIdMapping(const PK& oldPk, const PK& newPk, RowId rowId) {
    makePkToRowIdKey(oldPk, pkKeyBuffer_);
    removeHinted(pkKeyBuffer_);
    writeRowIdMapping(newPk, rowId);
}

void removeRowIdMapping(const PK& pk, RowId rowId) {
    makePkToRowIdKey(pk, pkKeyBuffer_);
    removeHinted(pkKeyBuffer_);
    makeRowIdToPkKey(rowId, pkKeyBuffer_);
    removeHinted(pkKeyBuffer_);
}

template <typename Out>
void makeIndexSearchPrefix(const std::array<uint8_t, 8>& prefix, std::span<const uint8_t> fieldBytes, Out& out) const {
    out.clear();
    out.insert(out.end(), prefix.begin(), prefix.end());
    if (distributedIndexed_) {
        constexpr auto tag = engine::cluster::detail::colocatedIndexTag;
        out.insert(out.end(), tag.begin(), tag.end());
    }
    const auto lengthOffset = out.size();
    out.resize(lengthOffset + 4 + fieldBytes.size());
    detail::writeLe32(static_cast<uint32_t>(fieldBytes.size()), out.data() + lengthOffset);
    if (!fieldBytes.empty()) { std::memcpy(out.data() + lengthOffset + 4, fieldBytes.data(), fieldBytes.size()); }
}

template <typename Out>
static void encodePrefixIndexStringSegment(std::string_view value, Out& out, bool terminate) {
    for (const unsigned char ch : value) {
        if (ch == 0) {
            out.push_back(0);
            out.push_back(0xFF);
        }
        else { out.push_back(ch); }
    }
    if (terminate) {
        out.push_back(0);
        out.push_back(0);
    }
}

template <typename T>
static constexpr bool compositeField = std::is_integral_v<T> || std::is_same_v<T, std::string>;

template <typename T, typename Out>
static void encodeCompositeSegment(const T& value, Out& out) {
    if constexpr (std::is_same_v<T, std::string>) { encodePrefixIndexStringSegment(value, out, true); }
    else if constexpr (std::is_same_v<T, bool>) { out.push_back(static_cast<uint8_t>(value)); }
    else { encodeSortableIntegral(value, out); }
}

void makeIndexKey(
    const std::array<uint8_t, 8>& prefix,
    std::span<const uint8_t> fieldBytes,
    std::span<const uint8_t> pkKey,
    ArenaByteBuffer& out
) const {
    if (pkKey.size() < pkPrefix_.size()) { throw std::invalid_argument("PackedTable: malformed primary key"); }
    makeIndexSearchPrefix(prefix, fieldBytes, out);
    if (distributedIndexed_) {
        out.insert(out.end(), pkKey.begin(), pkKey.end());
        out.push_back(static_cast<uint8_t>(pkKey.size()));
    }
    else { out.insert(out.end(), pkKey.begin() + static_cast<std::ptrdiff_t>(pkPrefix_.size()), pkKey.end()); }
}

void makePrefixIndexKey(
    const std::array<uint8_t, 8>& prefix,
    std::span<const uint8_t> escapedFieldBytes,
    std::span<const uint8_t> pkKey,
    ArenaByteBuffer& out
) const {
    if (pkKey.size() < pkPrefix_.size()) { throw std::invalid_argument("PackedTable: malformed primary key"); }
    out.clear();
    out.insert(out.end(), prefix.begin(), prefix.end());
    out.insert(out.end(), escapedFieldBytes.begin(), escapedFieldBytes.end());
    out.insert(out.end(), pkKey.begin() + static_cast<std::ptrdiff_t>(pkPrefix_.size()), pkKey.end());
}

struct IndexChange {
    std::span<const uint8_t> oldKey;
    std::span<const uint8_t> newKey;
};

[[nodiscard]] std::vector<IndexChange> collectIndexChanges(
    const Entity& oldEntity, const Entity& newEntity, std::span<const uint8_t> pkKey
) {
    std::vector<IndexChange> changes;
    ArenaByteBuffer oldField{tempArena_.get()};
    const auto collect = [&](const auto& indexes, auto makeKey) {
        for (const auto& index : indexes) {
            if constexpr (std::is_same_v<std::remove_cvref_t<decltype(index)>, IndexDef>) {
                if (index.encodeElements) {
                    std::vector<std::vector<uint8_t>> oldValues, newValues;
                    index.encodeElements(oldEntity, oldValues);
                    index.encodeElements(newEntity, newValues);
                    for (const auto& value : oldValues) {
                        if (std::ranges::binary_search(newValues, value)) { continue; }
                        ArenaByteBuffer key{tempArena_.get()};
                        makeIndexKey(index.prefix, value, pkKey, key);
                        changes.push_back({key, {}});
                    }
                    for (const auto& value : newValues) {
                        ArenaByteBuffer key{tempArena_.get()};
                        makeIndexKey(index.prefix, value, pkKey, key);
                        if (std::ranges::binary_search(oldValues, value) && tableKeyExists(key)) { continue; }
                        changes.push_back({{}, key});
                    }
                    continue;
                }
            }
            index.encodeField(oldEntity, oldField);
            index.encodeField(newEntity, fieldBuffer_);
            const bool sameKey = std::ranges::equal(oldField, fieldBuffer_);

            ArenaByteBuffer newKey{tempArena_.get()};
            (this->*makeKey)(index.prefix, fieldBuffer_, pkKey, newKey);
            // A later index registration or interrupted write can leave this entry missing.
            if (sameKey && tableKeyExists(newKey)) { continue; }

            ArenaByteBuffer oldKey{tempArena_.get()};
            if (!sameKey) { (this->*makeKey)(index.prefix, oldField, pkKey, oldKey); }
            changes.push_back({oldKey, newKey});
        }
    };
    collect(indexes_, &PackedTable::makeIndexKey);
    collect(prefixIndexes_, &PackedTable::makePrefixIndexKey);
    return changes;
}

void writeIndexEntries(const Entity& entity, std::span<const uint8_t> pkKey, engine::AkkEngine::Transaction* tx = nullptr) {
    constexpr std::span<const uint8_t> emptyValue{};
    for (const auto& idx : indexes_) {
        forEachSecondaryValue(idx, entity, fieldBuffer_, [&](auto field) {
            makeIndexKey(idx.prefix, field, pkKey, indexKeyBuffer_);
            if (tx) { tx->put(indexKeyBuffer_, emptyValue); }
            else { putHinted(indexKeyBuffer_, emptyValue); }
            return true;
        });
    }
}

void writePrefixIndexEntries(const Entity& entity, std::span<const uint8_t> pkKey, engine::AkkEngine::Transaction* tx = nullptr) {
    constexpr std::span<const uint8_t> emptyValue{};
    for (const auto& idx : prefixIndexes_) {
        idx.encodeField(entity, fieldBuffer_);
        makePrefixIndexKey(idx.prefix, fieldBuffer_, pkKey, indexKeyBuffer_);
        if (tx) { tx->put(indexKeyBuffer_, emptyValue); }
        else { putHinted(indexKeyBuffer_, emptyValue); }
    }
}

void removeIndexEntries(const Entity& entity, std::span<const uint8_t> pkKey, engine::AkkEngine::Transaction* tx = nullptr) {
    for (const auto& idx : indexes_) {
        forEachSecondaryValue(idx, entity, fieldBuffer_, [&](auto field) {
            makeIndexKey(idx.prefix, field, pkKey, indexKeyBuffer_);
            if (tx) { tx->remove(indexKeyBuffer_); }
            else { removeHinted(indexKeyBuffer_); }
            return true;
        });
    }
}

void removePrefixIndexEntries(const Entity& entity, std::span<const uint8_t> pkKey, engine::AkkEngine::Transaction* tx = nullptr) {
    for (const auto& idx : prefixIndexes_) {
        idx.encodeField(entity, fieldBuffer_);
        makePrefixIndexKey(idx.prefix, fieldBuffer_, pkKey, indexKeyBuffer_);
        if (tx) { tx->remove(indexKeyBuffer_); }
        else { removeHinted(indexKeyBuffer_); }
    }
}
