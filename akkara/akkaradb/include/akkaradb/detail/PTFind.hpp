/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/detail/PTFind.hpp
#pragma once

/**
 * Return the first matching entity for an exact secondary field value, if present.
 * @throws std::runtime_error If the secondary index is unregistered on this handle.
 */
template <auto FieldPtr>
[[nodiscard]] std::optional<Entity> findBy(const binpack::detail::memberOf<FieldPtr>& value) const {
    static_assert(std::is_same_v < binpack::detail::classOf < FieldPtr >,
    Entity >, "findBy field must belong to the table entity" ) ;
    const std::string_view fieldName = binpack::detail::memberName<FieldPtr>();
    const auto prefix = makeIndexPrefix(tableName_, fieldName);

    bool registered = false;
    for (const auto& idx : indexes_) {
        if (idx.fieldName == fieldName) {
            registered = true;
            break;
        }
    }
    if (!registered) { throw std::runtime_error("PackedTable::findBy: index is not registered for this field"); }

    resetTempBuffers();
    fieldBuffer_.clear();
    encodeIndexFieldValue(value, fieldBuffer_);
    makeIndexSearchPrefix(prefix, fieldBuffer_, scanStartBuffer_);
    scanEndBuffer_ = scanStartBuffer_;
    if (!detail::incrementLexicographicBytes(scanEndBuffer_.data(), scanEndBuffer_.size())) { scanEndBuffer_.clear(); }

    core::BufferArena scanArena;
    auto read = distributedIndexed_ && !tableTransaction() ? requireDistributedIndexRead() : nullptr;
    auto rows = read ? read->scan(scanArena, scanStartBuffer_, scanEndBuffer_) :
        scanTable(scanArena, scanStartBuffer_, scanEndBuffer_);
    for (auto it = rows.begin(); !(it == rows.end()); ++it) {
        const auto& raw = *it;
        const auto key = raw.key;
        const auto pkBytes = indexPrimarySuffix(key, scanStartBuffer_.size());
        if (pkBytes.empty()) { continue; }

        Entry entry;
        if (getByPkBytes(pkBytes, entry, read.get())) { return entry.value; }
    }
    return std::nullopt;
}

/** Count rows in this table under the engine's configured read consistency. */
[[nodiscard]] size_t count() const {
    resetTempBuffers();
    makePrefixStartEnd(pkPrefix_, scanStartBuffer_, scanEndBuffer_);
    return countTable(scanStartBuffer_, scanEndBuffer_);
}
