/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

class QueryIndexWrite {
    public:
        explicit QueryIndexWrite(const PackedTable& table) : writers_{*table.writers_} {
            std::lock_guard lock{writers_.queryIndexMutex};
            ++writers_.activeTableWrites;
            ++writers_.tableWriteEpoch;
            std::erase_if(writers_.coveredIndexes, [&](const auto& prefix) {
                return std::ranges::find(table.indexes_, prefix, &IndexDef::prefix) == table.indexes_.end() &&
                    std::ranges::find(table.prefixIndexes_, prefix, &PrefixIndexDef::prefix) == table.prefixIndexes_.end();
            });
        }

        ~QueryIndexWrite() {
            std::lock_guard lock{writers_.queryIndexMutex};
            --writers_.activeTableWrites;
            if (std::uncaught_exceptions() > exceptions_) { writers_.coveredIndexes.clear(); }
        }

        QueryIndexWrite(const QueryIndexWrite&) = delete;
        QueryIndexWrite& operator=(const QueryIndexWrite&) = delete;

    private:
        detail::PackedTableWriters& writers_;
        int exceptions_ = std::uncaught_exceptions();
};

template <typename Index>
void verifyQueryIndex(const Index& index) const {
    if (!engine::detail::QueryIndexReader::supported(*engine_)) { return; }
    uint64_t epoch;
    std::optional<engine::detail::QueryIndexReader> snapshot;
    {
        std::lock_guard lock{writers_->queryIndexMutex};
        if (writers_->activeTableWrites != 0 ||
            std::ranges::find(writers_->coveredIndexes, index.prefix) != writers_->coveredIndexes.end()) { return; }
        epoch = writers_->tableWriteEpoch;
        snapshot = engine::detail::QueryIndexReader::begin(*engine_);
    }
    if (!snapshot) { return; }

    core::BufferArena scanArena;
    core::BufferArena scratch;
    const auto end = nextKeyPrefix(pkPrefix_);
    auto rows = snapshot->scan(scanArena, pkPrefix_, end);
    for (const auto& row : rows) {
        if (row.key.size() < pkPrefix_.size() || std::memcmp(row.key.data(), pkPrefix_.data(), pkPrefix_.size()) != 0) { break; }
        {
            ArenaByteBuffer field{&scratch}, key{&scratch};
            const auto entity = binpack::BinPack::decode<Entity>(row.value);
            index.encodeField(entity, field);
            if constexpr (std::is_same_v<Index, IndexDef>) { makeIndexKey(index.prefix, field, row.key, key); }
            else { makePrefixIndexKey(index.prefix, field, row.key, key); }
            if (!snapshot->get(key)) { return; }
        }
        scanArena.reset();
        scratch.reset();
    }
    std::lock_guard lock{writers_->queryIndexMutex};
    if (writers_->tableWriteEpoch == epoch &&
        std::ranges::find(writers_->coveredIndexes, index.prefix) == writers_->coveredIndexes.end()) {
        writers_->coveredIndexes.push_back(index.prefix);
    }
}

enum class QueryAccessKind { table, primary, secondary, prefix, indexUnion };

struct QueryAccess {
    QueryAccessKind kind = QueryAccessKind::table;
    std::array<uint8_t, 8> prefix{};
    std::vector<uint8_t> start{};
    std::vector<uint8_t> end{};
    size_t pkOffset = 0;
    unsigned score = 0;
    bool point = false;
    bool needsSort = false;
    std::vector<std::vector<QueryAccess>> alternatives{};

    [[nodiscard]] bool secondary() const {
        return kind == QueryAccessKind::secondary || kind == QueryAccessKind::prefix;
    }

    [[nodiscard]] bool empty() const { return !end.empty() && start >= end; }
};

[[nodiscard]] static std::vector<uint8_t> nextKeyPrefix(std::span<const uint8_t> input) {
    std::vector<uint8_t> next(input.begin(), input.end());
    if (!detail::incrementLexicographicBytes(next.data(), next.size())) { next.clear(); }
    return next;
}

[[nodiscard]] QueryAccess tableAccess() const {
    return {.kind = QueryAccessKind::table, .prefix = pkPrefix_, .start = {pkPrefix_.begin(), pkPrefix_.end()}, .end = nextKeyPrefix(pkPrefix_)};
}

template <auto Member, typename Value>
void addQueryAccess(const query::detail::IndexBound<Member, Value>& bound, std::vector<QueryAccess>& plans) const {
    using namespace query::detail;
    using Field = binpack::detail::memberOf<Member>;
    constexpr bool integral = std::is_integral_v<Field> && std::is_integral_v<Value>;
    if constexpr (integral || (std::is_same_v<Field, std::string> && std::is_same_v<Value, std::string>)) {
        if constexpr (integral) {
            if (!detail::integerFits<Field>(bound.value)) { return; }
        }
        else if (bound.op != IndexOp::equal && bound.op != IndexOp::prefix) { return; }
        const Field value = static_cast<Field>(bound.value);
        const auto field = binpack::detail::memberName<Member>();
        const bool equality = bound.op == IndexOp::equal;

        const auto build = [&](QueryAccess plan, const std::vector<uint8_t>& base, const std::vector<uint8_t>& boundary) {
            switch (bound.op) {
                case IndexOp::equal:
                case IndexOp::prefix:
                    plan.start = boundary;
                    plan.end = nextKeyPrefix(boundary);
                    break;
                case IndexOp::greater:
                case IndexOp::greaterEqual:
                    plan.start = bound.op == IndexOp::greater ? nextKeyPrefix(boundary) : boundary;
                    plan.end = nextKeyPrefix(base);
                    if (plan.start.empty()) { plan.start = plan.end = base; }
                    break;
                case IndexOp::less:
                case IndexOp::lessEqual:
                    plan.start = base;
                    plan.end = bound.op == IndexOp::lessEqual ? nextKeyPrefix(boundary) : boundary;
                    break;
            }
            plans.push_back(std::move(plan));
        };

        if constexpr (sameMemberPointer<Member, PrimaryKeyPtr>()) {
            if (bound.op != IndexOp::prefix) {
                std::vector<uint8_t> base(pkPrefix_.begin(), pkPrefix_.end());
                auto boundary = base;
                encodePrimaryKeyBytes(value, boundary);
                // A cluster point read can use different consistency from a cluster query scan.
                const bool point = equality && engine::detail::QueryIndexReader::supported(*engine_);
                build({.kind = QueryAccessKind::primary, .prefix = pkPrefix_, .score = equality ? 100u : 45u, .point = point},
                    base, boundary);
            }
        }

        if (bound.op != IndexOp::prefix) {
            const auto idx = std::ranges::find(indexes_, field, &IndexDef::fieldName);
            if (idx != indexes_.end()) {
                std::vector<uint8_t> encoded;
                encodeIndexFieldValue(value, encoded);
                std::vector<uint8_t> boundary;
                makeIndexSearchPrefix(idx->prefix, encoded, boundary);
                const std::vector<uint8_t> base(boundary.begin(), boundary.begin() + 12);
                build({.kind = QueryAccessKind::secondary, .prefix = idx->prefix, .pkOffset = boundary.size(),
                    .score = equality ? 75u : 25u, .needsSort = !equality}, base, boundary);
            }
        }

        if constexpr (std::is_same_v<Field, std::string>) {
            const auto idx = std::ranges::find(prefixIndexes_, field, &PrefixIndexDef::fieldName);
            if (idx != prefixIndexes_.end() && (equality || !value.empty())) {
                const std::vector<uint8_t> base(idx->prefix.begin(), idx->prefix.end());
                auto boundary = base;
                encodePrefixIndexStringSegment(value, boundary, equality);
                build({.kind = QueryAccessKind::prefix, .prefix = idx->prefix, .pkOffset = equality ? boundary.size() : 0,
                    .score = equality ? 70u : 35u, .needsSort = !equality}, base, boundary);
            }
        }
    }
}

template <typename... Bounds>
void addQueryAccess(const query::detail::IndexUnion<Bounds...>& indexUnion, std::vector<QueryAccess>& plans) const {
    QueryAccess plan{.kind = QueryAccessKind::indexUnion, .score = 65, .needsSort = true};
    std::apply([&](const auto&... term) {
        (addQueryAccess(term, plan.alternatives.emplace_back()), ...);
    }, indexUnion.terms);
    if (std::ranges::none_of(plan.alternatives, [](const auto& term) { return term.empty(); })) {
        plans.push_back(std::move(plan));
    }
}
