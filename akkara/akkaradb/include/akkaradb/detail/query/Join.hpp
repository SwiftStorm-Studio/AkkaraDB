/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */

#pragma once

private:
template <typename Yield>
bool visitJoinRows(query::detail::QueryReadContext& snapshot, std::span<const uint8_t> start,
    std::span<const uint8_t> end, Yield&& yield) const {
    core::BufferArena arena;
    core::BufferArena cache{1024};
    for (const auto& record : snapshot.scan(arena, start, end)) {
        if (record.key.size() < pkPrefix_.size() ||
            std::memcmp(record.key.data(), pkPrefix_.data(), pkPrefix_.size()) != 0) { break; }
        {
            QueryRow row{this, record, cache};
            if (!yield(row)) { return false; }
        }
        cache.reset();
        arena.reset();
    }
    return true;
}

enum class QueryJoinKind { inner, leftOuter, semi, anti };

template <QueryJoinKind Kind = QueryJoinKind::inner, auto RightKey, typename Predicate, typename VisitRight>
[[nodiscard]] auto makeJoin(const PackedTable<RightKey>& right, Predicate&& predicate, VisitRight visitRight,
    std::optional<std::array<uint8_t, 8>> index = {}) const {
    using Right = typename PackedTable<RightKey>::Entity;
    constexpr bool existenceOnly = Kind == QueryJoinKind::semi || Kind == QueryJoinKind::anti;
    using Value = std::conditional_t<existenceOnly, Entity,
        std::pair<Entity, std::conditional_t<Kind == QueryJoinKind::leftOuter, std::optional<Right>, Right>>>;
    static_assert(query::detail::ownsQueryValue<Value>, "JOIN rows must own their values");
    if (engine_ != right.engine_) { throw std::invalid_argument("AkkaraDB query: both join tables must use the same engine"); }
    auto visit = [this, other = &right, test = keepQueryCallable(std::forward<Predicate>(predicate)),
        visitRight = std::move(visitRight), index](auto&& yield) {
        const auto stamp = index ? other->writers_->idleWriteStamp() : std::nullopt;
        const auto* coverage = stamp ? other->writers_->findQueryIndex(*index) : nullptr;
        const bool wasCovered = coverage && coverage->covered();
        auto snapshot = std::make_shared<query::detail::QueryReadContext>(*engine_);
        auto reader = engine::detail::QueryIndexReader::begin(*engine_);
        const bool useIndex = reader && wasCovered && other->writers_->idleWriteStamp() == stamp;
        if (reader) { snapshot->use(std::move(*reader)); }
        else if (engine::detail::QueryIndexReader::supportsClusterTransactions(*engine_)) { snapshot->useTransaction(); }
        else { throw engine::TransactionSnapshotUnavailable("AkkaraDB query: consistent join is unavailable"); }
        const query::detail::QueryReadContext::Scope refs{snapshot};
        const auto bounds = tableAccess();
        return visitJoinRows(*snapshot, bounds.start, bounds.end, [&](QueryRow& left) {
            [[maybe_unused]] bool matched = false;
            [[maybe_unused]] const bool completed = visitRight(*other, *snapshot, useIndex ? index : std::nullopt, left, [&](auto& candidate) {
                const auto& lhs = left.decoded();
                const auto& rhs = candidate.decoded();
                if (!std::invoke(queryCallable(test), lhs, rhs)) { return true; }
                if constexpr (Kind != QueryJoinKind::inner) { matched = true; }
                if constexpr (existenceOnly) { return false; }
                else { return yield(Value{lhs, rhs}); }
            });
            if constexpr (existenceOnly) {
                return matched != (Kind == QueryJoinKind::semi) || yield(left.decoded());
            }
            else if constexpr (Kind == QueryJoinKind::leftOuter) {
                return completed && (matched || yield(Value{left.decoded(), std::nullopt}));
            }
            else { return completed; }
        });
    };
    if constexpr (existenceOnly) { return query::detail::makeQueryPipeline<Value>(std::move(visit)); }
    else { return query::detail::JoinQuery<Value, decltype(visit)>{std::move(visit)}; }
}

template <QueryJoinKind Kind, auto RightKey, typename Predicate>
[[nodiscard]] auto makeScanJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    return makeJoin<Kind>(right, std::forward<Predicate>(predicate), [](const auto& table, auto& snapshot, const auto&, QueryRow&, auto&& yield) {
        const auto bounds = table.tableAccess();
        return table.visitJoinRows(snapshot, bounds.start, bounds.end, yield);
    });
}

public:
template <auto RightKey, typename Predicate>
[[nodiscard]] auto join(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    return makeScanJoin<QueryJoinKind::inner>(right, std::forward<Predicate>(predicate));
}

template <auto RightKey, typename Predicate>
[[nodiscard]] auto leftJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    return makeScanJoin<QueryJoinKind::leftOuter>(right, std::forward<Predicate>(predicate));
}

template <auto RightKey, typename Predicate>
[[nodiscard]] auto semiJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    return makeScanJoin<QueryJoinKind::semi>(right, std::forward<Predicate>(predicate));
}

template <auto RightKey, typename Predicate>
[[nodiscard]] auto antiJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    return makeScanJoin<QueryJoinKind::anti>(right, std::forward<Predicate>(predicate));
}

private:
template <auto Field, size_t RawIndex>
[[nodiscard]] static const auto& joinKey(QueryRow& row) {
    if constexpr (RawIndex != query::detail::unlimitedQueryRows && query::detail::usesQueryOffsets<Entity>) {
        static_assert(std::is_same_v<typename query::detail::RawRecord<Entity>::template Field<RawIndex>,
            binpack::detail::memberOf<Field>>);
        return row.raw().template cachedField<RawIndex>();
    }
    else { return row.decoded().*Field; }
}

template <auto LeftField, auto RightField, size_t RawIndex, auto RightKey, typename Predicate>
[[nodiscard]] auto joinOnSecondary(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    const auto fieldName = binpack::detail::memberName<RightField>();
    const auto found = std::ranges::find(right.indexes_, fieldName, &PackedTable<RightKey>::IndexDef::fieldName);
    std::optional<std::array<uint8_t, 8>> index;
    if (found != right.indexes_.end()) { index = found->prefix; }
    return makeJoin(right, std::forward<Predicate>(predicate),
        [](const auto& table, auto& snapshot, const auto& prefix, QueryRow& lhs, auto&& yield) {
            if (!prefix) {
                const auto bounds = table.tableAccess();
                return table.visitJoinRows(snapshot, bounds.start, bounds.end, yield);
            }
            std::vector<uint8_t> field, start;
            table.encodeIndexFieldValue(joinKey<LeftField, RawIndex>(lhs), field);
            table.makeIndexSearchPrefix(*prefix, field, start);
            const auto end = table.nextKeyPrefix(start);
            std::vector<uint8_t> key;
            core::BufferArena arena;
            core::BufferArena cache{1024};
            for (const auto& candidate : snapshot.scan(arena, start, end)) {
                if (candidate.key.size() < start.size() ||
                    !std::ranges::equal(candidate.key.first(start.size()), start)) { break; }
                key.assign(table.pkPrefix_.begin(), table.pkPrefix_.end());
                const auto suffix = candidate.key.subspan(start.size());
                key.insert(key.end(), suffix.begin(), suffix.end());
                if (auto value = snapshot.get(key)) {
                    typename PackedTable<RightKey>::QueryRow row{&table, {key, *value}, cache};
                    if (!yield(row)) { return false; }
                }
                cache.reset();
                arena.reset();
            }
            return true;
        }, index);
}

public:
// The rewriter supplies RawIndex after resolving LeftField in the entity layout.
template <auto LeftField, auto RightField, size_t RawIndex = query::detail::unlimitedQueryRows, auto RightKey, typename Predicate>
[[nodiscard]] auto joinOn(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    using LeftValue = binpack::detail::memberOf<LeftField>;
    using RightValue = binpack::detail::memberOf<RightField>;
    using Right = typename PackedTable<RightKey>::Entity;
    static_assert(std::is_same_v<binpack::detail::classOf<LeftField>, Entity> &&
        std::is_same_v<binpack::detail::classOf<RightField>, Right>, "Join fields must belong to their tables");
    auto matches = [test = keepQueryCallable(std::forward<Predicate>(predicate))](const Entity& lhs, const Right& rhs) {
        return (lhs.*LeftField == rhs.*RightField) && std::invoke(queryCallable(test), lhs, rhs);
    };
    constexpr bool indexable = std::is_same_v<LeftValue, RightValue> &&
        ((std::is_integral_v<LeftValue> && sizeof(LeftValue) <= 8) || std::is_same_v<LeftValue, std::string>);
    if constexpr (indexable && std::is_same_v<decltype(RightField), decltype(RightKey)>) {
        if constexpr (RightField == RightKey) {
            return makeJoin(right, std::move(matches), [](const auto& table, auto& snapshot, const auto&, QueryRow& lhs, auto&& yield) {
                std::vector<uint8_t> key;
                table.makePkKey(joinKey<LeftField, RawIndex>(lhs), key);
                auto value = snapshot.get(key);
                if (!value) { return true; }
                core::BufferArena cache{1024};
                typename PackedTable<RightKey>::QueryRow row{&table, {key, *value}, cache};
                return yield(row);
            });
        }
        else { return joinOnSecondary<LeftField, RightField, RawIndex>(right, std::move(matches)); }
    }
    else if constexpr (indexable) { return joinOnSecondary<LeftField, RightField, RawIndex>(right, std::move(matches)); }
    else { return join(right, std::move(matches)); }
}

template <auto LeftField, auto RightField, auto RightKey>
[[nodiscard]] auto joinOn(const PackedTable<RightKey>& right) const {
    return joinOn<LeftField, RightField>(right, [](const Entity&, const typename PackedTable<RightKey>::Entity&) { return true; });
}
