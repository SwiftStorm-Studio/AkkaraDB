/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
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

enum class QueryJoinKind { inner, leftOuter, rightOuter, fullOuter, semi, anti };

struct JoinKeyLess {
    using is_transparent = void;
    bool operator()(std::span<const uint8_t> left, std::span<const uint8_t> right) const {
        return std::ranges::lexicographical_compare(left, right);
    }
};

template <typename Row, typename Evaluate>
static bool withJoinInput(Row& row, Evaluate&& evaluate) {
    if constexpr (query::detail::usesQueryOffsets<typename Row::EntityType>) {
        if (!row.decodedIfAvailable()) { return evaluate(row.raw()); }
    }
    return evaluate(row.decoded());
}

template <typename Predicate, typename RightRow>
static bool evaluateJoin(const Predicate& predicate, QueryRow& left, RightRow& right) {
    const auto& lhs = left.decoded();
    const auto& rhs = right.decoded();
    return !static_cast<bool>(!std::invoke(predicate, lhs, rhs));
}

template <auto LeftField, auto RightField, typename Function, typename RightRow>
static bool evaluateJoin(const query::detail::AotJoinPredicate<LeftField, RightField, Function>& predicate,
    QueryRow& left, RightRow& right) {
    return withJoinInput(left, [&](const auto& lhs) {
        return withJoinInput(right, [&](const auto& rhs) {
            return static_cast<bool>(std::invoke(predicate.evaluate, lhs, rhs));
        });
    });
}

template <QueryJoinKind Kind = QueryJoinKind::inner, auto RightKey, typename Predicate, typename VisitRight>
[[nodiscard]] auto makeJoin(const PackedTable<RightKey>& right, Predicate&& predicate, VisitRight visitRight,
    std::optional<std::array<uint8_t, 8>> index = {}, size_t unmatchedKeyBudget = defaultQueryKeyBufferBudget) const {
    using Right = typename PackedTable<RightKey>::Entity;
    constexpr bool existenceOnly = Kind == QueryJoinKind::semi || Kind == QueryJoinKind::anti;
    constexpr bool keepsUnmatchedLeft = Kind == QueryJoinKind::leftOuter || Kind == QueryJoinKind::fullOuter;
    constexpr bool keepsUnmatchedRight = Kind == QueryJoinKind::rightOuter || Kind == QueryJoinKind::fullOuter;
    using LeftValue = std::conditional_t<keepsUnmatchedRight, std::optional<Entity>, Entity>;
    using RightValue = std::conditional_t<keepsUnmatchedLeft, std::optional<Right>, Right>;
    using Value = std::conditional_t<existenceOnly, Entity, std::pair<LeftValue, RightValue>>;
    static_assert(query::detail::ownsQueryValue<Value>, "JOIN rows must own their values");
    if (engine_ != right.engine_) { throw std::invalid_argument("AkkaraDB query: both join tables must use the same engine"); }
    auto visit = [this, other = &right, test = keepQueryCallable(std::forward<Predicate>(predicate)),
        visitRight = std::move(visitRight), index, unmatchedKeyBudget](auto&& yield) {
        [[maybe_unused]] const size_t budget = unmatchedKeyBudget;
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
        // A buffered probe builds independent state for each traversal of a copied query.
        auto probe = visitRight;
        [[maybe_unused]] std::conditional_t<keepsUnmatchedRight,
            std::set<std::vector<uint8_t>, JoinKeyLess>, std::tuple<>> matchedRight;
        [[maybe_unused]] size_t keyBytes = 0;
        const auto bounds = tableAccess();
        const bool finished = visitJoinRows(*snapshot, bounds.start, bounds.end, [&](QueryRow& left) {
            [[maybe_unused]] bool matched = false;
            [[maybe_unused]] const bool completed = probe(*other, *snapshot, useIndex ? index : std::nullopt, left, [&](auto& candidate) {
                if (!evaluateJoin(queryCallable(test), left, candidate)) { return true; }
                if constexpr (Kind != QueryJoinKind::inner) { matched = true; }
                if constexpr (keepsUnmatchedRight) {
                    const auto key = candidate.encodedKey();
                    const auto at = matchedRight.lower_bound(key);
                    if (at == matchedRight.end() || !std::ranges::equal(*at, key)) {
                        constexpr size_t nodeOverhead = sizeof(std::vector<uint8_t>) + 4 * sizeof(void*);
                        const auto available = budget - keyBytes;
                        if (available < nodeOverhead || key.size() > available - nodeOverhead) {
                            throw std::length_error("AkkaraDB query: outer JOIN key budget exceeded");
                        }
                        keyBytes += nodeOverhead + key.size();
                        matchedRight.emplace_hint(at, key.begin(), key.end());
                    }
                }
                if constexpr (existenceOnly) { return false; }
                else { return yield(Value{left.decoded(), candidate.decoded()}); }
            });
            if constexpr (existenceOnly) {
                return matched != (Kind == QueryJoinKind::semi) || yield(left.decoded());
            }
            else if constexpr (keepsUnmatchedLeft) {
                return completed && (matched || yield(Value{left.decoded(), std::nullopt}));
            }
            else { return completed; }
        });
        if constexpr (keepsUnmatchedRight) {
            if (!finished) { return false; }
            const auto rightBounds = other->tableAccess();
            return other->visitJoinRows(*snapshot, rightBounds.start, rightBounds.end, [&](auto& candidate) {
                return matchedRight.contains(candidate.encodedKey()) || yield(Value{std::nullopt, candidate.decoded()});
            });
        }
        else { return finished; }
    };
    if constexpr (existenceOnly) { return query::detail::makeQueryPipeline<Value>(std::move(visit)); }
    else { return query::detail::JoinQuery<Value, decltype(visit)>{std::move(visit)}; }
}

template <QueryJoinKind Kind, auto RightKey, typename Predicate>
[[nodiscard]] auto makeScanJoin(const PackedTable<RightKey>& right, Predicate&& predicate,
    size_t unmatchedKeyBudget = defaultQueryKeyBufferBudget) const {
    return makeJoin<Kind>(right, std::forward<Predicate>(predicate), [](const auto& table, auto& snapshot, const auto&, QueryRow&, auto&& yield) {
        const auto bounds = table.tableAccess();
        return table.visitJoinRows(snapshot, bounds.start, bounds.end, yield);
    }, std::nullopt, unmatchedKeyBudget);
}

public:
/**
 * Return a lazy inner join that emits pairs accepted by the predicate.
 * Both tables must use the same engine. Keep both table handles alive until consumption finishes.
 */
template <auto RightKey, typename Predicate>
[[nodiscard]] auto join(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::inner>(right, std::forward<Predicate>(predicate));
}

/** Return matching pairs and each unmatched left row with an empty right optional. */
template <auto RightKey, typename Predicate>
[[nodiscard]] auto leftJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::leftOuter>(right, std::forward<Predicate>(predicate));
}

/** Return matching pairs and each unmatched right row with an empty left optional. */
template <auto RightKey, typename Predicate>
[[nodiscard]] auto rightJoin(const PackedTable<RightKey>& right, Predicate&& predicate,
    size_t unmatchedKeyBudget = defaultQueryKeyBufferBudget) const {
    detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::rightOuter>(right, std::forward<Predicate>(predicate), unmatchedKeyBudget);
}

/** Return matching pairs and unmatched rows from both inputs with an empty optional on the opposite side. */
template <auto RightKey, typename Predicate>
[[nodiscard]] auto fullJoin(const PackedTable<RightKey>& right, Predicate&& predicate,
    size_t unmatchedKeyBudget = defaultQueryKeyBufferBudget) const {
    detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::fullOuter>(right, std::forward<Predicate>(predicate), unmatchedKeyBudget);
}

/** Emit each left row for which at least one right row satisfies the predicate. */
template <auto RightKey, typename Predicate>
[[nodiscard]] auto semiJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::semi>(right, std::forward<Predicate>(predicate));
}

/** Emit each left row for which no right row satisfies the predicate. */
template <auto RightKey, typename Predicate>
[[nodiscard]] auto antiJoin(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::anti>(right, std::forward<Predicate>(predicate));
}

private:
template <auto LeftField, auto RightField, typename Right, typename Predicate>
[[nodiscard]] static auto makeJoinMatcher(Predicate&& predicate) {
    static_assert(std::is_same_v<binpack::detail::classOf<LeftField>, Entity> &&
        std::is_same_v<binpack::detail::classOf<RightField>, Right>, "Join fields must belong to their tables");
    if constexpr (query::detail::hasAotJoinGuard<LeftField, RightField, std::remove_cvref_t<Predicate>>) {
        // The generated callable still begins with this equality.
        return std::forward<Predicate>(predicate);
    }
    else {
        return [test = keepQueryCallable(std::forward<Predicate>(predicate))](const Entity& lhs, const Right& rhs) {
            return (lhs.*LeftField == rhs.*RightField) && std::invoke(queryCallable(test), lhs, rhs);
        };
    }
}

template <auto Field, size_t RawIndex>
[[nodiscard]] static const auto& joinKey(QueryRow& row) {
    if constexpr (RawIndex != query::detail::unlimitedQueryRows && query::detail::usesQueryOffsets<Entity>) {
        static_assert(std::is_same_v<typename query::detail::RawRecord<Entity>::template Field<RawIndex>,
            binpack::detail::memberOf<Field>>);
        return row.raw().template cachedField<RawIndex>();
    }
    else { return row.decoded().*Field; }
}

/** Join on member equality and apply the residual predicate, using the right secondary index when eligible. */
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

template <typename Key, auto RightKey>
[[nodiscard]] auto bufferedJoinProbe(query::JoinOptions options, query::detail::JoinKeyReader<Key> leftReader,
    query::detail::JoinKeyReader<Key> rightReader) const {
    using BufferedRows = query::detail::BufferedJoinRows<Key>;
    return [this, options, leftReader, rightReader, buffer = std::shared_ptr<BufferedRows>{}, initialized = false]
        (const PackedTable<RightKey>& table, query::detail::QueryReadContext& snapshot, const auto&, QueryRow& lhs, auto&& yield) mutable {
        if (!initialized) {
            initialized = true;
            if (leftReader && rightReader && options.bufferBudget &&
                engine::detail::QueryIndexReader::supported(*engine_)) {
                try {
                    buffer = std::make_shared<BufferedRows>(options);
                    const auto rightBounds = table.tableAccess();
                    const bool readRight = table.visitJoinRows(snapshot, rightBounds.start, rightBounds.end, [&](auto& row) {
                        return buffer->addRight(row.encodedKey(), row.encodedValue(), rightReader);
                    });
                    const bool joined = readRight && buffer->merge([&](auto emitKey) {
                        const auto leftBounds = tableAccess();
                        return visitJoinRows(snapshot, leftBounds.start, leftBounds.end, [&](auto& row) {
                            const auto field = leftReader(row.encodedValue());
                            if (!field) { return false; }
                            emitKey(*field);
                            return true;
                        });
                    });
                    if (!joined) { buffer.reset(); }
                }
                catch (const query::detail::JoinBufferExhausted&) { buffer.reset(); }
            }
        }
        if (buffer) {
            core::BufferArena cache{1024};
            const auto visited = buffer->visit([&] { return leftReader(lhs.encodedValue()); },
                [&](std::span<const uint8_t> key, std::span<const uint8_t> value) {
                    const bool next = [&] {
                        typename PackedTable<RightKey>::QueryRow row{&table, {key, value}, cache};
                        return yield(row);
                    }();
                    cache.reset();
                    return next;
                });
            if (visited) { return *visited; }
        }
        const auto rightBounds = table.tableAccess();
        return table.visitJoinRows(snapshot, rightBounds.start, rightBounds.end, yield);
    };
}

public:
// The rewriter supplies RawIndex after resolving LeftField in the entity layout.
/** Join on equality of the selected members and apply the residual predicate. */
template <auto LeftField, auto RightField, size_t RawIndex = query::detail::unlimitedQueryRows, auto RightKey, typename Predicate>
[[nodiscard]] auto joinOn(const PackedTable<RightKey>& right, Predicate&& predicate) const {
    using LeftValue = binpack::detail::memberOf<LeftField>;
    using RightValue = binpack::detail::memberOf<RightField>;
    using Right = typename PackedTable<RightKey>::Entity;
    auto matches = makeJoinMatcher<LeftField, RightField, Right>(std::forward<Predicate>(predicate));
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

/** Join on equality of the selected members. */
template <auto LeftField, auto RightField, auto RightKey>
[[nodiscard]] auto joinOn(const PackedTable<RightKey>& right) const {
    return joinOn<LeftField, RightField>(right, [](const Entity&, const typename PackedTable<RightKey>::Entity&) { return true; });
}

/** Join on member equality with a residual predicate and optional buffered execution. */
template <auto LeftField, auto RightField, size_t RawIndex = query::detail::unlimitedQueryRows, auto RightKey, typename Predicate>
[[nodiscard]] auto joinOn(const PackedTable<RightKey>& right, query::JoinOptions options, Predicate&& predicate) const {
    using LeftValue = binpack::detail::memberOf<LeftField>;
    using RightValue = binpack::detail::memberOf<RightField>;
    using Right = typename PackedTable<RightKey>::Entity;
    if (options.algorithm != query::JoinAlgorithm::hash && options.algorithm != query::JoinAlgorithm::sortMerge) {
        throw std::invalid_argument("AkkaraDB query: invalid buffered JOIN algorithm");
    }
    if constexpr (std::is_same_v<LeftValue, RightValue> && query::detail::supportsBufferedJoinKey<LeftValue>) {
        using Key = query::detail::BufferedJoinKey<LeftValue>;
        auto probe = bufferedJoinProbe<Key, RightKey>(options, query::detail::findJoinKeyReader<LeftField>(),
            query::detail::findJoinKeyReader<RightField>());
        return makeJoin(right, makeJoinMatcher<LeftField, RightField, Right>(std::forward<Predicate>(predicate)),
            std::move(probe));
    }
    else {
        detail::TableTransactionContext::requireNoTransaction();
    return makeScanJoin<QueryJoinKind::inner>(right,
            makeJoinMatcher<LeftField, RightField, Right>(std::forward<Predicate>(predicate)));
    }
}

/** Join on member equality using the requested algorithm where possible. */
template <auto LeftField, auto RightField, size_t RawIndex = query::detail::unlimitedQueryRows, auto RightKey>
[[nodiscard]] auto joinOn(const PackedTable<RightKey>& right, query::JoinOptions options) const {
    return joinOn<LeftField, RightField, RawIndex>(right, options,
        [](const Entity&, const typename PackedTable<RightKey>::Entity&) { return true; });
}
