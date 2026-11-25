/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/detail/query/Optimize.hpp
#pragma once

static constexpr int queryPlanScoreFullFieldIndex = 10;
static constexpr int queryPlanScoreOrderedRange = 80;
static constexpr int queryPlanScoreNullEquality = 85;
static constexpr int queryPlanScoreInEquality = 90;
static constexpr int queryPlanScoreStringPrefix = 95;
static constexpr int queryPlanScoreEquality = 100;
static constexpr int queryPlanScoreOrUnion = 70;

struct QueryIndexStatistics {
    std::array<uint8_t, 8> prefix;
    size_t rows = 0;
    std::vector<std::vector<uint8_t>> sample;

    [[nodiscard]] double estimateRows(const QueryRange& range) const {
        if (sample.empty()) { return 0; }
        const auto lower = range.startKey.empty() ? sample.begin() : std::ranges::lower_bound(sample, range.startKey);
        const auto upper = range.endKey.empty() ? sample.end() : std::ranges::lower_bound(sample, range.endKey);
        if (upper <= lower) { return 0; }
        return static_cast<double>(upper - lower) / static_cast<double>(sample.size()) * static_cast<double>(rows);
    }
};

struct QueryStatistics {
    size_t tableRows = 0;
    std::vector<QueryIndexStatistics> indexes;
};

std::unique_ptr<QueryStatistics> queryStatistics_;

void collectQueryStatistics() {
    constexpr size_t sampleSize = 1024;
    auto statistics = std::make_unique<QueryStatistics>();
    resetTempBuffers();
    makePrefixStartEnd(pkPrefix_, scanStartBuffer_, scanEndBuffer_);
    statistics->tableRows = engine_->count(scanStartBuffer_, scanEndBuffer_);

    const auto collect = [&](const std::array<uint8_t, 8>& prefix) {
        QueryIndexStatistics index{prefix};
        makePrefixStartEnd(prefix, scanStartBuffer_, scanEndBuffer_);
        index.sample.reserve(sampleSize);
        std::mt19937_64 random{std::mt19937_64::default_seed};
        core::BufferArena arena;
        for (const auto& record : engine_->scan(arena, scanStartBuffer_, scanEndBuffer_)) {
            ++index.rows;
            if (index.sample.size() < sampleSize) { index.sample.emplace_back(record.key.begin(), record.key.end()); }
            else {
                const size_t position = std::uniform_int_distribution<size_t>{0, index.rows - 1}(random);
                if (position < sampleSize) { index.sample[position].assign(record.key.begin(), record.key.end()); }
            }
        }
        std::ranges::sort(index.sample);
        statistics->indexes.push_back(std::move(index));
    };
    for (const auto& index : indexes_) { collect(index.prefix); }
    for (const auto& index : prefixIndexes_) { collect(index.prefix); }
    queryStatistics_ = std::move(statistics);
}

[[nodiscard]] std::optional<QueryPlanCost> estimateQueryCost(
    const QueryPlan& indexPlan, std::optional<size_t> limit
) const {
    if (!queryStatistics_ || queryStatistics_->tableRows == 0) { return std::nullopt; }
    const double tableRows = static_cast<double>(queryStatistics_->tableRows);
    double candidates = 0;
    double startup = 0;
    // Costs are in units of a sequential row visit. A narrower range can have
    // lower startup, while each secondary-index candidate requires a point read.
    constexpr double scanStartupCost = 128;
    constexpr double indexedRowCost = 5;
    for (const auto& range : indexPlan.ranges) {
        const auto matchesPrefix = [&](const QueryIndexStatistics& index) {
            return range.startKey.size() >= index.prefix.size() &&
                std::equal(index.prefix.begin(), index.prefix.end(), range.startKey.begin());
        };
        const auto index = std::ranges::find_if(queryStatistics_->indexes, matchesPrefix);
        if (index == queryStatistics_->indexes.end() || index->rows != queryStatistics_->tableRows) { return std::nullopt; }
        const double rangeRows = index->estimateRows(range);
        candidates += rangeRows;
        startup += (scanStartupCost / 2) * (1 + rangeRows / tableRows);
    }

    // A sample can miss rare values. Cost estimates never prune any results.
    const double matches = std::clamp(candidates, 1.0, tableRows);
    const double fraction = limit ? std::min(1.0, static_cast<double>(*limit) / matches) : 1.0;
    return QueryPlanCost{
        queryStatistics_->tableRows, candidates,
        scanStartupCost + fraction * tableRows,
        startup + fraction * candidates * indexedRowCost
    };
}

// These types have exactly one stored key for each value that compares equal.
static constexpr bool primaryKeySupportsPointEquality =
    (std::is_integral_v<PK> && sizeof(PK) <= 8) || std::is_same_v<PK, std::string>;

void makePrimaryKeyPointPlan(const PK& key, QueryPlan& plan) const {
    pkKeyBuffer_.clear();
    encodePrimaryKeyBytes(key, pkKeyBuffer_);
    plan.pointPkBytes.emplace(pkKeyBuffer_.begin(), pkKeyBuffer_.end());
}

template <typename Column, typename Lit>
[[nodiscard]] bool tryMakePrimaryKeyColumnPlan(const Lit& literal, QueryPlan& plan) const {
    if constexpr (sameMemberPointer<Column::fieldPtr, PrimaryKeyPtr>() &&
                  ((std::is_integral_v<PK> && std::is_integral_v<Lit>) ||
                   (std::is_same_v<PK, std::string> && std::is_same_v<Lit, std::string>))) {
        PK key{};
        if (!literalToField<PK>(literal, key)) { return false; }
        makePrimaryKeyPointPlan(key, plan);
        return true;
    }
    else { return false; }
}

template <typename L, typename R>
[[nodiscard]] bool tryMakePrimaryKeyPlan(const query::Compare<query::Op::EQ, L, R>& expr, QueryPlan& plan) const {
    if constexpr (query::isColumn<L> && query::isLiteral<R>) {
        return tryMakePrimaryKeyColumnPlan<std::remove_cvref_t<L>>(query::literalValue(expr.rhs), plan);
    }
    else if constexpr (query::isLiteral<L> && query::isColumn<R>) {
        return tryMakePrimaryKeyColumnPlan<std::remove_cvref_t<R>>(query::literalValue(expr.lhs), plan);
    }
    else { return false; }
}

template <typename Expr>
[[nodiscard]] bool tryMakePrimaryKeyPlan(const Expr& expr, QueryPlan& plan) const {
    if constexpr (query::isAnd<Expr>) {
        return tryMakePrimaryKeyPlan(expr.lhs, plan) || tryMakePrimaryKeyPlan(expr.rhs, plan);
    }
    else { return false; }
}

template <typename IndexedPlanner>
[[nodiscard]] QueryPlan selectQueryPlan(query::ScanMode mode, std::optional<size_t> limit, IndexedPlanner tryIndexed) const {
    if (limit == 0) { return {}; }
    resetTempBuffers();
    std::optional<QueryPlanCost> cost;
    if (mode != query::ScanMode::FORCE_TABLE_SCAN) {
        QueryPlan plan;
        if (tryIndexed(plan)) {
            if (mode == query::ScanMode::FORCE_INDEX || plan.pointPkBytes || plan.ranges.empty()) { return plan; }
            cost = estimateQueryCost(plan, limit);
            if (!cost || cost->indexCost <= cost->tableCost) {
                plan.cost = cost;
                return plan;
            }
        }
        else if (mode == query::ScanMode::FORCE_INDEX) {
            plan.requiredIndexUnavailable = true;
            return plan;
        }
    }

    QueryPlan plan;
    plan.cost = cost;
    makePrefixStartEnd(pkPrefix_, scanStartBuffer_, scanEndBuffer_);
    addQueryRange(plan, scanStartBuffer_, scanEndBuffer_, 0);
    return plan;
}

template <typename Expr>
[[nodiscard]] QueryPlan makeQueryPlan(const Expr& expr, query::ScanMode mode, std::optional<size_t> limit) const {
    return selectQueryPlan(mode, limit, [&](QueryPlan& plan) {
        if constexpr (primaryKeySupportsPointEquality) {
            if (tryMakePrimaryKeyPlan(expr, plan)) { return true; }
        }
        return tryMakeIndexPlan(expr, plan);
    });
}

[[nodiscard]] QueryPlan selectBytecodeQueryPlan(
    const query::bytecode::PreparedQuery<Entity>& query, query::ScanMode mode, std::optional<size_t> limit
) const {
    return selectQueryPlan(mode, limit, [&](QueryPlan& plan) { return tryMakeBytecodeIndexedPlan(query, plan); });
}

[[nodiscard]] std::string_view queryRangeIndexName(const QueryRange& range) const {
    const auto find = [&](const auto& indexes) -> std::string_view {
        const std::span<const uint8_t> key = range.startKey.empty() ? range.endKey : range.startKey;
        for (const auto& index : indexes) {
            if (key.size() >= index.prefix.size() &&
                std::equal(index.prefix.begin(), index.prefix.end(), key.begin())) { return index.fieldName; }
        }
        return {};
    };
    return range.prefixIndexPkOffset ? find(prefixIndexes_) : find(indexes_);
}

[[nodiscard]] std::string explainQueryPlan(
    const QueryPlan& plan, query::ScanMode mode, std::optional<size_t> limit, std::string_view predicate
) const {
    std::string_view access;
    std::string_view reason;
    if (limit == 0) {
        access = "empty";
        reason = "limit_zero";
    }
    else if (plan.requiredIndexUnavailable) {
        access = "unavailable";
        reason = "no_usable_index";
    }
    else if (plan.pointPkBytes) {
        access = "primary_key";
        reason = "primary_key_equality";
    }
    else if (plan.ranges.empty()) {
        access = "empty";
        reason = "empty_index_ranges";
    }
    else if (plan.kind == QuerySourceKind::INDEX) {
        access = "index_scan";
        reason = plan.cost ? "cost_prefers_index" : "indexed_predicate";
    }
    else {
        access = "table_scan";
        reason = mode == query::ScanMode::FORCE_TABLE_SCAN ? "table_scan_requested" :
            plan.cost ? "cost_prefers_table_scan" : "no_usable_index";
    }

    std::string text = "access=";
    text.append(access);
    text.append("\nreason=").append(reason);
    text.append("\nscan_mode=").append(
        mode == query::ScanMode::FORCE_TABLE_SCAN ? "force_table_scan" :
        mode == query::ScanMode::FORCE_INDEX ? "force_index" : "auto"
    );
    text.append("\nranges=").append(std::to_string(plan.ranges.size()));
    std::vector<std::string_view> names;
    if (plan.kind == QuerySourceKind::INDEX) {
        for (const auto& range : plan.ranges) {
            const auto name = queryRangeIndexName(range);
            if (name.empty() || std::ranges::find(names, name) != names.end()) { continue; }
            text.append(names.empty() ? "\nindexes=" : ",").append(name);
            names.push_back(name);
        }
    }
    text.append("\npredicate=").append(predicate);
    text.append("\nlimit=").append(limit ? std::to_string(*limit) : "none");
    if (plan.cost) {
        text.append("\nestimated_table_rows=").append(std::to_string(plan.cost->tableRows));
        text.append("\nestimated_index_candidates=").append(std::to_string(plan.cost->indexCandidates));
        text.append("\ncost_table_scan=").append(std::to_string(plan.cost->tableCost));
        text.append("\ncost_index_scan=").append(std::to_string(plan.cost->indexCost));
    }
    return text;
}

[[nodiscard]] static int compareRangeKey(const std::vector<uint8_t>& lhs, const std::vector<uint8_t>& rhs) {
    return std::lexicographical_compare(lhs.begin(), lhs.end(), rhs.begin(), rhs.end())
               ? -1
               : (std::lexicographical_compare(rhs.begin(), rhs.end(), lhs.begin(), lhs.end()) ? 1 : 0);
}

[[nodiscard]] static int compareRangeStart(const std::vector<uint8_t>& lhs, const std::vector<uint8_t>& rhs) {
    if (lhs.empty()) { return rhs.empty() ? 0 : -1; }
    if (rhs.empty()) { return 1; }
    return compareRangeKey(lhs, rhs);
}

[[nodiscard]] static int compareRangeEnd(const std::vector<uint8_t>& lhs, const std::vector<uint8_t>& rhs) {
    if (lhs.empty()) { return rhs.empty() ? 0 : 1; }
    if (rhs.empty()) { return -1; }
    return compareRangeKey(lhs, rhs);
}

[[nodiscard]] static bool rangeMetadataCompatible(const QueryRange& lhs, const QueryRange& rhs) noexcept {
    return lhs.indexSearchPrefixSize == rhs.indexSearchPrefixSize && lhs.dynamicIndexPkOffset == rhs.dynamicIndexPkOffset && lhs.
        prefixIndexPkOffset == rhs.prefixIndexPkOffset;
}

[[nodiscard]] static bool rangesHaveSameNamespace(const QueryRange& lhs, const QueryRange& rhs) {
    constexpr size_t namespaceBytes = 8;
    if (lhs.startKey.size() < namespaceBytes || rhs.startKey.size() < namespaceBytes) { return false; }
    return std::equal(lhs.startKey.begin(), lhs.startKey.begin() + namespaceBytes, rhs.startKey.begin());
}

[[nodiscard]] static bool rangesCanIntersect(const QueryRange& lhs, const QueryRange& rhs) {
    return rangeMetadataCompatible(lhs, rhs) && rangesHaveSameNamespace(lhs, rhs);
}

[[nodiscard]] static bool intersectRange(const QueryRange& lhs, const QueryRange& rhs, QueryRange& out) {
    out = lhs;
    if (compareRangeStart(rhs.startKey, out.startKey) > 0) { out.startKey = rhs.startKey; }
    if (compareRangeEnd(rhs.endKey, out.endKey) < 0) { out.endKey = rhs.endKey; }
    out.dedupeIndexPks = lhs.dedupeIndexPks || rhs.dedupeIndexPks;
    return out.endKey.empty() || compareRangeKey(out.startKey, out.endKey) < 0;
}

[[nodiscard]] static bool tryIntersectIndexPlans(const QueryPlan& lhs, const QueryPlan& rhs, QueryPlan& out) {
    if (lhs.kind != QuerySourceKind::INDEX || rhs.kind != QuerySourceKind::INDEX) { return false; }

    std::vector<QueryRange> ranges;
    ranges.reserve(lhs.ranges.size() * rhs.ranges.size());
    for (const auto& lhsRange : lhs.ranges) {
        for (const auto& rhsRange : rhs.ranges) {
            if (!rangesCanIntersect(lhsRange, rhsRange)) { return false; }
            QueryRange intersection;
            if (intersectRange(lhsRange, rhsRange, intersection)) { ranges.push_back(std::move(intersection)); }
        }
    }
    out.kind = QuerySourceKind::INDEX;
    out.ranges = std::move(ranges);
    out.score = lhs.score < rhs.score ? lhs.score : rhs.score;
    return true;
}

[[nodiscard]] static bool rangesCanMerge(const QueryRange& lhs, const QueryRange& rhs) {
    return rangeMetadataCompatible(lhs, rhs) && rangesHaveSameNamespace(lhs, rhs) && (lhs.endKey.empty() || compareRangeStart(
        rhs.startKey,
        lhs.endKey
    ) <= 0);
}

static void mergeIndexPlanRanges(QueryPlan& plan) {
    if (plan.kind != QuerySourceKind::INDEX || plan.ranges.size() < 2) { return; }

    std::sort(
        plan.ranges.begin(),
        plan.ranges.end(),
        [](const QueryRange& lhs, const QueryRange& rhs) {
            const int start = compareRangeStart(lhs.startKey, rhs.startKey);
            if (start != 0) { return start < 0; }
            return compareRangeEnd(lhs.endKey, rhs.endKey) < 0;
        }
    );

    std::vector<QueryRange> merged;
    merged.reserve(plan.ranges.size());
    for (auto& range : plan.ranges) {
        if (merged.empty() || !rangesCanMerge(merged.back(), range)) {
            merged.push_back(std::move(range));
            continue;
        }

        auto& current = merged.back();
        if (compareRangeEnd(range.endKey, current.endKey) > 0) { current.endKey = std::move(range.endKey); }
        current.dedupeIndexPks = current.dedupeIndexPks || range.dedupeIndexPks;
    }
    plan.ranges = std::move(merged);
}

void addQueryRange(
    QueryPlan& plan,
    std::span<const uint8_t> startKey,
    std::span<const uint8_t> endKey,
    size_t indexSearchPrefixSize,
    bool dynamicIndexPkOffset = false,
    bool prefixIndexPkOffset = false,
    bool dedupeIndexPks = false
) const {
    QueryRange range;
    range.startKey.assign(startKey.begin(), startKey.end());
    range.endKey.assign(endKey.begin(), endKey.end());
    range.indexSearchPrefixSize = indexSearchPrefixSize;
    range.dynamicIndexPkOffset = dynamicIndexPkOffset;
    range.prefixIndexPkOffset = prefixIndexPkOffset;
    range.dedupeIndexPks = dedupeIndexPks;
    plan.ranges.push_back(std::move(range));
}

template <typename Expr>
[[nodiscard]] bool tryMakeIndexPlan(const Expr& expr, QueryPlan& plan) const {
    using E = std::remove_cvref_t<Expr>;
    if constexpr (query::isAnd<E>) {
        QueryPlan lhsPlan;
        QueryPlan rhsPlan;
        const bool lhsUsable = tryMakeIndexPlan(expr.lhs, lhsPlan);
        const bool rhsUsable = tryMakeIndexPlan(expr.rhs, rhsPlan);
        if (!lhsUsable && !rhsUsable) { return false; }
        if (lhsUsable && rhsUsable && tryIntersectIndexPlans(lhsPlan, rhsPlan, plan)) { return true; }
        if (!rhsUsable || (lhsUsable && lhsPlan.score >= rhsPlan.score)) { plan = std::move(lhsPlan); }
        else { plan = std::move(rhsPlan); }
        return true;
    }
    else if constexpr (query::isOr<E>) {
        QueryPlan lhsPlan;
        QueryPlan rhsPlan;
        const bool lhsUsable = tryMakeIndexPlan(expr.lhs, lhsPlan);
        const bool rhsUsable = tryMakeIndexPlan(expr.rhs, rhsPlan);
        if (!lhsUsable || !rhsUsable) { return false; }

        plan.kind = QuerySourceKind::INDEX;
        plan.ranges = std::move(lhsPlan.ranges);
        plan.ranges.insert(
            plan.ranges.end(),
            std::make_move_iterator(rhsPlan.ranges.begin()),
            std::make_move_iterator(rhsPlan.ranges.end())
        );
        for (auto& range : plan.ranges) { range.dedupeIndexPks = true; }
        mergeIndexPlanRanges(plan);

        const int lowerScore = lhsPlan.score < rhsPlan.score ? lhsPlan.score : rhsPlan.score;
        plan.score = lowerScore < queryPlanScoreOrUnion ? lowerScore : queryPlanScoreOrUnion;
        return true;
    }
    else if constexpr (query::isCompare<E>) { return tryMakeCompareIndexPlan(expr, plan); }
    else if constexpr (query::isNot<E>) { return tryMakeNotIndexPlan(expr, plan); }
    else if constexpr (query::isUnary<E>) { return tryMakeUnaryIndexPlan(expr, plan); }
    else { return false; }
}

template <query::Op Operator, typename L, typename R>
[[nodiscard]] bool tryMakeCompareIndexPlan(const query::Compare<Operator, L, R>& expr, QueryPlan& plan) const {
    if constexpr (query::isColumn<L>&& query::isLiteral<R>) {
        return tryMakeFieldIndexPlan < Operator, std::remove_cvref_t<L>::fieldPtr > (query::literalValue(expr.rhs), plan);
    }
    else if constexpr (query::isLiteral<L>&& query::isColumn<R>) {
        return tryMakeFieldIndexPlan < query::swappedCompareOp < Operator >, std::remove_cvref_t<R>::fieldPtr > (query::literalValue(
            expr.lhs
        ), plan);
    }
    else { return false; }
}

template <typename X>
[[nodiscard]] bool tryMakeNotIndexPlan(const query::Not<X>& expr, QueryPlan& plan) const {
    using E = std::remove_cvref_t<X>;
    if constexpr (query::isCompare<E>) { return tryMakeCompareIndexSourcePlan(expr.x, plan); }
    else if constexpr (query::isUnary<E>) { return tryMakeNegatedUnaryIndexPlan(expr.x, plan); }
    else { return false; }
}

template <query::Op Operator, typename X>
[[nodiscard]] bool tryMakeNegatedUnaryIndexPlan(const query::Unary<Operator, X>&, QueryPlan& plan) const {
    if constexpr (Operator == query::Op::IS_NULL && query::isColumn<X>) {
        return tryMakeNullIndexPlan<query::Op::IS_NOT_NULL, std::remove_cvref_t<X>::fieldPtr>(plan);
    }
    else if constexpr (Operator == query::Op::IS_NOT_NULL && query::isColumn<X>) {
        return tryMakeNullIndexPlan<query::Op::IS_NULL, std::remove_cvref_t<X>::fieldPtr>(plan);
    }
    else { return false; }
}

template <query::Op Operator, typename L, typename R>
[[nodiscard]] bool tryMakeCompareIndexSourcePlan(const query::Compare<Operator, L, R>&, QueryPlan& plan) const {
    if constexpr (query::isColumn<L>&& query::isLiteral<R>) { return tryMakeFieldIndexSourcePlan<std::remove_cvref_t<L>::fieldPtr>(plan); }
    else if constexpr (query::isLiteral<L>&& query::isColumn<R>) {
        return tryMakeFieldIndexSourcePlan<std::remove_cvref_t<R>::fieldPtr>(plan);
    }
    else { return false; }
}

template <query::Op Operator, typename X>
[[nodiscard]] bool tryMakeUnaryIndexPlan(const query::Unary<Operator, X>&, QueryPlan& plan) const {
    if constexpr ((Operator == query::Op::IS_NULL || Operator == query::Op::IS_NOT_NULL) && query::isColumn<X>) {
        return tryMakeNullIndexPlan < Operator, std::remove_cvref_t<X>::fieldPtr > (plan);
    }
    else { return false; }
}

template <auto FieldPtr>
[[nodiscard]] const IndexDef* findIndexDefFor() const {
    const std::string_view fieldName = binpack::detail::memberName<FieldPtr>();
    for (const auto& idx : indexes_) { if (idx.fieldName == fieldName) { return &idx; } }
    return nullptr;
}

template <auto FieldPtr>
[[nodiscard]] const PrefixIndexDef* findPrefixIndexDefFor() const {
    const std::string_view fieldName = binpack::detail::memberName<FieldPtr>();
    for (const auto& idx : prefixIndexes_) { if (idx.fieldName == fieldName) { return &idx; } }
    return nullptr;
}

template <typename Field, typename Lit>
[[nodiscard]] static bool literalToField(const Lit& literal, Field& out) {
    if constexpr (std::is_same_v<Field, std::string>) {
        if constexpr (std::is_convertible_v<Lit, std::string_view>) {
            out = std::string{std::string_view{literal}};
            return true;
        }
        else { return false; }
    }
    else if constexpr (std::is_integral_v<Field> && std::is_integral_v<Lit>) {
        if (!query::integerFits<Field>(literal)) { return false; }
        out = static_cast<Field>(literal);
        return true;
    }
    else if constexpr (std::is_arithmetic_v<Field> && std::is_arithmetic_v<Lit>) {
        // Mixed floating-point comparisons can round in either direction, so a
        // converted literal is not a safe index boundary or equality key.
        if constexpr (!std::is_same_v<Field, Lit>) { return false; }
        else {
            out = literal;
            return true;
        }
    }
    else if constexpr (std::is_constructible_v<Field, Lit>) {
        out = Field{literal};
        return true;
    }
    else if constexpr (std::is_convertible_v<Lit, Field>) {
        out = literal;
        return true;
    }
    else { return false; }
}

[[nodiscard]] static bool likePatternToPrefix(std::string_view pattern, std::string_view& prefix) {
    const size_t wildcard = pattern.find_first_of("%_");
    if (wildcard == std::string_view::npos) {
        prefix = pattern;
        return true;
    }
    if (pattern[wildcard] != '%' || wildcard + 1 != pattern.size()) { return false; }
    prefix = pattern.substr(0, wildcard);
    return true;
}

template <auto FieldPtr>
[[nodiscard]] bool tryMakePrefixIndexPlan(std::string_view prefix, QueryPlan& plan) const {
    const PrefixIndexDef* idx = findPrefixIndexDefFor<FieldPtr>();
    if (idx == nullptr) { return false; }

    fieldBuffer_.clear();
    encodePrefixIndexStringSegment(prefix, fieldBuffer_, false);
    makePrefixIndexSearchPrefix(idx->prefix, fieldBuffer_, scanStartBuffer_);
    scanEndBuffer_ = scanStartBuffer_;
    if (!detail::incrementLexicographicBytes(scanEndBuffer_.data(), scanEndBuffer_.size())) { scanEndBuffer_.clear(); }

    plan.kind = QuerySourceKind::INDEX;
    plan.ranges.clear();
    plan.score = queryPlanScoreStringPrefix;
    addQueryRange(plan, scanStartBuffer_, scanEndBuffer_, 0, false, true, false);
    return true;
}

[[nodiscard]] bool tryMakeFullFieldIndexPlan(
    const std::array<uint8_t, 8>& indexPrefix,
    QueryPlan& plan,
    int score = queryPlanScoreFullFieldIndex
) const {
    makePrefixStartEnd(indexPrefix, scanStartBuffer_, scanEndBuffer_);
    plan.kind = QuerySourceKind::INDEX;
    plan.ranges.clear();
    plan.score = score;
    addQueryRange(plan, scanStartBuffer_, scanEndBuffer_, 0, true, false, true);
    return true;
}

template <auto FieldPtr>
[[nodiscard]] bool tryMakeFieldIndexSourcePlan(QueryPlan& plan) const {
    const IndexDef* idx = findIndexDefFor<FieldPtr>();
    if (idx == nullptr) { return false; }
    return tryMakeFullFieldIndexPlan(idx->prefix, plan);
}

template <typename Field>
void addEncodedEqualityRange(const IndexDef& idx, const Field& value, QueryPlan& plan, bool dedupeIndexPks) const {
    fieldBuffer_.clear();
    encodeIndexFieldValue(value, fieldBuffer_);
    makeIndexSearchPrefix(idx.prefix, fieldBuffer_, scanStartBuffer_);
    scanEndBuffer_ = scanStartBuffer_;
    if (!detail::incrementLexicographicBytes(scanEndBuffer_.data(), scanEndBuffer_.size())) { scanEndBuffer_.clear(); }
    addQueryRange(plan, scanStartBuffer_, scanEndBuffer_, scanStartBuffer_.size(), false, false, dedupeIndexPks);
}

template <typename Field>
void addEqualityIndexRange(const IndexDef& idx, const Field& value, QueryPlan& plan, bool dedupeIndexPks = false) const {
    // Stored index keys distinguish the signs of zero, but equality does not.
    if constexpr (std::is_floating_point_v<Field>) {
        if (value == Field{0}) {
            addEncodedEqualityRange(idx, -Field{0}, plan, dedupeIndexPks);
            addEncodedEqualityRange(idx, Field{0}, plan, dedupeIndexPks);
            return;
        }
    }
    else if constexpr (query::isOptional<Field>) {
        using Inner = typename Field::value_type;
        if constexpr (std::is_floating_point_v<Inner>) {
            if (value && *value == Inner{0}) {
                addEncodedEqualityRange(idx, Field{-Inner{0}}, plan, dedupeIndexPks);
                addEncodedEqualityRange(idx, Field{Inner{0}}, plan, dedupeIndexPks);
                return;
            }
        }
    }
    addEncodedEqualityRange(idx, value, plan, dedupeIndexPks);
}

template <query::Op Operator, typename Field>
void addOrderedIndexRange(const IndexDef& idx, const Field& value, QueryPlan& plan) const {
    fieldBuffer_.clear();
    Field boundaryValue = value;
    if constexpr (std::is_floating_point_v<Field>) {
        if (value == Field{0}) {
            constexpr bool negativeZero = Operator == query::Op::GE || Operator == query::Op::LT;
            boundaryValue = negativeZero ? -Field{0} : Field{0};
        }
    }
    encodeIndexFieldValue(boundaryValue, fieldBuffer_);

    ArenaByteBuffer boundary{tempArena_.get()};
    makeIndexSearchPrefix(idx.prefix, fieldBuffer_, boundary);
    const size_t pkOffset = boundary.size();

    makePrefixStartEnd(idx.prefix, scanStartBuffer_, scanEndBuffer_);

    if constexpr (Operator == query::Op::GT) {
        scanStartBuffer_ = boundary;
        if (!detail::incrementLexicographicBytes(scanStartBuffer_.data(), scanStartBuffer_.size())) { scanStartBuffer_.clear(); }
    }
    else if constexpr (Operator == query::Op::GE) { scanStartBuffer_ = boundary; }
    else if constexpr (Operator == query::Op::LT) { scanEndBuffer_ = boundary; }
    else if constexpr (Operator == query::Op::LE) {
        scanEndBuffer_ = boundary;
        if (!detail::incrementLexicographicBytes(scanEndBuffer_.data(), scanEndBuffer_.size())) { scanEndBuffer_.clear(); }
    }

    addQueryRange(plan, scanStartBuffer_, scanEndBuffer_, pkOffset);
}

template <typename Field>
static constexpr bool orderedIndexRangeSupportedV = (std::is_arithmetic_v<Field> && !std::is_same_v<Field, bool>);

template <typename Field, typename Values>
[[nodiscard]] bool tryMakeInIndexPlan(const IndexDef& idx, const Values& values, QueryPlan& plan) const {
    if constexpr (requires { std::begin(values); std::end(values); }) {
        plan.kind = QuerySourceKind::INDEX;
        plan.ranges.clear();
        plan.score = queryPlanScoreInEquality;
        for (const auto& literal : values) {
            Field value{};
            if (!literalToField<Field>(literal, value)) { return false; }
            addEqualityIndexRange(idx, value, plan, true);
        }
        return true;
    }
    else { return false; }
}

template <query::Op Operator, auto FieldPtr>
[[nodiscard]] bool tryMakeNullIndexPlan(QueryPlan& plan) const {
    using Field = binpack::detail::memberOf<FieldPtr>;
    if constexpr (!query::isOptional<Field>) { return false; }
    else {
        const IndexDef* idx = findIndexDefFor<FieldPtr>();
        if (idx == nullptr) { return false; }

        if constexpr (Operator == query::Op::IS_NULL) {
            plan.kind = QuerySourceKind::INDEX;
            plan.ranges.clear();
            plan.score = queryPlanScoreNullEquality;
            addEqualityIndexRange(*idx, Field{}, plan);
            return true;
        }
        else { return tryMakeFullFieldIndexPlan(idx->prefix, plan); }
    }
}

template <query::Op Operator, auto FieldPtr, typename Lit>
[[nodiscard]] bool tryMakeFieldIndexPlan(const Lit& literal, QueryPlan& plan) const {
    using Field = binpack::detail::memberOf<FieldPtr>;
    const IndexDef* idx = findIndexDefFor<FieldPtr>();

    if constexpr (Operator == query::Op::STARTS_WITH) {
        if constexpr (query::isStringLikeV<Field>&& query::isStringLikeV<Lit>) {
            if (tryMakePrefixIndexPlan<FieldPtr>(std::string_view{literal}, plan)) { return true; }
            return idx != nullptr && tryMakeFullFieldIndexPlan(idx->prefix, plan);
        }
        else { return false; }
    }
    else if constexpr (Operator == query::Op::LIKE) {
        if constexpr (query::isStringLikeV<Field>&& query::isStringLikeV<Lit>) {
            const std::string_view pattern{literal};
            if (pattern.find_first_of("%_") != std::string_view::npos) {
                std::string_view prefix;
                if (likePatternToPrefix(pattern, prefix)) { if (tryMakePrefixIndexPlan<FieldPtr>(prefix, plan)) { return true; } }
                return idx != nullptr && tryMakeFullFieldIndexPlan(idx->prefix, plan);
            }
            if (idx == nullptr) { return false; }

            Field value{};
            if (!literalToField<Field>(pattern, value)) { return false; }
            plan.kind = QuerySourceKind::INDEX;
            plan.ranges.clear();
            plan.score = queryPlanScoreEquality;
            addEqualityIndexRange(*idx, value, plan);
            return true;
        }
        else { return false; }
    }
    else if constexpr (Operator == query::Op::EQ) {
        if (idx == nullptr) { return false; }
        Field value{};
        if (!literalToField<Field>(literal, value)) { return false; }
        plan.kind = QuerySourceKind::INDEX;
        plan.ranges.clear();
        plan.score = queryPlanScoreEquality;
        addEqualityIndexRange(*idx, value, plan);
        return true;
    }
    else if constexpr (Operator == query::Op::NE) {
        if (idx == nullptr) { return false; }
        Field value{};
        if (!literalToField<Field>(literal, value)) { return false; }
        return tryMakeFullFieldIndexPlan(idx->prefix, plan);
    }
    else if constexpr (Operator == query::Op::IN_LIST) {
        if (idx == nullptr) { return false; }
        return tryMakeInIndexPlan<Field>(*idx, literal, plan);
    }
    else if constexpr (Operator == query::Op::NOT_IN) {
        if (idx == nullptr) { return false; }
        if constexpr (requires { std::begin(literal); std::end(literal); }) { return tryMakeFullFieldIndexPlan(idx->prefix, plan); }
        else { return false; }
    }
    else if constexpr (Operator == query::Op::CONTAINS || Operator == query::Op::ENDS_WITH) {
        if (idx == nullptr) { return false; }
        if constexpr (query::isStringLikeV<Field>&& query::isStringLikeV<Lit>) { return tryMakeFullFieldIndexPlan(idx->prefix, plan); }
        else { return false; }
    }
    else if constexpr (Operator == query::Op::GT || Operator == query::Op::GE || Operator == query::Op::LT || Operator == query::Op::LE) {
        if (idx == nullptr) { return false; }
        if constexpr (orderedIndexRangeSupportedV<Field>) {
            Field value{};
            if (!literalToField<Field>(literal, value)) { return false; }
            plan.kind = QuerySourceKind::INDEX;
            plan.ranges.clear();
            plan.score = queryPlanScoreOrderedRange;
            addOrderedIndexRange<Operator>(*idx, value, plan);
            return true;
        }
        else { return false; }
    }
    else { return false; }
}
