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
        explicit QueryIndexWrite(const PackedTable& table, bool maintainsAdvancedIndexes = false) : writers_{*table.writers_} {
            writers_.writesStarted.fetch_add(1);
            for (auto* index = writers_.firstQueryIndex.load(); index != nullptr; index = index->next) {
                const auto& prefix = index->prefix;
                const auto secondary = std::ranges::find(table.indexes_, prefix, &IndexDef::prefix);
                const auto prefixIndex = std::ranges::find(table.prefixIndexes_, prefix, &PrefixIndexDef::prefix);
                const bool registered = secondary != table.indexes_.end() || prefixIndex != table.prefixIndexes_.end();
                const bool advanced = (secondary != table.indexes_.end() && secondary->encodeElements) ||
                    (prefixIndex != table.prefixIndexes_.end() && !prefixIndex->compositeFields.empty());
                if (!registered || (advanced && !maintainsAdvancedIndexes)) {
                    index->invalidations.fetch_add(1);
                }
            }
        }

        ~QueryIndexWrite() {
            if (std::uncaught_exceptions() > exceptions_) {
                for (auto* index = writers_.firstQueryIndex.load(); index != nullptr; index = index->next) {
                    index->invalidations.fetch_add(1);
                }
            }
            writers_.writesFinished.fetch_add(1);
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
    if constexpr (std::is_same_v<Index, IndexDef>) {
        if (index.encodeElements && !canGroupIndexDelete()) { return; }
    }
    auto& coverage = writers_->registerQueryIndex(index.prefix);
    if (coverage.covered()) { return; }
    const auto generation = coverage.invalidations.load();
    const auto stamp = writers_->idleWriteStamp();
    if (!stamp) { return; }
    auto snapshot = engine::detail::QueryIndexReader::begin(*engine_);
    if (!snapshot || writers_->idleWriteStamp() != stamp) { return; }

    core::BufferArena scanArena;
    core::BufferArena scratch;
    const auto end = nextKeyPrefix(pkPrefix_);
    auto rows = snapshot->scan(scanArena, pkPrefix_, end);
    size_t expectedEntries = 0;
    for (const auto& row : rows) {
        if (row.key.size() < pkPrefix_.size() || std::memcmp(row.key.data(), pkPrefix_.data(), pkPrefix_.size()) != 0) { break; }
        {
            ArenaByteBuffer field{&scratch}, key{&scratch};
            const auto entity = binpack::BinPack::decode<Entity>(row.value);
            if constexpr (std::is_same_v<Index, IndexDef>) {
                if (!forEachSecondaryValue(index, entity, field, [&](auto value) {
                    makeIndexKey(index.prefix, value, row.key, key);
                    if (!snapshot->get(key)) { return false; }
                    if (index.encodeElements) { ++expectedEntries; }
                    return true;
                })) { return; }
            }
            else {
                index.encodeField(entity, field);
                makePrefixIndexKey(index.prefix, field, row.key, key);
                if (!snapshot->get(key)) { return; }
            }
        }
        scanArena.reset();
        scratch.reset();
    }
    if constexpr (std::is_same_v<Index, IndexDef>) {
        if (index.encodeElements) {
            const auto indexEnd = nextKeyPrefix(index.prefix);
            for (const auto& row : snapshot->scan(scanArena, index.prefix, indexEnd)) {
                if (row.key.size() < index.prefix.size() ||
                    !std::ranges::equal(row.key.first(index.prefix.size()), index.prefix)) { break; }
                if (expectedEntries == 0) { return; }
                --expectedEntries;
                scanArena.reset();
            }
            if (expectedEntries != 0) { return; }
        }
    }
    // A later incompatible or failed write can invalidate the proof even as it is published.
    if (writers_->idleWriteStamp() == stamp) { coverage.publish(generation); }
}

struct QueryKeySample {
    std::array<uint8_t, 8> prefix;
    size_t entries = 0;
    std::vector<std::vector<uint8_t>> keys;
    double meanKeyBytes = 0;
};

struct QueryStatistics {
    QueryKeySample primary;
    std::vector<QueryKeySample> indexes;
    double meanRowBytes = 0;
};

enum class QueryAccessKind { table, primary, secondary, prefix, composite, indexUnion, indexIntersection };

struct QueryAccess {
    QueryAccessKind kind = QueryAccessKind::table;
    std::array<uint8_t, 8> prefix{};
    std::vector<uint8_t> start{};
    std::vector<uint8_t> end{};
    size_t pkOffset = 0;
    unsigned score = 0;
    bool point = false;
    bool needsSort = false;
    bool coversPredicate = false;
    std::vector<std::vector<QueryAccess>> alternatives{};
    std::optional<double> estimatedCandidates{};
    std::optional<double> estimatedCost{};

    [[nodiscard]] bool secondary() const {
        return kind == QueryAccessKind::secondary || kind == QueryAccessKind::prefix || kind == QueryAccessKind::composite;
    }

    [[nodiscard]] bool combined() const {
        return kind == QueryAccessKind::indexUnion || kind == QueryAccessKind::indexIntersection;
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

template <typename Bounds>
void addCompositeQueryAccess(const Bounds& bounds, std::vector<QueryAccess>& plans) const {
    using query::detail::IndexOp;
    struct Segment {
        std::optional<std::vector<uint8_t>> equality;
        std::vector<std::pair<IndexOp, std::vector<uint8_t>>> intervals;
    };
    for (const auto& index : prefixIndexes_) {
        if (index.compositeFields.empty()) { continue; }
        std::vector<Segment> segments(index.compositeFields.size());
        const auto collect = [&](const auto& bound) {
            using Bound = std::remove_cvref_t<decltype(bound)>;
            if constexpr (requires { Bound::member; }) {
                using Field = binpack::detail::memberOf<Bound::member>;
                using Value = std::remove_cvref_t<decltype(bound.value)>;
                if constexpr ((std::is_integral_v<Field> && std::is_integral_v<Value>) ||
                    (std::is_same_v<Field, std::string> && std::is_same_v<Value, std::string>)) {
                    if constexpr (std::is_integral_v<Field>) {
                        if (!detail::integerFits<Field>(bound.value)) { return; }
                    }
                    else if (bound.op != IndexOp::equal) { return; }
                    if (bound.op == IndexOp::prefix) { return; }
                    const auto field = binpack::detail::memberName<Bound::member>();
                    const auto at = std::ranges::find(index.compositeFields, field);
                    if (at == index.compositeFields.end()) { return; }
                    auto& segment = segments[static_cast<size_t>(at - index.compositeFields.begin())];
                    std::vector<uint8_t> encoded;
                    encodeCompositeSegment(static_cast<Field>(bound.value), encoded);
                    if (bound.op == IndexOp::equal) { segment.equality = std::move(encoded); }
                    else { segment.intervals.emplace_back(bound.op, std::move(encoded)); }
                }
            }
        };
        std::apply([&](const auto&... bound) { (collect(bound), ...); }, bounds);
        if (!std::all_of(segments.begin(), segments.end() - 1, [](const Segment& part) { return part.equality.has_value(); })) {
            continue;
        }
        auto prefix = std::vector<uint8_t>{index.prefix.begin(), index.prefix.end()};
        for (auto it = segments.begin(); it != segments.end() - 1; ++it) {
            prefix.insert(prefix.end(), it->equality->begin(), it->equality->end());
        }
        const auto& last = segments.back();
        if (last.equality) {
            prefix.insert(prefix.end(), last.equality->begin(), last.equality->end());
            plans.push_back({.kind = QueryAccessKind::composite, .prefix = index.prefix, .start = prefix,
                .end = nextKeyPrefix(prefix), .pkOffset = prefix.size(), .score = 85});
        }
        else if (index.trailingCompositeWidth != 0) {
            QueryAccess plan{.kind = QueryAccessKind::composite, .prefix = index.prefix, .start = prefix,
                .end = nextKeyPrefix(prefix), .pkOffset = prefix.size() + index.trailingCompositeWidth,
                .score = 65, .needsSort = true};
            for (const auto& [op, value] : last.intervals) {
                auto boundary = prefix;
                boundary.insert(boundary.end(), value.begin(), value.end());
                if (op == IndexOp::greater || op == IndexOp::lessEqual) { boundary = nextKeyPrefix(boundary); }
                if (op == IndexOp::greater || op == IndexOp::greaterEqual) {
                    if (boundary.empty()) { plan.start = plan.end = prefix; break; }
                    plan.start = std::max(plan.start, boundary);
                }
                else if (!boundary.empty()) {
                    if (plan.end.empty() || boundary < plan.end) { plan.end = std::move(boundary); }
                }
            }
            plans.push_back(std::move(plan));
        }
    }
}


// Statistics affect cost only. Each chosen access still needs valid coverage and residual evaluation.
[[nodiscard]] static std::optional<double> estimateQueryCandidates(const QueryAccess& access, const QueryStatistics& stats) {
    if (access.empty()) { return 0; }
    if (access.point) { return 1; }
    if (access.kind == QueryAccessKind::table) { return static_cast<double>(stats.primary.entries); }
    if (access.kind == QueryAccessKind::indexUnion) {
        double candidates = 0;
        for (const auto& term : access.alternatives) {
            const auto count = estimateQueryCandidates(term.front(), stats);
            if (!count) { return std::nullopt; }
            candidates += *count;
        }
        return std::min(candidates, static_cast<double>(stats.primary.entries));
    }
    const auto* sample = &stats.primary;
    if (access.secondary()) {
        const auto found = std::ranges::find(stats.indexes, access.prefix, &QueryKeySample::prefix);
        if (found == stats.indexes.end()) { return std::nullopt; }
        sample = &*found;
    }
    if (sample->keys.empty()) { return 0; }
    const auto first = std::ranges::lower_bound(sample->keys, access.start);
    const auto last = access.end.empty() ? sample->keys.end() : std::ranges::lower_bound(sample->keys, access.end);
    return std::max(1.0, static_cast<double>(last - first) * static_cast<double>(sample->entries) / static_cast<double>(sample->keys.size()));
}

[[nodiscard]] static std::optional<std::vector<std::span<const uint8_t>>> completeQueryEqualityKeys(
    const QueryAccess& access, const QueryStatistics& stats) {
    const auto sample = std::ranges::find(stats.indexes, access.prefix, &QueryKeySample::prefix);
    if (sample == stats.indexes.end() || sample->keys.size() != sample->entries) { return std::nullopt; }
    const auto first = std::ranges::lower_bound(sample->keys, access.start);
    const auto last = access.end.empty() ? sample->keys.end() : std::ranges::lower_bound(sample->keys, access.end);
    std::vector<std::span<const uint8_t>> suffixes;
    suffixes.reserve(static_cast<size_t>(last - first));
    for (auto it = first; it != last; ++it) {
        const std::span<const uint8_t> key{*it};
        if (key.size() > access.pkOffset) { suffixes.push_back(key.subspan(access.pkOffset)); }
    }
    return suffixes;
}

public:
void analyzeQueryStatistics() {
    const auto stamp = writers_->idleWriteStamp();
    if (!stamp) { return; }
    auto snapshot = engine::detail::QueryIndexReader::begin(*engine_);
    if (!snapshot || writers_->idleWriteStamp() != stamp) { return; }

    QueryStatistics stats{};
    core::BufferArena scratch;
    double totalBytes = 0;
    const auto sample = [&](const std::array<uint8_t, 8>& prefix, bool primary) {
        QueryKeySample result{prefix, 0, {}};
        size_t stride = 1;
        double keyBytes = 0;
        for (const auto& row : snapshot->scan(scratch, prefix, nextKeyPrefix(prefix))) {
            if (row.key.size() < prefix.size() ||
                std::memcmp(row.key.data(), prefix.data(), prefix.size()) != 0) { break; }
            if (result.entries % stride == 0) { result.keys.emplace_back(row.key.begin(), row.key.end()); }
            if (result.keys.size() == 1024) {
                for (size_t i = 1; i < 512; ++i) { result.keys[i] = std::move(result.keys[2 * i]); }
                result.keys.resize(512);
                stride *= 2;
            }
            if (primary) { totalBytes += static_cast<double>(row.key.size()) + static_cast<double>(row.value.size()); }
            keyBytes += static_cast<double>(row.key.size());
            ++result.entries;
            scratch.reset();
        }
        scratch.reset();
        if (result.entries != 0) { result.meanKeyBytes = keyBytes / static_cast<double>(result.entries); }
        return result;
    };
    stats.primary = sample(pkPrefix_, true);
    if (stats.primary.entries != 0) { stats.meanRowBytes = totalBytes / static_cast<double>(stats.primary.entries); }
    for (const auto& index : indexes_) { stats.indexes.push_back(sample(index.prefix, false)); }
    for (const auto& index : prefixIndexes_) { stats.indexes.push_back(sample(index.prefix, false)); }
    queryStatistics_ = std::move(stats);
}

private:
