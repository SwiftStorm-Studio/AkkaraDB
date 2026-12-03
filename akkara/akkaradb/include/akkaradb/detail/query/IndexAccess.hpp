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
                // Non-grouped writers can race while updating the same primary key.
                if (!registered || !maintainsAdvancedIndexes) { index->exactInvalidations.fetch_add(1); }
            }
        }

        ~QueryIndexWrite() {
            if (std::uncaught_exceptions() > exceptions_) {
                for (auto* index = writers_.firstQueryIndex.load(); index != nullptr; index = index->next) {
                    index->invalidations.fetch_add(1);
                    index->exactInvalidations.fetch_add(1);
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
    if constexpr (std::is_same_v<Index, IndexDef>) {
        if (coverage.exact()) { return; }
    }
    else if (coverage.covered()) { return; }
    const auto generation = coverage.invalidations.load();
    const auto exactGeneration = coverage.exactInvalidations.load();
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
                    ++expectedEntries;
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
    bool exact = false;
    if constexpr (std::is_same_v<Index, IndexDef>) {
        exact = true;
        const auto indexEnd = nextKeyPrefix(index.prefix);
        for (const auto& row : snapshot->scan(scanArena, index.prefix, indexEnd)) {
            if (row.key.size() < index.prefix.size() ||
                !std::ranges::equal(row.key.first(index.prefix.size()), index.prefix)) { break; }
            if (expectedEntries == 0) { exact = false; break; }
            --expectedEntries;
            scanArena.reset();
        }
        exact = exact && expectedEntries == 0;
        if (index.encodeElements && !exact) { return; }
    }
    // A later incompatible or failed write can invalidate the proof even as it is published.
    if (writers_->idleWriteStamp() == stamp) {
        coverage.publish(generation);
        if (exact) { coverage.publishExact(exactGeneration); }
    }
}

struct QueryKeySample {
    std::array<uint8_t, 8> prefix;
    size_t entries = 0;
    std::vector<std::vector<uint8_t>> keys;
    double meanKeyBytes = 0;
    std::optional<size_t> distinctValues;
    std::vector<std::pair<std::vector<uint8_t>, size_t>> frequentValues;
};

struct QueryStatistics {
    QueryKeySample primary;
    std::vector<QueryKeySample> indexes;
    double meanRowBytes = 0;
    uint64_t writeStamp = 0;
};

enum class QueryAccessKind { table, primary, secondary, prefix, composite, collection, indexUnion, indexIntersection };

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
    std::vector<size_t> compositeWidths{};
    std::vector<std::vector<QueryAccess>> alternatives{};
    std::optional<double> estimatedCandidates{};
    std::optional<double> estimatedIndexEntries{};
    std::optional<double> estimatedCost{};

    [[nodiscard]] bool secondary() const {
        return kind == QueryAccessKind::secondary || kind == QueryAccessKind::prefix || kind == QueryAccessKind::composite ||
            kind == QueryAccessKind::collection;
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

template <auto Member, typename Value, auto ElementMember>
[[nodiscard]] std::optional<QueryAccess> collectionQueryAccess(
    const query::detail::CollectionIndexBound<Member, Value, ElementMember>& bound, bool coversPredicate = false) const {
    using query::detail::IndexOp;
    using Element = std::remove_cvref_t<decltype(query::detail::indexElement<ElementMember>(
        std::declval<const query::detail::CollectionElement<Member>&>()))>;
    using BoundValue = std::remove_cvref_t<Value>;
    if constexpr (std::is_integral_v<Element> && std::is_integral_v<BoundValue>) {
        if (!detail::integerFits<Element>(bound.value)) { return std::nullopt; }
    }
    else {
        static_assert(std::is_same_v<Element, std::string> && std::is_same_v<BoundValue, std::string>);
        if (bound.op != IndexOp::equal) { return std::nullopt; }
    }
    const bool equality = bound.op == IndexOp::equal;
    if (bound.op == IndexOp::prefix || (!equality && std::is_same_v<Element, bool>)) { return std::nullopt; }
    const auto found = std::ranges::find(indexes_, collectionIndexName<Member, ElementMember>(), &IndexDef::fieldName);
    if (found == indexes_.end()) { return std::nullopt; }
    std::vector<uint8_t> encoded, boundary;
    encodeIndexFieldValue(static_cast<const Element&>(bound.value), encoded);
    makeIndexSearchPrefix(found->prefix, encoded, boundary);
    const auto upper = nextKeyPrefix(boundary);
    QueryAccess plan{.kind = QueryAccessKind::collection, .prefix = found->prefix, .pkOffset = boundary.size(),
        .score = equality ? 75u : 30u, .needsSort = !equality, .coversPredicate = coversPredicate && equality};
    if (equality) {
        plan.start = std::move(boundary);
        plan.end = upper;
    }
    else {
        const std::vector<uint8_t> base(boundary.begin(), boundary.begin() + 12);
        if (bound.op == IndexOp::less || bound.op == IndexOp::lessEqual) {
            plan.start = base;
            plan.end = bound.op == IndexOp::less ? std::move(boundary) : upper;
        }
        else {
            plan.start = bound.op == IndexOp::greater ? upper : std::move(boundary);
            plan.end = nextKeyPrefix(base);
        }
    }
    return plan;
}

template <auto Member, typename Value, auto ElementMember>
void addQueryAccess(const query::detail::CollectionIndexBound<Member, Value, ElementMember>& bound, std::vector<QueryAccess>& plans) const {
    using Field = binpack::detail::memberOf<Member>;
    using Element = std::remove_cvref_t<decltype(query::detail::indexElement<ElementMember>(
        std::declval<const typename Field::value_type&>()))>;
    if constexpr (query::detail::usesQueryOffsets<Entity> && query::detail::queryElementMinimumWidth<Field>() != 0 &&
        ((std::is_integral_v<Element> && std::is_integral_v<Value>) ||
            (std::is_same_v<Element, std::string> && std::is_same_v<Value, std::string>))) {
        if (auto access = collectionQueryAccess(bound)) { plans.push_back(std::move(*access)); }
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
                    const auto field = binpack::detail::memberName<Bound::member>();
                    const auto at = std::ranges::find(index.compositeFields, field);
                    if (at == index.compositeFields.end()) { return; }
                    auto& segment = segments[static_cast<size_t>(at - index.compositeFields.begin())];
                    std::vector<uint8_t> encoded;
                    if (bound.op == IndexOp::prefix) {
                        if constexpr (std::is_same_v<Field, std::string>) {
                            if (bound.value.empty()) { return; }
                            encodePrefixIndexStringSegment(bound.value, encoded, false);
                        }
                        else { return; }
                    }
                    else { encodeCompositeSegment(static_cast<const Field&>(bound.value), encoded); }
                    if (bound.op == IndexOp::equal) { segment.equality = std::move(encoded); }
                    else { segment.intervals.emplace_back(bound.op, std::move(encoded)); }
                }
            }
        };
        std::apply([&](const auto&... bound) { (collect(bound), ...); }, bounds);
        auto prefix = std::vector<uint8_t>{index.prefix.begin(), index.prefix.end()};
        auto it = segments.begin();
        for (; it != segments.end() && it->equality; ++it) {
            prefix.insert(prefix.end(), it->equality->begin(), it->equality->end());
        }
        if (it == segments.end()) {
            plans.push_back({.kind = QueryAccessKind::composite, .prefix = index.prefix, .start = prefix,
                .end = nextKeyPrefix(prefix), .pkOffset = prefix.size(), .score = 85});
        }
        else if (it != segments.begin() || !it->intervals.empty()) {
            QueryAccess plan{.kind = QueryAccessKind::composite, .prefix = index.prefix, .start = prefix,
                .end = nextKeyPrefix(prefix), .score = 65, .needsSort = true};
            const auto widths = std::span{index.compositeWidths}.subspan(static_cast<size_t>(it - segments.begin()));
            if (std::ranges::find(widths, 0) == widths.end()) {
                plan.pkOffset = prefix.size();
                for (const auto width : widths) { plan.pkOffset += width; }
            }
            else { plan.compositeWidths = index.compositeWidths; }
            for (const auto& [op, value] : it->intervals) {
                auto boundary = prefix;
                boundary.insert(boundary.end(), value.begin(), value.end());
                if (op == IndexOp::greater || op == IndexOp::lessEqual) { boundary = nextKeyPrefix(boundary); }
                if (op == IndexOp::prefix) {
                    plan.start = std::max(plan.start, boundary);
                    auto end = nextKeyPrefix(boundary);
                    if (!end.empty() && (plan.end.empty() || end < plan.end)) { plan.end = std::move(end); }
                }
                else if (op == IndexOp::greater || op == IndexOp::greaterEqual) {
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
[[nodiscard]] static std::optional<double> estimateQueryCandidates(const QueryAccess& access, const QueryStatistics& stats,
    std::optional<double>* indexEntries = nullptr) {
    if (access.empty()) { return 0; }
    if (access.point) { return 1; }
    if (access.kind == QueryAccessKind::table) { return static_cast<double>(stats.primary.entries); }
    if (access.kind == QueryAccessKind::indexUnion) {
        double candidates = 0, entries = 0;
        for (const auto& term : access.alternatives) {
            std::optional<double> termEntries;
            const auto count = estimateQueryCandidates(term.front(), stats, &termEntries);
            if (!count) { return std::nullopt; }
            candidates += *count;
            entries += termEntries.value_or(*count);
        }
        if (indexEntries) { *indexEntries = entries; }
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
    double entries = std::max(1.0, static_cast<double>(last - first) * static_cast<double>(sample->entries) /
        static_cast<double>(sample->keys.size()));
    if (!access.needsSort && access.pkOffset == access.start.size() && access.end == nextKeyPrefix(access.start)) {
        const auto found = std::ranges::find_if(sample->frequentValues, [&](const auto& value) { return value.first == access.start; });
        if (found != sample->frequentValues.end()) { entries = static_cast<double>(found->second); }
    }
    if (indexEntries) { *indexEntries = entries; }
    if (access.kind != QueryAccessKind::collection) { return entries; }
    if (!access.needsSort || first == last) {
        return std::min(entries, static_cast<double>(stats.primary.entries));
    }
    std::vector<std::span<const uint8_t>> suffixes;
    suffixes.reserve(static_cast<size_t>(last - first));
    for (auto key = first; key != last; ++key) {
        if (key->size() > access.pkOffset) { suffixes.push_back(std::span{*key}.subspan(access.pkOffset)); }
    }
    std::ranges::sort(suffixes, [](auto left, auto right) { return std::ranges::lexicographical_compare(left, right); });
    const auto unique = std::ranges::unique(suffixes, [](auto left, auto right) { return std::ranges::equal(left, right); });
    const auto distinct = static_cast<double>(unique.begin() - suffixes.begin());
    if (sample->keys.size() == sample->entries) { return distinct; }
    // The ratio from sampled keys is approximate, and a sparse sample can miss duplicates.
    const auto ratio = (distinct + 8.0) / (static_cast<double>(suffixes.size()) + 8.0);
    return std::min(entries * ratio, static_cast<double>(stats.primary.entries));
}

[[nodiscard]] static std::optional<std::vector<std::span<const uint8_t>>> completeQueryIndexKeys(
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
    if (access.needsSort) {
        std::ranges::sort(suffixes, [](auto left, auto right) { return std::ranges::lexicographical_compare(left, right); });
        const auto duplicates = std::ranges::unique(suffixes, [](auto left, auto right) { return std::ranges::equal(left, right); });
        suffixes.erase(duplicates.begin(), duplicates.end());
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
    stats.writeStamp = *stamp;
    core::BufferArena scratch;
    double totalBytes = 0;
    const auto sample = [&](const std::array<uint8_t, 8>& prefix, bool primary, bool countValues = false) {
        QueryKeySample result{};
        result.prefix = prefix;
        if (countValues) { result.distinctValues = 0; }
        size_t stride = 1;
        double keyBytes = 0;
        std::vector<uint8_t> value;
        size_t occurrences = 0;
        const auto finishValue = [&] {
            if (occurrences == 0) { return; }
            ++*result.distinctValues;
            constexpr size_t frequentLimit = 16;
            if (result.frequentValues.size() < frequentLimit) {
                result.frequentValues.emplace_back(value, occurrences);
            }
            else {
                auto least = std::ranges::min_element(result.frequentValues, {}, [](const auto& item) { return item.second; });
                if (occurrences > least->second) { *least = {value, occurrences}; }
            }
        };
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
            if (countValues && row.key.size() >= 12) {
                const size_t width = binpack::detail::readU32At(row.key.data() + 8);
                if (width < row.key.size() - 12) {
                    const auto current = row.key.first(12 + width);
                    if (!std::ranges::equal(current, value)) {
                        finishValue();
                        value.assign(current.begin(), current.end());
                        occurrences = 0;
                    }
                    ++occurrences;
                }
            }
            keyBytes += static_cast<double>(row.key.size());
            ++result.entries;
            scratch.reset();
        }
        scratch.reset();
        finishValue();
        if (result.entries != 0) { result.meanKeyBytes = keyBytes / static_cast<double>(result.entries); }
        return result;
    };
    stats.primary = sample(pkPrefix_, true);
    if (stats.primary.entries != 0) { stats.meanRowBytes = totalBytes / static_cast<double>(stats.primary.entries); }
    for (const auto& index : indexes_) { stats.indexes.push_back(sample(index.prefix, false, true)); }
    for (const auto& index : prefixIndexes_) { stats.indexes.push_back(sample(index.prefix, false)); }
    queryStatistics_ = std::move(stats);
}

private:
