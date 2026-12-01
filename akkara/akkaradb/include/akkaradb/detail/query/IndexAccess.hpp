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
            writers_.writesStarted.fetch_add(1);
            for (auto* index = writers_.firstQueryIndex.load(); index != nullptr; index = index->next) {
                const auto& prefix = index->prefix;
                if (std::ranges::find(table.indexes_, prefix, &IndexDef::prefix) == table.indexes_.end() &&
                    std::ranges::find(table.prefixIndexes_, prefix, &PrefixIndexDef::prefix) == table.prefixIndexes_.end()) {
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

enum class QueryAccessKind { table, primary, secondary, prefix, indexUnion, indexIntersection };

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
    std::optional<double> estimatedCandidates{};
    std::optional<double> estimatedCost{};

    [[nodiscard]] bool secondary() const {
        return kind == QueryAccessKind::secondary || kind == QueryAccessKind::prefix;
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
