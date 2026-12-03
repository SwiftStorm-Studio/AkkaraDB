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
static constexpr size_t defaultQueryKeyBufferBudget = 8 * 1024 * 1024;

class QueryRow {
    public:
        using EntityType = Entity;

        [[nodiscard]] const Entity& decoded() {
            if (!entity_) {
                entity_.emplace(raw_ ? raw_->decode() : binpack::BinPack::decode<Entity>(record_.value));
                table_->attachRefBindings(*entity_);
                table_->sealImmutableFields(*entity_);
            }
            return *entity_;
        }

        [[nodiscard]] const query::detail::RawRecord<Entity>& raw() {
            if (!raw_) { raw_.emplace(record_.value, &cacheArena_, trace_); }
            return *raw_;
        }

        [[nodiscard]] const Entity* decodedIfAvailable() const { return entity_ ? &*entity_ : nullptr; }
        [[nodiscard]] PK primaryKey() const { return table_->decodePrimaryKeyBytes(record_.key.subspan(table_->pkPrefix_.size())); }
        [[nodiscard]] std::span<const uint8_t> encodedKey() const { return record_.key; }
        [[nodiscard]] std::span<const uint8_t> encodedValue() const { return record_.value; }

        [[nodiscard]] Entity&& takeEntity() {
            (void)decoded();
            return std::move(*entity_);
        }

        [[nodiscard]] Entry takeEntry() {
            static_assert(query::detail::ownsQueryValue<PK> && query::detail::ownsQueryValue<Entity>,
                "Query entries must own their key and entity values");
            (void)decoded();
            return Entry{primaryKey(), std::move(*entity_)};
        }

        QueryRow(const PackedTable* table, engine::AkkEngine::ScanRecordView record, core::BufferArena& cacheArena,
            query::detail::QueryReadTrace* trace = nullptr)
            : table_{table}, record_{record}, cacheArena_{cacheArena}, trace_{trace} {}

    private:
        const PackedTable* table_;
        engine::AkkEngine::ScanRecordView record_;
        core::BufferArena& cacheArena_;
        std::optional<Entity> entity_;
        std::optional<query::detail::RawRecord<Entity>> raw_;
        query::detail::QueryReadTrace* trace_;
};

struct QueryPredicatePlan {
    bool needsDecode = false;
    std::vector<QueryAccess> accesses;
    bool guardsOnly = false;
};

template <typename Predicate>
[[nodiscard]] static auto keepQueryCallable(Predicate&& predicate) {
    using Callable = std::decay_t<Predicate>;
    if constexpr (std::is_empty_v<Callable> && std::is_trivially_copyable_v<Callable>) {
        return Callable(std::forward<Predicate>(predicate));
    }
    else {
        // Stateful and move-only callables retain identity across view copies and cursors.
        return std::make_shared<const Callable>(std::forward<Predicate>(predicate));
    }
}

template <typename Predicate>
[[nodiscard]] static const Predicate& queryCallable(const Predicate& owned) { return owned; }

template <typename Predicate>
[[nodiscard]] static const Predicate& queryCallable(const std::shared_ptr<const Predicate>& owned) { return *owned; }

template <typename Predicate>
[[nodiscard]] auto prepareQueryPredicate(Predicate&& predicate) const {
    auto evaluate = [owned = keepQueryCallable(std::forward<Predicate>(predicate))](QueryRow& row) {
        return static_cast<bool>(queryCallable(owned)(row.decoded()));
    };
    return std::pair{std::move(evaluate), QueryPredicatePlan{true, {}, false}};
}

template <typename ExpectedEntity, typename Predicate, typename Bounds, bool ReuseDecoded>
[[nodiscard]] auto prepareQueryPredicate(query::detail::AotPredicate<ExpectedEntity, Predicate, Bounds, ReuseDecoded> predicate) const {
    std::vector<QueryAccess> accesses;
    if constexpr (std::is_same_v<Entity, ExpectedEntity>) {
        std::apply([&](const auto&... bound) { (addQueryAccess(bound, accesses), ...); }, predicate.bounds);
        addCompositeQueryAccess(predicate.bounds, accesses);
        if constexpr (std::tuple_size_v<Bounds> == 1 && query::detail::usesQueryOffsets<Entity> &&
            std::is_integral_v<PK> && binpack::detail::supportsPartialFixedDecode<PK>) {
            using Bound = std::tuple_element_t<0, Bounds>;
            if constexpr (requires { Bound::member; }) {
                using Field = binpack::detail::memberOf<Bound::member>;
                if constexpr (std::is_integral_v<Field> && binpack::detail::canReuseQueryScalar<Field>) {
                    if (predicate.guardsOnly && std::get<0>(predicate.bounds).op == query::detail::IndexOp::equal) {
                        for (auto& access : accesses) {
                            if (access.kind == QueryAccessKind::secondary) { access.coversPredicate = true; }
                        }
                    }
                }
                if constexpr (sameMemberPointer<Bound::member, PrimaryKeyPtr>()) {
                    for (auto& access : accesses) {
                        access.coversPredicate = predicate.guardsOnly && access.kind == QueryAccessKind::primary;
                    }
                }
            }
        }
    }
    constexpr bool raw = std::is_same_v<Entity, ExpectedEntity> &&
        requires { requires binpack::TypeAdapter<Entity>::usesAggregateOffsets; };
    auto evaluate = [owned = keepQueryCallable(std::move(predicate.evaluate))](QueryRow& row) {
        if constexpr (raw) {
            if constexpr (ReuseDecoded) {
                if (const auto* decoded = row.decodedIfAvailable()) { return static_cast<bool>(queryCallable(owned)(*decoded)); }
            }
            return static_cast<bool>(queryCallable(owned)(row.raw()));
        }
        else {
            const ExpectedEntity& entity = row.decoded();
            return static_cast<bool>(queryCallable(owned)(entity));
        }
    };
    return std::pair{std::move(evaluate), QueryPredicatePlan{!raw, std::move(accesses), predicate.guardsOnly}};
}

template <typename Function>
[[nodiscard]] static auto prepareQueryProjection(Function&& function) {
    using Value = std::remove_cvref_t<std::invoke_result_t<const std::decay_t<Function>&, const Entity&>>;
    return [owned = keepQueryCallable(std::forward<Function>(function))](QueryRow& row) -> Value {
        return Value(std::invoke(queryCallable(owned), row.decoded()));
    };
}

template <typename Expected, typename Function, auto Member>
[[nodiscard]] static auto prepareQueryProjection(query::detail::AotSelector<Expected, Function, Member> selector) {
    using Value = std::remove_cvref_t<std::invoke_result_t<const Function&, const Expected&>>;
    return [owned = keepQueryCallable(std::move(selector.evaluate))](QueryRow& row) -> Value {
        if constexpr (std::is_same_v<Entity, Expected> && query::detail::usesQueryOffsets<Entity>) {
            if (!row.decodedIfAvailable()) { return Value(std::invoke(queryCallable(owned), row.raw())); }
        }
        const Expected& entity = row.decoded();
        return Value(std::invoke(queryCallable(owned), entity));
    };
}

[[nodiscard]] QueryAccess selectQueryAccess(std::span<const QueryPredicatePlan> filters, bool secondaryAllowed, size_t limit,
    const char** reason = nullptr, std::vector<QueryAccess>* evaluated = nullptr) const {
    auto best = tableAccess();
    std::vector<QueryAccess> candidates;
    bool indexUnavailable = false;
    const auto usable = [&](const QueryAccess& candidate) {
        if (!candidate.secondary()) { return true; }
        const auto* coverage = secondaryAllowed ? writers_->findQueryIndex(candidate.prefix) : nullptr;
        const bool covered = coverage != nullptr && coverage->covered();
        indexUnavailable = indexUnavailable || !covered;
        return covered;
    };
    for (const auto& filter : filters) {
        for (const auto& plan : filter.accesses) {
            if (plan.kind == QueryAccessKind::indexUnion) {
                if (!secondaryAllowed || !engine::detail::QueryIndexReader::supported(*engine_)) {
                    indexUnavailable = true;
                    continue;
                }
                auto chosen = plan;
                for (auto& term : chosen.alternatives) {
                    std::erase_if(term, [&](const QueryAccess& candidate) { return !usable(candidate); });
                    if (term.empty()) { break; }
                    auto bestTerm = std::move(*std::ranges::max_element(term, {}, &QueryAccess::score));
                    term.clear();
                    term.push_back(std::move(bestTerm));
                }
                if (std::ranges::none_of(chosen.alternatives, [](const auto& term) { return term.empty(); })) {
                    chosen.needsSort = std::ranges::any_of(chosen.alternatives, [](const auto& term) {
                        const auto& selected = term.front();
                        return selected.needsSort || (!selected.point && selected.pkOffset == 0);
                    });
                    candidates.push_back(std::move(chosen));
                }
                continue;
            }
            if (!usable(plan)) { continue; }
            auto same = std::ranges::find_if(candidates, [&](const QueryAccess& other) {
                return other.kind == plan.kind && other.prefix == plan.prefix;
            });
            // Two existential predicates can match different elements of the same row.
            if (same == candidates.end() || plan.kind == QueryAccessKind::collection) {
                candidates.push_back(plan);
                continue;
            }
            same->start = std::max(same->start, plan.start);
            if (!plan.end.empty() && (same->end.empty() || plan.end < same->end)) { same->end = plan.end; }
            if (same->score < plan.score) {
                same->score = plan.score;
                same->point = plan.point;
                same->pkOffset = plan.pkOffset;
                same->needsSort = plan.needsSort;
                same->compositeWidths = plan.compositeWidths;
            }
        }
        if (!filter.guardsOnly) { break; }
    }
    const char* noIndexReason = indexUnavailable ? "index_unavailable" : "no_usable_bounds";
    const auto& stats = queryStatistics_;
    if (stats) {
        const double rows = static_cast<double>(stats->primary.entries);
        const bool decoded = std::ranges::any_of(filters, &QueryPredicatePlan::needsDecode);
        const double rowCost = 1 + stats->meanRowBytes / 2048 + (decoded ? stats->meanRowBytes / 4096 : 0);
        double selectivity = 1;
        for (auto& candidate : candidates) {
            candidate.estimatedCandidates = estimateQueryCandidates(candidate, *stats, &candidate.estimatedIndexEntries);
            if (const auto n = candidate.estimatedCandidates; n && rows > 0) {
                selectivity = std::min(selectivity, std::clamp(*n / rows, 1.0 / rows, 1.0));
            }
        }
        const auto rowGoal = static_cast<double>(limit);
        const auto score = [&](QueryAccess& access) {
            const auto estimated = access.kind == QueryAccessKind::table ? estimateQueryCandidates(access, *stats) :
                access.estimatedCandidates;
            if (!estimated) { return false; }
            access.estimatedCandidates = estimated;
            double visited = *estimated;
            if (limit != std::numeric_limits<size_t>::max()) {
                const double matches = access.kind == QueryAccessKind::table ? selectivity :
                    std::clamp(rows * selectivity / std::max(1.0, *estimated), 0.01, 1.0);
                visited = std::min(visited, rowGoal / matches);
            }
            double cost = visited * rowCost;
            if (access.secondary() || access.kind == QueryAccessKind::indexUnion) {
                const auto sample = std::ranges::find(stats->indexes, access.prefix, &QueryKeySample::prefix);
                const double keyCost = 0.20 + (sample == stats->indexes.end() ? 0 : sample->meanKeyBytes / 1024);
                const double scan = access.needsSort ? access.estimatedIndexEntries.value_or(*estimated) : visited;
                const double startup = access.combined() ? 8 + static_cast<double>(access.alternatives.size()) : 8;
                cost = startup + scan * keyCost + visited * (3 + rowCost);
            }
            if (access.needsSort) {
                const double sorted = access.estimatedIndexEntries.value_or(*estimated);
                const auto keyBytes = stats->primary.meanKeyBytes + sizeof(std::vector<uint8_t>);
                cost += sorted * (0.1 + keyBytes / 4096 + 0.05 * std::log2(std::max(1.0, sorted)));
            }
            if (access.empty()) { cost = 0; }
            access.estimatedCost = cost;
            return true;
        };
        if (std::ranges::all_of(candidates, score)) {
            if (reason) { *reason = candidates.empty() ? noIndexReason : "estimated_cost"; }
            (void)score(best);
            if (evaluated) {
                *evaluated = candidates;
                evaluated->push_back(best);
            }
            std::vector<const QueryAccess*> intersectionCandidates;
            for (const auto& candidate : candidates) {
                if (candidate.empty() || candidate.point) { return candidate; }
                if (*candidate.estimatedCost < *best.estimatedCost) { best = candidate; }
                if (candidate.secondary() && candidate.pkOffset != 0) {
                    intersectionCandidates.push_back(&candidate);
                }
            }
            if (intersectionCandidates.size() > 1 && rows > 0 && rowGoal > 1) {
                std::ranges::stable_sort(intersectionCandidates, {}, [](const QueryAccess* candidate) {
                    return *candidate->estimatedCandidates;
                });
                const auto suffixLess = [](auto left, auto right) { return std::ranges::lexicographical_compare(left, right); };
                std::vector<std::span<const uint8_t>> overlap, nextOverlap;
                QueryAccess combined{.kind = QueryAccessKind::indexIntersection};
                double indexWork = 0;
                for (const auto* candidate : intersectionCandidates) {
                    auto suffixes = completeQueryIndexKeys(*candidate, *stats);
                    if (!suffixes) { continue; }
                    const double entries = candidate->estimatedIndexEntries.value_or(*candidate->estimatedCandidates);
                    if (combined.alternatives.empty()) {
                        overlap = std::move(*suffixes);
                        combined.alternatives.push_back({*candidate});
                        combined.estimatedCost = candidate->estimatedCost;
                        combined.needsSort = candidate->needsSort;
                        indexWork = entries;
                        continue;
                    }
                    nextOverlap.clear();
                    nextOverlap.reserve(std::min(overlap.size(), suffixes->size()));
                    std::ranges::set_intersection(overlap, *suffixes, std::back_inserter(nextOverlap), suffixLess);
                    // Stats can be stale even when the sampled interval was complete.
                    const double matches = std::max(1.0, static_cast<double>(nextOverlap.size()));
                    const double work = indexWork + entries;
                    const double startup = 9 + static_cast<double>(combined.alternatives.size());
                    const bool buffered = combined.needsSort || candidate->needsSort;
                    const double keyWork = buffered ? work * (0.4 + 0.05 * std::log2(std::max(1.0, work))) : work * 0.35;
                    const double cost = startup + keyWork + matches * (3 + rowCost);
                    if (cost >= *combined.estimatedCost) { continue; }
                    overlap.swap(nextOverlap);
                    combined.alternatives.push_back({*candidate});
                    combined.needsSort = buffered;
                    combined.estimatedCandidates = matches;
                    combined.estimatedIndexEntries = work;
                    combined.estimatedCost = cost;
                    indexWork = work;
                }
                if (combined.alternatives.size() > 1) {
                    if (evaluated) { evaluated->push_back(combined); }
                    if (*combined.estimatedCost < *best.estimatedCost) { return combined; }
                }
            }
            return best;
        }
    }
    if (reason) { *reason = candidates.empty() ? noIndexReason : "fixed_priority"; }
    if (evaluated) {
        *evaluated = candidates;
        evaluated->push_back(best);
    }
    for (auto& candidate : candidates) {
        if (candidate.empty() || candidate.score > best.score) { best = std::move(candidate); }
        if (best.empty()) { break; }
    }
    return best;
}

struct QueryTrace : query::detail::QueryReadTrace {
    size_t candidates = 0, matches = 0, encodedBytes = 0;
    size_t primaryLookups = 0, decodedEntities = 0;
    size_t indexScans = 0, indexEntries = 0, indexKeyBytes = 0;

    void readIndexKey(std::span<const uint8_t> key) {
        ++indexEntries;
        indexKeyBytes += key.size();
    }
};

struct QueryCursor {
    using Snapshot = engine::detail::QueryIndexReader;
    using Scan = core::ArenaGenerator<engine::AkkEngine::ScanRecordView>;

    struct UnionStream {
        core::BufferArena arena{4096};
        Scan rows;
        decltype(rows.begin()) current;
        std::span<const uint8_t> suffix;

        void setSuffix(const QueryAccess& selected, QueryTrace* trace) {
            suffix = {};
            while (!(current == rows.end())) {
                const auto key = (*current).key;
                if (key.size() < selected.prefix.size() ||
                    !std::ranges::equal(key.first(selected.prefix.size()), selected.prefix)) { return; }
                if (trace && selected.secondary()) { trace->readIndexKey(key); }
                if (key.size() > selected.pkOffset) { suffix = key.subspan(selected.pkOffset); return; }
                advance();
            }
        }

        void advance() {
            arena.reset();
            ++current;
        }
    };

    const PackedTable* table;
    size_t remaining;
    size_t keyBufferBudget;
    size_t ownerLimit;
    QueryAccess access;
    std::optional<Snapshot> snapshot;
    std::shared_ptr<query::detail::QueryReadContext> refReads;
    core::BufferArena arena;
    core::BufferArena cacheArena{1024};
    Scan rows;
    decltype(rows.begin()) current;
    bool firstPull = true;
    std::vector<std::vector<uint8_t>> keys;
    size_t keyPosition = 0;
    std::vector<uint8_t> lookupKey;
    std::vector<uint8_t> lookupValue;
    std::vector<std::unique_ptr<UnionStream>> unionStreams;
    std::vector<size_t> unionHeap;
    std::optional<size_t> consumedUnionStream;
    std::optional<QueryRow> row;
    std::optional<Entry> entry;
    QueryTrace* trace;

    QueryCursor(const PackedTable* table, size_t limit, size_t keyBudget, std::span<const QueryPredicatePlan> filters,
        QueryTrace* trace = nullptr)
        : table{table}, remaining{limit}, keyBufferBudget{keyBudget},
          ownerLimit{filters.empty() ? limit : std::numeric_limits<size_t>::max()}, trace{trace} {
        const auto stamp = table->writers_->idleWriteStamp();
        access = table->selectQueryAccess(filters, stamp.has_value(), limit);
        if (access.empty() && !access.secondary() && !access.combined()) { return; }
        if (!table->refFields_.empty() || (hasQueryRefs<Entity>() && table->refBindingLookup_)) {
            refReads = std::make_shared<query::detail::QueryReadContext>(*table->engine_);
            snapshot = Snapshot::begin(*table->engine_);
            if (snapshot) { refReads->use(*snapshot); }
            else if (Snapshot::supportsClusterTransactions(*table->engine_)) { refReads->useTransaction(); }
        }
        if (access.secondary() || access.combined()) {
            if (!refReads) { snapshot = Snapshot::begin(*table->engine_); }
            if (!snapshot || table->writers_->idleWriteStamp() != stamp) {
                snapshotFallback = true;
                if (!refReads) { snapshot.reset(); }
                access = table->selectQueryAccess(filters, false, limit);
            }
        }
        if (access.empty() || access.point) { return; }
        if (access.combined()) {
            if (!access.needsSort) { openUnion(); return; }
            collectCombinedKeys();
        }
        else if (access.needsSort) {
            (void)collectIndexKeys();
        }
        else { openScan(); }
        if (keyBudgetExceeded) {
            keys.clear();
            access = table->tableAccess();
            openScan();
        }
        else if (access.needsSort) {
            std::ranges::sort(keys);
            keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
        }
    }

    bool keyBudgetExceeded = false;
    bool snapshotFallback = false;
    size_t keyBytes = 0;
    size_t peakKeyBytes = 0;

    void openScan() {
        firstPull = true;
        if (trace && access.secondary()) { ++trace->indexScans; }
        if (snapshot) { rows = snapshot->scan(arena, access.start, access.end); }
        else if (refReads && refReads->ready()) { rows = refReads->scan(arena, access.start, access.end); }
        else { rows = Snapshot::scanRange(*table->engine_, arena, access.start, access.end, false, ownerLimit); }
        current = rows.begin();
    }

    bool keepIndexKey(std::span<const uint8_t> suffix) {
        constexpr size_t overhead = sizeof(std::vector<uint8_t>);
        if (keyBufferBudget - keyBytes < overhead || suffix.size() > keyBufferBudget - keyBytes - overhead) {
            keyBudgetExceeded = true;
            return false;
        }
        keyBytes += overhead + suffix.size();
        if (trace) { peakKeyBytes = std::max(peakKeyBytes, keyBytes); }
        keys.emplace_back(suffix.begin(), suffix.end());
        return true;
    }

    bool collectIndexKeys() {
        openScan();
        while (const auto suffix = nextIndexKey()) {
            if (!keepIndexKey(*suffix)) { break; }
        }
        current = {};
        rows = {};
        arena.reset();
        return !keyBudgetExceeded;
    }

    void collectCombinedKeys() {
        auto combined = std::move(access);
        const bool intersect = combined.kind == QueryAccessKind::indexIntersection;
        std::vector<std::vector<uint8_t>> intersection;
        bool first = true;
        for (const auto& term : combined.alternatives) {
            access = term.front();
            if (access.empty()) {
                if (intersect) { intersection.clear(); break; }
                continue;
            }
            if (access.point) {
                if (!keepIndexKey(std::span<const uint8_t>{access.start}.subspan(table->pkPrefix_.size()))) { break; }
            }
            else if (!collectIndexKeys()) { break; }
            if (!intersect) { continue; }
            std::ranges::sort(keys);
            if (first) {
                const auto duplicates = std::ranges::unique(keys);
                keys.erase(duplicates.begin(), duplicates.end());
                intersection.swap(keys);
                first = false;
            }
            else {
                std::erase_if(intersection, [&](const auto& key) { return !std::ranges::binary_search(keys, key); });
                keys.clear();
            }
            if (intersection.empty()) { break; }
            keyBytes = 0;
            for (const auto& key : intersection) { keyBytes += sizeof(key) + key.size(); }
        }
        if (intersect) { keys = std::move(intersection); }
        if (!keyBudgetExceeded) { access = std::move(combined); }
    }

    [[nodiscard]] std::optional<engine::AkkEngine::ScanRecordView> nextScanRecord() {
        if (!firstPull && !(current == rows.end())) {
            if (snapshot || (refReads && refReads->ready())) { arena.reset(); }
            ++current;
        }
        firstPull = false;
        if (current == rows.end()) { return std::nullopt; }
        const auto& record = *current;
        if (record.key.size() < access.prefix.size() ||
            std::memcmp(record.key.data(), access.prefix.data(), access.prefix.size()) != 0) { return std::nullopt; }
        return record;
    }

    [[nodiscard]] static std::optional<size_t> skipIndexString(std::span<const uint8_t> key, size_t start) {
        for (size_t i = start; i + 1 < key.size(); ++i) {
            if (key[i] != 0) { continue; }
            if (key[i + 1] == 0) { return i + 2; }
            if (key[i + 1] != 255) { break; }
            ++i;
        }
        return std::nullopt;
    }

    [[nodiscard]] std::optional<std::span<const uint8_t>> nextIndexKey() {
        while (const auto record = nextScanRecord()) {
            const auto key = record->key;
            if (access.kind == QueryAccessKind::primary) { return key.subspan(table->pkPrefix_.size()); }
            if (trace) { trace->readIndexKey(key); }
            size_t offset = access.pkOffset;
            if (offset == 0 && access.kind == QueryAccessKind::prefix) {
                offset = skipIndexString(key, access.prefix.size()).value_or(0);
            }
            else if (offset == 0 && access.kind == QueryAccessKind::composite) {
                offset = access.prefix.size();
                for (const auto width : access.compositeWidths) {
                    if (width > key.size() - offset) { offset = 0; break; }
                    offset = width != 0 ? offset + width : skipIndexString(key, offset).value_or(0);
                    if (offset == 0) { break; }
                }
            }
            if (offset != 0 && offset < key.size()) { return key.subspan(offset); }
        }
        return std::nullopt;
    }

    [[nodiscard]] bool laterUnionKey(size_t left, size_t right) const {
        return std::ranges::lexicographical_compare(unionStreams[right]->suffix, unionStreams[left]->suffix);
    }

    void openUnion() {
        const bool isUnion = access.kind == QueryAccessKind::indexUnion;
        unionStreams.reserve(access.alternatives.size());
        if (isUnion) { unionHeap.reserve(access.alternatives.size()); }
        for (const auto& term : access.alternatives) {
            const auto& selected = term.front();
            auto stream = std::make_unique<UnionStream>();
            if (!selected.empty()) {
                if (selected.point) {
                    stream->suffix = std::span<const uint8_t>{selected.start}.subspan(table->pkPrefix_.size());
                }
                else {
                    if (trace && selected.secondary()) { ++trace->indexScans; }
                    stream->rows = snapshot->scan(stream->arena, selected.start, selected.end);
                    stream->current = stream->rows.begin();
                    stream->setSuffix(selected, trace);
                }
            }
            if (isUnion && !stream->suffix.empty()) { unionHeap.push_back(unionStreams.size()); }
            unionStreams.push_back(std::move(stream));
        }
        if (isUnion) {
            std::ranges::make_heap(unionHeap, [&](size_t left, size_t right) { return laterUnionKey(left, right); });
        }
    }

    [[nodiscard]] std::optional<std::span<const uint8_t>> nextIntersectionKey() {
        const auto advance = [&](size_t index) {
            auto& stream = *unionStreams[index];
            stream.advance();
            stream.setSuffix(access.alternatives[index].front(), trace);
        };
        // Advance the previously returned stream only after its suffix has been used.
        if (consumedUnionStream) { advance(*consumedUnionStream); }
        size_t target = 0;
        if (unionStreams[target]->suffix.empty()) { return std::nullopt; }
        const size_t count = unionStreams.size();
        size_t aligned = 1;
        for (size_t index = 1; aligned < count; index = (index + 1) % count) {
            const auto suffix = unionStreams[target]->suffix;
            const auto& current = unionStreams[index]->suffix;
            while (!current.empty()) {
                const auto order = std::lexicographical_compare_three_way(
                    current.begin(), current.end(), suffix.begin(), suffix.end());
                if (order < 0) { advance(index); continue; }
                if (order > 0) {
                    target = index;
                    aligned = 1;
                }
                else { ++aligned; }
                break;
            }
            if (current.empty()) { return std::nullopt; }
        }
        consumedUnionStream = target;
        return unionStreams[target]->suffix;
    }

    [[nodiscard]] std::optional<std::span<const uint8_t>> nextUnionKey() {
        const auto later = [&](size_t left, size_t right) { return laterUnionKey(left, right); };
        if (consumedUnionStream) {
            const size_t index = *consumedUnionStream;
            const auto& selected = access.alternatives[index].front();
            if (!selected.point) {
                auto& stream = *unionStreams[index];
                stream.advance();
                stream.setSuffix(selected, trace);
                if (!stream.suffix.empty()) {
                    unionHeap.push_back(index);
                    std::ranges::push_heap(unionHeap, later);
                }
            }
        }
        consumedUnionStream.reset();
        if (unionHeap.empty()) { return std::nullopt; }
        std::ranges::pop_heap(unionHeap, later);
        consumedUnionStream = unionHeap.back();
        unionHeap.pop_back();
        return unionStreams[*consumedUnionStream]->suffix;
    }

    void finish() {
        current = {};
        rows = {};
        unionStreams.clear();
        snapshot.reset();
        refReads.reset();
    }

    template <bool Analyze>
    [[nodiscard]] std::optional<engine::AkkEngine::ScanRecordView> nextRecord(size_t* primaryLookups) {
        if (access.empty()) { return std::nullopt; }
        if (access.point) {
            if (!firstPull) { return std::nullopt; }
            firstPull = false;
            if constexpr (Analyze) { ++*primaryLookups; }
            if (refReads && refReads->ready()) {
                auto value = refReads->get(access.start);
                if (!value) { return std::nullopt; }
                lookupValue = std::move(*value);
                return engine::AkkEngine::ScanRecordView{access.start, lookupValue};
            }
            std::span<const uint8_t> value;
            if (!table->engine_->getIntoArena(access.start, arena, value)) { return std::nullopt; }
            return engine::AkkEngine::ScanRecordView{access.start, value};
        }
        if (access.kind == QueryAccessKind::table || access.kind == QueryAccessKind::primary) { return nextScanRecord(); }
        for (;;) {
            std::optional<std::span<const uint8_t>> suffix;
            if (access.needsSort) {
                if (keyPosition < keys.size()) { suffix = keys[keyPosition++]; }
            }
            else if (access.kind == QueryAccessKind::indexUnion) { suffix = nextUnionKey(); }
            else if (access.kind == QueryAccessKind::indexIntersection) { suffix = nextIntersectionKey(); }
            else { suffix = nextIndexKey(); }
            if (!suffix) { return std::nullopt; }
            if (access.kind == QueryAccessKind::indexUnion && !lookupKey.empty() &&
                std::ranges::equal(*suffix, std::span<const uint8_t>{lookupKey}.subspan(table->pkPrefix_.size()))) { continue; }
            lookupKey.assign(table->pkPrefix_.begin(), table->pkPrefix_.end());
            lookupKey.insert(lookupKey.end(), suffix->begin(), suffix->end());
            if constexpr (Analyze) { ++*primaryLookups; }
            if (snapshot->getInto(lookupKey, lookupValue)) {
                return engine::AkkEngine::ScanRecordView{lookupKey, lookupValue};
            }
        }
    }
};

using ErasedQueryPredicates = std::vector<std::function<bool(QueryRow&)>>;

[[nodiscard]] static const char* queryAccessName(const QueryAccess& access) {
    if (access.empty()) { return "empty"; }
    switch (access.kind) {
        case QueryAccessKind::table: return "table_scan";
        case QueryAccessKind::primary: return access.point ? "primary_key_lookup" : "primary_key_range";
        case QueryAccessKind::secondary: return "secondary_index";
        case QueryAccessKind::prefix: return "prefix_index";
        case QueryAccessKind::composite: return "composite_index";
        case QueryAccessKind::collection: return "collection_index";
        case QueryAccessKind::indexUnion: return "index_union";
        case QueryAccessKind::indexIntersection: return "index_intersection";
    }
    return "table_scan";
}

public:
template <typename Predicates>
class BasicQueryView {
        static constexpr bool erased = std::is_same_v<Predicates, ErasedQueryPredicates>;
        using Trace = QueryTrace;

    public:
        struct Sentinel {};

        class Iterator {
            public:
                using iterator_concept = std::input_iterator_tag;
                using value_type = Entry;
                using difference_type = std::ptrdiff_t;

                Iterator() noexcept = default;

                [[nodiscard]] const Entry& operator*() const {
                    if (!state_->entry) {
                        const query::detail::QueryReadContext::Scope refs{state_->refReads};
                        state_->entry.emplace(state_->row->takeEntry());
                    }
                    return *state_->entry;
                }

                Iterator& operator++() {
                    advance<false>(nullptr);
                    return *this;
                }

                void operator++(int) { ++*this; }

                [[nodiscard]] bool operator==(Sentinel) const noexcept { return !state_ || !state_->row; }

            private:
                friend class BasicQueryView;

                struct State : QueryCursor {
                    State(const PackedTable* table, size_t limit, size_t skip, size_t keyBudget,
                        std::span<const QueryPredicatePlan> plans, const Predicates& predicates, Trace* trace = nullptr)
                        : QueryCursor{table, limit + std::min(skip, std::numeric_limits<size_t>::max() - limit), keyBudget, plans, trace},
                          predicates{predicates}, skip{skip} { this->remaining = limit; }

                    Predicates predicates;
                    size_t skip;
                };

                Iterator(const PackedTable* table, size_t limit, size_t skip, size_t keyBudget,
                    std::span<const QueryPredicatePlan> plans, const Predicates& predicates) {
                    if (limit == 0) { return; }
                    state_ = std::make_unique<State>(table, limit, skip, keyBudget, plans, predicates);
                    seek<false>(nullptr);
                }

                template <bool Analyze>
                void advance(Trace* trace) {
                    auto& state = *state_;
                    state.row.reset();
                    state.entry.reset();
                    if (state.remaining != 0) { seek<Analyze>(trace); }
                    else { state.finish(); }
                }

                template <bool Analyze>
                void seek(Trace* trace) {
                    auto& state = *state_;
                    size_t* primaryLookups = nullptr;
                    if constexpr (Analyze) { primaryLookups = &trace->primaryLookups; }
                    while (const auto record = state.template nextRecord<Analyze>(primaryLookups)) {
                        if constexpr (Analyze) {
                            ++trace->candidates;
                            trace->encodedBytes += record->key.size() + record->value.size();
                        }
                        state.cacheArena.reset();
                        state.row.emplace(state.table, *record, state.cacheArena, trace);
                        const query::detail::QueryReadContext::Scope refs{state.refReads};
                        const auto matches = [&](const auto& predicate) { return predicate(*state.row); };
                        const bool matched = [&] {
                            if constexpr (erased) { return std::ranges::all_of(state.predicates, matches); }
                            else {
                                return std::apply([&](const auto&... predicate) {
                                    return (matches(predicate) && ...);
                                }, state.predicates);
                            }
                        }();
                        if constexpr (Analyze) {
                            trace->decodedEntities += state.row->decodedIfAvailable() != nullptr;
                        }
                        if (matched) {
                            if (state.skip == 0) {
                                if constexpr (Analyze) { ++trace->matches; }
                                --state.remaining;
                                return;
                            }
                            --state.skip;
                        }
                        state.row.reset();
                    }
                    state.finish();
                }

                std::unique_ptr<State> state_;
        };

        [[nodiscard]] Iterator begin() const { return Iterator{table_, limit_, offset_, keyBufferBudget_, plans_, predicates_}; }
        [[nodiscard]] Sentinel end() const noexcept { return {}; }

        template <typename Predicate>
        [[nodiscard]] auto where(Predicate&& predicate) const {
            auto [evaluate, plan] = table_->prepareQueryPredicate(std::forward<Predicate>(predicate));
            if constexpr (erased) {
                auto out = *this;
                out.predicates_.emplace_back(std::move(evaluate));
                out.plans_.push_back(std::move(plan));
                return out;
            }
            else {
                auto evaluations = std::tuple_cat(predicates_, std::tuple{std::move(evaluate)});
                auto plans = plans_;
                plans.push_back(std::move(plan));
                return BasicQueryView<decltype(evaluations)>{table_, limit_, std::move(plans), std::move(evaluations), keyBufferBudget_, offset_};
            }
        }

        [[nodiscard]] BasicQueryView limit(size_t count) const {
            auto out = *this;
            out.limit_ = std::min(limit_, count);
            return out;
        }

        [[nodiscard]] BasicQueryView offset(size_t count) const {
            auto out = *this;
            const auto skip = std::min(count, limit_);
            out.offset_ += std::min(skip, std::numeric_limits<size_t>::max() - offset_);
            if (limit_ != std::numeric_limits<size_t>::max()) { out.limit_ -= skip; }
            return out;
        }

        template <typename Function>
        [[nodiscard]] auto select(Function&& function) const {
            auto project = prepareQueryProjection(std::forward<Function>(function));
            using Value = std::invoke_result_t<decltype(project), QueryRow&>;
            static_assert(query::detail::ownsQueryValue<Value>, "Query projections must own their returned values");
            return query::detail::makeQueryPipeline<Value>([input = *this, project = std::move(project)](
                auto&& yield, size_t goal = query::detail::unlimitedQueryRows) {
                constexpr auto member = query::detail::querySelectorMember<std::decay_t<Function>>;
                if constexpr (std::is_member_object_pointer_v<decltype(member)> &&
                    std::is_integral_v<Value> && binpack::detail::canReuseQueryScalar<Value> &&
                    query::detail::usesQueryOffsets<Entity>) {
                    const auto limit = std::min(input.limit_, goal);
                    if (limit == 0) { return true; }
                    if constexpr (sameMemberPointer<member, PrimaryKeyPtr>()) {
                        if (input.plans_.empty() && QueryCursor::Snapshot::supported(*input.table_->engine_)) {
                            return input.primaryKeys().visitWhile(yield, limit);
                        }
                        if (const auto covered = input.visitCoveredKeys(limit, [&](auto key) {
                            return yield(input.table_->decodePrimaryKeyBytes(key));
                        })) { return *covered; }
                    }
                    else if constexpr (!std::same_as<Value, bool> && sizeof(Value) <= 8 &&
                        std::same_as<binpack::detail::classOf<member>, Entity>) {
                        if (input.plans_.size() == 1) {
                            const auto& indexes = input.table_->indexes_;
                            const auto index = std::ranges::find(indexes, binpack::detail::memberName<member>(), &IndexDef::fieldName);
                            if (index != indexes.end()) {
                                const auto& plans = input.plans_.front().accesses;
                                const auto access = std::ranges::find_if(plans, [&](const QueryAccess& plan) {
                                    return plan.kind == QueryAccessKind::secondary && plan.prefix == index->prefix &&
                                        plan.coversPredicate && plan.start.size() == 12 + sizeof(Value);
                                });
                                if (access != plans.end()) {
                                    const auto value = decodeSortableIntegral<Value>(std::span{access->start}.subspan(12));
                                    if (const auto covered = input.visitCoveredKeys(limit, [&](auto) {
                                        return yield(value);
                                    }, &*access)) { return *covered; }
                                }
                            }
                        }
                    }
                }
                for (auto it = input.limit(goal).begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    if (!yield(project(*it.state_->row))) { return false; }
                }
                return true;
            });
        }

        [[nodiscard]] auto primaryKeys() const {
            static_assert(query::detail::ownsQueryValue<PK>, "Primary key projections require an owning key type");
            return query::detail::makeQueryPipeline<PK>([input = *this](
                auto&& yield, size_t goal = query::detail::unlimitedQueryRows) {
                const size_t limit = std::min(input.limit_, goal);
                if (limit == 0) { return true; }
                if (!input.plans_.empty()) {
                    const auto covered = input.visitCoveredKeys(limit, [&](auto key) {
                        return yield(input.table_->decodePrimaryKeyBytes(key));
                    });
                    if (covered) { return *covered; }
                    for (auto it = input.limit(limit).begin(); it != input.end(); ++it) {
                        const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                        if (!yield(it.state_->row->primaryKey())) { return false; }
                    }
                    return true;
                }
                const auto* table = input.table_;
                const auto bounds = table->tableAccess();
                size_t skip = input.offset_;
                auto left = limit;
                const auto cap = limit + std::min(skip, query::detail::unlimitedQueryRows - limit);
                core::BufferArena arena;
                for (const auto& record : QueryCursor::Snapshot::scanRange(*table->engine_, arena, bounds.start, bounds.end, true, cap)) {
                    if (record.key.size() < table->pkPrefix_.size() ||
                        std::memcmp(record.key.data(), table->pkPrefix_.data(), table->pkPrefix_.size()) != 0) { break; }
                    if (skip != 0) { --skip; continue; }
                    if (!yield(table->decodePrimaryKeyBytes(record.key.subspan(table->pkPrefix_.size())))) { return false; }
                    if (--left == 0) { break; }
                }
                return true;
            });
        }

        template <typename Function>
        [[nodiscard]] auto sum(Function&& function) const { return select(std::forward<Function>(function)).sum(); }

        template <typename Function>
        [[nodiscard]] auto average(Function&& function) const { return select(std::forward<Function>(function)).average(); }

        template <typename Function>
        [[nodiscard]] auto min(Function&& function) const { return select(std::forward<Function>(function)).min(); }

        template <typename Function>
        [[nodiscard]] auto max(Function&& function) const { return select(std::forward<Function>(function)).max(); }

        template <typename State, typename Reducer>
        [[nodiscard]] State reduce(State state, Reducer&& reducer) const {
            static_assert(query::detail::ownsQueryValue<State>, "Query aggregation state must own its values");
            for (auto it = begin(); it != end(); ++it) {
                const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                state = std::invoke(reducer, std::move(state), it.state_->row->decoded());
            }
            return state;
        }

        template <typename Key = std::identity, typename Compare = std::less<>>
        [[nodiscard]] auto distinct(Key key = {}, Compare compare = {}, size_t maxKeys = query::detail::unlimitedQueryRows) const {
            return entities().distinct(std::move(key), std::move(compare), maxKeys);
        }

        template <typename Expected, typename Function, typename Compare = std::less<>>
        [[nodiscard]] auto distinct(query::detail::AotSelector<Expected, Function> selector, Compare compare = {},
            size_t maxKeys = query::detail::unlimitedQueryRows) const {
            auto project = prepareQueryProjection(std::move(selector));
            using K = std::invoke_result_t<decltype(project), QueryRow&>;
            return query::detail::makeDistinctQuery<Entity, K>(
                [input = *this, project = std::move(project)](auto&& emit) {
                    for (auto it = input.begin(); it != input.end(); ++it) {
                        const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                        auto& row = *it.state_->row;
                        if (!emit(project(row), [&]() -> const Entity& { return row.decoded(); })) { return false; }
                    }
                    return true;
                }, std::move(compare), maxKeys);
        }

        template <typename Key, typename Compare = std::less<>>
        [[nodiscard]] auto groupBy(Key key, Compare compare = {}, size_t maxRows = query::detail::unlimitedQueryRows,
            size_t maxGroups = query::detail::unlimitedQueryRows) const {
            return entities().groupBy(std::move(key), std::move(compare), maxRows, maxGroups);
        }

        template <typename Expected, typename Function, typename Compare = std::less<>>
        [[nodiscard]] auto groupBy(query::detail::AotSelector<Expected, Function> selector, Compare compare = {},
            size_t maxRows = query::detail::unlimitedQueryRows, size_t maxGroups = query::detail::unlimitedQueryRows) const {
            using Key = std::remove_cvref_t<std::invoke_result_t<const Function&, const Expected&>>;
            return query::detail::makeQueryPipeline<std::pair<Key, std::vector<Entity>>>(
                [input = *this, selector = std::move(selector), compare = std::move(compare), maxRows, maxGroups](auto&& yield) {
                    auto left = maxRows;
                    auto grouped = input.groupReduce(selector, std::vector<Entity>{}, [&](auto& rows, const Entity& entity) {
                        if (left == 0) { throw std::length_error("AkkaraDB query: grouped row budget exceeded"); }
                        --left;
                        rows.push_back(entity);
                    }, compare, maxGroups);
                    return grouped.visitWhile(yield);
                });
        }

        template <typename Key, typename State, typename Reducer, typename Compare = std::less<>>
        [[nodiscard]] auto groupReduce(Key key, State state, Reducer reducer,
            Compare compare = {}, size_t maxGroups = query::detail::unlimitedQueryRows) const {
            return entities().groupReduce(std::move(key), std::move(state), std::move(reducer), std::move(compare), maxGroups);
        }

        template <typename Expected, typename Function, typename State, typename Reducer, typename Compare = std::less<>>
        [[nodiscard]] auto groupReduce(query::detail::AotSelector<Expected, Function> selector, State state, Reducer reducer,
            Compare compare = {}, size_t maxGroups = query::detail::unlimitedQueryRows) const {
            auto project = prepareQueryProjection(std::move(selector));
            using Key = std::invoke_result_t<decltype(project), QueryRow&>;
            return query::detail::makeGroupReduceQuery<Key>([input = *this, project = std::move(project)](auto&& emit) {
                for (auto it = input.begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    auto& row = *it.state_->row;
                    if (!emit(project(row), [&]() -> const Entity& { return row.decoded(); })) { break; }
                }
            }, std::move(state), std::move(reducer), std::move(compare), maxGroups);
        }

        template <typename Key, typename Compare = std::less<>>
        [[nodiscard]] auto orderBy(Key key, Compare compare = {}) const {
            return entities().orderBy(std::move(key), std::move(compare));
        }

        template <typename Expected, typename Function, typename Compare = std::less<>>
        [[nodiscard]] auto orderBy(query::detail::AotSelector<Expected, Function> selector, Compare compare = {}) const {
            auto terms = std::make_tuple(std::pair{std::move(selector), std::move(compare)});
            return query::detail::OrderedQuery<BasicQueryView, Entity, decltype(terms), RawOrdering>{*this, std::move(terms)};
        }

        template <typename Key, typename Compare = std::less<>>
        [[nodiscard]] auto topK(size_t count, Key key, Compare compare = {}) const {
            return orderBy(std::move(key), std::move(compare)).limit(count);
        }

        [[nodiscard]] BasicQueryView keyBufferBudget(size_t bytes) const {
            auto out = *this;
            out.keyBufferBudget_ = bytes;
            return out;
        }

        [[nodiscard]] BasicQueryView<ErasedQueryPredicates> erase() const {
            if constexpr (erased) { return *this; }
            else {
                ErasedQueryPredicates filters;
                filters.reserve(std::tuple_size_v<Predicates>);
                std::apply([&](const auto&... predicate) { (filters.emplace_back(predicate), ...); }, predicates_);
                return BasicQueryView<ErasedQueryPredicates>{table_, limit_, plans_, std::move(filters), keyBufferBudget_, offset_};
            }
        }

        operator BasicQueryView<ErasedQueryPredicates>() const requires(!erased) { return erase(); }

        [[nodiscard]] bool any() const {
            if (limit_ == 0) { return false; }
            if (const auto covered = visitCoveredKeys(1, [](auto) { return false; })) { return !*covered; }
            return Iterator{table_, std::min<size_t>(1, limit_), offset_, keyBufferBudget_, plans_, predicates_} != end();
        }

        [[nodiscard]] size_t count() const {
            if (limit_ == 0) { return 0; }
            if (plans_.empty()) {
                const auto access = table_->tableAccess();
                const auto rows = table_->engine_->count(access.start, access.end);
                return std::min(limit_, rows - std::min(rows, offset_));
            }
            size_t result = 0;
            if (visitCoveredKeys(limit_, [&](auto) { ++result; return true; })) { return result; }
            for (auto it = begin(); it != end(); ++it) { ++result; }
            return result;
        }

        [[nodiscard]] std::optional<Entry> first() const {
            auto it = Iterator{table_, std::min<size_t>(1, limit_), offset_, keyBufferBudget_, plans_, predicates_};
            if (it == end()) { return std::nullopt; }
            return *it;
        }

        [[nodiscard]] std::vector<Entry> toVector() const {
            std::vector<Entry> result;
            for (const auto& entry : *this) { result.push_back(entry); }
            return result;
        }

        [[nodiscard]] std::string explain() const {
            if (limit_ == 0) { return "access=empty"; }
            const char* reason = nullptr;
            const auto goal = limit_ + std::min(offset_, std::numeric_limits<size_t>::max() - limit_);
            std::vector<QueryAccess> candidates;
            const auto stamp = table_->writers_->idleWriteStamp();
            const auto access = table_->selectQueryAccess(plans_, stamp.has_value(), goal, &reason, &candidates);
            if (access.empty()) { return "access=empty"; }
            std::string description = std::string{"access="} + queryAccessName(access) + "\npredicate=";
            const bool decoded = std::ranges::any_of(plans_, &QueryPredicatePlan::needsDecode);
            description += plans_.empty() ? "none" : decoded ? "aot_decoded" : "aot_raw";
            if constexpr (erased) { description += "\nexecution=erased"; }
            else {
                description += std::tuple_size_v<Predicates> > 1 ? "\nexecution=fused" : "\nexecution=typed";
            }
            if (access.estimatedCandidates) { description += "\nestimated_candidates=" + std::to_string(*access.estimatedCandidates); }
            if (access.estimatedIndexEntries) { description += "\nestimated_index_entries=" + std::to_string(*access.estimatedIndexEntries); }
            if (access.estimatedCost) { description += "\nestimated_cost=" + std::to_string(*access.estimatedCost); }
            description += std::string{"\nreason="} + reason;
            description += table_->queryStatistics_ ? "\nstatistics=sampled" : "\nstatistics=unavailable";
            if (table_->queryStatistics_ && stamp) {
                description += "\nstatistics_writes_since_sample=" + std::to_string(*stamp - table_->queryStatistics_->writeStamp);
            }
            description += "\nkey_buffer_bytes=" + std::to_string(keyBufferBudget_);
            description += plans_.empty() ? "\nresidual=none" : "\nresidual=full_predicate";
            description += access.secondary() || access.combined() ?
                "\nsnapshot=local" : "\nsnapshot=engine_read";
            const auto* exactCoverage = stamp && access.secondary() ? table_->writers_->findQueryIndex(access.prefix) : nullptr;
            if (access.coversPredicate && plans_.size() == 1 &&
                (access.kind == QueryAccessKind::primary || (exactCoverage && exactCoverage->exact())) &&
                QueryCursor::Snapshot::supported(*table_->engine_)) {
                description += "\ncovering_terminals=primaryKeys,count,any";
            }
            const auto describeBounds = [&](const QueryAccess& selected) {
                std::string_view index = "primary";
                if (selected.kind == QueryAccessKind::secondary || selected.kind == QueryAccessKind::collection) {
                    const auto found = std::ranges::find(table_->indexes_, selected.prefix, &IndexDef::prefix);
                    if (found != table_->indexes_.end()) { index = found->fieldName; }
                }
                else if (selected.kind == QueryAccessKind::prefix || selected.kind == QueryAccessKind::composite) {
                    const auto found = std::ranges::find(table_->prefixIndexes_, selected.prefix, &PrefixIndexDef::prefix);
                    if (found != table_->prefixIndexes_.end()) { index = found->fieldName; }
                }
                const auto hex = [&](std::span<const uint8_t> bytes) {
                    constexpr std::string_view digits = "0123456789abcdef";
                    for (const uint8_t byte : bytes) {
                        description += digits[byte >> 4];
                        description += digits[byte & 0xf];
                    }
                };
                description += "\nindex=";
                description += index;
                description += "\nlower_bound=";
                hex(selected.start);
                description += "\nupper_bound=";
                hex(selected.end);
            };
            if (access.combined()) {
                description += access.kind == QueryAccessKind::indexIntersection ?
                    (access.needsSort ? "\nordering=buffered_intersection" : "\nordering=merge_intersection") :
                    (access.needsSort ? "\nordering=sort" : "\nordering=k_way_merge");
                for (const auto& term : access.alternatives) { describeBounds(term.front()); }
            }
            else if (access.kind != QueryAccessKind::table) { describeBounds(access); }
            if (table_->queryStatistics_ && access.secondary()) {
                const auto& indexes = table_->queryStatistics_->indexes;
                const auto sample = std::ranges::find(indexes, access.prefix, &QueryKeySample::prefix);
                if (sample != indexes.end() && sample->distinctValues) {
                    description += "\nindex_distinct_values=" + std::to_string(*sample->distinctValues);
                }
            }
            for (const auto& candidate : candidates) {
                description += "\ncandidate_access=";
                description += queryAccessName(candidate);
                if (candidate.estimatedCandidates) { description += ",rows=" + std::to_string(*candidate.estimatedCandidates); }
                if (candidate.estimatedCost) { description += ",cost=" + std::to_string(*candidate.estimatedCost); }
            }
            return description;
        }

        [[nodiscard]] std::string explainAnalyze() const {
            std::string description = explain();
            Trace trace;
            const auto start = std::chrono::steady_clock::now();
            Iterator it;
            if (limit_ != 0) {
                it.state_ = std::make_unique<typename Iterator::State>(table_, limit_, offset_, keyBufferBudget_, plans_, predicates_, &trace);
                it.template seek<true>(&trace);
                while (it != end()) { it.template advance<true>(&trace); }
            }
            const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start);
            description += std::string{"\nactual_access="} + (it.state_ ? queryAccessName(it.state_->access) : "empty");
            description += "\nactual_candidates=" + std::to_string(trace.candidates) + "\nmatched_rows=" + std::to_string(trace.matches);
            description += "\ncandidate_encoded_bytes=" + std::to_string(trace.encodedBytes);
            description += "\nprimary_row_lookups=" + std::to_string(trace.primaryLookups);
            description += "\nfully_decoded_entities=" + std::to_string(trace.decodedEntities);
            description += "\nindex_scans=" + std::to_string(trace.indexScans);
            description += "\nindex_entries_read=" + std::to_string(trace.indexEntries);
            description += "\nindex_key_bytes_read=" + std::to_string(trace.indexKeyBytes);
            description += "\nraw_field_reads=" + std::to_string(trace.rawFieldReads);
            description += "\nmaterialized_fields=" + std::to_string(trace.materializedFields);
            description += "\nfield_cache_hits=" + std::to_string(trace.cacheHits);
            description += "\nfield_cache_misses=" + std::to_string(trace.cacheMisses);
            description += "\nfield_cache_arena_bytes_requested=" + std::to_string(trace.fieldCacheArenaBytes);
            description += "\npeak_key_buffer_bytes=" + std::to_string(it.state_ ? it.state_->peakKeyBytes : 0);
            description += "\nelapsed_ns=" + std::to_string(elapsed.count());
            if (it.state_ && it.state_->snapshotFallback) { description += "\nfallback=snapshot_or_concurrent_writer"; }
            if (it.state_ && it.state_->keyBudgetExceeded) { description += "\nfallback=key_buffer_budget"; }
            return description;
        }

    private:
        friend class PackedTable;
        template <typename>
        friend class BasicQueryView;

        struct RawOrdering {
            using Input = QueryRow;
            using Stored = std::variant<Entity, std::vector<uint8_t>>;

            static void visit(const BasicQueryView& input, auto&& yield) {
                for (auto it = input.begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    if (!yield(*it.state_->row)) { break; }
                }
            }

            static decltype(auto) key(const auto& selector, QueryRow& row) {
                return std::invoke(selector, row.decoded());
            }

            template <typename Expected, typename Function>
            static auto key(const query::detail::AotSelector<Expected, Function>& selector, QueryRow& row) {
                using Key = std::remove_cvref_t<std::invoke_result_t<const Function&, const Expected&>>;
                if constexpr (std::is_same_v<Entity, Expected> && query::detail::usesQueryOffsets<Entity>) {
                    if (!row.decodedIfAvailable()) { return Key(std::invoke(selector.evaluate, row.raw())); }
                }
                return Key(std::invoke(selector, row.decoded()));
            }

            static Stored store(QueryRow& row) {
                if (const auto* entity = row.decodedIfAvailable()) { return Stored{std::in_place_index<0>, *entity}; }
                const auto bytes = row.encodedValue();
                return Stored{std::in_place_index<1>, bytes.begin(), bytes.end()};
            }

            static bool emit(const BasicQueryView& input, auto&& yield, Stored& value) {
                if (auto* entity = std::get_if<0>(&value)) { return yield(std::move(*entity)); }
                core::BufferArena scratch;
                QueryRow row{input.table_, {{}, std::get<1>(value)}, scratch};
                return yield(row.takeEntity());
            }
        };

        [[nodiscard]] auto entities() const {
            return query::detail::makeQueryPipeline<Entity>([input = *this](auto&& yield) {
                for (auto it = input.begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    if (!yield(it.state_->row->decoded())) { return false; }
                }
                return true;
            });
        }

        // An empty optional requests the ordinary row path. A bool reports
        // whether the covered stream finished or its consumer stopped early.
        template <typename Yield>
        [[nodiscard]] std::optional<bool> visitCoveredKeys(size_t limit, Yield&& yield, const QueryAccess* requested = nullptr) const {
            if (plans_.size() != 1) { return std::nullopt; }
            const auto& accesses = plans_.front().accesses;
            const auto first = std::ranges::find(accesses, true, &QueryAccess::coversPredicate);
            const auto* access = requested ? requested : first == accesses.end() ? nullptr : &*first;
            if (!access) { return std::nullopt; }
            using Snapshot = typename QueryCursor::Snapshot;
            core::BufferArena arena;
            auto visit = [&](auto&& rows, std::span<const uint8_t> prefix, size_t keyOffset) {
                size_t skip = offset_;
                for (const auto& record : rows) {
                    if (record.key.size() <= keyOffset ||
                        !std::ranges::equal(record.key.first(prefix.size()), prefix)) { break; }
                    if (skip != 0) { --skip; }
                    else {
                        if (!yield(record.key.subspan(keyOffset))) { return false; }
                        if (--limit == 0) { break; }
                    }
                    arena.reset();
                }
                return true;
            };
            if (access->kind == QueryAccessKind::primary) {
                if (!Snapshot::supported(*table_->engine_)) { return std::nullopt; }
                if (access->empty()) { return true; }
                if (access->point) {
                    if (offset_ != 0 || !table_->engine_->exists(access->start)) { return true; }
                    return yield(std::span<const uint8_t>{access->start}.subspan(table_->pkPrefix_.size()));
                }
                const auto cap = limit + std::min(offset_, query::detail::unlimitedQueryRows - limit);
                return visit(Snapshot::scanRange(*table_->engine_, arena, access->start, access->end, true, cap),
                    table_->pkPrefix_, table_->pkPrefix_.size());
            }
            const auto stamp = table_->writers_->idleWriteStamp();
            const auto* coverage = stamp ? table_->writers_->findQueryIndex(access->prefix) : nullptr;
            auto snapshot = coverage && coverage->exact() ? Snapshot::begin(*table_->engine_) : std::nullopt;
            if (!snapshot || table_->writers_->idleWriteStamp() != stamp) { return std::nullopt; }
            return visit(snapshot->scan(arena, access->start, access->end), access->start, access->pkOffset);
        }

        explicit BasicQueryView(const PackedTable* table, size_t limit = std::numeric_limits<size_t>::max(),
            std::vector<QueryPredicatePlan> plans = {}, Predicates predicates = {},
            size_t keyBudget = defaultQueryKeyBufferBudget, size_t offset = 0)
            : table_{table}, limit_{limit}, offset_{offset}, keyBufferBudget_{keyBudget}, plans_{std::move(plans)},
              predicates_{std::move(predicates)} {}

        const PackedTable* table_;
        size_t limit_;
        size_t offset_;
        size_t keyBufferBudget_;
        std::vector<QueryPredicatePlan> plans_;
        Predicates predicates_;
};

using QueryView = BasicQueryView<ErasedQueryPredicates>;

template <auto FieldPtr, auto ElementMember = nullptr>
[[nodiscard]] auto queryElement(std::remove_cvref_t<decltype(query::detail::indexElement<ElementMember>(
    std::declval<const query::detail::CollectionElement<FieldPtr>&>()))> value) const {
    static_assert(std::is_same_v<binpack::detail::classOf<FieldPtr>, Entity>, "query element field must belong to the table entity");
    using Collection = binpack::detail::memberOf<FieldPtr>;
    using Element = typename Collection::value_type;
    using Value = decltype(value);
    static_assert(std::is_same_v<Collection, std::vector<Element>> && compositeField<Value>,
        "collection queries require a standard vector with integral or string keys");
    using namespace query::detail;
    auto access = collectionQueryAccess(CollectionIndexBound<FieldPtr, const Value&, ElementMember>{IndexOp::equal, value}, true);
    auto [evaluate, plan] = prepareQueryPredicate([value = std::move(value)](const Entity& entity) {
        const auto& elements = entity.*FieldPtr;
        return std::ranges::any_of(elements, [&](const auto& element) {
            return indexElement<ElementMember>(static_cast<const Element&>(element)) == value;
        });
    });
    if (access) { plan.accesses.push_back(std::move(*access)); }
    return BasicQueryView<std::tuple<decltype(evaluate)>>{this, query::detail::unlimitedQueryRows,
        {std::move(plan)}, std::tuple{std::move(evaluate)}};
}

[[nodiscard]] QueryView query() const { return QueryView{this}; }

template <typename Predicate>
[[nodiscard]] auto query(Predicate&& predicate) const {
    return BasicQueryView<std::tuple<>>{this}.where(std::forward<Predicate>(predicate));
}
