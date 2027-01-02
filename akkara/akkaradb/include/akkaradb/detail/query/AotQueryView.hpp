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

template <typename ExpectedEntity, typename Predicate, typename Bounds, bool ReuseDecoded, typename Guard>
[[nodiscard]] auto prepareQueryPredicate(query::detail::AotPredicate<ExpectedEntity, Predicate, Bounds, ReuseDecoded, Guard> predicate) const {
    std::vector<QueryAccess> accesses;
    const bool guardsOnly = predicate.guardsOnly;
    if constexpr (std::is_same_v<Entity, ExpectedEntity> && std::tuple_size_v<Bounds> != 0) {
        std::apply([&](const auto&... bound) { (addQueryAccess(bound, accesses), ...); }, predicate.bounds);
        bool covering = false;
        if constexpr (query::detail::usesQueryOffsets<Entity> && std::is_integral_v<PK> &&
            binpack::detail::supportsPartialFixedDecode<PK> && !std::is_same_v<Guard, std::false_type>) {
            covering = guardsOnly;
            constexpr bool scalarBounds = []<typename... Bound>(std::type_identity<std::tuple<Bound...>>) {
                const auto supportsCoverage = []<typename T>(std::type_identity<T>) {
                    if constexpr (requires { T::member; }) { return canCoverQueryField<binpack::detail::memberOf<T::member>>; }
                    else { return false; }
                };
                return (supportsCoverage(std::type_identity<Bound>{}) && ...);
            }(std::type_identity<Bounds>{});
            if constexpr (scalarBounds) {
                if (covering) {
                    for (auto& access : accesses) {
                        const auto matching = std::count_if(accesses.begin(), accesses.end(), [&](const QueryAccess& candidate) {
                            return candidate.kind == access.kind && candidate.prefix == access.prefix;
                        });
                        access.coversPredicate = static_cast<size_t>(matching) == std::tuple_size_v<Bounds>;
                    }
                }
            }
        }
        addCompositeQueryAccess(predicate.bounds, accesses, covering);
    }
    constexpr bool raw = std::is_same_v<Entity, ExpectedEntity> && query::detail::usesQueryOffsets<Entity>;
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
    return std::pair{std::move(evaluate), QueryPredicatePlan{!raw, std::move(accesses), guardsOnly}};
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

[[nodiscard]] bool coversQueryField(const QueryAccess& access, std::string_view field) const {
    if (field.empty()) { return true; }
    if (access.kind == QueryAccessKind::secondary) {
        const auto index = std::ranges::find(indexes_, access.prefix, &IndexDef::prefix);
        return index != indexes_.end() && index->fieldName == field;
    }
    if (access.kind == QueryAccessKind::composite || access.kind == QueryAccessKind::prefix) {
        const auto index = std::ranges::find(prefixIndexes_, access.prefix, &PrefixIndexDef::prefix);
        return index != prefixIndexes_.end() && (index->compositeFields.empty() ? index->fieldName == field :
            std::ranges::find(index->compositeFields, field) != index->compositeFields.end());
    }
    return false;
}

[[nodiscard]] QueryAccess selectQueryAccess(std::span<const QueryPredicatePlan> filters, bool secondaryAllowed, size_t limit,
    const char** reason = nullptr, std::vector<QueryAccess>* evaluated = nullptr, bool distributedAllowed = true,
    const std::span<const std::string_view>* coveringField = nullptr, size_t keyBudget = defaultQueryKeyBufferBudget,
    bool orderRequired = true) const {
    auto best = tableAccess();
    std::vector<QueryAccess> candidates;
    bool indexUnavailable = false;
    const auto& stats = queryStatistics_;
    const auto sameIndex = [](const QueryAccess& left, const QueryAccess& right) {
        return left.kind == right.kind && left.prefix == right.prefix;
    };
    const auto usable = [&](const QueryAccess& candidate) {
        if (coveringField && (!candidate.coversPredicate || !std::ranges::all_of(*coveringField, [&](auto field) {
            return coversQueryField(candidate, field);
        }))) { return false; }
        if (!candidate.secondary()) { return true; }
        if (distributedIndexed_) {
            return distributedAllowed && candidate.kind == QueryAccessKind::secondary && candidate.pkOffset != 0 &&
                (!coveringField || !candidate.needsSort || !orderRequired);
        }
        const auto* coverage = secondaryAllowed ? writers_->findQueryIndex(candidate.prefix) : nullptr;
        const bool covered = coverage != nullptr && (coveringField ? coverage->exact() : coverage->covered());
        indexUnavailable = indexUnavailable || !covered;
        return covered;
    };
    const auto indexKeyCost = [&](const QueryAccess& candidate) {
        const auto sample = std::ranges::find(stats->indexes, candidate.prefix, &QueryKeySample::prefix);
        return 0.20 + (sample == stats->indexes.end() ? stats->primary.meanKeyBytes : sample->meanKeyBytes) / 1024;
    };
    for (const auto& filter : filters) {
        for (const auto& plan : filter.accesses) {
            if (plan.kind == QueryAccessKind::indexUnion) {
                if (coveringField) { continue; }
                if (!secondaryAllowed || !engine::detail::QueryIndexReader::supported(*engine_)) {
                    indexUnavailable = true;
                    continue;
                }
                auto chosen = plan;
                for (auto& term : chosen.alternatives) {
                    std::erase_if(term, [&](const QueryAccess& candidate) { return !usable(candidate); });
                    if (term.empty()) { break; }
                    auto selected = std::ranges::max_element(term, {}, &QueryAccess::score);
                    if (stats) {
                        double bestWork = std::numeric_limits<double>::infinity();
                        for (auto alternative = term.begin(); alternative != term.end(); ++alternative) {
                            std::optional<double> indexEntries;
                            if (const auto rows = estimateQueryCandidates(*alternative, *stats, &indexEntries)) {
                                // The union reads keys from its branches and fetches rows after deduplication.
                                const auto work = indexEntries.value_or(*rows) * indexKeyCost(*alternative) +
                                    (alternative->needsSort ? *rows * 0.1 : 0);
                                if (work < bestWork || (work == bestWork && alternative->score > selected->score)) {
                                    bestWork = work;
                                    selected = alternative;
                                }
                            }
                        }
                    }
                    auto bestTerm = std::move(*selected);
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
                return sameIndex(other, plan);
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
                same->fixedOrderFields = plan.fixedOrderFields;
            }
        }
        if (!filter.guardsOnly) { break; }
    }
    if (coveringField && filters.size() > 1) {
        std::erase_if(candidates, [&](const QueryAccess& candidate) {
            // Separate collection quantifiers can match different elements.
            if (candidate.kind == QueryAccessKind::collection) { return true; }
            return !std::ranges::all_of(filters, [&](const QueryPredicatePlan& filter) {
                return filter.guardsOnly && std::ranges::any_of(filter.accesses, [&](const QueryAccess& access) {
                    return access.coversPredicate && sameIndex(access, candidate);
                });
            });
        });
    }
    const char* noIndexReason = indexUnavailable ? "index_unavailable" : "no_usable_bounds";
    if (stats) {
        const double rows = static_cast<double>(stats->primary.entries);
        const bool decoded = std::ranges::any_of(filters, &QueryPredicatePlan::needsDecode);
        const double rowCost = 1 + stats->meanRowBytes / 2048 + (decoded ? stats->meanRowBytes / 4096 : 0) +
            stats->diskFraction;
        const double lookupCost = 2 + stats->primary.meanKeyBytes / 256 + rowCost + 3 * stats->diskFraction;
        const double primaryBufferEntry = stats->primary.meanKeyBytes + sizeof(std::vector<uint8_t>);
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
                const bool readsAllKeys = access.needsSort && orderRequired;
                const double scanFraction = readsAllKeys ? 1 : visited / std::max(1.0, *estimated);
                double keyWork = access.estimatedIndexEntries.value_or(*estimated) * indexKeyCost(access);
                if (access.kind == QueryAccessKind::indexUnion) {
                    keyWork = 0;
                    for (const auto& term : access.alternatives) {
                        std::optional<double> entries;
                        const auto count = estimateQueryCandidates(term.front(), *stats, &entries);
                        if (!count) { return false; }
                        keyWork += entries.value_or(*count) * indexKeyCost(term.front());
                    }
                }
                const double startup = access.combined() ? 8 + static_cast<double>(access.alternatives.size()) : 8;
                cost = startup + scanFraction * keyWork + (coveringField ? 0 : visited * lookupCost);
            }
            else if (coveringField && access.kind == QueryAccessKind::primary) { cost = visited; }
            if (access.needsSort && orderRequired) {
                const double sorted = access.estimatedIndexEntries.value_or(*estimated);
                const auto index = std::ranges::find(stats->indexes, access.prefix, &QueryKeySample::prefix);
                const auto keyBytes = coveringField && index != stats->indexes.end() ?
                    index->meanKeyBytes + sizeof(std::vector<uint8_t>) : primaryBufferEntry;
                cost += sorted * (0.1 + keyBytes / 4096 + 0.05 * std::log2(std::max(1.0, sorted)));
                if (sorted * keyBytes > static_cast<double>(keyBudget)) { cost += rows * rowCost; }
            }
            if (access.empty()) { cost = 0; }
            access.estimatedCost = cost;
            return true;
        };
        // A newly registered index may have no sample. This must not discard
        // costs for other paths already covered by statistics.
        for (auto& candidate : candidates) { (void)score(candidate); }
        if (candidates.empty() || std::ranges::any_of(candidates, [](const QueryAccess& candidate) {
            return candidate.estimatedCost.has_value();
        })) {
            if (reason) { *reason = candidates.empty() ? noIndexReason : "estimated_cost"; }
            (void)score(best);
            if (evaluated) {
                *evaluated = candidates;
                evaluated->push_back(best);
            }
            std::vector<const QueryAccess*> intersectionCandidates;
            for (const auto& candidate : candidates) {
                if (candidate.empty() || candidate.point) { return candidate; }
                if (!candidate.estimatedCost) { continue; }
                if (*candidate.estimatedCost < *best.estimatedCost) { best = candidate; }
                if (!coveringField && candidate.secondary() && candidate.pkOffset != 0) {
                    intersectionCandidates.push_back(&candidate);
                }
            }
            if (intersectionCandidates.size() > 1 && rows > 0 && rowGoal > 1) {
                std::ranges::stable_sort(intersectionCandidates, {}, [](const QueryAccess* candidate) {
                    return *candidate->estimatedCandidates;
                });
                const bool joint = stats->primary.keys.size() != stats->primary.entries && stats->jointSampleRows != 0;
                const auto scale = joint ? rows / static_cast<double>(stats->jointSampleRows) : 1.0;
                const auto suffixLess = [](auto left, auto right) { return std::ranges::lexicographical_compare(left, right); };
                std::vector<std::span<const uint8_t>> overlap, nextOverlap;
                QueryAccess combined{.kind = QueryAccessKind::indexIntersection};
                double indexWork = 0;
                for (const auto* candidate : intersectionCandidates) {
                    auto suffixes = sampledQueryIndexKeys(*candidate, *stats, joint);
                    if (!suffixes) { continue; }
                    const double entries = candidate->estimatedIndexEntries.value_or(*candidate->estimatedCandidates);
                    if (combined.alternatives.empty()) {
                        overlap = std::move(*suffixes);
                        combined.alternatives.push_back({*candidate});
                        combined.estimatedCost = candidate->estimatedCost;
                        combined.estimatedCandidates = candidate->estimatedCandidates;
                        combined.needsSort = candidate->needsSort;
                        indexWork = entries;
                        continue;
                    }
                    nextOverlap.clear();
                    nextOverlap.reserve(std::min(overlap.size(), suffixes->size()));
                    std::ranges::set_intersection(overlap, *suffixes, std::back_inserter(nextOverlap), suffixLess);
                    // Stats can be stale even when the sampled interval was complete.
                    const double matches = std::max(1.0, std::min({static_cast<double>(nextOverlap.size()) * scale,
                        *combined.estimatedCandidates, *candidate->estimatedCandidates}));
                    const double work = indexWork + entries;
                    const double startup = 9 + static_cast<double>(combined.alternatives.size());
                    const bool buffered = combined.needsSort || candidate->needsSort;
                    if (buffered && work * primaryBufferEntry > static_cast<double>(keyBudget)) { continue; }
                    const auto visited = std::min(matches, rowGoal);
                    const double keyWork = buffered ? work * (0.4 + 0.05 * std::log2(std::max(1.0, work))) :
                        work * 0.35 * (visited / matches);
                    const double cost = startup + keyWork + visited * lookupCost;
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
    const char* actualAccess = "empty";
    const char* actualSnapshot = "engine_read";
    bool covering = false, coveringSnapshotFallback = false, coveringBudgetFallback = false;
    size_t coveringPeakBytes = 0;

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
        QueryTrace* trace = nullptr, const Snapshot* tableSnapshot = nullptr)
        : table{table}, remaining{limit}, keyBufferBudget{keyBudget},
          ownerLimit{filters.empty() ? limit : std::numeric_limits<size_t>::max()}, trace{trace} {
        if (tableSnapshot) {
            access = table->tableAccess();
            snapshot = *tableSnapshot;
            if (!table->refFields_.empty() || (hasQueryRefs<Entity>() && table->refBindingLookup_)) {
                refReads = std::make_shared<query::detail::QueryReadContext>(*table->engine_);
                refReads->use(*snapshot);
            }
            openScan();
            return;
        }
        const auto stamp = table->writers_->idleWriteStamp();
        access = table->selectQueryAccess(filters, stamp.has_value(), limit, nullptr, nullptr, true, nullptr, keyBudget);
        if (filters.size() == 1 && access.kind == QueryAccessKind::primary && access.coversPredicate) {
            ownerLimit = limit;
        }
        if (access.empty() && !access.secondary() && !access.combined()) { return; }
        if (!table->refFields_.empty() || (hasQueryRefs<Entity>() && table->refBindingLookup_)) {
            refReads = std::make_shared<query::detail::QueryReadContext>(*table->engine_);
            snapshot = Snapshot::begin(*table->engine_);
            if (snapshot) { refReads->use(*snapshot); }
            else if (Snapshot::supportsClusterTransactions(*table->engine_)) { refReads->useTransaction(); }
        }
        if (access.secondary() && table->distributedIndexed_) {
            try {
                refReads = table->openDistributedIndexRead();
                if (refReads) {
                    if (access.empty()) { return; }
                    if (access.needsSort) {
                        (void)collectIndexKeys();
                        finishBufferedKeys();
                    }
                    else { openScan(); }
                    return;
                }
            }
            catch (const engine::TransactionConflict&) {
                current = {};
                rows = {};
                keys.clear();
                keyBytes = 0;
                keyBudgetExceeded = false;
                refReads.reset();
            }
            snapshotFallback = true;
            access = table->selectQueryAccess(filters, false, limit, nullptr, nullptr, false);
        }
        else if (access.secondary() || access.combined()) {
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
        finishBufferedKeys();
    }

    void finishBufferedKeys() {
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

    [[nodiscard]] static size_t indexPrimaryOffset(const QueryAccess& access, std::span<const uint8_t> key) {
        if (access.pkOffset) { return access.pkOffset; }
        if (access.kind == QueryAccessKind::secondary && key.size() >= 12) {
            const auto width = binpack::detail::readU32At(key.data() + 8);
            return width <= key.size() - 12 ? 12 + width : 0;
        }
        if (access.kind == QueryAccessKind::prefix) { return skipIndexString(key, access.prefix.size()).value_or(0); }
        if (access.kind != QueryAccessKind::composite) { return 0; }
        return compositePrimaryOffset(key, access.prefix.size(), access.compositeWidths);
    }

    static void sortCoveredKeys(std::vector<std::vector<uint8_t>>& keys, const QueryAccess& access) {
        std::sort(keys.begin(), keys.end(), [&](const auto& left, const auto& right) {
            return std::ranges::lexicographical_compare(std::span{left}.subspan(indexPrimaryOffset(access, left)),
                std::span{right}.subspan(indexPrimaryOffset(access, right)));
        });
    }

    [[nodiscard]] std::optional<std::span<const uint8_t>> nextIndexKey() {
        while (const auto record = nextScanRecord()) {
            const auto key = record->key;
            if (access.kind == QueryAccessKind::primary) { return key.subspan(table->pkPrefix_.size()); }
            if (trace) { trace->readIndexKey(key); }
            if (table->distributedIndexed_) { return table->indexPrimarySuffix(key, access.pkOffset); }
            const auto offset = indexPrimaryOffset(access, key);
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
            if (table->distributedIndexed_) {
                auto value = refReads->get(lookupKey);
                if (!value) { throw std::runtime_error("PackedTable: distributed posting has no primary row"); }
                lookupValue = std::move(*value);
                return engine::AkkEngine::ScanRecordView{lookupKey, lookupValue};
            }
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
/**
 * Lazy input range over matching rows of a typed table.
 * Keep the originating table alive while evaluating the view. Each traversal starts its own read.
 */
template <typename Predicates>
class BasicQueryView {
        static constexpr bool erased = std::is_same_v<Predicates, ErasedQueryPredicates>;
        using Trace = QueryTrace;

    public:
        struct Sentinel {};

        /** Single-pass cursor for one execution of a table query. */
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
                        std::span<const QueryPredicatePlan> plans, const Predicates& predicates, Trace* trace = nullptr,
                        const typename QueryCursor::Snapshot* tableSnapshot = nullptr)
                        : QueryCursor{table, limit + std::min(skip, std::numeric_limits<size_t>::max() - limit),
                            keyBudget, plans, trace, tableSnapshot},
                          predicates{predicates}, skip{skip} { this->remaining = limit; }

                    Predicates predicates;
                    size_t skip;
                };

                Iterator(const PackedTable* table, size_t limit, size_t skip, size_t keyBudget,
                    std::span<const QueryPredicatePlan> plans, const Predicates& predicates,
                    const typename QueryCursor::Snapshot* tableSnapshot = nullptr) {
                    if (limit == 0) { return; }
                    state_ = std::make_unique<State>(table, limit, skip, keyBudget, plans, predicates, nullptr, tableSnapshot);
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
                        const bool matched = matchesPredicates(state.predicates, *state.row);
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

        /** Start a traversal and position it at the first matching entry. */
        [[nodiscard]] Iterator begin() const { return Iterator{table_, limit_, offset_, keyBufferBudget_, plans_, predicates_}; }
        /** Return the sentinel marking an exhausted traversal. */
        [[nodiscard]] Sentinel end() const noexcept { return {}; }

        /** Append a predicate to the current view. Evaluation preserves the order of chained predicates. */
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

        /** Cap the number of entries produced by this view. */
        [[nodiscard]] BasicQueryView limit(size_t count) const {
            auto out = *this;
            out.limit_ = std::min(limit_, count);
            return out;
        }

        /** Skip entries from the current view. Chained offsets consume the current limit. */
        [[nodiscard]] BasicQueryView offset(size_t count) const {
            auto out = *this;
            const auto skip = std::min(count, limit_);
            out.offset_ += std::min(skip, std::numeric_limits<size_t>::max() - offset_);
            if (limit_ != std::numeric_limits<size_t>::max()) { out.limit_ -= skip; }
            return out;
        }

        /** Project each matching row to an owning result. Eligible field selections can read directly from encoded rows or indexes. */
        template <typename Function>
        [[nodiscard]] auto select(Function&& function) const {
            auto project = prepareQueryProjection(std::forward<Function>(function));
            using Value = std::invoke_result_t<decltype(project), QueryRow&>;
            static_assert(query::detail::ownsQueryValue<Value>, "Query projections must own their returned values");
            return query::detail::makeQueryPipeline<Value>([input = *this, project = std::move(project)](
                auto&& yield, size_t goal = query::detail::unlimitedQueryRows) {
                const auto limit = std::min(input.limit_, goal);
                if (limit == 0) { return true; }
                if (const auto covered = input.template visitProjectedRows<Function>(limit, project, yield)) {
                    return *covered;
                }
                for (auto it = input.limit(goal).begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    if (!yield(project(*it.state_->row))) { return false; }
                }
                return true;
            });
        }

        /** Project matching primary keys, using a key-only path when the plan covers the whole predicate. */
        [[nodiscard]] auto primaryKeys() const {
            static_assert(query::detail::ownsQueryValue<PK>, "Primary key projections require an owning key type");
            return query::detail::makeQueryPipeline<PK>([input = *this](
                auto&& yield, size_t goal = query::detail::unlimitedQueryRows) {
                const size_t limit = std::min(input.limit_, goal);
                if (limit == 0) { return true; }
                if (!input.plans_.empty()) {
                    const auto covered = input.visitCoveredKeys(limit, [&](auto key, auto, const auto&) {
                        return yield(input.table_->decodePrimaryKeyBytes(key));
                    });
                    if (covered) { return *covered; }
                    for (auto it = input.limit(limit).begin(); it != input.end(); ++it) {
                        const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                        if (!yield(it.state_->row->primaryKey())) { return false; }
                    }
                    return true;
                }
                return input.visitUnfilteredKeys(limit, yield);
            });
        }

        /** Sum the projected arithmetic values. Integral overflow throws std::overflow_error. */
        template <typename Function>
        [[nodiscard]] auto sum(Function&& function) const { return select(std::forward<Function>(function)).sum(); }

        /** Compute the arithmetic mean of the projection, or return an empty optional on empty input. */
        template <typename Function>
        [[nodiscard]] auto average(Function&& function) const { return select(std::forward<Function>(function)).average(); }

        /** Return the minimum projected value, or an empty optional on empty input. */
        template <typename Function>
        [[nodiscard]] auto min(Function&& function) const { return queryExtremum<true>(std::forward<Function>(function)); }

        /** Return the maximum projected value, or an empty optional on empty input. */
        template <typename Function>
        [[nodiscard]] auto max(Function&& function) const { return queryExtremum<false>(std::forward<Function>(function)); }

        /** Fold matching entities in traversal order using an owning accumulator. */
        template <typename State, typename Reducer>
        [[nodiscard]] State reduce(State state, Reducer&& reducer) const {
            static_assert(query::detail::ownsQueryValue<State>, "Query aggregation state must own its values");
            for (auto it = begin(); it != end(); ++it) {
                const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                state = std::invoke(reducer, std::move(state), it.state_->row->decoded());
            }
            return state;
        }

        /** Keep the first matching entity for each equivalent key within the supplied key and byte budgets. */
        template <typename Key = std::identity, typename Compare = std::less<>>
        [[nodiscard]] auto distinct(Key key = {}, Compare compare = {}, size_t maxKeys = query::detail::unlimitedQueryRows,
            size_t maxBytes = query::detail::unlimitedQueryRows) const {
            return entities().distinct(std::move(key), std::move(compare), maxKeys, maxBytes);
        }

        /** Keep the first row for each equivalent key supplied by the rewritten selector. */
        template <typename Expected, typename Function, typename Compare = std::less<>>
        [[nodiscard]] auto distinct(query::detail::AotSelector<Expected, Function> selector, Compare compare = {},
            size_t maxKeys = query::detail::unlimitedQueryRows, size_t maxBytes = query::detail::unlimitedQueryRows) const {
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
                }, std::move(compare), maxKeys, maxBytes);
        }

        /** Collect matching entities by key under the supplied row, group, and byte budgets. */
        template <typename Key, typename Compare = std::less<>>
        [[nodiscard]] auto groupBy(Key key, Compare compare = {}, size_t maxRows = query::detail::unlimitedQueryRows,
            size_t maxGroups = query::detail::unlimitedQueryRows, size_t maxBytes = query::detail::unlimitedQueryRows) const {
            return entities().groupBy(std::move(key), std::move(compare), maxRows, maxGroups, maxBytes);
        }

        /** Group rows by the value of the rewritten selector. */
        template <typename Expected, typename Function, typename Compare = std::less<>>
        [[nodiscard]] auto groupBy(query::detail::AotSelector<Expected, Function> selector, Compare compare = {},
            size_t maxRows = query::detail::unlimitedQueryRows, size_t maxGroups = query::detail::unlimitedQueryRows,
            size_t maxBytes = query::detail::unlimitedQueryRows) const {
            using Key = std::remove_cvref_t<std::invoke_result_t<const Function&, const Expected&>>;
            return query::detail::makeQueryPipeline<std::pair<Key, std::vector<Entity>>>(
                [input = *this, selector = std::move(selector), compare = std::move(compare), maxRows, maxGroups, maxBytes](auto&& yield) {
                    auto left = maxRows;
                    auto grouped = input.groupReduce(selector, std::vector<Entity>{}, [&](auto& rows, const Entity& entity) {
                        if (left == 0) { throw std::length_error("AkkaraDB query: grouped row budget exceeded"); }
                        --left;
                        rows.push_back(entity);
                    }, compare, maxGroups, maxBytes);
                    return grouped.visitWhile(yield);
                });
        }

        /** Initialize and reduce a separate state for each group key. */
        template <typename Key, typename State, typename Reducer, typename Compare = std::less<>>
        [[nodiscard]] auto groupReduce(Key key, State state, Reducer reducer,
            Compare compare = {}, size_t maxGroups = query::detail::unlimitedQueryRows,
            size_t maxBytes = query::detail::unlimitedQueryRows) const {
            return entities().groupReduce(std::move(key), std::move(state), std::move(reducer), std::move(compare), maxGroups, maxBytes);
        }

        /** Reduce each group identified by the rewritten selector. */
        template <typename Expected, typename Function, typename State, typename Reducer, typename Compare = std::less<>>
        [[nodiscard]] auto groupReduce(query::detail::AotSelector<Expected, Function> selector, State state, Reducer reducer,
            Compare compare = {}, size_t maxGroups = query::detail::unlimitedQueryRows,
            size_t maxBytes = query::detail::unlimitedQueryRows) const {
            auto project = prepareQueryProjection(std::move(selector));
            using Key = std::invoke_result_t<decltype(project), QueryRow&>;
            return query::detail::makeGroupReduceQuery<Key>([input = *this, project = std::move(project)](auto&& emit) {
                for (auto it = input.begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    auto& row = *it.state_->row;
                    if (!emit(project(row), [&]() -> const Entity& { return row.decoded(); })) { break; }
                }
            }, std::move(state), std::move(reducer), std::move(compare), maxGroups, maxBytes);
        }

        /** Order matching entities by the selected key. Ties retain traversal order. */
        template <typename Key, typename Compare = std::less<>>
        [[nodiscard]] auto orderBy(Key key, Compare compare = {}) const {
            return entities().orderBy(std::move(key), std::move(compare));
        }

        /** Order rows by a rewritten selector whose field metadata can make index ordering possible. */
        template <typename Expected, typename Function, auto Member, typename Compare = std::less<>>
        [[nodiscard]] auto orderBy(query::detail::AotSelector<Expected, Function, Member> selector, Compare compare = {}) const {
            auto terms = std::make_tuple(std::pair{std::move(selector), std::move(compare)});
            return query::detail::OrderedQuery<BasicQueryView, Entity, decltype(terms), RawOrdering>{*this, std::move(terms)};
        }

        /** Return the first K entities in the requested order. */
        template <typename Key, typename Compare = std::less<>>
        [[nodiscard]] auto topK(size_t count, Key key, Compare compare = {}) const {
            return orderBy(std::move(key), std::move(compare)).limit(count);
        }

        /** Set the byte budget for buffered index candidates. Eligible plans fall back when the budget is exhausted. */
        [[nodiscard]] BasicQueryView keyBufferBudget(size_t bytes) const {
            auto out = *this;
            out.keyBufferBudget_ = bytes;
            return out;
        }

        /** Type-erase predicate callables while retaining their order and plan metadata. */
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

        /** Return whether the view contains a match, stopping once the first match is established. */
        [[nodiscard]] bool any() const {
            if (limit_ == 0) { return false; }
            if (const auto covered = visitCoveredKeys(1, [](auto, auto, const auto&) { return false; }, {}, false)) {
                return !*covered;
            }
            return Iterator{table_, std::min<size_t>(1, limit_), offset_, keyBufferBudget_, plans_, predicates_} != end();
        }

        /** Count matches after the view's offset and limit. */
        [[nodiscard]] size_t count() const {
            if (limit_ == 0) { return 0; }
            if (const auto count = countByKeyRange()) { return *count; }
            size_t result = 0;
            if (visitCoveredKeys(limit_, [&](auto, auto, const auto&) { ++result; return true; }, {}, false)) { return result; }
            for (auto it = begin(); it != end(); ++it) { ++result; }
            return result;
        }

        /** Return the first matching entry in traversal order, or an empty optional. */
        [[nodiscard]] std::optional<Entry> first() const {
            auto it = Iterator{table_, std::min<size_t>(1, limit_), offset_, keyBufferBudget_, plans_, predicates_};
            if (it == end()) { return std::nullopt; }
            return *it;
        }

        /** Consume the view and return owning entries in traversal order. */
        [[nodiscard]] std::vector<Entry> toVector() const {
            std::vector<Entry> result;
            for (const auto& entry : *this) { result.push_back(entry); }
            return result;
        }

        /** Describe the planned access path without executing the query. */
        [[nodiscard]] std::string explain() const {
            if (limit_ == 0) { return "access=empty"; }
            const char* reason = nullptr;
            const auto goal = limit_ + std::min(offset_, std::numeric_limits<size_t>::max() - limit_);
            std::vector<QueryAccess> candidates;
            const auto stamp = table_->writers_->idleWriteStamp();
            const auto access = table_->selectQueryAccess(plans_, stamp.has_value(), goal, &reason, &candidates,
                true, nullptr, keyBufferBudget_);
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
            if (table_->distributedIndexed_ && access.secondary()) { description += "\nsnapshot=distributed_transaction"; }
            else { description += access.secondary() || access.combined() ? "\nsnapshot=local" : "\nsnapshot=engine_read"; }
            if (!plans_.empty() && (QueryCursor::Snapshot::supported(*table_->engine_) || canCoverClusterRows()) &&
                coveredQueryAccess(goal, {}, stamp).coversPredicate) {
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
                    description += "\nindex_mean_value_bytes=" + std::to_string(sample->meanValueBytes);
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

        /** Execute the view and report the observed access path and execution counters. */
        [[nodiscard]] std::string explainAnalyze() const {
            auto description = explain();
            Trace trace;
            const auto start = std::chrono::steady_clock::now();
            analyzeRows(limit_, trace, [](QueryRow&) { return true; });
            return formatAnalysis(std::move(description), trace, start);
        }

        /** Execute the specified terminal and report its observed execution path. */
        [[nodiscard]] std::string explainAnalyze(query::ExplainTerminal terminal) const {
            auto description = explain();
            Trace trace;
            const auto start = std::chrono::steady_clock::now();
            const bool keys = terminal == query::ExplainTerminal::primaryKeys;
            const bool any = terminal == query::ExplainTerminal::any;
            const auto limit = any ? std::min<size_t>(1, limit_) : limit_;
            if (limit != 0) {
                const auto rangeCount = terminal == query::ExplainTerminal::count ? countByKeyRange(&trace) : std::nullopt;
                if (rangeCount) {
                    trace.actualAccess = "engine_count";
                    trace.matches = *rangeCount;
                }
                else if (plans_.empty() && keys) {
                    (void)visitUnfilteredKeys(limit, [](const PK&) { return true; }, &trace);
                }
                else if (!visitCoveredKeys(limit, [&](auto pk, auto, const auto&) {
                    if (keys) { (void)table_->decodePrimaryKeyBytes(pk); }
                    return !any;
                }, {}, keys, [&](QueryRow& row) {
                    if (keys) { (void)row.primaryKey(); }
                    return !any;
                }, &trace)) {
                    analyzeRows(limit, trace, [&](QueryRow& row) {
                        if (keys) { (void)row.primaryKey(); }
                        return !any;
                    });
                }
            }
            return formatAnalysis(std::move(description), trace, start);
        }

        /** Execute the projection and report its observed read and decoding counters. */
        template <typename Function>
        [[nodiscard]] std::string explainAnalyzeSelect(Function&& function) const {
            auto project = prepareQueryProjection(std::forward<Function>(function));
            auto description = explain();
            Trace trace;
            const auto start = std::chrono::steady_clock::now();
            if (limit_ && !visitProjectedRows<Function>(limit_, project, [](const auto&) { return true; }, &trace)) {
                analyzeRows(limit_, trace, [&](QueryRow& row) { (void)project(row); return true; });
            }
            return formatAnalysis(std::move(description), trace, start);
        }

    private:
        template <typename Yield>
        void analyzeRows(size_t limit, Trace& trace, Yield&& yield,
            const typename QueryCursor::Snapshot* snapshot = nullptr) const {
            if (!limit) { return; }
            Iterator it;
            it.state_ = std::make_unique<typename Iterator::State>(table_, limit, offset_, keyBufferBudget_,
                plans_, predicates_, &trace, snapshot);
            it.template seek<true>(&trace);
            while (it != end()) {
                const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                const bool decoded = it.state_->row->decodedIfAvailable() != nullptr;
                const bool more = yield(*it.state_->row);
                if (!decoded && it.state_->row->decodedIfAvailable()) { ++trace.decodedEntities; }
                if (!more) { break; }
                it.template advance<true>(&trace);
            }
            trace.actualAccess = queryAccessName(it.state_->access);
            if (it.state_->snapshot) { trace.actualSnapshot = "local"; }
            else if (table_->distributedIndexed_ && it.state_->refReads) { trace.actualSnapshot = "distributed_transaction"; }
            trace.covering = false;
            trace.coveringSnapshotFallback |= it.state_->snapshotFallback;
            trace.coveringBudgetFallback |= it.state_->keyBudgetExceeded;
            trace.coveringPeakBytes = std::max(trace.coveringPeakBytes, it.state_->peakKeyBytes);
        }

        [[nodiscard]] static std::string formatAnalysis(std::string description, const Trace& trace,
            std::chrono::steady_clock::time_point start) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start);
            description += std::string{"\nactual_access="} + trace.actualAccess;
            if (std::string_view{trace.actualAccess} == "engine_count") { description += "\nper_row_counters=unavailable"; }
            description += std::string{"\nactual_snapshot="} + trace.actualSnapshot;
            description += trace.covering ? "\nactual_covering=yes" : "\nactual_covering=no";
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
            description += "\npeak_key_buffer_bytes=" + std::to_string(trace.coveringPeakBytes);
            description += "\nelapsed_ns=" + std::to_string(elapsed.count());
            if (trace.coveringSnapshotFallback) { description += "\nfallback=snapshot_or_concurrent_writer"; }
            if (trace.coveringBudgetFallback) { description += "\nfallback=key_buffer_budget"; }
            return description;
        }

    private:
        friend class PackedTable;
        template <typename>
        friend class BasicQueryView;

        [[nodiscard]] bool canCoverClusterRows() const {
            return QueryCursor::Snapshot::clustered(*table_->engine_) && table_->refFields_.empty() &&
                !(hasQueryRefs<Entity>() && table_->refBindingLookup_);
        }

        [[nodiscard]] std::optional<QueryAccess> clusterPrimaryAccess(size_t limit) const {
            if (!canCoverClusterRows()) { return std::nullopt; }
            if (plans_.empty()) { return table_->tableAccess(); }
            const std::span<const std::string_view> fields;
            auto access = table_->selectQueryAccess(plans_, false, limit, nullptr, nullptr, false, &fields, keyBufferBudget_, false);
            if (access.kind == QueryAccessKind::primary && access.coversPredicate) { return access; }
            return std::nullopt;
        }

        [[nodiscard]] std::optional<size_t> countByKeyRange(Trace* trace = nullptr) const {
            auto access = plans_.empty() ? std::optional{table_->tableAccess()} : clusterPrimaryAccess(limit_);
            size_t rows = 0;
            if (access) {
                if (!access->empty()) { rows = table_->engine_->count(access->start, access->end); }
            }
            else {
                if (!table_->distributedIndexed_ || !canCoverClusterRows()) { return std::nullopt; }
                access = coveredQueryAccess(limit_, {}, std::nullopt, false);
                if (!access->secondary() || !access->coversPredicate) { return std::nullopt; }
                if (!access->empty()) {
                    const auto count = QueryCursor::Snapshot::countWithMarker(*table_->engine_, table_->distributedIndexMarker(),
                        table_->distributedIndexVersion, access->start, access->end);
                    if (!count) {
                        if (trace) { trace->coveringSnapshotFallback = true; }
                        return std::nullopt;
                    }
                    rows = *count;
                }
                if (trace) { trace->covering = true; trace->actualSnapshot = "global"; }
            }
            return std::min(limit_, rows - std::min(rows, offset_));
        }

        template <typename Yield>
        bool visitUnfilteredKeys(size_t limit, Yield&& yield, Trace* trace = nullptr) const {
            const auto bounds = table_->tableAccess();
            size_t skip = offset_;
            const auto cap = limit + std::min(skip, query::detail::unlimitedQueryRows - limit);
            core::BufferArena arena;
            if (trace) { trace->actualAccess = "table_scan"; trace->covering = true; }
            for (const auto& record : QueryCursor::Snapshot::scanRange(*table_->engine_, arena, bounds.start, bounds.end, true, cap)) {
                if (record.key.size() < table_->pkPrefix_.size() ||
                    !std::ranges::equal(record.key.first(table_->pkPrefix_.size()), table_->pkPrefix_)) { break; }
                if (trace) { ++trace->candidates; trace->encodedBytes += record.key.size(); }
                if (skip) { --skip; continue; }
                if (trace) { ++trace->matches; }
                if (!yield(table_->decodePrimaryKeyBytes(record.key.subspan(table_->pkPrefix_.size())))) { return false; }
                if (--limit == 0) { break; }
            }
            return true;
        }

        template <typename Function, typename Project, typename Yield>
        [[nodiscard]] std::optional<bool> visitProjectedRows(size_t limit, Project& project, Yield&& yield,
            Trace* trace = nullptr) const {
            if (auto covered = visitCoveredProjection<Function>(limit, project, yield, trace)) { return covered; }
            if constexpr (query::detail::usesQueryOffsets<Entity> && std::is_aggregate_v<Entity>) {
                using Projection = typename QueryCursor::Snapshot::OffsetProjection;
                constexpr size_t fieldCount = boost::pfr::tuple_size_v<Entity>;
                if constexpr (fieldCount > 1 && fieldCount <= 64) {
                    constexpr auto member = query::detail::querySelectorMember<std::decay_t<Function>>;
                    constexpr auto mask = []<auto Selector> {
                        if constexpr (std::is_member_object_pointer_v<decltype(Selector)>) {
                            return projectionMask(query::detail::QueryFields<Selector>{});
                        }
                        else { return projectionMask(Selector); }
                    }.template operator()<member>();
                    if constexpr (mask != 0 && static_cast<size_t>(std::popcount(mask)) < fieldCount) {
                        const auto access = clusterPrimaryAccess(limit);
                        if (!access) { return std::nullopt; }
                        const Projection projection{binpack::detail::aggregateOffsetTableMagic, fieldCount, mask};
                        return visitOwnerProjection(*access, limit, projection, project, yield, trace);
                    }
                }
            }
            return std::nullopt;
        }

        template <typename Project, typename Yield>
        bool visitOwnerProjection(const QueryAccess& access, size_t limit,
            typename QueryCursor::Snapshot::OffsetProjection projection, Project& project, Yield&& yield, Trace* trace = nullptr) const {
            if (trace) { trace->actualAccess = queryAccessName(access); }
            if (access.empty()) { return true; }
            size_t skip = offset_;
            const auto cap = limit + std::min(skip, query::detail::unlimitedQueryRows - limit);
            core::BufferArena arena, scratch;
            for (const auto& record : QueryCursor::Snapshot::scanProjected(*table_->engine_, arena,
                access.start, access.end, cap, projection)) {
                if (trace) {
                    ++trace->candidates;
                    trace->encodedBytes += record.key.size() + record.value.size();
                }
                if (skip) { --skip; }
                else {
                    {
                        QueryRow row{table_, record, scratch, trace};
                        if (trace) { ++trace->matches; }
                        if (!yield(project(row))) { return false; }
                    }
                    scratch.reset();
                    if (--limit == 0) { break; }
                }
                arena.reset();
            }
            return true;
        }

        template <bool Minimum, typename Function>
        [[nodiscard]] auto queryExtremum(Function&& function) const {
            constexpr auto member = query::detail::querySelectorMember<std::decay_t<Function>>;
            using Projection = typename QueryCursor::Snapshot::OffsetProjection;
            if constexpr (query::detail::usesQueryOffsets<Entity> && std::is_aggregate_v<Entity> &&
                std::is_member_object_pointer_v<decltype(member)>) {
                using Value = std::invoke_result_t<decltype(prepareQueryProjection(std::declval<Function>())), QueryRow&>;
                constexpr auto mask = projectionMask(query::detail::QueryFields<member>{});
                constexpr size_t fieldCount = boost::pfr::tuple_size_v<Entity>;
                if constexpr (mask != 0 && fieldCount <= 64 && !sameMemberPointer<member, PrimaryKeyPtr>() &&
                    std::is_integral_v<Value> && !std::same_as<Value, bool> &&
                    std::same_as<Value, binpack::detail::memberOf<member>> && sizeof(Value) <= sizeof(uint64_t) &&
                    query::detail::queryWireWidth<Value> == sizeof(Value)) {
                    if (!offset_ && limit_ == query::detail::unlimitedQueryRows) {
                        if (const auto access = clusterPrimaryAccess(limit_)) {
                            std::optional<Value> result;
                            auto project = prepareQueryProjection(std::forward<Function>(function));
                            const Projection projection{binpack::detail::aggregateOffsetTableMagic, fieldCount, mask,
                                Minimum ? Projection::Reduction::minimum : Projection::Reduction::maximum,
                                sizeof(Value), std::is_signed_v<Value>};
                            visitOwnerProjection(*access, limit_, projection, project, [&](Value value) {
                                if (!result || (Minimum ? value < *result : value > *result)) { result = value; }
                                return true;
                            });
                            return result;
                        }
                    }
                }
            }
            if constexpr (Minimum) { return select(std::forward<Function>(function)).min(); }
            else { return select(std::forward<Function>(function)).max(); }
        }

        [[nodiscard]] static consteval uint64_t projectionMask(auto) { return 0; }

        template <auto... Members>
        [[nodiscard]] static consteval uint64_t projectionMask(query::detail::QueryFields<Members...>) {
            if constexpr ((std::same_as<binpack::detail::classOf<Members>, Entity> && ...)) {
                constexpr std::array<std::optional<size_t>, sizeof...(Members)> indexes{
                    query::detail::queryFieldIndex<Members>()...};
                uint64_t mask = 0;
                for (auto index : indexes) {
                    if (!index || *index >= 64) { return 0; }
                    mask |= uint64_t{1} << *index;
                }
                return mask;
            }
            return 0;
        }

        template <typename Function, typename Project, typename Yield>
        [[nodiscard]] std::optional<bool> visitCoveredProjection(size_t limit, Project& project, Yield&& yield,
            Trace* trace = nullptr) const {
            using Value = std::invoke_result_t<Project&, QueryRow&>;
            static_assert(query::detail::ownsQueryValue<Value>, "Query projections must own their returned values");
            constexpr auto member = query::detail::querySelectorMember<std::decay_t<Function>>;
            if constexpr (std::is_member_object_pointer_v<decltype(member)> && canCoverQueryField<Value> &&
                query::detail::usesQueryOffsets<Entity>) {
                if constexpr (sameMemberPointer<member, PrimaryKeyPtr>()) {
                    if (plans_.empty() && (QueryCursor::Snapshot::supported(*table_->engine_) || canCoverClusterRows())) {
                        return visitUnfilteredKeys(limit, yield, trace);
                    }
                    return visitCoveredKeys(limit, [&](auto key, auto, const auto&) {
                        return yield(table_->decodePrimaryKeyBytes(key));
                    }, {}, true, [&](QueryRow& row) { return yield(row.primaryKey()); }, trace);
                }
                else if constexpr (std::same_as<binpack::detail::classOf<member>, Entity>) {
                    constexpr auto field = binpack::detail::memberName<member>();
                    return visitCoveredKeys(limit, [&](auto, auto indexKey, const auto& access) {
                        return yield(readCoveredField<Value>(access, indexKey, field));
                    }, std::span{&field, 1}, true, [&](QueryRow& row) { return yield(project(row)); }, trace);
                }
            }
            if constexpr (query::detail::usesQueryOffsets<Entity>) {
                return visitCoveredProduct<Value>(member, limit, project, yield, trace);
            }
            return std::nullopt;
        }

        template <typename Value, typename Project, typename Yield>
        [[nodiscard]] std::optional<bool> visitCoveredProduct(auto, size_t, Project&, Yield&, Trace*) const { return std::nullopt; }

        template <typename Value, auto... Members, typename Project, typename Yield>
            requires ((std::same_as<binpack::detail::classOf<Members>, Entity> &&
                canCoverQueryField<binpack::detail::memberOf<Members>>) && ...)
        [[nodiscard]] std::optional<bool> visitCoveredProduct(query::detail::QueryFields<Members...>, size_t limit,
            Project& project, Yield& yield, Trace* trace) const {
            constexpr std::array fields{(sameMemberPointer<Members, PrimaryKeyPtr>() ? std::string_view{} :
                binpack::detail::memberName<Members>())...};
            return visitCoveredKeys(limit, [&](auto pk, auto key, const QueryAccess& access) {
                const auto valueOf = [&]<auto Member> {
                    if constexpr (sameMemberPointer<Member, PrimaryKeyPtr>()) { return table_->decodePrimaryKeyBytes(pk); }
                    else { return readCoveredField<binpack::detail::memberOf<Member>>(access, key, binpack::detail::memberName<Member>()); }
                };
                return yield(Value{valueOf.template operator()<Members>()...});
            }, fields, true, [&](QueryRow& row) { return yield(project(row)); }, trace);
        }

        struct RawOrdering {
            using Input = QueryRow;
            using Stored = std::variant<Entity, std::vector<uint8_t>>;

            static void visit(const BasicQueryView& input, auto&& yield) {
                detail::TableTransactionContext::requireNoTransaction();
                for (auto it = input.begin(); it != input.end(); ++it) {
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    if (!yield(*it.state_->row)) { break; }
                }
            }

            static decltype(auto) key(const auto& selector, QueryRow& row) {
                return std::invoke(selector, row.decoded());
            }

            template <typename Expected, typename Function, auto Member>
            static auto key(const query::detail::AotSelector<Expected, Function, Member>& selector, QueryRow& row) {
                using Key = std::remove_cvref_t<std::invoke_result_t<const Function&, const Expected&>>;
                if constexpr (std::is_same_v<Entity, Expected> && query::detail::usesQueryOffsets<Entity>) {
                    if (!row.decodedIfAvailable()) { return Key(std::invoke(selector.evaluate, row.raw())); }
                }
                return Key(std::invoke(selector, row.decoded()));
            }

            template <typename Terms, typename Yield>
            static std::optional<bool> visitOrdered(const BasicQueryView& input, const Terms& terms, size_t offset,
                size_t limit, bool boundedBuffer, Yield& yield, query::detail::OrderingTrace* trace) {
                return input.visitIndexOrder(terms, offset, limit, boundedBuffer, yield, trace);
            }

            static Stored store(QueryRow& row) {
                if (const auto* entity = row.decodedIfAvailable()) { return Stored{std::in_place_index<0>, *entity}; }
                const auto bytes = row.encodedValue();
                return Stored{std::in_place_index<1>, bytes.begin(), bytes.end()};
            }

            static bool decoded(const QueryRow& row) { return row.decodedIfAvailable() != nullptr; }
            static bool storedEncoded(const Stored& row) { return row.index() == 1; }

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

        [[nodiscard]] std::vector<QueryAccess> unfilteredIndexAccesses() const {
            std::vector<QueryAccess> accesses;
            for (const auto& index : table_->indexes_) {
                if (index.encodeElements) { continue; }
                accesses.push_back({.kind = QueryAccessKind::secondary, .prefix = index.prefix,
                    .start = {index.prefix.begin(), index.prefix.end()}, .end = nextKeyPrefix(index.prefix),
                    .needsSort = true, .coversPredicate = true});
            }
            for (const auto& index : table_->prefixIndexes_) {
                accesses.push_back({.kind = index.compositeFields.empty() ? QueryAccessKind::prefix : QueryAccessKind::composite,
                    .prefix = index.prefix, .start = {index.prefix.begin(), index.prefix.end()}, .end = nextKeyPrefix(index.prefix),
                    .needsSort = true, .coversPredicate = true, .compositeWidths = index.compositeWidths});
            }
            return accesses;
        }

        template <typename Terms, typename Yield>
        std::optional<bool> visitIndexOrder(const Terms& terms, size_t offset, size_t limit, bool boundedBuffer, Yield& yield,
            query::detail::OrderingTrace* trace) const {
            using Snapshot = typename QueryCursor::Snapshot;
            const bool local = Snapshot::supported(*table_->engine_);
            if (!query::detail::usesQueryOffsets<Entity> || (!local && !canCoverClusterRows()) || plans_.size() > 1 ||
                (!plans_.empty() && !plans_.front().guardsOnly)) { return std::nullopt; }
            struct Field { std::string_view name; bool integral; bool primary; };
            constexpr auto describe = []<typename Term>(const Term&) -> Field {
                using Compare = typename Term::second_type;
                constexpr auto member = query::detail::querySelectorMember<typename Term::first_type>;
                if constexpr (std::is_member_object_pointer_v<decltype(member)>) {
                    using Key = binpack::detail::memberOf<member>;
                    if constexpr (canCoverQueryField<Key> && std::same_as<binpack::detail::classOf<member>, Entity> &&
                        (std::same_as<Compare, std::less<>> || std::same_as<Compare, std::less<Key>>)) {
                        return {binpack::detail::memberName<member>(), std::is_integral_v<Key>, sameMemberPointer<member, PrimaryKeyPtr>()};
                    }
                }
                return {};
            };
            const auto fields = std::apply([&](const auto&... term) { return std::array{describe(term)...}; }, terms);
            if (std::ranges::any_of(fields, [](const Field& field) { return field.name.empty(); })) { return std::nullopt; }
            if (fields.size() == 1 && fields.front().primary && fields.front().integral) {
                // Local scans need an explicit cut. Cluster scans merge the
                // ordered owner cursors under the configured read policy.
                const auto goal = query::detail::addQueryBytes(offset, limit);
                const auto snapshot = local ? Snapshot::begin(*table_->engine_) : std::nullopt;
                if (local ? !snapshot : !clusterPrimaryAccess(goal)) { return std::nullopt; }
                const auto input = this->limit(goal);
                if (trace) { trace->strategy = "primary_order"; }
                for (auto it = Iterator{table_, input.limit_, offset_, keyBufferBudget_, plans_, predicates_, snapshot ? &*snapshot : nullptr};
                    it != end(); ++it) {
                    if (trace) { ++trace->rowsRead; }
                    if (offset) { --offset; continue; }
                    const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                    if (trace) { trace->decodedRows += !it.state_->row->decodedIfAvailable(); }
                    if (!yield(it.state_->row->takeEntity())) { return false; }
                }
                return true;
            }
            if (!local) { return std::nullopt; }
            if (limit_ != query::detail::unlimitedQueryRows || offset_) { return std::nullopt; }
            // A full index traversal with a primary lookup per result is usually
            // more expensive than a sequential row scan and sort.
            if (limit == query::detail::unlimitedQueryRows && !boundedBuffer) { return std::nullopt; }
            const auto stamp = table_->writers_->idleWriteStamp();
            if (!stamp) { return std::nullopt; }
            const auto compatible = [&](const QueryAccess& access) {
                if (!access.coversPredicate) { return false; }
                if (access.kind == QueryAccessKind::secondary || access.kind == QueryAccessKind::prefix) {
                    return fields.size() == 1 && table_->coversQueryField(access, fields.front().name) &&
                        (fields.front().integral || access.kind == QueryAccessKind::prefix || !access.needsSort);
                }
                if (access.kind != QueryAccessKind::composite) { return false; }
                const auto index = std::ranges::find(table_->prefixIndexes_, access.prefix, &PrefixIndexDef::prefix);
                if (index == table_->prefixIndexes_.end()) { return false; }
                const auto fixed = std::span{index->compositeFields}.first(access.fixedOrderFields);
                const auto ordered = std::span{index->compositeFields}.subspan(access.fixedOrderFields);
                size_t position = 0;
                for (const auto& field : fields) {
                    if (std::ranges::find(fixed, field.name) != fixed.end()) { continue; }
                    if (position == ordered.size() || ordered[position++] != field.name) { return false; }
                }
                // A varying trailing segment would change the order among ties.
                return position == ordered.size();
            };
            QueryAccess chosen;
            if (plans_.empty()) {
                const auto accesses = unfilteredIndexAccesses();
                const auto found = std::ranges::find_if(accesses, [&](const auto& access) {
                    const auto* coverage = table_->writers_->findQueryIndex(access.prefix);
                    return coverage && coverage->exact() && compatible(access);
                });
                if (found == accesses.end()) { return std::nullopt; }
                chosen = *found;
            }
            else {
                auto plan = plans_.front();
                std::erase_if(plan.accesses, [&](const auto& access) { return !compatible(access); });
                const std::span<const std::string_view> keyFields;
                chosen = table_->selectQueryAccess(std::span{&plan, 1}, true, limit, nullptr, nullptr, false,
                    &keyFields, keyBufferBudget_, false);
                if (!compatible(chosen)) { return std::nullopt; }
            }
            auto snapshot = Snapshot::begin(*table_->engine_);
            if (!snapshot || table_->writers_->idleWriteStamp() != stamp) { return std::nullopt; }
            if (trace) { trace->strategy = "index_order"; }
            if (chosen.empty()) { return true; }
            std::shared_ptr<query::detail::QueryReadContext> read;
            if (!table_->refFields_.empty() || (hasQueryRefs<Entity>() && table_->refBindingLookup_)) {
                read = std::make_shared<query::detail::QueryReadContext>(*table_->engine_);
                read->use(*snapshot);
            }
            core::BufferArena arena, scratch;
            std::vector<uint8_t> pk(table_->pkPrefix_.begin(), table_->pkPrefix_.end()), bytes;
            for (const auto& entry : snapshot->scan(arena, chosen.start, chosen.end)) {
                if (trace) { ++trace->rowsRead; }
                if (offset) { --offset; }
                else {
                    const auto start = QueryCursor::indexPrimaryOffset(chosen, entry.key);
                    if (!start || start >= entry.key.size()) { throw std::runtime_error("AkkaraDB query: invalid ordered index key"); }
                    pk.resize(table_->pkPrefix_.size());
                    pk.insert(pk.end(), entry.key.begin() + start, entry.key.end());
                    if (!snapshot->getInto(pk, bytes)) { throw std::runtime_error("AkkaraDB query: ordered index row missing"); }
                    {
                        const query::detail::QueryReadContext::Scope scope{read};
                        QueryRow row{table_, {pk, bytes}, scratch};
                        if (trace) { ++trace->decodedRows; }
                        if (!yield(row.takeEntity())) { return false; }
                    }
                    scratch.reset();
                    if (--limit == 0) { break; }
                }
                arena.reset();
            }
            return true;
        }

        [[nodiscard]] QueryAccess coveredQueryAccess(size_t goal, std::span<const std::string_view> field, std::optional<uint64_t> stamp,
            bool ordered = true) const {
            if (plans_.empty() && stamp && !field.empty()) {
                for (const auto& access : unfilteredIndexAccesses()) {
                    const auto* coverage = table_->writers_->findQueryIndex(access.prefix);
                    if (coverage && coverage->exact() && std::ranges::all_of(field, [&](auto name) {
                        return table_->coversQueryField(access, name);
                    })) { return access; }
                }
            }
            return table_->selectQueryAccess(plans_, stamp.has_value(), goal, nullptr, nullptr, table_->distributedIndexed_,
                &field, keyBufferBudget_, ordered);
        }

        template <typename Value>
        [[nodiscard]] Value readCoveredField(const QueryAccess& access, std::span<const uint8_t> key,
            std::string_view field) const {
            if (access.kind == QueryAccessKind::secondary) {
                const auto start = access.prefix.size() + 4 +
                    (table_->distributedIndexed_ ? engine::cluster::detail::colocatedIndexTag.size() : 0);
                const auto encoded = key.subspan(start, QueryCursor::indexPrimaryOffset(access, key) - start);
                if constexpr (std::is_integral_v<Value> && !std::same_as<Value, bool>) { return decodeSortableIntegral<Value>(encoded); }
                else { return binpack::BinPack::decode<Value>(encoded); }
            }
            size_t start = access.prefix.size();
            if (access.kind == QueryAccessKind::composite) {
                const auto index = std::ranges::find(table_->prefixIndexes_, access.prefix, &PrefixIndexDef::prefix);
                const auto segment = std::ranges::find(index->compositeFields, field);
                for (const auto width : std::span{index->compositeWidths}.first(segment - index->compositeFields.begin())) {
                    start = width ? start + width : skipIndexString(key, start).value();
                }
            }
            if constexpr (std::same_as<Value, std::string>) {
                const auto stop = skipIndexString(key, start).value() - 2;
                std::string value;
                for (size_t i = start; i < stop; ++i) {
                    value.push_back(static_cast<char>(key[i]));
                    if (key[i] == 0) { ++i; }
                }
                return value;
            }
            else if constexpr (std::same_as<Value, bool>) { return key[start] != 0; }
            else { return decodeSortableIntegral<Value>(key.subspan(start, sizeof(Value))); }
        }

        // An empty optional requests the ordinary row path. A bool reports
        // whether the covered stream finished or its consumer stopped early.
        template <typename Yield, typename Fallback = std::nullptr_t>
        [[nodiscard]] std::optional<bool> visitCoveredKeys(size_t limit, Yield&& yield, std::span<const std::string_view> field = {},
            bool ordered = true, Fallback&& fallback = nullptr, Trace* trace = nullptr) const {
            using Snapshot = typename QueryCursor::Snapshot;
            const bool local = Snapshot::supported(*table_->engine_);
            if (!local && !canCoverClusterRows()) { return std::nullopt; }
            const auto stamp = local ? table_->writers_->idleWriteStamp() : std::nullopt;
            const auto goal = limit + std::min(offset_, query::detail::unlimitedQueryRows - limit);
            const auto access = coveredQueryAccess(goal, field, stamp, ordered);
            if (!access.coversPredicate) { return std::nullopt; }
            if (trace) { trace->actualAccess = queryAccessName(access); trace->covering = true; }
            if (access.empty()) { return true; }
            if (table_->distributedIndexed_ && access.secondary()) {
                return visitDistributedCoveringKeys(access, limit, yield, trace);
            }

            core::BufferArena arena;
            const auto offset = [&](std::span<const uint8_t> key) {
                return access.kind == QueryAccessKind::primary ? table_->pkPrefix_.size() :
                    QueryCursor::indexPrimaryOffset(access, key);
            };
            if (access.point) {
                if (offset_ != 0 || !table_->engine_->exists(access.start)) { return true; }
                if (trace) { ++trace->candidates; ++trace->matches; trace->encodedBytes += access.start.size(); }
                return yield(std::span<const uint8_t>{access.start}.subspan(table_->pkPrefix_.size()),
                    std::span<const uint8_t>{}, access);
            }
            std::optional<Snapshot> snapshot;
            if (access.secondary()) {
                snapshot = Snapshot::begin(*table_->engine_);
                if (!snapshot || table_->writers_->idleWriteStamp() != stamp) {
                    if (trace) { trace->coveringSnapshotFallback = true; }
                    return std::nullopt;
                }
                if (trace) { ++trace->indexScans; }
                if (trace) { trace->actualSnapshot = "local"; }
            }
            auto rows = snapshot ? snapshot->scan(arena, access.start, access.end) :
                Snapshot::scanRange(*table_->engine_, arena, access.start, access.end, true, goal);
            size_t skip = offset_;
            const auto emit = [&](std::span<const uint8_t> key) {
                if (trace) { ++trace->candidates; trace->encodedBytes += key.size(); }
                if (skip) { --skip; return true; }
                if (trace) { ++trace->matches; }
                if (!yield(key.subspan(offset(key)), key, access)) { return false; }
                --limit;
                return true;
            };
            std::vector<std::vector<uint8_t>> keys;
            size_t budget = keyBufferBudget_;
            for (const auto& record : rows) {
                const auto key = record.key;
                if (trace && access.secondary()) { trace->readIndexKey(key); }
                const auto pkOffset = offset(key);
                if (!pkOffset || key.size() <= pkOffset || key.size() < access.prefix.size() ||
                    !std::ranges::equal(key.first(access.prefix.size()), access.prefix)) {
                    throw std::runtime_error("AkkaraDB query: invalid covering index key");
                }
                if (ordered && access.needsSort) {
                    if (budget < sizeof(keys.front()) || key.size() > budget - sizeof(keys.front())) {
                        // Key buffering precedes the first yield. Continue on
                        // the same read cut when index keys exceed the budget.
                        rows = {};
                        keys.clear();
                        arena.reset();
                        const auto emitRow = [&](QueryRow& row) {
                            if constexpr (std::same_as<std::remove_cvref_t<Fallback>, std::nullptr_t>) {
                                return yield(row.encodedKey().subspan(table_->pkPrefix_.size()),
                                    std::span<const uint8_t>{}, access);
                            }
                            else { return fallback(row); }
                        };
                        if (trace) {
                            trace->coveringBudgetFallback = true;
                            analyzeRows(limit, *trace, emitRow, &*snapshot);
                            return limit == trace->matches;
                        }
                        return visitCoveringFallback(*snapshot, limit, emitRow);
                    }
                    budget -= sizeof(keys.front()) + key.size();
                    if (trace) { trace->coveringPeakBytes = keyBufferBudget_ - budget; }
                    keys.emplace_back(key.begin(), key.end());
                }
                else if (!emit(key)) { return false; }
                else if (!limit) { return true; }
                arena.reset();
            }
            QueryCursor::sortCoveredKeys(keys, access);
            for (const auto& key : keys) {
                if (!emit(key)) { return false; }
                if (!limit) { break; }
            }
            return true;
        }

        template <typename Yield>
        [[nodiscard]] std::optional<bool> visitDistributedCoveringKeys(const QueryAccess& access, size_t limit,
            Yield& yield, Trace* trace) const {
            core::BufferArena arena;
            std::shared_ptr<query::detail::QueryReadContext> read;
            typename QueryCursor::Scan rows;
            decltype(rows.begin()) cursor;
            try {
                read = table_->openDistributedIndexRead();
                if (read) {
                    rows = read->scan(arena, access.start, access.end);
                    cursor = rows.begin();
                }
            }
            catch (const engine::TransactionConflict&) { read.reset(); }
            if (!read) {
                if (trace) { trace->coveringSnapshotFallback = true; }
                return std::nullopt;
            }
            if (trace) { trace->actualSnapshot = "distributed_transaction"; ++trace->indexScans; }
            auto skip = offset_;
            for (; cursor != rows.end(); ++cursor) {
                const auto& row = *cursor;
                const auto key = table_->indexPrimarySuffix(row.key, access.pkOffset);
                if (key.empty()) { throw std::runtime_error("PackedTable: invalid distributed index posting"); }
                if (trace) {
                    trace->readIndexKey(row.key);
                    ++trace->candidates;
                    trace->encodedBytes += row.key.size();
                }
                if (skip) { --skip; }
                else {
                    if (trace) { ++trace->matches; }
                    if (!yield(key, row.key, access)) { return false; }
                    if (--limit == 0) { break; }
                }
                arena.reset();
            }
            return true;
        }

        [[nodiscard]] static bool matchesPredicates(const Predicates& predicates, QueryRow& row) {
            const auto matches = [&](const auto& predicate) { return predicate(row); };
            if constexpr (erased) { return std::ranges::all_of(predicates, matches); }
            else { return std::apply([&](const auto&... predicate) { return (matches(predicate) && ...); }, predicates); }
        }

        template <typename Yield>
        bool visitCoveringFallback(const typename QueryCursor::Snapshot& snapshot, size_t limit, Yield&& yield) const {
            for (Iterator it{table_, limit, offset_, keyBufferBudget_, plans_, predicates_, &snapshot}; it != end(); ++it) {
                const query::detail::QueryReadContext::Scope refs{it.state_->refReads};
                if (!yield(*it.state_->row)) { return false; }
            }
            return true;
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

/** Type-erased view for composing queries with a stable C++ type. */
using QueryView = BasicQueryView<ErasedQueryPredicates>;

/** Match rows containing an equal vector element or an equal member of a vector element. */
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

/** Create an unfiltered, lazy view of this table. */
[[nodiscard]] QueryView query() const { detail::TableTransactionContext::requireNoTransaction(); return QueryView{this}; }

/** Create a lazy view with an initial native C++ predicate. */
template <typename Predicate>
[[nodiscard]] auto query(Predicate&& predicate) const {
    detail::TableTransactionContext::requireNoTransaction();
    return BasicQueryView<std::tuple<>>{this}.where(std::forward<Predicate>(predicate));
}
