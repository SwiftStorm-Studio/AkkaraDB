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
        [[nodiscard]] const Entity& decoded() {
            if (!entity_) {
                entity_.emplace(binpack::BinPack::decode<Entity>(record_.value));
                table_->attachRefBindings(*entity_);
                table_->sealImmutableFields(*entity_);
            }
            return *entity_;
        }

        [[nodiscard]] const query::detail::RawRecord<Entity>& raw() {
            if (!raw_) { raw_.emplace(record_.value, &cacheArena_); }
            return *raw_;
        }

        [[nodiscard]] Entry takeEntry() {
            (void)decoded();
            return Entry{table_->decodePrimaryKeyBytes(record_.key.subspan(table_->pkPrefix_.size())), std::move(*entity_)};
        }

        QueryRow(const PackedTable* table, engine::AkkEngine::ScanRecordView record, core::BufferArena& cacheArena)
            : table_{table}, record_{record}, cacheArena_{cacheArena} {}

    private:
        const PackedTable* table_;
        engine::AkkEngine::ScanRecordView record_;
        core::BufferArena& cacheArena_;
        std::optional<Entity> entity_;
        std::optional<query::detail::RawRecord<Entity>> raw_;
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

template <typename ExpectedEntity, typename Predicate, typename Bounds>
[[nodiscard]] auto prepareQueryPredicate(query::detail::AotPredicate<ExpectedEntity, Predicate, Bounds> predicate) const {
    std::vector<QueryAccess> accesses;
    if constexpr (std::is_same_v<Entity, ExpectedEntity>) {
        std::apply([&](const auto&... bound) { (addQueryAccess(bound, accesses), ...); }, predicate.bounds);
    }
    constexpr bool raw = std::is_same_v<Entity, ExpectedEntity> &&
        requires { requires binpack::TypeAdapter<Entity>::usesAggregateOffsets; };
    auto evaluate = [owned = keepQueryCallable(std::move(predicate.evaluate))](QueryRow& row) {
        if constexpr (raw) { return static_cast<bool>(queryCallable(owned)(row.raw())); }
        else {
            const ExpectedEntity& entity = row.decoded();
            return static_cast<bool>(queryCallable(owned)(entity));
        }
    };
    return std::pair{std::move(evaluate), QueryPredicatePlan{!raw, std::move(accesses), predicate.guardsOnly}};
}

[[nodiscard]] QueryAccess selectQueryAccess(std::span<const QueryPredicatePlan> filters, bool secondaryAllowed, size_t limit,
    const char** reason = nullptr) const {
    auto best = tableAccess();
    std::vector<QueryAccess> candidates;
    for (const auto& filter : filters) {
        for (const auto& plan : filter.accesses) {
            const auto usable = [&](const QueryAccess& candidate) {
                if (!candidate.secondary()) { return true; }
                if (!secondaryAllowed) { return false; }
                const auto* coverage = writers_->findQueryIndex(candidate.prefix);
                return coverage != nullptr && coverage->covered();
            };
            if (plan.kind == QueryAccessKind::indexUnion) {
                if (!secondaryAllowed || !engine::detail::QueryIndexReader::supported(*engine_)) { continue; }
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
            if (same == candidates.end()) {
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
            }
        }
        if (!filter.guardsOnly) { break; }
    }
    const auto& stats = queryStatistics_;
    if (stats) {
        const auto score = [&](QueryAccess& access) {
            const auto estimated = estimateQueryCandidates(access, *stats);
            if (!estimated) { return false; }
            access.estimatedCandidates = estimated;
            double visited = *estimated;
            if (!access.needsSort && limit != std::numeric_limits<size_t>::max()) {
                // Leave room for residual predicates to reject some candidates.
                visited = std::min(visited, static_cast<double>(limit) * 2);
                if (access.kind == QueryAccessKind::table) { visited = *estimated; }
            }
            const double rowCost = 1 + stats->meanRowBytes / 2048;
            double cost = visited * rowCost;
            if (access.secondary() || access.kind == QueryAccessKind::indexUnion) {
                cost = 8 + visited * (3 + rowCost);
            }
            if (access.needsSort) { cost += *estimated * (0.1 + 0.05 * std::log2(std::max(1.0, *estimated))); }
            if (access.empty()) { cost = 0; }
            access.estimatedCost = cost;
            return true;
        };
        if (std::ranges::all_of(candidates, score)) {
            if (reason) { *reason = candidates.empty() ? "no_usable_bounds" : "estimated_cost"; }
            (void)score(best);
            for (auto& candidate : candidates) {
                if (candidate.empty() || candidate.point) { return candidate; }
                if (*candidate.estimatedCost < *best.estimatedCost) { best = std::move(candidate); }
            }
            return best;
        }
    }
    if (reason) { *reason = candidates.empty() ? "no_usable_bounds" : "fixed_priority"; }
    for (auto& candidate : candidates) {
        if (candidate.empty() || candidate.score > best.score) { best = std::move(candidate); }
        if (best.empty()) { break; }
    }
    return best;
}

struct QueryCursor {
    using Snapshot = engine::detail::QueryIndexReader;
    using Scan = core::ArenaGenerator<engine::AkkEngine::ScanRecordView>;

    struct UnionStream {
        core::BufferArena arena{4096};
        Scan rows;
        decltype(rows.begin()) current;
        std::span<const uint8_t> suffix;

        void setSuffix(const QueryAccess& selected) {
            suffix = {};
            while (!(current == rows.end())) {
                const auto key = (*current).key;
                if (!std::ranges::starts_with(key, selected.prefix)) { return; }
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
    QueryAccess access;
    std::optional<Snapshot> snapshot;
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

    QueryCursor(const PackedTable* table, size_t limit, size_t keyBudget, std::span<const QueryPredicatePlan> filters)
        : table{table}, remaining{limit}, keyBufferBudget{keyBudget} {
        const auto stamp = table->writers_->idleWriteStamp();
        access = table->selectQueryAccess(filters, stamp.has_value(), limit);
        if ((access.secondary() || access.kind == QueryAccessKind::indexUnion) && !access.empty()) {
            snapshot = engine::detail::QueryIndexReader::begin(*table->engine_);
            if (!snapshot || table->writers_->idleWriteStamp() != stamp) {
                snapshot.reset();
                access = table->selectQueryAccess(filters, false, limit);
            }
        }
        if (access.empty() || access.point) { return; }
        if (access.kind == QueryAccessKind::indexUnion) {
            if (!access.needsSort) { openUnion(); return; }
            auto unionAccess = std::move(access);
            for (const auto& term : unionAccess.alternatives) {
                access = term.front();
                if (access.point) {
                    if (!keepIndexKey(std::span<const uint8_t>{access.start}.subspan(table->pkPrefix_.size()))) { break; }
                }
                else if (!collectIndexKeys()) { break; }
            }
            if (!keyBudgetExceeded) { access = std::move(unionAccess); }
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
    size_t keyBytes = 0;

    void openScan() {
        firstPull = true;
        rows = snapshot ? snapshot->scan(arena, access.start, access.end) :
            table->engine_->scan(arena, access.start, access.end);
        current = rows.begin();
    }

    bool keepIndexKey(std::span<const uint8_t> suffix) {
        constexpr size_t overhead = sizeof(std::vector<uint8_t>);
        if (keyBufferBudget - keyBytes < overhead || suffix.size() > keyBufferBudget - keyBytes - overhead) {
            keyBudgetExceeded = true;
            return false;
        }
        keyBytes += overhead + suffix.size();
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

    [[nodiscard]] std::optional<engine::AkkEngine::ScanRecordView> nextScanRecord() {
        if (!firstPull && !(current == rows.end())) {
            if (snapshot) { arena.reset(); }
            ++current;
        }
        firstPull = false;
        if (current == rows.end()) { return std::nullopt; }
        const auto& record = *current;
        if (record.key.size() < access.prefix.size() ||
            std::memcmp(record.key.data(), access.prefix.data(), access.prefix.size()) != 0) { return std::nullopt; }
        return record;
    }

    [[nodiscard]] std::optional<std::span<const uint8_t>> nextIndexKey() {
        while (const auto record = nextScanRecord()) {
            const auto key = record->key;
            if (access.kind == QueryAccessKind::primary) { return key.subspan(table->pkPrefix_.size()); }
            size_t offset = access.pkOffset;
            if (access.kind == QueryAccessKind::prefix && offset == 0) {
                // Prefix index strings use 0/255 escapes and a 0/0 terminator.
                for (size_t i = access.prefix.size(); i + 1 < key.size(); ++i) {
                    if (key[i] != 0) { continue; }
                    if (key[i + 1] == 0) { offset = i + 2; break; }
                    if (key[i + 1] != 255) { break; }
                    ++i;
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
        unionStreams.reserve(access.alternatives.size());
        unionHeap.reserve(access.alternatives.size());
        for (const auto& term : access.alternatives) {
            const auto& selected = term.front();
            auto stream = std::make_unique<UnionStream>();
            if (!selected.empty()) {
                if (selected.point) {
                    stream->suffix = std::span<const uint8_t>{selected.start}.subspan(table->pkPrefix_.size());
                }
                else {
                    stream->rows = snapshot->scan(stream->arena, selected.start, selected.end);
                    stream->current = stream->rows.begin();
                    stream->setSuffix(selected);
                }
            }
            if (!stream->suffix.empty()) { unionHeap.push_back(unionStreams.size()); }
            unionStreams.push_back(std::move(stream));
        }
        std::ranges::make_heap(unionHeap, [&](size_t left, size_t right) { return laterUnionKey(left, right); });
    }

    [[nodiscard]] std::optional<std::span<const uint8_t>> nextUnionKey() {
        const auto later = [&](size_t left, size_t right) { return laterUnionKey(left, right); };
        if (consumedUnionStream) {
            const size_t index = *consumedUnionStream;
            const auto& selected = access.alternatives[index].front();
            if (!selected.point) {
                auto& stream = *unionStreams[index];
                stream.advance();
                stream.setSuffix(selected);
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
    }

    [[nodiscard]] std::optional<engine::AkkEngine::ScanRecordView> nextRecord() {
        if (access.empty()) { return std::nullopt; }
        if (access.point) {
            if (!firstPull) { return std::nullopt; }
            firstPull = false;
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
            else { suffix = access.kind == QueryAccessKind::indexUnion ? nextUnionKey() : nextIndexKey(); }
            if (!suffix) { return std::nullopt; }
            if (access.kind == QueryAccessKind::indexUnion && !lookupKey.empty() &&
                std::ranges::equal(*suffix, std::span<const uint8_t>{lookupKey}.subspan(table->pkPrefix_.size()))) { continue; }
            lookupKey.assign(table->pkPrefix_.begin(), table->pkPrefix_.end());
            lookupKey.insert(lookupKey.end(), suffix->begin(), suffix->end());
            if (snapshot->getInto(lookupKey, lookupValue)) {
                return engine::AkkEngine::ScanRecordView{lookupKey, lookupValue};
            }
        }
    }
};

using ErasedQueryPredicates = std::vector<std::function<bool(QueryRow&)>>;

public:
template <typename Predicates>
class BasicQueryView {
        static constexpr bool erased = std::is_same_v<Predicates, ErasedQueryPredicates>;

    public:
        struct Sentinel {};

        class Iterator {
            public:
                using iterator_concept = std::input_iterator_tag;
                using value_type = Entry;
                using difference_type = std::ptrdiff_t;

                Iterator() noexcept = default;

                [[nodiscard]] const Entry& operator*() const {
                    if (!state_->entry) { state_->entry.emplace(state_->row->takeEntry()); }
                    return *state_->entry;
                }

                Iterator& operator++() {
                    auto& state = *state_;
                    state.row.reset();
                    state.entry.reset();
                    if (state.remaining != 0) { seek(); }
                    else { state.finish(); }
                    return *this;
                }

                void operator++(int) { ++*this; }

                [[nodiscard]] bool operator==(Sentinel) const noexcept { return !state_ || !state_->row; }

            private:
                friend class BasicQueryView;

                struct State : QueryCursor {
                    State(const PackedTable* table, size_t limit, size_t keyBudget,
                        std::span<const QueryPredicatePlan> plans, const Predicates& predicates)
                        : QueryCursor{table, limit, keyBudget, plans}, predicates{predicates} {}

                    Predicates predicates;
                };

                Iterator(const PackedTable* table, size_t limit, size_t keyBudget,
                    std::span<const QueryPredicatePlan> plans, const Predicates& predicates) {
                    if (limit == 0) { return; }
                    state_ = std::make_unique<State>(table, limit, keyBudget, plans, predicates);
                    seek();
                }

                void seek() {
                    auto& state = *state_;
                    while (const auto record = state.nextRecord()) {
                        state.cacheArena.reset();
                        state.row.emplace(state.table, *record, state.cacheArena);
                        const auto matches = [&](const auto& predicate) { return predicate(*state.row); };
                        const bool matched = [&] {
                            if constexpr (erased) { return std::ranges::all_of(state.predicates, matches); }
                            else {
                                return std::apply([&](const auto&... predicate) {
                                    return (matches(predicate) && ...);
                                }, state.predicates);
                            }
                        }();
                        if (matched) {
                            --state.remaining;
                            return;
                        }
                        state.row.reset();
                    }
                    state.finish();
                }

                std::unique_ptr<State> state_;
        };

        [[nodiscard]] Iterator begin() const { return Iterator{table_, limit_, keyBufferBudget_, plans_, predicates_}; }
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
                return BasicQueryView<decltype(evaluations)>{table_, limit_, std::move(plans), std::move(evaluations), keyBufferBudget_};
            }
        }

        [[nodiscard]] BasicQueryView limit(size_t count) const {
            auto out = *this;
            out.limit_ = std::min(limit_, count);
            return out;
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
                return BasicQueryView<ErasedQueryPredicates>{table_, limit_, plans_, std::move(filters), keyBufferBudget_};
            }
        }

        operator BasicQueryView<ErasedQueryPredicates>() const requires(!erased) { return erase(); }

        [[nodiscard]] bool any() const {
            return Iterator{table_, std::min<size_t>(1, limit_), keyBufferBudget_, plans_, predicates_} != end();
        }

        [[nodiscard]] size_t count() const {
            size_t result = 0;
            for (auto it = begin(); it != end(); ++it) { ++result; }
            return result;
        }

        [[nodiscard]] std::optional<Entry> first() const {
            auto it = Iterator{table_, std::min<size_t>(1, limit_), keyBufferBudget_, plans_, predicates_};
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
            const auto access = table_->selectQueryAccess(plans_, table_->writers_->idleWriteStamp().has_value(), limit_, &reason);
            const char* path = "table_scan";
            if (access.empty()) { return "access=empty"; }
            switch (access.kind) {
                case QueryAccessKind::table: break;
                case QueryAccessKind::primary: path = access.point ? "primary_key_lookup" : "primary_key_range"; break;
                case QueryAccessKind::secondary: path = "secondary_index"; break;
                case QueryAccessKind::prefix: path = "prefix_index"; break;
                case QueryAccessKind::indexUnion: path = "index_union"; break;
            }
            std::string description = std::string{"access="} + path + "\npredicate=";
            if (plans_.empty()) { return description + "none"; }
            const bool decoded = std::ranges::any_of(plans_, &QueryPredicatePlan::needsDecode);
            description += decoded ? "aot_decoded" : "aot_raw";
            if constexpr (erased) { description += "\nexecution=erased"; }
            else {
                description += std::tuple_size_v<Predicates> > 1 ? "\nexecution=fused" : "\nexecution=typed";
            }
            if (access.estimatedCandidates) { description += "\nestimated_candidates=" + std::to_string(*access.estimatedCandidates); }
            if (access.estimatedCost) { description += "\nestimated_cost=" + std::to_string(*access.estimatedCost); }
            description += std::string{"\nreason="} + reason;
            description += access.secondary() || access.kind == QueryAccessKind::indexUnion ?
                "\nsnapshot=local" : "\nsnapshot=engine_read";
            const auto describeBounds = [&](const QueryAccess& selected) {
                std::string_view index = "primary";
                if (selected.kind == QueryAccessKind::secondary) {
                    const auto found = std::ranges::find(table_->indexes_, selected.prefix, &IndexDef::prefix);
                    if (found != table_->indexes_.end()) { index = found->fieldName; }
                }
                else if (selected.kind == QueryAccessKind::prefix) {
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
            if (access.kind == QueryAccessKind::indexUnion) {
                description += access.needsSort ? "\nordering=sort" : "\nordering=k_way_merge";
                for (const auto& term : access.alternatives) { describeBounds(term.front()); }
            }
            else if (access.kind != QueryAccessKind::table) { describeBounds(access); }
            return description;
        }

    private:
        friend class PackedTable;
        template <typename>
        friend class BasicQueryView;

        explicit BasicQueryView(const PackedTable* table, size_t limit = std::numeric_limits<size_t>::max(),
            std::vector<QueryPredicatePlan> plans = {}, Predicates predicates = {}, size_t keyBudget = defaultQueryKeyBufferBudget)
            : table_{table}, limit_{limit}, keyBufferBudget_{keyBudget}, plans_{std::move(plans)}, predicates_{std::move(predicates)} {}

        const PackedTable* table_;
        size_t limit_;
        size_t keyBufferBudget_;
        std::vector<QueryPredicatePlan> plans_;
        Predicates predicates_;
};

using QueryView = BasicQueryView<ErasedQueryPredicates>;

[[nodiscard]] QueryView query() const { return QueryView{this}; }

template <typename Predicate>
[[nodiscard]] auto query(Predicate&& predicate) const {
    return BasicQueryView<std::tuple<>>{this}.where(std::forward<Predicate>(predicate));
}
