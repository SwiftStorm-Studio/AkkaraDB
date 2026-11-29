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
            if (!raw_) { raw_.emplace(record_.value); }
            return *raw_;
        }

        [[nodiscard]] Entry takeEntry() {
            (void)decoded();
            return Entry{table_->decodePrimaryKeyBytes(record_.key.subspan(table_->pkPrefix_.size())), std::move(*entity_)};
        }

        QueryRow(const PackedTable* table, engine::AkkEngine::ScanRecordView record) : table_{table}, record_{record} {}

    private:
        const PackedTable* table_;
        engine::AkkEngine::ScanRecordView record_;
        std::optional<Entity> entity_;
        std::optional<query::detail::RawRecord<Entity>> raw_;
};

struct QueryPredicate {
    std::function<bool(QueryRow&)> matches;
    bool needsDecode = false;
    std::vector<QueryAccess> accesses;
    bool guardsOnly = false;
};

template <typename Predicate>
[[nodiscard]] QueryPredicate prepareQueryPredicate(Predicate&& predicate) const {
    auto owned = std::make_shared<std::decay_t<Predicate>>(std::forward<Predicate>(predicate));
    return {[owned = std::move(owned)](QueryRow& row) { return static_cast<bool>(std::as_const(*owned)(row.decoded())); }, true, {}, false};
}

template <typename ExpectedEntity, typename Predicate, typename Bounds>
[[nodiscard]] QueryPredicate prepareQueryPredicate(query::detail::AotPredicate<ExpectedEntity, Predicate, Bounds> predicate) const {
    auto owned = std::make_shared<const Predicate>(std::move(predicate.evaluate));
    std::vector<QueryAccess> accesses;
    if constexpr (std::is_same_v<Entity, ExpectedEntity>) {
        std::apply([&](const auto&... bound) { (addQueryAccess(bound, accesses), ...); }, predicate.bounds);
    }
    if constexpr (std::is_same_v<Entity, ExpectedEntity> &&
        requires { requires binpack::TypeAdapter<Entity>::usesAggregateOffsets; }) {
        return {[owned = std::move(owned)](QueryRow& row) { return static_cast<bool>((*owned)(row.raw())); },
            false, std::move(accesses), predicate.guardsOnly};
    }
    else {
        return {[owned = std::move(owned)](QueryRow& row) {
            const ExpectedEntity& entity = row.decoded();
            return static_cast<bool>((*owned)(entity));
        }, true, std::move(accesses), predicate.guardsOnly};
    }
}

[[nodiscard]] QueryAccess selectQueryAccess(const std::vector<QueryPredicate>& filters, bool secondaryAllowed) const {
    auto best = tableAccess();
    std::vector<QueryAccess> candidates;
    for (const auto& filter : filters) {
        for (const auto& plan : filter.accesses) {
            const auto usable = [&](const QueryAccess& candidate) {
                return !candidate.secondary() || (secondaryAllowed &&
                    std::ranges::find(writers_->coveredIndexes, candidate.prefix) != writers_->coveredIndexes.end());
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
    for (auto& candidate : candidates) {
        if (candidate.empty() || candidate.score > best.score) { best = std::move(candidate); }
        if (best.empty()) { break; }
    }
    return best;
}

public:
class QueryView {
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
                friend class QueryView;

                struct State {
                    using Snapshot = engine::detail::QueryIndexReader;

                    const PackedTable* table;
                    size_t remaining;
                    std::vector<QueryPredicate> predicates;
                    QueryAccess access;
                    std::optional<Snapshot> snapshot;
                    core::BufferArena arena;
                    core::ArenaGenerator<engine::AkkEngine::ScanRecordView> rows;
                    decltype(rows.begin()) current;
                    bool firstPull = true;
                    std::vector<std::vector<uint8_t>> keys;
                    size_t keyPosition = 0;
                    std::vector<uint8_t> lookupKey;
                    std::optional<std::vector<uint8_t>> lookupValue;
                    std::optional<QueryRow> row;
                    std::optional<Entry> entry;

                    State(const PackedTable* table, size_t limit, const std::vector<QueryPredicate>& filters)
                        : table{table}, remaining{limit}, predicates{filters} {
                        {
                            std::lock_guard lock{table->writers_->queryIndexMutex};
                            access = table->selectQueryAccess(predicates, table->writers_->activeTableWrites == 0);
                            if ((access.secondary() || access.kind == QueryAccessKind::indexUnion) && !access.empty()) {
                                snapshot = engine::detail::QueryIndexReader::begin(*table->engine_);
                                if (!snapshot) { access = table->selectQueryAccess(predicates, false); }
                            }
                        }
                        if (access.empty() || access.point) { return; }
                        if (access.kind == QueryAccessKind::indexUnion) {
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
                        constexpr size_t maxBytes = 8 * 1024 * 1024;
                        constexpr size_t overhead = sizeof(std::vector<uint8_t>);
                        if (maxBytes - keyBytes < overhead || suffix.size() > maxBytes - keyBytes - overhead) {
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

                    void finish() {
                        current = {};
                        rows = {};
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
                            const auto suffix = access.needsSort ?
                                (keyPosition < keys.size() ? std::optional<std::span<const uint8_t>>{keys[keyPosition++]} : std::nullopt) :
                                nextIndexKey();
                            if (!suffix) { return std::nullopt; }
                            lookupKey.assign(table->pkPrefix_.begin(), table->pkPrefix_.end());
                            lookupKey.insert(lookupKey.end(), suffix->begin(), suffix->end());
                            lookupValue = snapshot->get(lookupKey);
                            if (lookupValue) { return engine::AkkEngine::ScanRecordView{lookupKey, *lookupValue}; }
                        }
                    }
                };

                Iterator(const PackedTable* table, size_t limit, const std::vector<QueryPredicate>& filters) {
                    if (limit == 0) { return; }
                    state_ = std::make_unique<State>(table, limit, filters);
                    seek();
                }

                void seek() {
                    auto& state = *state_;
                    while (const auto record = state.nextRecord()) {
                        state.row.emplace(state.table, *record);
                        if (std::ranges::all_of(state.predicates, [&](const QueryPredicate& predicate) {
                            return predicate.matches(*state.row);
                        })) {
                            --state.remaining;
                            return;
                        }
                        state.row.reset();
                    }
                    state.finish();
                }

                std::unique_ptr<State> state_;
        };

        [[nodiscard]] Iterator begin() const { return Iterator{table_, limit_, predicates_}; }
        [[nodiscard]] Sentinel end() const noexcept { return {}; }

        template <typename Predicate>
        [[nodiscard]] QueryView where(Predicate&& predicate) const {
            QueryView out = *this;
            out.predicates_.push_back(table_->prepareQueryPredicate(std::forward<Predicate>(predicate)));
            return out;
        }

        [[nodiscard]] QueryView limit(size_t count) const {
            QueryView out = *this;
            out.limit_ = std::min(limit_, count);
            return out;
        }

        [[nodiscard]] bool any() const { return begin() != end(); }

        [[nodiscard]] size_t count() const {
            size_t result = 0;
            for (auto it = begin(); it != end(); ++it) { ++result; }
            return result;
        }

        [[nodiscard]] std::optional<Entry> first() const {
            auto it = begin();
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
            std::lock_guard lock{table_->writers_->queryIndexMutex};
            const auto access = table_->selectQueryAccess(predicates_, table_->writers_->activeTableWrites == 0);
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
            if (predicates_.empty()) { return description + "none"; }
            const bool decoded = std::ranges::any_of(predicates_, &QueryPredicate::needsDecode);
            return description + (decoded ? "aot_decoded" : "aot_raw");
        }

    private:
        friend class PackedTable;

        explicit QueryView(const PackedTable* table) : table_{table} {}

        const PackedTable* table_;
        size_t limit_ = std::numeric_limits<size_t>::max();
        std::vector<QueryPredicate> predicates_;
};

[[nodiscard]] QueryView query() const { return QueryView{this}; }

template <typename Predicate>
[[nodiscard]] QueryView query(Predicate&& predicate) const { return query().where(std::forward<Predicate>(predicate)); }
