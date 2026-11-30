/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "TestErrorHandlers.hpp"

#include "akkaradb/AkkaraDB.hpp"

#include <array>
#include <cmath>
#include <future>
#include <latch>
#include <limits>
#include <numeric>
#include <random>
#include <ranges>
#include <variant>
#include <string>

struct Payload {
    uint32_t number;
    static inline size_t reads = 0;
};

template <>
struct akkaradb::binpack::TypeAdapter<Payload> {
    static Payload read(std::span<const uint8_t>& bytes) {
        ++Payload::reads;
        return {TypeAdapter<uint32_t>::read(bytes)};
    }

    template <typename Out>
    static void write(const Payload& value, Out& out) {
        TypeAdapter<uint32_t>::write(value.number, out);
    }

    static size_t estimateSize(const Payload&) { return sizeof(uint32_t); }
};

template <>
struct akkaradb::binpack::TypeAdapter<std::vector<uint16_t>> {
    template <typename Out>
    static void write(const std::vector<uint16_t>& values, Out& out) {
        TypeAdapter<uint8_t>::write(static_cast<uint8_t>(values.size()), out);
        for (const auto value : values) { TypeAdapter<uint16_t>::write(value, out); }
    }

    static std::vector<uint16_t> read(std::span<const uint8_t>& bytes) {
        const auto size = TypeAdapter<uint8_t>::read(bytes);
        std::vector<uint16_t> result;
        for (size_t i = 0; i < size; ++i) { result.push_back(TypeAdapter<uint16_t>::read(bytes)); }
        return result;
    }

    static size_t estimateSize(const std::vector<uint16_t>& values) { return 1 + 2 * values.size(); }
};

template <>
struct akkaradb::binpack::TypeAdapter<std::optional<uint16_t>> {
    template <typename Out>
    static void write(const std::optional<uint16_t>& value, Out& out) {
        TypeAdapter<uint16_t>::write(value.value_or(UINT16_MAX), out);
    }

    static std::optional<uint16_t> read(std::span<const uint8_t>& bytes) {
        const auto value = TypeAdapter<uint16_t>::read(bytes);
        return value == UINT16_MAX ? std::nullopt : std::optional{value};
    }

    static size_t estimateSize(const std::optional<uint16_t>&) { return 2; }
};

namespace {
    struct AgeView { unsigned age; };

    struct Record {
        uint64_t id;
        unsigned age;
        bool enabled;
        std::string name;
        Payload payload;

        operator AgeView() const { return {age}; }
    };

    void checkQuery() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Record::id>("aot_query_smoke");
        static_assert(std::ranges::input_range<decltype(table.query())>);
        table.put({1, 10, false, "Alice", {11}});
        table.put({2, 20, true, "Bob", {22}});
        table.put({3, 30, true, "Carol", {33}});
        table.put({4, std::numeric_limits<unsigned>::max(), false, "Dave", {44}});
        auto other = db->table<&Record::id>("aot_query_other");
        other.put({5, 30, true, "Outside", {55}});

        const unsigned minAge = 20;
        const auto decoded = table.query([](const Record& row) noexcept { return row.name.starts_with("B"); });
        const auto raw = table.query(akkaradb::query::detail::makeAotPredicate<Record>([minAge](const auto& row) {
            return row.template field<1>() >= minAge && row.template field<2>();
        }));
        const auto inlinePredicate = table.query([minAge = minAge](const Record& row) { return row.age >= minAge; })
            .where([](const Record& row) { return row.enabled; });
        Payload::reads = 0;
        AKK_TEST_CHECK(inlinePredicate.count() == 2);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(inlinePredicate.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
        const auto convertedRow = table.query([](const AgeView& row) { return row.age == 20; });
        AKK_TEST_CHECK(convertedRow.explain().find("predicate=aot_decoded") != std::string::npos);
        const auto convertedMatch = convertedRow.first();
        AKK_TEST_CHECK(convertedMatch && convertedMatch->id == 2);

        Payload::reads = 0;
        AKK_TEST_CHECK(raw.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(raw.count() == 2 && raw.any() && raw.limit(1).limit(5).count() == 1);
        AKK_TEST_CHECK(!raw.limit(0).any() && !raw.limit(0).first());
        AKK_TEST_CHECK(table.query().count() == 4 && Payload::reads == 0);
        const auto first = raw.first();
        AKK_TEST_CHECK(first && first->id == 2 && first->value.payload.number == 22 && Payload::reads == 1);
        const auto rows = raw.toVector();
        AKK_TEST_CHECK(rows.size() == 2 && rows[1].id == 3 && Payload::reads == 3);

        Payload::reads = 0;
        AKK_TEST_CHECK(raw.where([](const Record& row) noexcept { return row.name.starts_with("B"); }).limit(1).any());
        AKK_TEST_CHECK(Payload::reads == 1);
        Payload::reads = 0;
        const auto twoFilters = decoded.where([](const Record& row) { return row.name.size() == 3; });
        AKK_TEST_CHECK(twoFilters.any() && Payload::reads == 2);
        const auto unsignedMatch = table.query([converted = static_cast<unsigned>(-1)](const Record& row) {
            return row.age == converted;
        }).first();
        AKK_TEST_CHECK(unsignedMatch && unsignedMatch->id == 4);
    }

    struct LibraryRecord {
        uint64_t id;
        std::string name;
        std::vector<int> scores;
        std::optional<int> level;
        double measure;
        Payload unused;
    };

    bool beginsWithAlice(const std::string& name) { return name.starts_with("Alice"); }

    bool hasQualifiedName(const std::string& name) {
        if (!beginsWithAlice(name)) { return false; }
        const auto separator = name.rfind('-');
        return separator == 5;
    }

    bool isHighScore(int score) { return std::clamp(score, 0, 100) >= 90; }

    [[maybe_unused]] int scoreOverload(int&) { return -1; }
    int scoreOverload(const int& score) { return score; }

    struct ScoreFloor {
        int value;
        bool operator<=(int score) const { return value <= score; }
    };

    struct ObservedCapture {
        int& transfers;
        uint64_t id;

        explicit ObservedCapture(int& count) : transfers{count}, id{2} {}
        ObservedCapture(ObservedCapture&& other) noexcept : transfers{other.transfers}, id{other.id} { ++transfers; }
    };

    constexpr uint64_t chooseQueryId() { return std::is_constant_evaluated() ? 1 : 2; }

    void checkStandardLibrary() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&LibraryRecord::id>("aot_standard_library");
        table.put({1, "Alice-1", {10, 90, 100}, 2, 9., {1}});
        table.put({2, "Bob-2", {10, 20}, {}, 16., {2}});
        table.put({3, "Alice-3", {20, 80, 90}, {}, 25., {3}});

        const auto query = table.query([](const LibraryRecord& row) {
            return hasQualifiedName(row.name) && std::sqrt(row.measure) >= 3. && std::clamp(row.level.value_or(0), 0, 2) == 2;
        }).where([](const LibraryRecord& row) {
            return std::ranges::any_of(row.scores | std::views::take(2) |
                std::views::filter([](int score) { return score > 0; }), isHighScore) &&
                std::accumulate(row.scores.begin(), row.scores.end(), 0) == 200;
        });
        Payload::reads = 0;
        AKK_TEST_CHECK(query.count() == 1 && query.any());
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
        const auto first = query.first();
        AKK_TEST_CHECK(first && first->id == 1);

        const std::variant<int, double> threshold{2};
        const auto variantQuery = table.query([threshold](const LibraryRecord& row) {
            return std::holds_alternative<int>(threshold) &&
                std::visit([](auto value) { return value > 0; }, threshold) &&
                row.level.value_or(0) == std::get<int>(threshold);
        });
        AKK_TEST_CHECK(variantQuery.count() == 1);

        const auto withGuard = table.query([](const LibraryRecord& row) {
            return row.level.has_value() && row.level.value() > 0;
        });
        AKK_TEST_CHECK(withGuard.count() == 1);
        const auto throws = table.query([](const LibraryRecord& row) {
            return row.level.value() > 0;
        });
        bool threw = false;
        try { (void)throws.count(); }
        catch (const std::bad_optional_access&) { threw = true; }
        AKK_TEST_CHECK(threw);

        const auto safeLookup = table.query([](const LibraryRecord& row) {
            return row.id == 1 && row.level.value() > 0;
        });
        const auto throwingFirst = table.query([](const LibraryRecord& row) {
            return row.level.value() > 0 && row.id == 1;
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(safeLookup.explain().starts_with("access=primary_key_lookup"));
        AKK_TEST_CHECK(throwingFirst.explain().starts_with("access=table_scan"));
#endif
        AKK_TEST_CHECK(safeLookup.count() == 1);
        threw = false;
        try { (void)throwingFirst.count(); }
        catch (const std::bad_optional_access&) { threw = true; }
        AKK_TEST_CHECK(threw);
    }

    void checkIndexedQuery() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Record::id>("aot_indexed");
        table.indexed<&Record::age>().indexed<&Record::name>().prefixIndexed<&Record::name>();
        table.put({1, 30, true, "az", {1}});
        table.put({2, 10, false, std::string{"a\0b", 3}, {2}});
        table.put({3, 20, true, "ab", {3}});
        table.put({4, 20, false, "ab", {4}});
        table.put({5, 40, true, "other", {5}});

        const auto pk = table.query([wanted = uint64_t{3}](const Record& row) { return row.id == wanted; });
        const auto pkRange = table.query([](const Record& row) { return 2U <= row.id && row.id < 4U; });
        const auto secondary = table.query([](const Record& row) { return row.age == 20U && row.enabled; });
        const auto ageRange = table.query([](const Record& row) { return row.age >= 20U && row.age <= 30U; });
        const auto exactString = table.query([](const Record& row) { return row.name == "ab"; });
        const auto prefix = table.query([](const Record& row) { return row.name.starts_with("a"); });
        const auto binaryPrefix = table.query([wanted = std::string{"a\0", 2}](const Record& row) {
            return row.name.starts_with(wanted);
        });
        const auto binarySearch = table.query([](const Record& row) {
            return row.name.find('\0') == 1 && row.name.find("a\0b", 0, 3) == 0 && row.name.rfind("b", 2) == 2;
        });
        const auto impossible = table.query([low = 30U, high = 20U](const Record& row) { return row.age > low && row.age < high; });
        const auto unionQuery = table.query([](const Record& row) { return row.id == 1 || row.age == 20U || row.id == 4; });
        const auto unavailableUnion = table.query([](const Record& row) { return row.id == 1 || row.enabled == true; });
        const auto chained = table.query([](const Record& row) { return row.age >= 20U; })
            .where([](const Record& row) { return row.id == 3; });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(pk.explain().starts_with("access=primary_key_lookup"));
        AKK_TEST_CHECK(pkRange.explain().starts_with("access=primary_key_range"));
        AKK_TEST_CHECK(secondary.explain().starts_with("access=secondary_index"));
        AKK_TEST_CHECK(ageRange.explain().starts_with("access=secondary_index"));
        AKK_TEST_CHECK(exactString.explain().starts_with("access=secondary_index"));
        AKK_TEST_CHECK(prefix.explain().starts_with("access=prefix_index"));
        AKK_TEST_CHECK(binaryPrefix.explain().starts_with("access=prefix_index"));
        AKK_TEST_CHECK(impossible.explain() == "access=empty");
        AKK_TEST_CHECK(unionQuery.explain().starts_with("access=index_union"));
        AKK_TEST_CHECK(unionQuery.explain().find("ordering=k_way_merge") != std::string::npos);
        AKK_TEST_CHECK(chained.explain().starts_with("access=primary_key_lookup"));
        const auto before = db->engine().stats();
        AKK_TEST_CHECK(pk.count() == 1);
        const auto after = db->engine().stats();
        AKK_TEST_CHECK(after.getsTotal == before.getsTotal + 1 && after.scansTotal == before.scansTotal);
#endif
        AKK_TEST_CHECK(pk.count() == 1 && pkRange.count() == 2 && secondary.count() == 1 && chained.count() == 1);
        AKK_TEST_CHECK(exactString.count() == 2 && prefix.count() == 4 && binaryPrefix.count() == 1 && !impossible.any());
        AKK_TEST_CHECK(binarySearch.count() == 1);
        AKK_TEST_CHECK(unavailableUnion.explain().starts_with("access=table_scan") && unavailableUnion.count() == 3);
        const auto combined = unionQuery.toVector();
        AKK_TEST_CHECK(combined.size() == 3 && combined[0].id == 1 && combined[1].id == 3 && combined[2].id == 4);
        const auto limitedUnion = unionQuery.limit(2).toVector();
        AKK_TEST_CHECK(limitedUnion.size() == 2 && limitedUnion[0].id == 1 && limitedUnion[1].id == 3);
        const auto ordered = ageRange.toVector();
        AKK_TEST_CHECK(ordered.size() == 3 && ordered[0].id == 1 && ordered[1].id == 3 && ordered[2].id == 4);
        const auto fallback = ageRange.keyBufferBudget(0).erase().toVector();
        AKK_TEST_CHECK(fallback.size() == ordered.size());
        for (size_t i = 0; i < ordered.size(); ++i) { AKK_TEST_CHECK(fallback[i].id == ordered[i].id); }
        const auto firstPrefix = prefix.first();
        AKK_TEST_CHECK(firstPrefix && firstPrefix->id == 1);

        // Advancing an existing index cursor must use its original row versions.
        const auto equalAges = table.query([](const Record& row) { return row.age == 20U; });
        {
            auto cursor = equalAges.begin();
            auto merged = unionQuery.begin();
            AKK_TEST_CHECK(cursor != equalAges.end() && (*cursor).id == 3);
            AKK_TEST_CHECK(merged != unionQuery.end() && (*merged).id == 1);
            table.put({4, 99, false, "ab", {99}});
            ++cursor;
            AKK_TEST_CHECK(cursor != equalAges.end() && (*cursor).id == 4 && (*cursor).value.age == 20);
            ++cursor;
            AKK_TEST_CHECK(cursor == equalAges.end());
            ++merged;
            AKK_TEST_CHECK(merged != unionQuery.end() && (*merged).id == 3);
            ++merged;
            AKK_TEST_CHECK(merged != unionQuery.end() && (*merged).id == 4 && (*merged).value.age == 20);
            ++merged;
            AKK_TEST_CHECK(merged == unionQuery.end());
        }

        // A writer on another handle with no index configuration invalidates coverage.
        auto unindexed = db->table<&Record::id>("aot_indexed");
        unindexed.put({6, 20, true, "abc", {6}});
        AKK_TEST_CHECK(secondary.explain().starts_with("access=table_scan") && secondary.count() == 2);

        auto late = db->table<&Record::id>("aot_late_index");
        late.put({1, 20, true, "existing", {1}});
        late.indexed<&Record::age>();
        const auto lateQuery = late.query([](const Record& row) { return row.age == 20U; });
        AKK_TEST_CHECK(lateQuery.explain().starts_with("access=table_scan") && lateQuery.count() == 1);
        late.put({1, 20, true, "existing", {1}});
        late.indexed<&Record::age>();
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(lateQuery.explain().starts_with("access=secondary_index"));
#endif
        AKK_TEST_CHECK(lateQuery.count() == 1);
    }

    void checkIndexDuringWrite() {
        struct IndexedRow { uint64_t id; unsigned age; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto reader = db->table<&IndexedRow::id>("aot_concurrent_index");
        auto writer = db->table<&IndexedRow::id>("aot_concurrent_index");
        reader.indexed<&IndexedRow::age>();
        writer.indexed<&IndexedRow::age>();
        writer.put({1, 20});

        std::latch entered{1};
        std::latch resume{1};
        writer.onUpdate<&IndexedRow::age>([&](const IndexedRow&, IndexedRow&) {
            entered.count_down();
            resume.wait();
        });
        const auto query = reader.query([](const IndexedRow& row) { return row.age == 20U; });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().starts_with("access=secondary_index"));
#endif
        auto update = std::async(std::launch::async, [&] { writer.put({1, 21}); });
        entered.wait();
        std::string duringWrite;
        size_t countBeforeCommit;
        try {
            duringWrite = query.explain();
            countBeforeCommit = query.count();
        }
        catch (...) {
            resume.count_down();
            throw;
        }
        resume.count_down();
        update.get();
        AKK_TEST_CHECK(duringWrite.starts_with("access=table_scan") && countBeforeCommit == 1);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().starts_with("access=secondary_index"));
#endif
        AKK_TEST_CHECK(query.count() == 0);
    }

    void checkSharedFieldCache() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Record::id>("shared_field_cache");
        table.put({1, 10, false, "a", {11}});
        table.put({2, 20, true, "b", {22}});
        const auto descriptor = [] {
            return akkaradb::query::detail::makeAotPredicate<Record>([](const auto& row) {
                const auto value = akkaradb::query::detail::makeAotField<4>(row,
                    [](const auto& decoded) -> decltype(auto) { return (decoded.payload); });
                return value.get().number > 0;
            });
        };
        const auto chain = table.query(descriptor()).where(descriptor());
        Payload::reads = 0;
        AKK_TEST_CHECK(chain.count() == 2 && Payload::reads == 2);
        typename decltype(table)::QueryView dynamic = chain;
        Payload::reads = 0;
        AKK_TEST_CHECK(dynamic.count() == 2 && Payload::reads == 2);
        const auto skip = table.query([](const Record& row) { return row.id == 999; }).where(descriptor());
        Payload::reads = 0;
        AKK_TEST_CHECK(!skip.any());
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
        auto moveOnlyPredicate = [value = std::make_unique<unsigned>(20)](const Record& row) {
            return row.age == *value;
        };
        const auto moveOnly = table.query(std::move(moveOnlyPredicate));
        auto cursor = moveOnly.limit(1).begin();
        AKK_TEST_CHECK(cursor != moveOnly.end() && (*cursor).id == 2);
    }

    void checkDifferential() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Record::id>("query_differential");
        table.indexed<&Record::age>().prefixIndexed<&Record::name>();
        std::mt19937 random{0xA077U};
        std::vector<Record> records;
        for (uint64_t id = 1; id <= 128; ++id) {
            records.push_back({id, static_cast<unsigned>(random() % 37), id % 2 != 0,
                id % 3 == 0 ? std::string{"a\0b", 3} : "b", {1}});
            table.put(records.back());
        }
        for (unsigned i = 0; i < 48; ++i) {
            const auto low = static_cast<unsigned>(random() % 37);
            const auto high = low + static_cast<unsigned>(random() % 11);
            const auto limit = static_cast<size_t>(random() % 33);
            const auto optimized = table.query([low, high](const Record& row) {
                return row.age >= low && row.age <= high;
            }).where([](const Record& row) {
                return row.enabled || row.name.starts_with("a");
            }).limit(limit);
            const auto reference = [low, high](const Record& row) {
                return row.age >= low && row.age <= high && (row.enabled || row.name.starts_with("a"));
            };
            const auto baseline = table.query(reference).limit(limit).toVector();
            const auto raw = optimized.toVector();
            const auto erased = optimized.erase().toVector();
            std::vector<uint64_t> expected;
            for (const auto& row : records) {
                if (expected.size() == limit) { break; }
                if (reference(row)) { expected.push_back(row.id); }
            }
            AKK_TEST_CHECK(raw.size() == expected.size() && erased.size() == expected.size() && baseline.size() == expected.size());
            for (size_t j = 0; j < expected.size(); ++j) {
                AKK_TEST_CHECK(raw[j].id == expected[j] && erased[j].id == expected[j] && baseline[j].id == expected[j]);
            }
        }

        table.analyzeQueryStatistics();
        const auto broad = table.query([lower = 0U](const Record& row) { return row.age >= lower; });
        const auto narrow = table.query([](const Record& row) { return row.age == 20U; });
        AKK_TEST_CHECK(broad.count() == 128 && broad.explain().starts_with("access=table_scan"));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(narrow.explain().starts_with("access=secondary_index"));
        AKK_TEST_CHECK(narrow.explain().find("index=age") != std::string::npos);
        AKK_TEST_CHECK(narrow.explain().find("lower_bound=") != std::string::npos);
#endif
        AKK_TEST_CHECK(narrow.explain().find("estimated_cost=") != std::string::npos);

        unsigned threshold = 38;
        const auto byReference = table.query([&threshold](const Record& row) { return row.age >= threshold; });
        AKK_TEST_CHECK(!byReference.any());
        threshold = 0;
        AKK_TEST_CHECK(byReference.count() == 128 && byReference.explain().starts_with("access=table_scan"));
    }

    void checkPredicateEffects() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&LibraryRecord::id>("query_effects");
        const std::array records{
            LibraryRecord{1, "", {}, {}, -0., {1}},
            LibraryRecord{2, std::string{"a\0b", 3}, {2, 4}, 4, 2., {2}},
            LibraryRecord{3, "a", {7}, {}, 3., {3}},
        };
        for (const auto& row : records) { table.put(row); }

        const auto reference = [](const LibraryRecord& row) {
            return row.level.has_value() && ScoreFloor{4} <= scoreOverload(row.level.value()) &&
                std::ranges::any_of(row.scores, [](const auto& value) { return value >= 4; });
        };
        const auto typed = table.query([](const LibraryRecord& row) {
            return row.level.has_value() && ScoreFloor{4} <= scoreOverload(row.level.value()) &&
                std::ranges::any_of(row.scores, [](const auto& value) { return value >= 4; });
        });
        const auto generic = table.query([](const auto& row) {
            return row.level.has_value() && ScoreFloor{4} <= scoreOverload(row.level.value()) &&
                std::ranges::any_of(row.scores, [](const auto& value) { return value >= 4; });
        });
        const auto nested = table.query([](const LibraryRecord& row) {
            return row.level.has_value() && std::ranges::any_of(row.scores, [&row](int value) {
                return ScoreFloor{scoreOverload(row.level.value())} <= value;
            });
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(typed.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(generic.explain().find("predicate=aot_decoded") != std::string::npos);
        AKK_TEST_CHECK(nested.explain().find("predicate=aot_decoded") != std::string::npos);
#endif
        const auto checkIds = [&](const auto& query) {
            const auto hits = query.toVector();
            size_t next = 0;
            for (const auto& row : records) {
                if (!reference(row)) { continue; }
                AKK_TEST_CHECK(next < hits.size() && hits[next].id == row.id);
                ++next;
            }
            AKK_TEST_CHECK(next == hits.size());
        };
        checkIds(table.query(reference));
        checkIds(typed);
        checkIds(typed.erase());
        checkIds(generic);
        checkIds(nested);

        const auto lateGuard = table.query([](const LibraryRecord& row) { return row.level.value() >= 4; })
            .where([](const LibraryRecord& row) { return row.id == 2; });
        const auto earlyGuard = table.query([](const LibraryRecord& row) { return row.id == 2; })
            .where([](const LibraryRecord& row) { return row.level.value() >= 4; });
        AKK_TEST_CHECK(lateGuard.explain().starts_with("access=table_scan"));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(earlyGuard.explain().starts_with("access=primary_key_lookup"));
#endif
        AKK_TEST_CHECK(earlyGuard.count() == 1 && earlyGuard.erase().count() == 1);
        const auto runtimeCall = table.query([](const LibraryRecord& row) { return row.id == chooseQueryId(); });
        AKK_TEST_CHECK(runtimeCall.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(runtimeCall.first()->id == 2);
        int inlineMoves = 0;
        int nativeMoves = 0;
        const auto captured = table.query([owned = ObservedCapture{inlineMoves}](const LibraryRecord& row) {
            return row.id == owned.id;
        });
        auto nativeCapture = [owned = ObservedCapture{nativeMoves}](const LibraryRecord& row) { return row.id == owned.id; };
        const auto native = table.query(std::move(nativeCapture));
        AKK_TEST_CHECK(captured.explain().find("predicate=aot_decoded") != std::string::npos);
        AKK_TEST_CHECK(captured.count() == native.count() && inlineMoves == nativeMoves);
        const auto throws = [](const auto& run) {
            try { run(); }
            catch (const std::bad_optional_access&) { return true; }
            return false;
        };
        AKK_TEST_CHECK(throws([&] { (void)records.front().level.value(); }));
        AKK_TEST_CHECK(throws([&] { (void)lateGuard.count(); }));
        AKK_TEST_CHECK(throws([&] { (void)lateGuard.erase().count(); }));

        const auto explicitThrow = table.query([](const LibraryRecord& row) {
            return row.id == 2 ? true : throw 9;
        });
        int code = 0;
        try { (void)explicitThrow.count(); }
        catch (int value) { code = value; }
        AKK_TEST_CHECK(code == 9);
    }

    void checkNumericSemantics() {
        struct NumericRow { uint64_t id; int64_t signedValue; uint64_t unsignedValue; uint8_t byte; double real; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&NumericRow::id>("query_numeric_semantics");
        table.indexed<&NumericRow::signedValue>();
        table.put({1, -1, std::numeric_limits<uint64_t>::max(), 255, -0.0});
        table.put({2, std::numeric_limits<int64_t>::min(), 0, 0, std::numeric_limits<double>::quiet_NaN()});
        table.put({3, std::numeric_limits<int64_t>::max(), 128, 127, std::numeric_limits<double>::infinity()});
        table.put({4, 0, 0, 255, 0.0});
        const auto floating = [](const NumericRow& row) {
            return (row.real == 0.0 && std::signbit(row.real)) || std::isnan(row.real) || std::isinf(row.real);
        };
        const auto first = table.query([](const NumericRow& row) {
            return static_cast<uint64_t>(row.signedValue) == row.unsignedValue &&
                row.byte + 1 == 256 && static_cast<uint8_t>(row.byte + 1) == 0 &&
                row.real == 0.0 && std::signbit(row.real);
        }).first();
        AKK_TEST_CHECK(first && first->id == 1);
        const auto optimized = table.query([](const NumericRow& row) {
            return (row.real == 0.0 && std::signbit(row.real)) || std::isnan(row.real) || std::isinf(row.real);
        }).toVector();
        const auto baseline = table.query(floating).toVector();
        AKK_TEST_CHECK(optimized.size() == 3 && baseline.size() == 3);
        for (size_t i = 0; i < baseline.size(); ++i) { AKK_TEST_CHECK(optimized[i].id == baseline[i].id); }

        // A signed field converted to unsigned no longer follows its stored index order.
#if defined(__clang__)
        #pragma clang diagnostic push
        #pragma clang diagnostic ignored "-Wsign-compare"
#elif defined(__GNUC__)
        #pragma GCC diagnostic push
        #pragma GCC diagnostic ignored "-Wsign-compare"
#elif defined(_MSC_VER)
        #pragma warning(push)
        #pragma warning(disable: 4018)
#endif
        const auto mixed = table.query([](const NumericRow& row) { return row.signedValue > uint64_t{1}; });
#if defined(__clang__)
        #pragma clang diagnostic pop
#elif defined(__GNUC__)
        #pragma GCC diagnostic pop
#elif defined(_MSC_VER)
        #pragma warning(pop)
#endif
        AKK_TEST_CHECK(mixed.explain().starts_with("access=table_scan"));
        const auto mixedRows = mixed.toVector();
        AKK_TEST_CHECK(mixedRows.size() == 3);
        for (uint64_t i = 0; i < 3; ++i) { AKK_TEST_CHECK(mixedRows[i].id == i + 1); }
        const auto max = table.query([target = std::numeric_limits<int64_t>::max()](const NumericRow& row) {
            return row.signedValue == target;
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(max.explain().starts_with("access=secondary_index"));
#endif
        AKK_TEST_CHECK(max.count() == 1 && max.first()->id == 3);
    }

    void checkPartialOperations() {
        auto bytes = akkaradb::binpack::BinPack::encode(LibraryRecord{
            1, std::string{"a\0b", 3}, {7, 8, 9}, 2, 0., {1}
        });
        akkaradb::query::detail::RawRecord<LibraryRecord> raw{bytes};
        const auto name = akkaradb::query::detail::LazyField<1, LibraryRecord>{raw}.stringView();
        AKK_TEST_CHECK(name.size() == 3 && name.find('\0') == 1);
        const auto nameBytes = raw.fieldBytes<1>();
        AKK_TEST_CHECK(reinterpret_cast<const uint8_t*>(name.data()) == nameBytes.data() + 4);
        const auto scores = akkaradb::query::detail::LazyField<2, LibraryRecord>{raw};
        const auto level = akkaradb::query::detail::LazyField<3, LibraryRecord>{raw};
        AKK_TEST_CHECK(scores.size() == 3 && !scores.empty() && level.has_value());

        const auto index = static_cast<size_t>(raw.fieldBytes<2>().data() - bytes.data());
        bytes[index] = 5;
        bool malformed = false;
        try { (void)scores.size(); }
        catch (const std::runtime_error&) { malformed = true; }
        AKK_TEST_CHECK(malformed);
    }

    void checkCustomContainerAdapters() {
        struct Row { uint64_t id; std::vector<uint16_t> values; std::optional<uint16_t> level; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_custom_wire");
        table.put({1, {1, 2}, 0});
        table.put({2, {1, 2}, {}});
        table.put({3, {}, 0});
        const auto query = table.query([](const Row& row) { return row.values.size() == 2 && row.level.has_value(); });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().find("predicate=aot_raw") != std::string::npos);
#endif
        const auto hit = query.first();
        AKK_TEST_CHECK(hit && hit->id == 1 && query.count() == 1);
    }

    void checkMalformedRawField() {
        auto bytes = akkaradb::binpack::BinPack::encode(Record{1, 2, true, "Name", {1}});
        // The next field starts at UINT32_MAX, outside the payload.
        const size_t nextOffset = 8 + 2 * 4;
        std::fill_n(bytes.begin() + nextOffset, 4, uint8_t{0xff});
        bool invalid = false;
        try { (void)akkaradb::query::detail::RawRecord<Record>{bytes}.field<1>(); }
        catch (const std::runtime_error&) { invalid = true; }
        AKK_TEST_CHECK(invalid);
    }
}

int main() {
    checkQuery();
    checkStandardLibrary();
    checkIndexedQuery();
    checkIndexDuringWrite();
    checkSharedFieldCache();
    checkDifferential();
    checkNumericSemantics();
    checkPredicateEffects();
    checkPartialOperations();
    checkCustomContainerAdapters();
    checkMalformedRawField();
}
