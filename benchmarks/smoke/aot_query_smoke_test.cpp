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

#include <cmath>
#include <limits>
#include <numeric>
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
        AKK_TEST_CHECK(chained.explain().starts_with("access=primary_key_lookup"));
        const auto before = db->engine().stats();
        AKK_TEST_CHECK(pk.count() == 1);
        const auto after = db->engine().stats();
        AKK_TEST_CHECK(after.getsTotal == before.getsTotal + 1 && after.scansTotal == before.scansTotal);
#endif
        AKK_TEST_CHECK(pk.count() == 1 && pkRange.count() == 2 && secondary.count() == 1 && chained.count() == 1);
        AKK_TEST_CHECK(exactString.count() == 2 && prefix.count() == 4 && binaryPrefix.count() == 1 && !impossible.any());
        AKK_TEST_CHECK(unavailableUnion.explain().starts_with("access=table_scan") && unavailableUnion.count() == 3);
        const auto combined = unionQuery.toVector();
        AKK_TEST_CHECK(combined.size() == 3 && combined[0].id == 1 && combined[1].id == 3 && combined[2].id == 4);
        const auto ordered = ageRange.toVector();
        AKK_TEST_CHECK(ordered.size() == 3 && ordered[0].id == 1 && ordered[1].id == 3 && ordered[2].id == 4);
        const auto firstPrefix = prefix.first();
        AKK_TEST_CHECK(firstPrefix && firstPrefix->id == 1);

        // Advancing an existing index cursor must use its original row versions.
        const auto equalAges = table.query([](const Record& row) { return row.age == 20U; });
        {
            auto cursor = equalAges.begin();
            AKK_TEST_CHECK(cursor != equalAges.end() && (*cursor).id == 3);
            table.put({4, 99, false, "ab", {99}});
            ++cursor;
            AKK_TEST_CHECK(cursor != equalAges.end() && (*cursor).id == 4 && (*cursor).value.age == 20);
            ++cursor;
            AKK_TEST_CHECK(cursor == equalAges.end());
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
    checkMalformedRawField();
}
