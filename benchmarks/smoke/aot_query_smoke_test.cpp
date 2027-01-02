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
    static inline size_t reads = 0;

    template <typename Out>
    static void write(const std::vector<uint16_t>& values, Out& out) {
        TypeAdapter<uint8_t>::write(static_cast<uint8_t>(values.size()), out);
        for (const auto value : values) { TypeAdapter<uint16_t>::write(value, out); }
    }

    static std::vector<uint16_t> read(std::span<const uint8_t>& bytes) {
        ++reads;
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

struct CustomAddress { std::string city; };

enum class CompactRating : uint16_t { low = 1, high = 2 };
enum class TextRating : uint16_t { low = 1, high = 2 };
enum class CheckedRating : uint16_t { only = 1 };

template <>
struct akkaradb::binpack::TypeAdapter<CompactRating> {
    static constexpr size_t fixedEncodedWidth = 1;
    static constexpr bool supportsPartialFixedDecode = true;
    static inline size_t reads = 0;

    template <typename Out>
    static void write(CompactRating value, Out& out) {
        TypeAdapter<uint8_t>::write(static_cast<uint8_t>(value) + 10, out);
    }

    static CompactRating read(std::span<const uint8_t>& in) {
        ++reads;
        return static_cast<CompactRating>(TypeAdapter<uint8_t>::read(in) - 10);
    }

    static size_t estimateSize(CompactRating) { return fixedEncodedWidth; }
};

template <>
struct akkaradb::binpack::TypeAdapter<TextRating> {
    template <typename Out>
    static void write(TextRating value, Out& out) {
        TypeAdapter<std::string>::write(value == TextRating::low ? "low" : "high", out);
    }

    static TextRating read(std::span<const uint8_t>& in) {
        return TypeAdapter<std::string>::read(in) == "low" ? TextRating::low : TextRating::high;
    }

    static size_t estimateSize(TextRating value) { return 4 + (value == TextRating::low ? 3 : 4); }
};

template <>
struct akkaradb::binpack::TypeAdapter<CheckedRating> {
    static constexpr size_t fixedEncodedWidth = 1;

    template <typename Out>
    static void write(CheckedRating value, Out& out) { TypeAdapter<uint8_t>::write(static_cast<uint8_t>(value), out); }

    static CheckedRating read(std::span<const uint8_t>& in) {
        if (TypeAdapter<uint8_t>::read(in) != 1) { throw std::runtime_error("invalid rating"); }
        return CheckedRating::only;
    }

    static size_t estimateSize(CheckedRating) { return fixedEncodedWidth; }
};

struct JoinAuthor { uint64_t id; std::string name; };
AKKARADB_REF_ENTITY(JoinAuthor, id);
struct JoinPost { uint64_t id; uint64_t authorId; akkaradb::Ref<JoinAuthor> author; Payload payload; };
struct QueryRefTarget { uint64_t id; std::string name; Payload payload; };
AKKARADB_REF_ENTITY(QueryRefTarget, id);
struct QueryRefSource {
    uint64_t id;
    akkaradb::Ref<QueryRefTarget> first;
    akkaradb::Ref<QueryRefTarget> second;
    akkaradb::Ref<QueryRefTarget> duplicate;
    akkaradb::Ref<QueryRefTarget> missing;
};
AKKARADB_REF_ENTITY(QueryRefSource, id);
AKKARADB_REF_ENTITY(JoinPost, id);

template <>
struct akkaradb::binpack::TypeAdapter<CustomAddress> {
    template <typename Out>
    static void write(const CustomAddress& value, Out& out) { TypeAdapter<std::string>::write(value.city, out); }
    static CustomAddress read(std::span<const uint8_t>& bytes) { return {TypeAdapter<std::string>::read(bytes)}; }
    static size_t estimateSize(const CustomAddress& value) { return TypeAdapter<std::string>::estimateSize(value.city); }
};

class OwnedProjection {
    public:
        explicit OwnedProjection(std::string text) : text_{std::move(text)} {}
    private:
        std::string text_;
};

template <>
struct akkaradb::query::QueryValueOwnership<OwnedProjection> : std::true_type {};

namespace {
    using akkaradb::query::detail::ownsQueryValue;
    struct ProjectionWithView { uint64_t id; std::string_view name; };
    struct ProjectionWithReference { const int& value; };
    struct ProjectionWithPointer { const int* value; };
    struct ProjectionWithSpan { std::span<const int> values; };
    struct ProjectionWithIterator { std::vector<int>::const_iterator iterator; };
    struct NestedProjection { std::optional<std::pair<int, ProjectionWithView>> payload; };
    struct RecursiveProjection { std::vector<RecursiveProjection> children; };
    struct AggregateProjection { uint64_t id; std::string name; };

    static_assert(!ownsQueryValue<ProjectionWithView> && !ownsQueryValue<ProjectionWithReference>);
    static_assert(!ownsQueryValue<ProjectionWithPointer> && !ownsQueryValue<ProjectionWithSpan>);
    static_assert(!ownsQueryValue<ProjectionWithIterator> && !ownsQueryValue<NestedProjection>);
    static_assert(!ownsQueryValue<std::variant<int, std::vector<ProjectionWithView>>>);
    static_assert(!ownsQueryValue<std::tuple<int, std::reference_wrapper<const int>>>);
    static_assert(!ownsQueryValue<std::map<int, std::string_view>>);
    static_assert(ownsQueryValue<AggregateProjection> && ownsQueryValue<OwnedProjection>);
    static_assert(ownsQueryValue<RecursiveProjection>);
    static_assert(ownsQueryValue<std::optional<std::vector<std::pair<int, std::string>>>>);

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
        const auto constantFirst = table.query([](const LibraryRecord& row) {
            constexpr int minimum = 0;
            if (row.id != 1) { return false; }
            return row.level.value() > minimum;
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(safeLookup.explain().starts_with("access=primary_key_lookup"));
        AKK_TEST_CHECK(throwingFirst.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(constantFirst.explain().starts_with("access=primary_key_lookup"));
#endif
        AKK_TEST_CHECK(constantFirst.count() == 1);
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
        AKK_TEST_CHECK(after.existsTotal == before.existsTotal + 1 && after.getsTotal == before.getsTotal &&
            after.scansTotal == before.scansTotal);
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

    void checkAdvancedIndexes() {
        struct Row { uint64_t id; std::string country; int score; std::vector<std::string> tags; Payload payload; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("advanced_query_indexes");
        auto writer = db->table<&Row::id>("advanced_query_indexes");
        table.indexed<&Row::country, &Row::score>().collectionIndexed<&Row::tags>();
        writer.indexed<&Row::country, &Row::score>().collectionIndexed<&Row::tags>();
        writer.put({1, "JP", 30, {"staff", "staff", "news"}, {1}});
        writer.put({2, "JP", -5, {"staff"}, {2}});
        writer.put({3, "US", 15, {"news"}, {3}});
        writer.put({4, "JP", 10, {"staff"}, {4}});
        writer.put({5, std::string{"JP\0", 3}, 20, {"news"}, {5}});
        const auto range = table.query([](const Row& row) { return row.country == "JP" && row.score >= 0 && row.score < 35; });
        const auto leading = table.query([](const Row& row) { return row.country == "JP"; });
        AKK_TEST_CHECK((range.primaryKeys().toVector() == std::vector<uint64_t>{1, 4}));
        AKK_TEST_CHECK((leading.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 4}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(range.explain().starts_with("access=composite_index"));
        AKK_TEST_CHECK(leading.explain().starts_with("access=composite_index"));
#endif
        const auto members = table.queryElement<&Row::tags>("staff");
        Payload::reads = 0;
        AKK_TEST_CHECK((members.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 4}));
        AKK_TEST_CHECK((members.offset(1).limit(1).primaryKeys().toVector() == std::vector<uint64_t>{2}));
        AKK_TEST_CHECK(members.count() == 3 && members.any());
        AKK_TEST_CHECK(members.offset(1).limit(1).count() == 1);
        AKK_TEST_CHECK(!members.offset(3).any() && !members.limit(0).any());
        AKK_TEST_CHECK(Payload::reads == 0);
        AKK_TEST_CHECK(members.where([](const Row& row) { return row.payload.number == 2; }).count() == 1);
        AKK_TEST_CHECK(Payload::reads > 0);
        const auto keys = table.query([](const Row& row) { return row.id >= 2ULL; }).offset(1).limit(2);
        AKK_TEST_CHECK((keys.primaryKeys().toVector() == std::vector<uint64_t>{3, 4}));
        AKK_TEST_CHECK(keys.count() == 2 && keys.any() && !keys.offset(2).any());
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(keys.explain().find("covering_terminals=primaryKeys,count,any") != std::string::npos);
#endif
        auto cursor = members.begin();
        AKK_TEST_CHECK(cursor != members.end() && (*cursor).id == 1);
        writer.put({2, "JP", 30, {"news"}, {2}});
        writer.remove(4);
        ++cursor;
        AKK_TEST_CHECK(cursor != members.end() && (*cursor).id == 2);
        ++cursor;
        AKK_TEST_CHECK(cursor != members.end() && (*cursor).id == 4);
        ++cursor;
        AKK_TEST_CHECK(cursor == members.end());
        AKK_TEST_CHECK((range.primaryKeys().toVector() == std::vector<uint64_t>{1, 2}));
        AKK_TEST_CHECK((members.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        const auto originalRowId = writer.rowIdOf(1);
        writer.updatePrimaryKey(1, {6, "JP", 22, {"staff"}, {6}});
        AKK_TEST_CHECK(originalRowId && writer.primaryKeyOf(*originalRowId) == 6);
        AKK_TEST_CHECK((members.primaryKeys().toVector() == std::vector<uint64_t>{6}));
        bool rejected = false;
        try { writer.put({6, "CA", 30, {std::string(70'000, 'x')}, {7}}); }
        catch (const std::exception&) { rejected = true; }
        AKK_TEST_CHECK(rejected && (members.primaryKeys().toVector() == std::vector<uint64_t>{6}));
        table.collectionIndexed<&Row::tags>();
        auto unindexed = db->table<&Row::id>("advanced_query_indexes");
        unindexed.put({6, "CA", 30, {}, {6}});
        table.collectionIndexed<&Row::tags>();
        AKK_TEST_CHECK(members.primaryKeys().toVector().empty());
        AKK_TEST_CHECK(members.explain().starts_with("access=table_scan"));
    }

    void checkAutomaticCollectionIndex() {
        struct Row { uint64_t id; std::vector<std::string> tags; std::vector<int> scores; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("automatic_collection_index");
        auto writer = db->table<&Row::id>("automatic_collection_index");
        table.collectionIndexed<&Row::tags>().collectionIndexed<&Row::scores>();
        writer.collectionIndexed<&Row::tags>().collectionIndexed<&Row::scores>();
        const std::string binary{"admin\0tag", 9};
        writer.put({1, {}, {}});
        writer.put({2, {"admin", "admin", binary}, {80, 82, 82, 100}});
        writer.put({3, {"other"}, {79, 100}});
        writer.put({4, {binary}, {-1, 89}});
        int threshold = 80;
        const auto admins = table.query([](const Row& row) {
            return std::ranges::any_of(row.tags, [](const auto& tag) { return tag == "admin"; });
        });
        const auto binaryTags = table.query([binary](const Row& row) {
            return std::ranges::find(row.tags, binary) != row.tags.end();
        });
        const auto ownedTarget = table.query([binary](const Row& row) {
            return std::ranges::any_of(row.tags, [&binary](const auto& tag) { return tag == binary; });
        });
        const auto high = table.query([threshold](const Row& row) {
            return std::ranges::any_of(row.scores, [threshold](int score) { return score >= threshold; });
        });
        const auto interval = table.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return score >= 80 && score < 90; });
        });
        const auto separate = table.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return score >= 80; }) &&
                std::ranges::any_of(row.scores, [](int score) { return score < 90; });
        });
        const auto converted = table.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return score >= 90U; });
        });
        auto live = 89;
        const auto byReference = table.query([&live](const Row& row) {
            return std::ranges::any_of(row.scores, [&live](int score) { return score == live; });
        });
        live = 79;
        const auto none = table.query([](const Row& row) {
            return std::ranges::none_of(row.scores, [](int score) { return score >= 80; });
        });
#ifdef __cpp_lib_ranges_contains
        const auto contains = table.query([](const Row& row) { return std::ranges::contains(row.scores, 82); });
        AKK_TEST_CHECK((contains.primaryKeys().toVector() == std::vector<uint64_t>{2}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(contains.explain().starts_with("access=collection_index"));
#endif
#endif
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(admins.explain().starts_with("access=collection_index"));
        AKK_TEST_CHECK(binaryTags.explain().starts_with("access=collection_index"));
        AKK_TEST_CHECK(ownedTarget.explain().starts_with("access=collection_index"));
        AKK_TEST_CHECK(high.explainAnalyze().find("actual_access=collection_index") != std::string::npos);
        AKK_TEST_CHECK(interval.explain().starts_with("access=collection_index"));
        AKK_TEST_CHECK(interval.explainAnalyze().find("index_entries_read=3\n") != std::string::npos);
        AKK_TEST_CHECK(high.keyBufferBudget(0).explainAnalyze().find("actual_access=table_scan") != std::string::npos);
#endif
        AKK_TEST_CHECK((admins.primaryKeys().toVector() == std::vector<uint64_t>{2}));
        AKK_TEST_CHECK((binaryTags.primaryKeys().toVector() == std::vector<uint64_t>{2, 4}));
        AKK_TEST_CHECK(ownedTarget.primaryKeys().toVector() == binaryTags.primaryKeys().toVector());
        AKK_TEST_CHECK((high.erase().primaryKeys().toVector() == std::vector<uint64_t>{2, 3, 4}));
        AKK_TEST_CHECK(high.primaryKeys().toVector() == high.keyBufferBudget(0).primaryKeys().toVector());
        AKK_TEST_CHECK((interval.primaryKeys().toVector() == std::vector<uint64_t>{2, 4}));
        AKK_TEST_CHECK((separate.primaryKeys().toVector() == std::vector<uint64_t>{2, 3, 4}));
        const auto beforeGuard = table.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return (score < 80 ? throw score : true) && score >= 80; });
        });
        const auto afterGuard = table.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return score >= 80 && (score == 80 ? throw score : true); });
        });
        const auto firstThrown = [](const auto& query) {
            try { (void)query.count(); }
            catch (int score) { return score; }
            return 0;
        };
        AKK_TEST_CHECK(firstThrown(beforeGuard) == 79 && firstThrown(afterGuard) == 80);
        AKK_TEST_CHECK(beforeGuard.explain().starts_with("access=table_scan"));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(afterGuard.explain().starts_with("access=collection_index"));
#endif
        AKK_TEST_CHECK((converted.primaryKeys().toVector() == std::vector<uint64_t>{2, 3, 4}));
        AKK_TEST_CHECK((byReference.primaryKeys().toVector() == std::vector<uint64_t>{3}));
        AKK_TEST_CHECK((none.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        AKK_TEST_CHECK(converted.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(byReference.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(none.explain().starts_with("access=table_scan"));
        auto cursor = high.begin();
        AKK_TEST_CHECK(cursor != high.end() && (*cursor).id == 2);
        writer.updatePrimaryKey(3, {5, {"admin"}, {110}});
        ++cursor;
        AKK_TEST_CHECK(cursor != high.end() && (*cursor).id == 3);
        AKK_TEST_CHECK((high.primaryKeys().toVector() == std::vector<uint64_t>{2, 4, 5}));
        auto unindexed = db->table<&Row::id>("automatic_collection_index");
        unindexed.put({5, {}, {}});
        AKK_TEST_CHECK(high.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK((high.primaryKeys().toVector() == std::vector<uint64_t>{2, 4}));

        auto sampled = db->table<&Row::id>("sampled_collection_index");
        sampled.collectionIndexed<&Row::scores>();
        for (uint64_t id = 1; id < 128; ++id) { sampled.put({id, {}, {0}}); }
        sampled.put({128, {}, {90, 91, 92, 92}});
        sampled.analyzeQueryStatistics();
        const auto rare = sampled.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return score >= 90; });
        });
        AKK_TEST_CHECK((rare.primaryKeys().toVector() == std::vector<uint64_t>{128}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        const auto plan = rare.explain();
        AKK_TEST_CHECK(plan.starts_with("access=collection_index"));
        AKK_TEST_CHECK(plan.find("estimated_candidates=1.000000") != std::string::npos);
        AKK_TEST_CHECK(plan.find("estimated_index_entries=3.000000") != std::string::npos);
#endif
    }

    void checkNestedCollectionIndex() {
        struct Order { int price; std::string region; };
        struct Row { uint64_t id; std::vector<Order> orders; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto reader = db->table<&Row::id>("nested_collection_index");
        auto writer = db->table<&Row::id>("nested_collection_index");
        reader.collectionIndexed<&Row::orders, &Order::price>().collectionIndexed<&Row::orders, &Order::region>();
        writer.collectionIndexed<&Row::orders, &Order::price>().collectionIndexed<&Row::orders, &Order::region>();
        writer.put({1, {{100, "EU"}, {5, "JP"}}});
        writer.put({2, {{90, "JP"}, {90, "JP"}}});
        writer.put({3, {}});
        writer.put({4, {{-10, std::string{"JP\0", 3}}}});
        const auto query = reader.query([](const Row& row) {
            return std::ranges::any_of(row.orders, [](const Order& order) {
                return order.price >= 80 && order.region == "JP";
            });
        });
        const auto region = reader.query([](const Row& row) {
            return std::ranges::any_of(row.orders, [](const auto& order) { return order.region == "JP"; });
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explainAnalyze().find("actual_access=collection_index") != std::string::npos);
        AKK_TEST_CHECK(query.explain().find("index=collection-index:orders.price") != std::string::npos);
        AKK_TEST_CHECK(region.explain().find("index=collection-index:orders.region") != std::string::npos);
#endif
        AKK_TEST_CHECK((query.primaryKeys().toVector() == std::vector<uint64_t>{2}));
        AKK_TEST_CHECK((region.primaryKeys().toVector() == std::vector<uint64_t>{1, 2}));
        const auto explicitRegion = reader.queryElement<&Row::orders, &Order::region>("JP");
        AKK_TEST_CHECK(explicitRegion.count() == 2 && explicitRegion.any());
        AKK_TEST_CHECK(explicitRegion.primaryKeys().toVector() == region.primaryKeys().toVector());
        AKK_TEST_CHECK(query.keyBufferBudget(0).primaryKeys().toVector() == query.primaryKeys().toVector());
        auto cursor = region.begin();
        AKK_TEST_CHECK(cursor != region.end() && (*cursor).id == 1);
        writer.updatePrimaryKey(2, {5, {{99, "JP"}}});
        ++cursor;
        AKK_TEST_CHECK(cursor != region.end() && (*cursor).id == 2);
        AKK_TEST_CHECK((query.primaryKeys().toVector() == std::vector<uint64_t>{5}));
        auto unindexed = db->table<&Row::id>("nested_collection_index");
        unindexed.put({5, {}});
        AKK_TEST_CHECK(query.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(!query.any());
        AKK_TEST_CHECK((explicitRegion.primaryKeys().toVector() == std::vector<uint64_t>{1}));
    }

    void checkCompositePrefixes() {
        struct Row { uint64_t id; std::string country; int rank; std::string label; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("composite_query_prefixes");
        table.indexed<&Row::country, &Row::rank, &Row::label>();
        table.put({1, "JP", 7, std::string{"A\0b", 3}});
        table.put({2, "JP", -5, ""});
        table.put({3, "JP", 1, "Z"});
        table.put({4, std::string{"JP\0", 3}, 1, ""});
        table.put({5, "DE", 7, "F"});
        const auto prefix = table.query([](const Row& row) { return row.country == "JP"; });
        const auto range = table.query([](const Row& row) { return row.country == "JP" && row.rank >= 0 && row.rank < 7; });
        const auto stringPrefix = table.query([](const Row& row) { return row.country.starts_with("JP"); });
        const auto finalPrefix = table.query([](const Row& row) {
            return row.country == "JP" && row.rank == 7 && row.label.starts_with("A");
        });
        const auto conflict = table.query([](const Row& row) { return row.country == "JP" && row.rank > 7 && row.rank < 7; });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(prefix.explainAnalyze().find("actual_access=composite_index") != std::string::npos);
        AKK_TEST_CHECK(range.explain().starts_with("access=composite_index"));
        AKK_TEST_CHECK(stringPrefix.explain().starts_with("access=composite_index"));
        AKK_TEST_CHECK(finalPrefix.explain().starts_with("access=composite_index"));
        AKK_TEST_CHECK(conflict.explain().starts_with("access=empty"));
#endif
        AKK_TEST_CHECK((prefix.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 3}));
        AKK_TEST_CHECK(prefix.primaryKeys().toVector() == prefix.keyBufferBudget(0).primaryKeys().toVector());
        AKK_TEST_CHECK((range.primaryKeys().toVector() == std::vector<uint64_t>{3}));
        AKK_TEST_CHECK((stringPrefix.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 3, 4}));
        AKK_TEST_CHECK((finalPrefix.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        AKK_TEST_CHECK(!conflict.any());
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

    void checkConcurrentQueryTraversals() {
        struct Row { uint64_t id; unsigned age; std::vector<unsigned> scores; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto reader = db->table<&Row::id>("parallel_query_traversals");
        auto writer = db->table<&Row::id>("parallel_query_traversals");
        reader.indexed<&Row::age>().collectionIndexed<&Row::scores>();
        writer.indexed<&Row::age>().collectionIndexed<&Row::scores>();
        writer.put({1, 20, {20, 20}});
        writer.put({2, 30, {50}});
        const auto typed = reader.query([](const Row& row) {
            return std::ranges::any_of(row.scores, [](unsigned score) { return score == 20U; });
        });
        const auto erased = typed.erase();
        const auto secondary = reader.query([](const Row& row) { return row.age == 20U; });
        const auto secondaryErased = secondary.erase();
        std::latch entered{4}, updated{1};
        std::vector<std::future<void>> readers;
        for (int index = 0; index < 4; ++index) {
            readers.emplace_back(std::async(std::launch::async, [&, index] {
                const auto visit = [&](const auto& query) {
                    auto cursor = [&] {
                        try { return query.begin(); }
                        catch (...) { entered.count_down(); throw; }
                    }();
                    entered.count_down();
                    updated.wait();
                    AKK_TEST_CHECK(cursor != query.end() && (*cursor).id == 1);
                    ++cursor;
                    AKK_TEST_CHECK(cursor == query.end() && query.count() == 0);
                };
                switch (index) {
                    case 0: visit(typed); break;
                    case 1: visit(erased); break;
                    case 2: visit(secondary); break;
                    case 3: visit(secondaryErased); break;
                }
            }));
        }
        entered.wait();
        try { writer.put({1, 30, {40}}); }
        catch (...) { updated.count_down(); throw; }
        updated.count_down();
        for (auto& thread : readers) { thread.get(); }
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

    void checkScalarCacheMaterialization() {
        struct Fields { long lower; unsigned long upper; char16_t symbol; double zero; };
        struct Row { uint64_t id; Fields fields; Payload payload; std::vector<long> numbers; };
        using akkaradb::query::detail::makeAotPredicate;
        constexpr auto minimum = std::numeric_limits<long>::min();
        constexpr auto maximum = std::numeric_limits<unsigned long>::max();
        const Row input{1, {minimum, maximum, u'東', -0.0}, {17}, {minimum, 0, 7}};
        const auto bytes = akkaradb::binpack::BinPack::encode(input);
        const akkaradb::query::detail::RawRecord<Row> raw{bytes};
        AKK_TEST_CHECK(raw.nested<1>().cachedField<0>() == minimum);
        AKK_TEST_CHECK(raw.nested<1>().cachedField<1>() == maximum);
        AKK_TEST_CHECK(raw.nested<1>().cachedField<2>() == input.fields.symbol);
        AKK_TEST_CHECK(std::signbit(raw.nested<1>().cachedField<3>()));
        Payload::reads = 0;
        AKK_TEST_CHECK(raw.cachedField<2>().number == 17);
        const auto& cachedNumbers = raw.cachedField<3>();
        const auto decoded = raw.decode();
        AKK_TEST_CHECK(decoded.fields.lower == minimum && decoded.fields.upper == maximum);
        AKK_TEST_CHECK(decoded.fields.symbol == input.fields.symbol && std::signbit(decoded.fields.zero));
        AKK_TEST_CHECK(decoded.payload.number == 17 && Payload::reads == 2);
        AKK_TEST_CHECK(decoded.numbers == cachedNumbers && decoded.numbers.data() != cachedNumbers.data());

        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_scalar_cache_materialization");
        table.put(input);
        const auto rawFilter = table.query(makeAotPredicate<Row>([](const auto& row) {
            const auto value = akkaradb::query::detail::makeAotField<1, 0>(row,
                [](const Row& decodedRow) -> const long& { return decodedRow.fields.lower; });
            return value.get() == minimum;
        }));
        const auto decodedFilter = [](const Row& row) {
            return row.fields.upper == maximum && std::signbit(row.fields.zero) && row.payload.number == 17;
        };
        Payload::reads = 0;
        const auto result = rawFilter.where(decodedFilter).first();
        AKK_TEST_CHECK(result && result->value.fields.lower == minimum && Payload::reads == 1);
    }

    void checkDifferential() {
        using namespace akkaradb::query::detail;
        using Scalar = decltype(makeIndexBound<&Record::age, IndexOp::greaterEqual>(0U));
        using Collection = decltype(makeCollectionIndexBound<&LibraryRecord::scores, IndexOp::less, nullptr, 2>(0));
        static_assert(Scalar::member == &Record::age && Scalar::op == IndexOp::greaterEqual);
        static_assert(std::same_as<decltype(Scalar::value), unsigned>);
        static_assert(Collection::collection == &LibraryRecord::scores && Collection::op == IndexOp::less && Collection::quantifier == 2);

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

        const auto broad = table.query([lower = 0U](const Record& row) { return row.age >= lower; });
        const auto lookup = [&](unsigned wanted) {
            return table.query([wanted](const Record& row) { return row.age == wanted; });
        };
        const auto narrow = lookup(20U);
        const auto absent = lookup(37U);
        AKK_TEST_CHECK(narrow.explain().find("statistics=unavailable") != std::string::npos);
        table.analyzeQueryStatistics();
        AKK_TEST_CHECK(narrow.explain().find("statistics=sampled") != std::string::npos);
        AKK_TEST_CHECK(narrow.count() == static_cast<size_t>(std::ranges::count(records, 20U, &Record::age)));
        AKK_TEST_CHECK(!absent.any());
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
        const auto typeSensitiveGeneric = table.query([](const auto& row) {
            return std::is_same_v<decltype(row), const LibraryRecord&> &&
                row.level.has_value() && ScoreFloor{4} <= scoreOverload(row.level.value()) &&
                std::ranges::any_of(row.scores, [](const auto& value) { return value >= 4; });
        });
        const auto nested = table.query([](const LibraryRecord& row) {
            return row.level.has_value() && std::ranges::any_of(row.scores, [&row](int value) {
                return ScoreFloor{scoreOverload(row.level.value())} <= value;
            });
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(typed.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(generic.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(typeSensitiveGeneric.explain().find("predicate=aot_decoded") != std::string::npos);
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
        checkIds(typeSensitiveGeneric);
        checkIds(nested);

        const auto lateGuard = table.query([](const LibraryRecord& row) { return row.level.value() >= 4; })
            .where([](const LibraryRecord& row) { return row.id == 2; });
        const auto earlyGuard = table.query([](const LibraryRecord& row) { return row.id == 2; })
            .where([](const LibraryRecord& row) { return row.level.value() >= 4; });
        const auto earlyReturnGuard = table.query([id = uint64_t{2}](const LibraryRecord& row) {
            if (row.id != id) { return false; }
            const auto level = row.level.value();
            return level >= 4;
        });
        const auto lateReturnGuard = table.query([](const LibraryRecord& row) {
            const auto level = row.level.value();
            if (row.id != 2) { return false; }
            return level >= 4;
        });
        AKK_TEST_CHECK(lateGuard.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(lateReturnGuard.explain().starts_with("access=table_scan"));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(earlyGuard.explain().starts_with("access=primary_key_lookup"));
        AKK_TEST_CHECK(earlyReturnGuard.explain().starts_with("access=primary_key_lookup"));
#endif
        AKK_TEST_CHECK(earlyGuard.count() == 1 && earlyGuard.erase().count() == 1);
        AKK_TEST_CHECK(earlyReturnGuard.count() == 1 && earlyReturnGuard.erase().count() == 1);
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
        AKK_TEST_CHECK(throws([&] { (void)lateReturnGuard.count(); }));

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

    void checkLibraryViewsAndProjections() {
        enum class Band : unsigned { low, middle, high };
        struct Score { int points; };
        struct Row { uint64_t id; std::vector<int> samples; std::vector<Score> scores; std::vector<Band> bands; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_library_views");
        table.put({1, {1, 4, 6}, {{70}, {95}}, {Band::high, Band::middle}});
        table.put({2, {3, 9}, {{70}}, {Band::middle, Band::high}});
        table.put({3, {}, {{95}}, {}});
        table.put({4, {10, 5}, {{90}}, {Band::low, Band::middle}});
        const auto checked = table.query([](const Row& row) {
            const auto tail = row.samples | std::views::drop(1) | std::views::reverse;
            if (const auto matches = std::ranges::count_if(tail, [](int n) { return n >= 4; }); matches > 0) {
                return row.id != 0;
            }
            return false;
        }).where([](const Row& row) {
            return std::ranges::any_of(row.scores, [](int score) { return score >= 90; }, &Score::points);
        });
        const auto reference = [](const Row& row) {
            return std::ranges::any_of(row.samples | std::views::drop(1), [](int n) { return n >= 4; }) &&
                std::ranges::any_of(row.scores, [](const Score& score) { return score.points >= 90; });
        };
        const auto expected = table.query(reference).primaryKeys().toVector();
        AKK_TEST_CHECK((expected == std::vector<uint64_t>{1, 4}));
        AKK_TEST_CHECK(checked.primaryKeys().toVector() == expected);
        AKK_TEST_CHECK(checked.erase().primaryKeys().toVector() == expected);
        const auto byLoop = table.query([](const Row& row) {
            bool matches = false;
            bool first = true;
            for (const int n : row.samples) {
                if (first) { first = false; continue; }
                if (n >= 4) { matches = true; break; }
            }
            return matches;
        });
        AKK_TEST_CHECK((byLoop.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 4}));
        const auto byBand = table.query([](const Row& row) {
            constexpr std::array order{Band::low, Band::middle};
            return std::ranges::equal(row.bands, order, [](Band left, Band right) {
                return static_cast<unsigned>(left) % 2 == static_cast<unsigned>(right) % 2;
            });
        });
        AKK_TEST_CHECK((byBand.primaryKeys().toVector() == std::vector<uint64_t>{1, 4}));
    }

    constexpr uint64_t lastExactlyRepresentableConsecutiveInteger = uint64_t{1} << 53;

    bool passesParityResidual(uint64_t id, uint64_t wide, uint8_t byte, double real, const std::optional<int>& level) {
        if (wide <= lastExactlyRepresentableConsecutiveInteger || byte + 1 != 256 ||
            !(std::signbit(real) || std::isnan(real) || std::isinf(real))) { return false; }
        if (!level.has_value()) { throw id; }
        return ScoreFloor{4} <= scoreOverload(level.value());
    }

    void checkEvaluationPathParity() {
        struct Row { uint64_t id; unsigned bucket; uint64_t wide; uint8_t byte; double real; std::optional<int> level; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto indexed = db->table<&Row::id>("query_path_parity_indexed");
        auto scan = db->table<&Row::id>("query_path_parity_scan");
        indexed.indexed<&Row::bucket>();
        constexpr auto boundary = lastExactlyRepresentableConsecutiveInteger;
        const std::array records{
            Row{1, 3, boundary + 1, 255, -0.0, {}},
            Row{2, 7, boundary + 1, 255, -0.0, 4},
            Row{3, 7, boundary, 255, -0.0, {}},
            Row{4, 7, UINT64_MAX, 255, std::numeric_limits<double>::quiet_NaN(), 8},
            Row{5, 7, boundary + 1, 255, std::numeric_limits<double>::infinity(), {}},
            Row{6, 7, boundary + 1, 255, 0.0, {}},
        };
        for (const auto& row : records) {
            indexed.put(row);
            scan.put(row);
        }

        const auto reference = [](const Row& row) {
            return row.bucket == 7U && passesParityResidual(row.id, row.wide, row.byte, row.real, row.level);
        };
        const auto query = [](decltype(indexed)& table, unsigned bucket) {
            return table.query([bucket](const Row& row) {
                return row.bucket == bucket && passesParityResidual(row.id, row.wide, row.byte, row.real, row.level);
            });
        };
        const auto decoded = scan.query(reference);
        const auto raw = query(scan, 7U);
        const auto byIndex = query(indexed, 7U);
        AKK_TEST_CHECK(decoded.explain().find("predicate=aot_decoded") != std::string::npos);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(raw.explain().starts_with("access=table_scan\npredicate=aot_raw"));
        AKK_TEST_CHECK(byIndex.explain().starts_with("access=secondary_index\npredicate=aot_raw"));
#endif

        std::vector<uint64_t> expected;
        for (const auto& row : records) {
            if (reference(row)) { expected.push_back(row.id); }
            if (expected.size() == 2) { break; }
        }
        AKK_TEST_CHECK((expected == std::vector<uint64_t>{2, 4}));
        const auto check = [&](const auto& view) {
            AKK_TEST_CHECK(view.limit(2).primaryKeys().toVector() == expected);
            AKK_TEST_CHECK((view.offset(1).limit(1).primaryKeys().toVector() == std::vector<uint64_t>{4}));
        };
        check(decoded);
        check(raw);
        check(byIndex);
        check(byIndex.erase());

        const auto firstFailure = [](auto&& run) -> std::optional<uint64_t> {
            try { run(); }
            catch (uint64_t id) { return id; }
            return std::nullopt;
        };
        const auto expectedFailure = firstFailure([&] { for (const auto& row : records) { (void)reference(row); } });
        AKK_TEST_CHECK(expectedFailure == 5);
        AKK_TEST_CHECK(firstFailure([&] { (void)decoded.count(); }) == expectedFailure);
        AKK_TEST_CHECK(firstFailure([&] { (void)raw.count(); }) == expectedFailure);
        AKK_TEST_CHECK(firstFailure([&] { (void)byIndex.count(); }) == expectedFailure);
        AKK_TEST_CHECK(firstFailure([&] { (void)byIndex.erase().count(); }) == expectedFailure);

        const auto lateGuard = indexed.query([](const Row& row) {
            return passesParityResidual(row.id, row.wide, row.byte, row.real, row.level);
        }).where([](const Row& row) { return row.bucket == 7U; });
        AKK_TEST_CHECK(lateGuard.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK(firstFailure([&] { (void)lateGuard.count(); }) == 1);

        unsigned selectedBucket = 3;
        const auto live = indexed.query([&selectedBucket](const Row& row) {
            return row.bucket == selectedBucket && row.wide > (uint64_t{1} << 53);
        });
        AKK_TEST_CHECK(live.explain().starts_with("access=table_scan"));
        AKK_TEST_CHECK((live.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        selectedBucket = 7;
        AKK_TEST_CHECK((live.primaryKeys().toVector() == std::vector<uint64_t>{2, 4, 5, 6}));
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
        const auto query = table.query([](const Row& row) {
            return row.values.size() == 2 && row.values[1] == 2 && row.level.has_value() &&
                std::ranges::any_of(row.values, [](uint16_t value) { return value > 1; });
        });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().find("predicate=aot_raw") != std::string::npos);
#endif
        const auto hit = query.first();
        AKK_TEST_CHECK(hit && hit->id == 1 && query.count() == 1);

        const auto mixed = table.query([](const Row& row) noexcept { return row.id > 0; })
            .where([](const Row& row) { return row.values.size() == 2; });
        using Adapter = akkaradb::binpack::TypeAdapter<std::vector<uint16_t>>;
        Adapter::reads = 0;
        AKK_TEST_CHECK(mixed.count() == 2 && Adapter::reads == 3);

        struct AddressRow { uint64_t id; CustomAddress address; };
        auto addresses = db->table<&AddressRow::id>("query_custom_nested");
        addresses.put({1, {"Kyoto"}});
        addresses.put({2, {"Tokyo"}});
        const auto customNested = addresses.query([](const AddressRow& row) { return row.address.city.starts_with("T"); });
        AKK_TEST_CHECK(customNested.count() == 1 && customNested.first()->id == 2);

        struct RatingRow {
            uint64_t id;
            CompactRating scalar;
            std::vector<CompactRating> compact;
            std::array<CompactRating, 2> fixed;
            std::optional<CompactRating> level;
            std::vector<TextRating> text;
        };
        static_assert(akkaradb::query::detail::queryWireWidth<CompactRating> == 1);
        static_assert(akkaradb::query::detail::queryWireWidth<TextRating> == 0);
        auto ratings = db->table<&RatingRow::id>("query_custom_enum");
        ratings.put({1, CompactRating::high, {CompactRating::high, CompactRating::low, CompactRating::low},
            {CompactRating::low, CompactRating::high}, CompactRating::high, {TextRating::high, TextRating::low}});
        const auto ratingMatch = ratings.query([](const RatingRow& row) {
            return std::ranges::any_of(row.compact, [](CompactRating value) { return value == CompactRating::high; }) &&
                !std::ranges::all_of(row.fixed, [](CompactRating value) { return value != CompactRating::high; }) &&
                row.level.has_value() && row.scalar == CompactRating::high &&
                std::ranges::any_of(row.text, [](TextRating value) { return value == TextRating::low; });
        });
        akkaradb::binpack::TypeAdapter<CompactRating>::reads = 0;
        AKK_TEST_CHECK(ratingMatch.count() == 1);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(ratingMatch.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(akkaradb::binpack::TypeAdapter<CompactRating>::reads == 4);
#else
        AKK_TEST_CHECK(akkaradb::binpack::TypeAdapter<CompactRating>::reads == 7);
#endif

        struct CheckedRow { std::optional<CheckedRating> level; std::vector<CheckedRating> values; };
        auto bytes = akkaradb::binpack::BinPack::encode(CheckedRow{CheckedRating::only, {CheckedRating::only}});
        const akkaradb::query::detail::RawRecord<CheckedRow> raw{bytes};
        bytes[static_cast<size_t>(raw.fieldBytes<0>().data() - bytes.data()) + 1] = 0;
        bytes[static_cast<size_t>(raw.fieldBytes<1>().data() - bytes.data()) + 4] = 0;
        const auto rejects = [](const auto& read) {
            try { read(); }
            catch (const std::runtime_error&) { return true; }
            return false;
        };
        AKK_TEST_CHECK(rejects([&] { (void)akkaradb::query::detail::LazyField<0, CheckedRow>{raw}.has_value(); }));
        AKK_TEST_CHECK(rejects([&] { (void)akkaradb::query::detail::LazyField<1, CheckedRow>{raw}.size(); }));
    }

    enum class Rating : int16_t { low = -3, high = 8 };
    struct Location { std::string town; Payload extra; };
    struct Profile { Location location; bool enabled; };
    struct RangeRow {
        uint64_t id;
        Profile profile;
        std::vector<int> values;
        std::array<unsigned, 3> fixed;
        std::vector<Rating> ratings;
    };

    void checkStageTwoEvaluation() {
        using akkaradb::query::detail::BinPackRangeView;
        static_assert(std::ranges::view<BinPackRangeView<int>> && std::ranges::random_access_range<BinPackRangeView<int>>);
        static_assert(std::ranges::sized_range<BinPackRangeView<int>> && std::ranges::common_range<BinPackRangeView<int>>);
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&RangeRow::id>("query_lazy_collection");
        const std::array rows{
            RangeRow{1, {{std::string{"a\0bc", 4}, {1}}, true}, {-4, 7, 3, 20}, {0, 5, 6}, {Rating::low, Rating::high}},
            RangeRow{2, {{"abc", {2}}, true}, {}, {0, 5, 6}, {}},
            RangeRow{3, {{std::string{"a\0bc", 4}, {3}}, false}, {8, 9}, {0, 5, 6}, {Rating::high}},
            RangeRow{4, {{"alpha", {4}}, true}, {-1, 3}, {0, 5, 6}, {Rating::low}},
        };
        for (const auto& row : rows) { table.put(row); }
        // Character-count overloads use an explicit string_view to compare embedded NULs.
        const auto matches = [](const RangeRow& row) {
            return row.profile.enabled && row.profile.location.town.substr(1, 2) == std::string_view{"\0b", 2} &&
                !row.values.empty() && row.values[1] == 7 && row.fixed[1] == 5 &&
                std::ranges::any_of(row.values | std::views::drop(1) | std::views::filter([](int value) { return value > 0; }) |
                    std::views::transform([](int value) { return value * 2; }) | std::views::take(2),
                    [](int value) { return value >= 14; }) &&
                std::ranges::all_of(row.ratings | std::views::reverse | std::views::take(1),
                    [](Rating rating) { return rating == Rating::high; });
        };
        const auto query = table.query([](const RangeRow& row) {
            return row.profile.enabled && row.profile.location.town.substr(1, 2).compare(0, 2, "\0b", 2) == 0 &&
                !row.values.empty() && row.values[1] == 7 && row.fixed[1] == 5 &&
                std::ranges::any_of(row.values | std::views::drop(1) | std::views::filter([](int value) { return value > 0; }) |
                    std::views::transform([](int value) { return value * 2; }) | std::views::take(2),
                    [](int value) { return value >= 14; }) &&
                std::ranges::all_of(row.ratings | std::views::reverse | std::views::take(1),
                    [](Rating rating) { return rating == Rating::high; });
        }).where([](const RangeRow& row) {
            return row.profile.location.town != "unrelated" && row.profile.location.town > "a";
        });
        const auto expected = static_cast<size_t>(std::ranges::count_if(rows, matches));
        Payload::reads = 0;
        AKK_TEST_CHECK(expected == 1 && query.count() == expected);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().find("predicate=aot_raw") != std::string::npos);
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
        AKK_TEST_CHECK(query.first()->id == 1);

        const auto materialized = table.query([](const RangeRow& row) {
            return std::ranges::any_of(row.values, [](const int& value) { return value == 20; });
        });
        AKK_TEST_CHECK(materialized.count() == 1);
        const auto boundedPipeline = table.query([](const RangeRow& row) {
            return std::ranges::any_of(std::views::take_while(
                row.values | std::views::drop_while([](int value) { return value < 0; }),
                [](int value) { return value < 20; }), [](int value) { return value == 7; });
        });
        AKK_TEST_CHECK((boundedPipeline.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        const auto found = table.query([](const RangeRow& row) {
            return std::ranges::find(row.values, 20) != row.values.cend();
        });
        AKK_TEST_CHECK(found.count() == 1 && found.first()->id == 1);
        const auto shortCircuit = table.query([](const RangeRow& row) {
            return std::ranges::any_of(row.values, [](int value) {
                return value == 7 || (value == 20 ? throw 20 : false);
            });
        });
        AKK_TEST_CHECK(shortCircuit.count() == 1);
        const auto badSlice = table.query([](const RangeRow& row) {
            return row.profile.location.town.substr(100).starts_with("a");
        });
        bool threw = false;
        try { (void)badSlice.count(); }
        catch (const std::out_of_range&) { threw = true; }
        AKK_TEST_CHECK(threw);

        auto bytes = akkaradb::binpack::BinPack::encode(rows.front());
        const akkaradb::query::detail::RawRecord<RangeRow> raw{bytes};
        const auto numbers = akkaradb::query::detail::LazyField<2, RangeRow>{raw}.range();
        AKK_TEST_CHECK(numbers.size() == 4 && numbers[0] == -4 && numbers[3] == 20);
        bytes[static_cast<size_t>(raw.fieldBytes<2>().data() - bytes.data())] = 8;
        threw = false;
        try { (void)akkaradb::query::detail::LazyField<2, RangeRow>{raw}.range(); }
        catch (const std::runtime_error&) { threw = true; }
        AKK_TEST_CHECK(threw);
    }

    void checkBorrowedStringComparisons() {
        struct Row { uint64_t id; std::string left; std::string right; Payload payload; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_borrowed_string_comparisons");
        const std::string binary{"a\0b", 3};
        table.put({1, binary, binary, {1}});
        table.put({2, "a", binary, {2}});
        table.put({3, std::string(1, static_cast<char>(0x80)), "z", {3}});
        const auto sameField = table.query([binary](const Row& row) {
            return row.left == row.right && row.left == binary;
        });
        const auto literal = table.query([](const Row& row) {
            return "a\0different" == row.left && row.left != row.right;
        });
        const auto ordering = table.query([](const Row& row) {
            return row.right < row.left && row.left >= "z";
        });
        Payload::reads = 0;
        AKK_TEST_CHECK((sameField.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        AKK_TEST_CHECK((literal.primaryKeys().toVector() == std::vector<uint64_t>{2}));
        AKK_TEST_CHECK((ordering.primaryKeys().toVector() == std::vector<uint64_t>{3}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
    }

    void checkNestedStandardFields() {
        struct Row {
            uint64_t id;
            std::pair<int16_t, unsigned> bounds;
            std::tuple<bool, double, unsigned> values;
            std::optional<int32_t> score;
            Payload payload;
        };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_nested_standard_fields");
        table.put({1, {-4, 20}, {true, 3.0, 9}, 17, {1}});
        table.put({2, {-4, 21}, {true, 3.0, 9}, std::nullopt, {2}});
        table.put({3, {5, 20}, {false, 0.0, 5}, 17, {3}});
        const auto matches = table.query([](const Row& row) {
            return row.bounds.first < 0 && std::get<1>(row.bounds) == 20 &&
                std::get<1>(row.values) == 3.0 && std::get<2>(row.values) == 9 &&
                row.score.has_value() && row.score.value() == 17 && *row.score > 0;
        });
        Payload::reads = 0;
        AKK_TEST_CHECK((matches.primaryKeys().toVector() == std::vector<uint64_t>{1}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
        bool missing = false;
        try { (void)table.query([](const Row& row) { return row.score.value() > 0; }).count(); }
        catch (const std::bad_optional_access&) { missing = true; }
        AKK_TEST_CHECK(missing);
    }

    void checkVariableWidthStringRange() {
        struct Row { uint64_t id; std::vector<std::string> tags; };
        using namespace akkaradb::query::detail;
        using View = BinPackStringRangeView<akkaradb::binpack::TypeAdapter<std::string>>;
        static_assert(std::ranges::forward_range<View> && !std::ranges::random_access_range<View>);
        const std::array rows{
            Row{1, {}},
            Row{2, {"admin:early", "other", "last"}},
            Row{3, {"other", "admin:middle", "last"}},
            Row{4, {"other", "first", "admin:late"}},
            Row{5, {"other", std::string{"ad\0min", 6}}},
        };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_string_range");
        for (const auto& row : rows) { table.put(row); }
        const auto query = table.query([](const Row& row) {
            return std::ranges::any_of(row.tags, [](const auto& tag) { return tag.starts_with("admin:"); });
        });
        const auto reference = [](const Row& row) {
            return std::ranges::any_of(row.tags, [](const std::string& tag) { return tag.starts_with("admin:"); });
        };
        AKK_TEST_CHECK(query.primaryKeys().toVector() == table.query(reference).primaryKeys().toVector());
        AKK_TEST_CHECK((query.primaryKeys().toVector() == std::vector<uint64_t>{2, 3, 4}));
        const auto secondOnly = table.query([](const Row& row) {
            return std::ranges::any_of(row.tags | std::views::drop(1) | std::views::take(1),
                [](const auto& tag) { return tag.starts_with("admin:"); });
        });
        AKK_TEST_CHECK((secondOnly.primaryKeys().toVector() == std::vector<uint64_t>{3}));

        auto bytes = akkaradb::binpack::BinPack::encode(rows[1]);
        const RawRecord<Row> raw{bytes};
        const auto payload = raw.fieldBytes<1>();
        const auto nextLength = static_cast<size_t>(payload.data() - bytes.data()) + 4 + 4 + rows[1].tags.front().size();
        std::fill_n(bytes.begin() + nextLength, 4, uint8_t{0xff});
        const auto strings = LazyField<1, Row>{raw}.stringRange();
        const auto first = *strings.begin();
        AKK_TEST_CHECK(first == "admin:early" && first.data() == reinterpret_cast<const char*>(payload.data() + 8));
        AKK_TEST_CHECK(std::ranges::any_of(strings, [](std::string_view tag) { return tag.starts_with("admin:"); }));
        AKK_TEST_CHECK(std::ranges::count_if(strings | std::views::take(1), [](std::string_view) { return true; }) == 1);
        bool invalid = false;
        try { (void)std::ranges::count_if(strings, [](std::string_view) { return true; }); }
        catch (const std::runtime_error&) { invalid = true; }
        AKK_TEST_CHECK(invalid);
    }

    void checkAggregateElementRanges() {
        struct Order { int price; std::string description; };
        struct Row { uint64_t id; std::vector<Order> orders; std::vector<std::vector<int>> nested; };
        using namespace akkaradb::query::detail;
        static_assert(std::ranges::input_range<BinPackElementRangeView<Order>>);
        auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = database->table<&Row::id>("aggregate_collection_query");
        const Row match{1, {{100, "first"}, {1, "last"}}, {{}, {1, 2}}};
        table.put(match);
        table.put({2, {{5, "small"}}, {{}}});
        table.put({3, {}, {}});
        const auto query = table.query([](const Row& row) {
            return std::ranges::any_of(row.orders, [](const Order& order) { return order.price >= 50; }) &&
                std::ranges::any_of(row.nested, [](const auto& items) { return items.size() == 2; });
        });
        AKK_TEST_CHECK((query.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        const auto secondOnly = table.query([](const Row& row) {
            return std::ranges::any_of(std::views::take(row.orders | std::views::drop(1), 1),
                [](const Order& order) { return order.price == 1; });
        });
        AKK_TEST_CHECK((secondOnly.primaryKeys().toVector() == std::vector<uint64_t>{1}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().find("predicate=aot_raw") != std::string::npos);
#endif
        auto bytes = akkaradb::binpack::BinPack::encode(match);
        const RawRecord<Row> raw{bytes};
        const auto data = raw.fieldBytes<1>();
        const auto second = static_cast<size_t>(data.data() - bytes.data()) + 4 +
            akkaradb::binpack::BinPack::encode(match.orders.front()).size();
        bytes[second] ^= 0xff;
        const auto lazy = LazyField<1, Row>{raw}.elementRange();
        AKK_TEST_CHECK(std::ranges::any_of(lazy, [](const Order& order) { return order.price >= 50; }));
        bool invalid = false;
        try { (void)std::ranges::count_if(lazy, [](const Order& order) { return order.price >= 50; }); }
        catch (const std::runtime_error&) { invalid = true; }
        AKK_TEST_CHECK(invalid);

        auto description = data.subspan(4 + 8 + 2 * 4 + sizeof(int));
        std::fill_n(bytes.begin() + (description.data() - bytes.data()), 4, uint8_t{0xff});
        const auto records = LazyField<1, Row>{raw}.elementRecordRange();
        AKK_TEST_CHECK(std::ranges::any_of(records, [](const auto& slice) {
            return withAotElement(slice, [](const auto& order) { return order.template field<0>() >= 50; });
        }));
        invalid = false;
        try { (void)*lazy.begin(); }
        catch (const std::runtime_error&) { invalid = true; }
        AKK_TEST_CHECK(invalid);

        const auto nestedData = raw.fieldBytes<2>();
        const auto secondCount = static_cast<size_t>(nestedData.data() - bytes.data()) + 8;
        std::fill_n(bytes.begin() + secondCount, 4, uint8_t{0xff});
        const auto nested = LazyField<2, Row>{raw}.elementRange();
        AKK_TEST_CHECK(std::ranges::any_of(nested, [](const auto& items) { return items.empty(); }));
        invalid = false;
        try { (void)std::ranges::count_if(nested, [](const auto& items) { return items.empty(); }); }
        catch (const std::runtime_error&) { invalid = true; }
        AKK_TEST_CHECK(invalid);
    }

    void checkArrayElementRanges() {
        struct Item { int score; double rank; };
        struct Row { uint64_t id; std::array<std::string, 2> tags; std::array<Item, 2> items; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_array_ranges");
        table.put({1, {"admin:early", "other"}, {{{10, 0.0}, {90, 1.0}}}});
        table.put({2, {"other", "admin:late"}, {{{10, 0.0}, {90, 1.0}}}});
        table.put({3, {"other", "admin:late"}, {{{90, 0.0}, {10, 1.0}}}});
        const auto matches = table.query([](const Row& row) {
            return std::ranges::any_of(row.tags | std::views::drop(1),
                [](const auto& tag) { return tag.starts_with("admin:"); }) &&
                std::ranges::any_of(row.items | std::views::drop(1),
                    [](const Item& item) { return item.score >= 90 && item.rank == 1.0; });
        });
        AKK_TEST_CHECK((matches.primaryKeys().toVector() == std::vector<uint64_t>{2}));
    }

    void checkRecursiveAggregateRanges() {
        struct Product { int price; std::string name; };
        struct Order { int total; Product selected; std::vector<Product> products; };
        struct Row { uint64_t id; std::vector<Order> orders; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("recursive_aggregate_query");
        table.put({1, {{101, {10, "A"}, {{1, "X"}, {135, "Y"}}}}});
        table.put({2, {{99, {10, "A"}, {{135, "Y"}}}, {101, {10, "B"}, {{135, "Y"}}}}});
        table.put({3, {{101, {10, "A"}, {}}}});
        table.put({4, {}});
        int limit = 100;
        const auto reference = [limit](const Row& row) {
            return std::ranges::any_of(row.orders, [limit](const Order& order) {
                return order.total >= limit && order.selected.name.starts_with("A") &&
                    std::ranges::any_of(order.products, [limit](const auto& product) { return product.price >= limit; });
            });
        };
        const auto rewritten = table.query([limit](const Row& row) {
            return std::ranges::any_of(row.orders, [limit](const Order& order) {
                return order.total >= limit && order.selected.name.starts_with("A") &&
                    std::ranges::any_of(order.products, [limit](const auto& product) { return product.price >= limit; });
            });
        });
        AKK_TEST_CHECK((rewritten.primaryKeys().toVector() == std::vector<uint64_t>{1}));
        AKK_TEST_CHECK(rewritten.erase().primaryKeys().toVector() == table.query(reference).primaryKeys().toVector());
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(rewritten.explain().find("predicate=aot_raw") != std::string::npos);
#endif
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

namespace {
    namespace overloadRegression {
        bool positive(long value) { return value > 0; }
        [[maybe_unused]] bool positive(int&&) { return false; }
        [[maybe_unused]] bool operator==(std::string_view, const char*) { return false; }

        void check() {
            struct Row { uint64_t id; std::vector<int> scores; std::string name; };
            auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
            auto table = database->table<&Row::id>("query_overload_resolution");
            table.indexed<&Row::name>();
            table.put({1, {7}, "yes"});
            table.put({2, {-7}, "no"});
            const auto element = table.query([](const Row& row) { return positive(row.scores[0]); });
            const auto string = table.query([](const Row& row) { return row.name == "yes"; });
            bool enabled = true;
            const auto scanned = table.query([&enabled](const Row& row) { return enabled && row.name == "yes"; });
            AKK_TEST_CHECK(element.count() == 1 && element.first()->id == 1);
            AKK_TEST_CHECK(string.count() == 1 && string.first()->id == 1);
            AKK_TEST_CHECK(scanned.count() == 1 && scanned.first()->id == 1);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
            AKK_TEST_CHECK(element.explain().find("predicate=aot_raw") != std::string::npos);
            AKK_TEST_CHECK(string.explain().starts_with("access=secondary_index"));
            AKK_TEST_CHECK(scanned.explain().starts_with("access=table_scan"));
#endif
            enabled = false;
            AKK_TEST_CHECK(scanned.count() == 0);
        }
    }

    void checkRawOrdering() {
        struct Row { uint64_t id; int score; std::string name; Payload payload; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("raw_ordering");
        table.put({1, 8, "b", {1}});
        table.put({2, 8, "a", {2}});
        table.put({3, 10, "a", {3}});
        table.put({4, 8, "a", {4}});
        const auto query = table.query()
            .orderBy([](const Row& row) { return row.score; }, std::greater<>{})
            .thenBy([](const Row& row) { return row.name; }).offset(1).limit(2);
        Payload::reads = 0;
        const auto ids = query.select([](const Row& row) { return row.id; }).toVector();
        AKK_TEST_CHECK((ids == std::vector<uint64_t>{2, 4}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 2);
#endif
        Payload::reads = 0;
        const auto top = table.query().topK(1, [](const Row& row) { return row.score; }, std::greater<>{}).first();
        AKK_TEST_CHECK(top && top->id == 3);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 1);
#endif
        const auto groups = table.query().groupBy([](const Row& row) { return row.score; }).toVector();
        AKK_TEST_CHECK(groups.size() == 2 && groups[0].first == 8 && groups[0].second.size() == 3 &&
            groups[1].first == 10 && groups[1].second.front().id == 3);
        const auto totals = table.query().groupReduce([](const Row& row) { return row.score; }, 0U,
            [](unsigned& total, const Row& row) { total += row.payload.number; }).toVector();
        AKK_TEST_CHECK((totals == std::vector<std::pair<int, unsigned>>{{8, 7}, {10, 3}}));
        Payload::reads = 0;
        bool rejected = false;
        try {
            (void)table.query().groupBy([](const Row& row) { return row.score; }, std::less<>{}, 4, 0).toVector();
        }
        catch (const std::length_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
    }

    void checkImmutableOrdering() {
        struct Row { uint64_t id; int score; akkaradb::Immutable<int> tag; };
        auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = database->table<&Row::id>("query_immutable_ordering");
        table.put({1, 2, akkaradb::Immutable<int>{10}});
        table.put({2, 1, akkaradb::Immutable<int>{20}});
        table.put({3, 1, akkaradb::Immutable<int>{30}});
        const auto score = [](const Row& row) { return row.score; };
        const auto ordered = table.query().orderBy(score).toVector();
        AKK_TEST_CHECK(ordered.size() == 3);
        AKK_TEST_CHECK(ordered[0].id == 2 && ordered[1].id == 3 && ordered[2].id == 1);
        AKK_TEST_CHECK(ordered[0].tag.sealed() && ordered[0].tag.get() == 20);
        const auto first = table.query().topK(1, score).rowBufferBudget(1).first();
        AKK_TEST_CHECK(first && first->id == 2 && first->tag.sealed() && first->tag.get() == 20);
    }

    void checkJoinsAndReferences() {
        auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto authors = database->table<&JoinAuthor::id>("join_authors");
        auto writer = database->table<&JoinAuthor::id>("join_authors");
        auto posts = database->table<&JoinPost::id>("join_posts");
        posts.bindRef<&JoinPost::author>(authors);
        posts.indexed<&JoinPost::authorId>();
        authors.put({1, "Alice"});
        authors.put({2, "Bob"});
        posts.put({10, 1, akkaradb::ref<JoinAuthor>(1), {1}});
        posts.put({20, 1, akkaradb::ref<JoinAuthor>(1), {2}});
        posts.put({30, 2, akkaradb::ref<JoinAuthor>(2), {3}});

        const auto joined = posts.join(authors, [](const JoinPost& post, const JoinAuthor& author) {
            return author.id == post.authorId;
        });
        const auto named = joined.where([](const JoinPost& post, const JoinAuthor& author) {
            return post.id > 10 && author.name == "Alice";
        }).select([](const JoinPost& post, const JoinAuthor& author) { return std::pair{post.id, author.name}; }).toVector();
        AKK_TEST_CHECK((named == std::vector{std::pair{uint64_t{20}, std::string{"Alice"}}}));
        AKK_TEST_CHECK((posts.joinOn<&JoinPost::authorId, &JoinAuthor::id>(authors).limit(2).count() == 2));
        AKK_TEST_CHECK((posts.query().offset(1).limit(1).primaryKeys().toVector() == std::vector<uint64_t>{20}));
        AKK_TEST_CHECK((posts.query([](const JoinPost& row) { return row.authorId == 1; }).primaryKeys().toVector() ==
            std::vector<uint64_t>{10, 20}));
        AKK_TEST_CHECK(posts.query().offset(1).limit(1).count() == 1);

        const auto earlyPosts = [](const JoinAuthor& author, const JoinPost& post) {
            return author.id == post.authorId && post.id <= 20;
        };
        const auto outer = authors.leftJoin(posts, earlyPosts);
        const auto pairs = outer.select([](const JoinAuthor& author, const std::optional<JoinPost>& post) {
            return std::pair{author.id, post ? std::optional{post->id} : std::nullopt};
        }).toVector();
        using Pair = std::pair<uint64_t, std::optional<uint64_t>>;
        AKK_TEST_CHECK((pairs == std::vector<Pair>{{1, 10}, {1, 20}, {2, std::nullopt}}));
        AKK_TEST_CHECK(outer.limit(1).count() == 1);
        AKK_TEST_CHECK(outer.where([](const JoinAuthor&, const std::optional<JoinPost>& post) {
            return !post;
        }).count() == 1);
        const auto semi = authors.semiJoin(posts, [&](const JoinAuthor& author, const JoinPost& post) {
            if (author.id == 1 && post.id > 10) { throw std::logic_error("semi Join did not stop at the first match"); }
            return earlyPosts(author, post);
        });
        AKK_TEST_CHECK((semi.select(&JoinAuthor::id).toVector() == std::vector<uint64_t>{1}));
        AKK_TEST_CHECK((authors.antiJoin(posts, earlyPosts).select(&JoinAuthor::id).toVector() == std::vector<uint64_t>{2}));

        // Mutate the target after capture and before any Ref lookup.
        const auto resolve = [&](const JoinPost& post) {
            if (post.id == 10) { writer.put({1, "Changed"}); }
            return post.author->name == "Alice";
        };
        AKK_TEST_CHECK(posts.query(resolve).count() == 2);
        AKK_TEST_CHECK(posts.query([](const JoinPost& post) { return post.author->name == "Changed"; }).count() == 2);

        const auto update = [&](const JoinPost& post, const JoinAuthor& author) {
            if (post.id == 10) { writer.remove(2); }
            return post.authorId == author.id;
        };
        AKK_TEST_CHECK(posts.join(authors, update).count() == 3);
        Payload::reads = 0;
        AKK_TEST_CHECK(joined.count() == 2);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 2);
#endif
        bool missing = false;
        try { (void)posts.query([](const JoinPost& post) { return post.author->id == 2; }).count(); }
        catch (const std::runtime_error&) { missing = true; }
        AKK_TEST_CHECK(missing);
        const auto byAuthor = authors.joinOn<&JoinAuthor::id, &JoinPost::authorId>(posts);
        Payload::reads = 0;
        AKK_TEST_CHECK(byAuthor.count() == 2 && Payload::reads == 2);
        auto unindexed = database->table<&JoinPost::id>("join_posts");
        unindexed.bindRef<&JoinPost::author>(authors);
        unindexed.put({40, 1, akkaradb::ref<JoinAuthor>(1), {4}});
        AKK_TEST_CHECK(byAuthor.count() == 3);

        auto schema = database->schema().table<&JoinAuthor::id>("join_authors").table<&JoinPost::id>("join_posts").open();
        AKK_TEST_CHECK(schema.table<JoinPost>().query([](const JoinPost& post) {
            return post.authorId == 1 && post.author->name == "Changed";
        }).count() == 3);
    }

    void checkRawJoinResidual() {
        struct Left { uint64_t id; bool active; Payload payload; };
        struct Item { unsigned price; std::string label; };
        struct Right { uint64_t id; uint64_t leftId; std::vector<Item> items; Payload payload; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto left = db->table<&Left::id>("raw_join_left");
        auto right = db->table<&Right::id>("raw_join_right");
        auto scanRight = db->table<&Right::id>("raw_join_right");
        right.indexed<&Right::leftId>();
        left.put({1, false, {1}});
        left.put({2, true, {2}});
        right.put({10, 1, {{100, "large"}}, {10}});
        right.put({20, 2, {{8, "small"}}, {20}});
        right.put({30, 2, {{100, "large"}}, {30}});
        const auto indexed = left.join(right, [](const Left& a, const Right& b) {
            return a.id == b.leftId && a.active && std::ranges::any_of(b.items, [](const Item& item) {
                return item.price >= 100;
            });
        });
        const auto scan = left.join(scanRight, [](const Left& a, const Right& b) {
            return a.id == b.leftId && a.active && std::ranges::any_of(b.items, [](const Item& item) {
                return item.price >= 100;
            });
        });
        const auto ids = [](const Left& a, const Right& b) { return std::pair{a.id, b.id}; };
        const std::vector<std::pair<uint64_t, uint64_t>> expected{{2, 30}};
        Payload::reads = 0;
        AKK_TEST_CHECK(indexed.select(ids).toVector() == expected);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 2);
#endif
        Payload::reads = 0;
        AKK_TEST_CHECK(scan.select(ids).toVector() == expected);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 2);
#endif
        const auto inequality = left.join(scanRight, [](const Left& a, const Right& b) {
            return a.id < b.leftId && b.id == 30;
        });
        Payload::reads = 0;
        AKK_TEST_CHECK((inequality.select(ids).toVector() == std::vector<std::pair<uint64_t, uint64_t>>{{1, 30}}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 2);
#endif
        const auto guarded = left.join(right, [](const Left& a, const Right& b) {
            if (a.id != b.leftId) { return false; }
            return a.active && b.id == 30;
        });
        Payload::reads = 0;
        AKK_TEST_CHECK(guarded.select(ids).toVector() == expected);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 2);
#endif
        const auto outer = left.leftJoin(scanRight, [](const Left& a, const Right& b) {
            return a.id < b.leftId && b.id == 30;
        });
        Payload::reads = 0;
        using Ids = std::pair<uint64_t, uint64_t>;
        const auto outerIds = outer.select([](const Left& a, const std::optional<Right>& b) {
            return Ids{a.id, b ? b->id : 0};
        }).toVector();
        AKK_TEST_CHECK((outerIds == std::vector<Ids>{{1, 30}, {2, 0}}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 3);
#endif
    }

    void checkOuterJoins() {
        struct Row { uint64_t id; unsigned key; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto left = db->table<&Row::id>("full_join_left");
        auto right = db->table<&Row::id>("full_join_right");
        left.put({1, 7});
        left.put({2, 8});
        left.put({3, 7});
        right.put({10, 7});
        right.put({20, 7});
        right.put({30, 9});
        const auto sameKey = [](const Row& lhs, const Row& rhs) { return lhs.key == rhs.key; };
        using Keys = std::pair<uint64_t, uint64_t>;
        const auto project = [](const std::optional<Row>& lhs, const std::optional<Row>& rhs) -> Keys {
            return {lhs ? lhs->id : 0, rhs ? rhs->id : 0};
        };
        const auto full = left.fullJoin(right, sameKey);
        AKK_TEST_CHECK((full.select(project).toVector() ==
            std::vector<Keys>{{1, 10}, {1, 20}, {2, 0}, {3, 10}, {3, 20}, {0, 30}}));
        AKK_TEST_CHECK((full.limit(2).select(project).toVector() == std::vector<Keys>{{1, 10}, {1, 20}}));
        const auto rightOnly = left.rightJoin(right, sameKey).select(
            [&](const std::optional<Row>& lhs, const Row& rhs) { return project(lhs, rhs); });
        AKK_TEST_CHECK((rightOnly.toVector() == std::vector<Keys>{{1, 10}, {1, 20}, {3, 10}, {3, 20}, {0, 30}}));
        auto empty = db->table<&Row::id>("full_join_empty");
        AKK_TEST_CHECK((empty.fullJoin(right, sameKey).select(project).toVector() ==
            std::vector<Keys>{{0, 10}, {0, 20}, {0, 30}}));
        AKK_TEST_CHECK((left.fullJoin(empty, sameKey).select(project).toVector() ==
            std::vector<Keys>{{1, 0}, {2, 0}, {3, 0}}));
        bool resourceError = false;
        try { (void)left.fullJoin(right, sameKey, 0).count(); }
        catch (const std::length_error&) { resourceError = true; }
        AKK_TEST_CHECK(resourceError);

        bool changed = false;
        const auto updateDuringJoin = [&](const Row& lhs, const Row& rhs) {
            if (!std::exchange(changed, true)) {
                right.remove(30);
                right.put({40, 11});
            }
            return sameKey(lhs, rhs);
        };
        const auto snapshot = left.fullJoin(right, updateDuringJoin).select(project).toVector();
        AKK_TEST_CHECK((snapshot.back() == Keys{0, 30}));
        AKK_TEST_CHECK((full.select(project).toVector().back() == Keys{0, 40}));
    }

    void checkJoinAlgorithms() {
        struct Left { uint64_t id; std::string code; };
        struct Right { uint64_t id; std::string code; Payload payload; };
        using Pair = std::pair<uint64_t, uint64_t>;
        using akkaradb::query::JoinAlgorithm;
        using akkaradb::query::JoinOptions;

        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto left = db->table<&Left::id>("join_algorithm_left");
        auto right = db->table<&Right::id>("join_algorithm_right");
        const std::string binary{"a\0b", 3};
        left.put({1, "z"});
        left.put({2, binary});
        left.put({3, "no match"});
        left.put({4, binary});
        right.put({10, binary, {10}});
        right.put({20, "a", {20}});
        right.put({30, "z", {30}});
        right.put({40, binary, {40}});
        const std::vector<Pair> matches{{1, 30}, {2, 10}, {2, 40}, {4, 10}, {4, 40}};
        const auto project = [](const Left& a, const Right& b) { return Pair{a.id, b.id}; };
        AKK_TEST_CHECK((left.joinOn<&Left::code, &Right::code>(right).select(project).toVector() == matches));
        right.indexed<&Right::code>();
        AKK_TEST_CHECK((left.joinOn<&Left::code, &Right::code>(right).select(project).toVector() == matches));
        const auto inlineJoin = left.join(right, [](const Left& a, const Right& b) { return a.code == b.code; });
        AKK_TEST_CHECK(inlineJoin.select(project).toVector() == matches);

        for (const auto algorithm : {JoinAlgorithm::hash, JoinAlgorithm::sortMerge}) {
            for (const auto budget : {size_t{0}, size_t{8192}}) {
                const JoinOptions options{algorithm, budget};
                std::vector<Pair> visited;
                const auto residual = [&](const Left& a, const Right& b) {
                    AKK_TEST_CHECK(a.code == b.code);
                    visited.emplace_back(a.id, b.id);
                    return b.id != 10;
                };
                const auto query = left.joinOn<&Left::code, &Right::code>(right, options, residual);
                AKK_TEST_CHECK((query.select(project).toVector() == std::vector<Pair>{{1, 30}, {2, 40}, {4, 40}}));
                AKK_TEST_CHECK(visited == matches);
                visited.clear();
                Payload::reads = 0;
                AKK_TEST_CHECK(query.limit(1).count() == 1);
                AKK_TEST_CHECK((visited == std::vector<Pair>{{1, 30}}));
                AKK_TEST_CHECK(Payload::reads == (budget == 0 ? 3 : 1));
                AKK_TEST_CHECK((left.joinOn<&Left::code, &Right::code>(right, options).select(project).toVector() == matches));
            }
        }

        auto writer = db->table<&Right::id>("join_algorithm_right");
        for (const auto algorithm : {JoinAlgorithm::hash, JoinAlgorithm::sortMerge}) {
            const auto concurrent = [&](const Left& a, const Right&) {
                if (a.id == 1) {
                    std::async(std::launch::async, [&] { writer.put({40, "new value", {40}}); }).get();
                }
                return true;
            };
            const JoinOptions options{algorithm};
            const auto query = left.joinOn<&Left::code, &Right::code>(right, options, concurrent);
            AKK_TEST_CHECK(query.select(project).toVector() == matches);
            const auto latest = left.joinOn<&Left::code, &Right::code>(right, options).select(project).toVector();
            AKK_TEST_CHECK((latest == std::vector<Pair>{{1, 30}, {2, 10}, {4, 10}}));
            writer.put({40, binary, {40}});
        }
    }

    void checkReferenceReadCut() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto authors = db->table<&JoinAuthor::id>("reference_read_cut_authors");
        auto writer = db->table<&JoinAuthor::id>("reference_read_cut_authors");
        auto posts = db->table<&JoinPost::id>("reference_read_cut_posts");
        posts.bindRef<&JoinPost::author>(authors);
        authors.put({1, "Before move"});
        posts.put({10, 1, akkaradb::ref<JoinAuthor>(1), {1}});
        posts.put({20, 1, akkaradb::ref<JoinAuthor>(1), {2}});

        const auto join = posts.joinOn<&JoinPost::authorId, &JoinAuthor::id>(authors);
        const auto observed = join.select([&](const JoinPost& post, const JoinAuthor& author) {
            if (post.id == 10) {
                std::async(std::launch::async, [&] { writer.updatePrimaryKey(1, {2, "After move"}); }).get();
            }
            AKK_TEST_CHECK(post.author.id() == author.id && post.author->name == author.name);
            return post.author->name;
        }).toVector();
        AKK_TEST_CHECK((observed == std::vector<std::string>{"Before move", "Before move"}));
        AKK_TEST_CHECK(join.count() == 0);

        const auto current = posts.query().select([](const JoinPost& post) {
            return std::pair{post.author.id(), post.author->name};
        }).toVector();
        using Resolved = std::pair<uint64_t, std::string>;
        AKK_TEST_CHECK((current == std::vector<Resolved>{{2, "After move"}, {2, "After move"}}));
        writer.remove(2);
        const auto neverDereference = [](const JoinPost& post) {
            return post.id > 20 && post.author->name == "After move";
        };
        AKK_TEST_CHECK(!posts.query(neverDereference).any());
        bool missing = false;
        try { (void)posts.query([](const JoinPost& post) { return post.author->id == 2; }).first(); }
        catch (const std::runtime_error& error) {
            missing = std::string_view{error.what()} == "AkkaraDB Ref: referenced entity was not found";
        }
        AKK_TEST_CHECK(missing);
    }

    void checkRefBatchAndProjection() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&QueryRefTarget::id>("query_ref_targets")
            .table<&QueryRefSource::id>("query_ref_sources").open();
        auto& targets = schema.table<QueryRefTarget>();
        auto& sources = schema.table<QueryRefSource>();
        using akkaradb::ref;
        targets.put({1, "First", {1}});
        targets.put({2, "Second", {2}});
        targets.put({3, "Removed", {3}});
        sources.put({1, ref<QueryRefTarget>(1), ref<QueryRefTarget>(2), ref<QueryRefTarget>(1), ref<QueryRefTarget>(3)});
        targets.remove(3);

        Payload::reads = 0;
        const auto project = [&](const QueryRefSource& source) {
            const std::array refs{source.first, source.second, source.duplicate, source.missing};
            akkaradb::query::prefetchRefs(std::span<const akkaradb::Ref<QueryRefTarget>>{refs});
            AKK_TEST_CHECK(std::ranges::none_of(refs, &akkaradb::Ref<QueryRefTarget>::loaded));
            targets.put({1, "Updated", {4}});
            const auto first = akkaradb::query::refField<&QueryRefTarget::name>(refs[0]);
            const auto second = akkaradb::query::refField<&QueryRefTarget::name>(refs[1]);
            AKK_TEST_CHECK(Payload::reads == 0);
            AKK_TEST_CHECK(!refs[0].loaded() && !refs[1].loaded());
            AKK_TEST_CHECK(refs[2]->name == first && refs[2].loaded());
            bool missing = false;
            try { (void)akkaradb::query::refField<&QueryRefTarget::name>(refs[3]); }
            catch (const std::runtime_error&) { missing = true; }
            AKK_TEST_CHECK(missing);
            return std::pair{first, second};
        };
        using Names = std::pair<std::string, std::string>;
        AKK_TEST_CHECK((sources.query().select(project).toVector() == std::vector<Names>{{"First", "Second"}}));
        const auto latest = [](const QueryRefSource& source) {
            return akkaradb::query::refField<&QueryRefTarget::name>(source.first);
        };
        AKK_TEST_CHECK((sources.query().select(latest).first() == "Updated"));
        Payload::reads = 0;
        AKK_TEST_CHECK(sources.query([](const QueryRefSource& source) {
            return akkaradb::query::refField<&QueryRefTarget::name>(source.first) == "Updated";
        }).count() == 1);
        AKK_TEST_CHECK(Payload::reads == 0);

        const auto outsideQuery = sources.get(1);
        AKK_TEST_CHECK(outsideQuery && !outsideQuery->first.loaded());
        AKK_TEST_CHECK(akkaradb::query::refField<&QueryRefTarget::name>(outsideQuery->first) == "Updated");
        AKK_TEST_CHECK(!outsideQuery->first.loaded() && Payload::reads == 1);
    }

    void checkBufferedReferences() {
        auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto authors = database->table<&JoinAuthor::id>("buffered_authors");
        auto posts = database->table<&JoinPost::id>("buffered_posts");
        posts.bindRef<&JoinPost::author>(authors);
        authors.put({1, "Original"});
        posts.put({10, 1, akkaradb::ref<JoinAuthor>(1), {1}});
        posts.put({20, 1, akkaradb::ref<JoinAuthor>(1), {2}});

        const auto update = [&](const JoinPost& post) {
            if (post.id == 10) { authors.put({1, "Updated"}); }
            return post.id;
        };
        const auto name = [](const JoinPost& post) { return post.author->name; };
        const auto updateConcurrently = [&](const JoinPost& post) {
            if (post.id == 10) {
                std::async(std::launch::async, [&] { authors.put({1, "Updated"}); }).get();
            }
            return post.id;
        };
        const auto ordered = posts.query().orderBy(updateConcurrently).thenBy(&JoinPost::authorId)
            .select(name).toVector();
        AKK_TEST_CHECK((ordered == std::vector<std::string>{"Original", "Original"}));

        authors.put({1, "Original"});
        const auto rawOrdered = posts.query().orderBy([](const JoinPost& post) { return post.id; }).limit(2)
            .select([&](const JoinPost& post) {
                if (post.id == 10) { authors.put({1, "Updated"}); }
                return name(post);
            }).toVector();
        AKK_TEST_CHECK((rawOrdered == std::vector<std::string>{"Original", "Original"}));

        authors.put({1, "Original"});
        const auto grouped = posts.query().topK(2, &JoinPost::id).groupBy(update)
            .select([&](const auto& group) { return name(group.second.front()); }).distinct().toVector();
        AKK_TEST_CHECK((grouped == std::vector<std::string>{"Original"}));

        authors.put({1, "Original"});
        const auto updateOnJoin = [&](const JoinPost& post, const JoinAuthor& author) {
            (void)update(post);
            return post.authorId == author.id;
        };
        const auto joined = posts.join(authors, updateOnJoin)
            .orderBy([](const auto& pair) { return pair.first.id; })
            .reduce(std::vector<std::string>{}, [&](auto names, const auto& pair) {
                names.push_back(name(pair.first));
                return names;
            });
        AKK_TEST_CHECK((joined == std::vector<std::string>{"Original", "Original"}));

        authors.put({1, "Original"});
        const auto result = posts.query().topK(1, update).first();
        AKK_TEST_CHECK(result && !result->author.loaded());
        AKK_TEST_CHECK(result->author->name == "Updated");
    }

    template <std::integral T>
    constexpr T twice(T value) { return value * 2; }

    struct ScoreThreshold {
        int minimum;
        template <typename T>
        bool operator()(T value) const {
            if constexpr (std::is_integral_v<T>) {
                const auto doubled = twice(value);
                return doubled >= minimum;
            }
            else { return false; }
        }
    };

    void checkExtendedPredicatesAndRelationalQuery() {
        static_assert(!akkaradb::query::detail::ownsQueryValue<std::optional<std::string_view>>);
        static_assert(!akkaradb::query::detail::ownsQueryValue<std::string::const_iterator>);
        auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = database->table<&LibraryRecord::id>("query_pipeline");
        table.put({1, "alpha", {1, 2}, 3, 0., {1}});
        table.put({2, "beta", {8, 2}, 7, 0., {2}});
        table.put({3, "gamma", {9, 4}, 7, 0., {3}});
        table.put({4, "delta", {}, 1, 0., {4}});

        const auto eligible = table.query([](const LibraryRecord& row) {
            const auto [level, length] = std::pair{row.level.value_or(0), row.scores.size()};
            if (length < 2) { return false; }
            return level >= 7 && std::ranges::any_of(row.scores, ScoreThreshold{16});
        });
        AKK_TEST_CHECK(eligible.count() == 2 && eligible.offset(1).first()->id == 3);
        AKK_TEST_CHECK(eligible.limit(1).offset(1).count() == 0 && eligible.erase().offset(1).count() == 1);

        const auto later = [](const LibraryRecord& row) { return row.id >= 2; };
        // A table view builds filters before slicing, including after type erasure.
        AKK_TEST_CHECK(table.query().limit(1).where(later).first()->id == 2);
        AKK_TEST_CHECK(table.query().offset(1).where(later).first()->id == 3);
        AKK_TEST_CHECK(table.query(later).limit(1).first()->id == 2);
        const auto ids = table.query().primaryKeys();
        const auto laterId = [](uint64_t id) { return id >= 2; };
        // Typed operators apply their transformations in call order.
        AKK_TEST_CHECK(ids.where(laterId).limit(1).first() == 2);
        AKK_TEST_CHECK(!ids.limit(1).where(laterId).any());
        AKK_TEST_CHECK(ids.offset(1).where(laterId).first() == 2);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(eligible.explain().find("predicate=aot_raw") != std::string::npos);
#endif
#if defined(__cpp_lib_ranges_enumerate)
        const auto enumerated = table.query([](const LibraryRecord& row) {
            return std::ranges::any_of(row.scores | std::views::enumerate, [](const auto& item) {
                return std::get<0>(item) == 0 && std::get<1>(item) > 5;
            });
        });
        AKK_TEST_CHECK(enumerated.count() == 2);
#endif
#if defined(__cpp_lib_ranges_fold)
        const auto folded = table.query([](const LibraryRecord& row) {
            return std::ranges::fold_left(row.scores, 0, [](int total, int value) { return total + value; }) > 5;
        });
        AKK_TEST_CHECK(folded.count() == 2);
#endif

        Payload::reads = 0;
        const auto projected = table.query().select([](const LibraryRecord& row) { return std::pair{row.id, row.name}; });
        const auto first = projected.first();
        AKK_TEST_CHECK(first && first->first == 1 && first->second == "alpha");
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 0);
#endif
        AKK_TEST_CHECK(projected.limit(0).count() == 0 && !projected.limit(0).any());
        AKK_TEST_CHECK(projected.offset(1).limit(1).first()->second == "beta");

        const auto values = table.query().select([](const LibraryRecord& row) { return row.level.value_or(0); });
        AKK_TEST_CHECK(values.sum() == 18 && values.average() == 4.5L && values.min() == 1 && values.max() == 7);
        const auto aggregate = eligible.erase().sum([](const LibraryRecord& row) { return row.level.value_or(0); });
        AKK_TEST_CHECK(aggregate == 14);
        AKK_TEST_CHECK(!values.limit(0).average() && !values.limit(0).min());
        AKK_TEST_CHECK(values.reduce(0, [](int total, int value) { return total + value; }) == 18);
        const auto unique = values.distinct().toVector();
        AKK_TEST_CHECK((unique == std::vector{3, 7, 1}));
        Payload::reads = 0;
        const auto distinctRows = table.query().distinct([](const LibraryRecord& row) {
            return row.level.value_or(0);
        }).toVector();
        AKK_TEST_CHECK(distinctRows.size() == 3 && distinctRows[0].id == 1 && distinctRows[1].id == 2 && distinctRows[2].id == 4);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(Payload::reads == 3);
#else
        AKK_TEST_CHECK(Payload::reads == 4);
#endif

        const auto ordered = table.query().orderBy([](const LibraryRecord& row) { return row.level.value_or(0); }, std::greater<>{})
            .thenBy([](const LibraryRecord& row) { return row.id; }, std::greater<>{})
            .offset(1).limit(2).rowBufferBudget(3).toVector();
        AKK_TEST_CHECK(ordered.size() == 2 && ordered[0].id == 2 && ordered[1].id == 1);
        const auto top = table.query().topK(2, [](const LibraryRecord& row) { return row.level.value_or(0); },
            std::greater<>{}).toVector();
        AKK_TEST_CHECK(top.size() == 2 && top[0].id == 2 && top[1].id == 3);
        std::vector<std::pair<int, int>> comparisons;
        const auto observedOrder = values.orderBy(std::identity{}, [&](int a, int b) {
            comparisons.emplace_back(a, b);
            return a < b;
        });
        const auto sorted = observedOrder.toVector();
        const auto fullSortComparisons = std::exchange(comparisons, {});
        AKK_TEST_CHECK(observedOrder.limit(1).first() == sorted.front() && comparisons == fullSortComparisons);
        const auto grouped = projected.groupBy([](const auto& item) { return item.first % 2; }).toVector();
        AKK_TEST_CHECK(grouped.size() == 2 && grouped[0].first == 1 && grouped[0].second[1].second == "gamma");
        const auto counts = values.groupReduce([](int value) { return value > 3; }, size_t{0},
            [](size_t& count, int) { ++count; }).toVector();
        AKK_TEST_CHECK(counts.size() == 2 && counts[0] == std::pair(false, size_t{2}) && counts[1] == std::pair(true, size_t{2}));
        bool exhausted = false;
        try { (void)values.orderBy(std::identity{}).rowBufferBudget(1).toVector(); }
        catch (const std::length_error&) { exhausted = true; }
        AKK_TEST_CHECK(exhausted);
    }

    void checkRangePlansAndCoveringProjection() {
        struct Row { uint64_t id; unsigned left; unsigned right; Payload payload; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_range_plans");
        table.indexed<&Row::left>().indexed<&Row::right>();
        for (uint64_t id = 1; id <= 256; ++id) {
            table.put({id, id <= 50 ? 10U : 0U, id >= 46 && id <= 95 ? 10U : 0U, {1}});
        }
        const auto either = table.query([](const Row& row) { return row.left >= 10U || row.right > 0U; });
        const auto eitherBaseline = [](const Row& row) { return row.left >= 10U || row.right > 0U; };
        const auto expectedUnion = table.query(eitherBaseline).primaryKeys().toVector();
        AKK_TEST_CHECK(expectedUnion.size() == 95 && either.primaryKeys().toVector() == expectedUnion);
        AKK_TEST_CHECK(either.keyBufferBudget(0).primaryKeys().toVector() == expectedUnion);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(either.explain().starts_with("access=index_union"));
        AKK_TEST_CHECK(either.explainAnalyze().find("index_entries_read=100\n") != std::string::npos);
        AKK_TEST_CHECK(either.keyBufferBudget(0).explainAnalyze().find("fallback=key_buffer_budget") != std::string::npos);
#endif

        table.analyzeQueryStatistics();
        const auto both = table.query([](const Row& row) { return row.left >= 10U && row.right > 0U; });
        const std::vector<uint64_t> intersection{46, 47, 48, 49, 50};
        AKK_TEST_CHECK(both.primaryKeys().toVector() == intersection);
        AKK_TEST_CHECK(both.keyBufferBudget(0).primaryKeys().toVector() == intersection);
        const auto equal = table.query([](const Row& row) { return row.left == 10U; });
        const auto projected = equal.offset(44).limit(3).select([](const Row& row) { return row.id; });
        const auto indexedValues = equal.offset(48).select([](const Row& row) { return row.left; });
        AKK_TEST_CHECK((projected.toVector() == std::vector<uint64_t>{45, 46, 47}));
        AKK_TEST_CHECK((indexedValues.toVector() == std::vector<unsigned>{10U, 10U}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(both.explain().find("ordering=buffered_intersection") != std::string::npos);
        AKK_TEST_CHECK(both.explainAnalyze().find("primary_row_lookups=5\n") != std::string::npos);
        AKK_TEST_CHECK(equal.explain().find("covering_terminals=primaryKeys,count,any") != std::string::npos);
        AKK_TEST_CHECK(equal.explain().find("index_distinct_values=2") != std::string::npos);
#endif
        table.put({257, 10, 10, {1}});
        auto latest = intersection;
        latest.push_back(257);
        AKK_TEST_CHECK(both.primaryKeys().toVector() == latest);
        AKK_TEST_CHECK(equal.count() == 51);
        table.onUpdate<&Row::right>([](const unsigned&, unsigned&) {});
        table.put({258, 10, 0, {1}});
        AKK_TEST_CHECK(equal.explain().find("covering_terminals") == std::string::npos);
        AKK_TEST_CHECK((indexedValues.toVector() == std::vector<unsigned>{10U, 10U, 10U, 10U}));
        AKK_TEST_CHECK(equal.count() == 52);
    }

    void checkCostBasedIntersection() {
        struct Row { uint64_t id; unsigned left; unsigned right; unsigned third; unsigned correlated; std::string payload; };
        auto database = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = database->table<&Row::id>("query_intersection");
        table.indexed<&Row::left>().indexed<&Row::right>().indexed<&Row::third>().indexed<&Row::correlated>();
        const std::string payload(4096, 'x');
        for (uint64_t id = 1; id <= 200; ++id) {
            const unsigned left = id % 4 == 0 ? 1U : 2U;
            table.put({id, left, id % 5 == 0 ? 1U : 2U, id % 3 == 0 ? 1U : 2U, left, payload});
        }
        table.analyzeQueryStatistics();
        const auto query = table.query([](const Row& row) { return row.left == 1U && row.right == 1U; });
        const auto threeWay = table.query([](const Row& row) { return row.left == 1U && row.right == 1U && row.third == 1U; });
        const auto correlated = table.query([](const Row& row) { return row.left == 1U && row.correlated == 1U; });
        const auto disjoint = table.query([](const Row& row) { return row.left == 1U && row.correlated == 2U; });
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(query.explain().starts_with("access=index_intersection"));
        const auto plan = threeWay.explain();
        AKK_TEST_CHECK(plan.starts_with("access=index_intersection"));
        AKK_TEST_CHECK(plan.find("index=left\n") != std::string::npos && plan.find("index=right\n") != std::string::npos &&
            plan.find("index=third\n") != std::string::npos);
        AKK_TEST_CHECK(correlated.explain().starts_with("access=secondary_index"));
        AKK_TEST_CHECK(disjoint.explain().find("estimated_candidates=1.000000") != std::string::npos);
#endif
        const auto rows = query.toVector();
        AKK_TEST_CHECK(rows.size() == 10 && query.erase().count() == 10);
        for (size_t index = 0; index < rows.size(); ++index) { AKK_TEST_CHECK(rows[index].id == 20 * (index + 1)); }
        AKK_TEST_CHECK((threeWay.primaryKeys().toVector() == std::vector<uint64_t>{60, 120, 180}));
        AKK_TEST_CHECK((threeWay.erase().primaryKeys().toVector() == std::vector<uint64_t>{60, 120, 180}));
        AKK_TEST_CHECK(correlated.count() == 50);
        AKK_TEST_CHECK(disjoint.count() == 0);
        table.put({201, 1, 1, 1, 2, payload});
        AKK_TEST_CHECK(query.count() == 11 && query.any());
        AKK_TEST_CHECK(threeWay.count() == 4);
        AKK_TEST_CHECK(disjoint.count() == 1);
        const auto trace = query.explainAnalyze();
        AKK_TEST_CHECK(trace.find("matched_rows=11") != std::string::npos);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(trace.find("primary_row_lookups=11") != std::string::npos);
        AKK_TEST_CHECK(trace.find("fully_decoded_entities=0") != std::string::npos);
        AKK_TEST_CHECK(trace.find("actual_access=index_intersection") != std::string::npos &&
            trace.find("actual_candidates=11") != std::string::npos);
#endif
        for (uint64_t id = 202; id <= 2048; ++id) { table.put({id, 2, 2, 2, 2, {}}); }
        table.analyzeQueryStatistics();
        AKK_TEST_CHECK(threeWay.count() == 4);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(threeWay.explain().starts_with("access=index_intersection"));
        AKK_TEST_CHECK(!threeWay.limit(1).explain().starts_with("access=index_intersection"));
#endif
        AKK_TEST_CHECK(threeWay.keyBufferBudget(0).count() == 4);
        auto unindexed = database->table<&Row::id>("query_intersection");
        unindexed.put({202, 1, 1, 1, 1, payload});
        AKK_TEST_CHECK(query.explain().starts_with("access=table_scan") && query.count() == 12);
        AKK_TEST_CHECK(threeWay.count() == 5);
    }

    void checkRangeAndCompositeCoverage() {
        struct Row { uint64_t id; unsigned bucket; unsigned rank; std::string label; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_composite_cover");
        table.indexed<&Row::bucket, &Row::rank, &Row::label>().indexed<&Row::rank>().indexed<&Row::label>();
        const std::string embedded{"x\0y", 3};
        table.put({1, 1, 8, embedded});
        table.put({2, 1, 2, "low"});
        table.put({3, 2, 6, "other"});
        table.put({4, 1, 5, "middle"});
        table.put({5, 1, 4, embedded});

        const auto range = table.query([](const Row& row) { return row.rank >= 4U && row.rank < 7U; });
        const auto chained = table.query([](const Row& row) { return row.rank >= 4U; })
            .where([](const Row& row) { return row.rank < 7U; });
        const auto mixed = chained.where([](const Row& row) { return row.label != "middle"; });
        const auto composite = table.query([](const Row& row) { return row.bucket == 1U && row.rank >= 4U; });
        const auto equal = table.query([embedded](const Row& row) { return row.label == embedded; });
        const auto ranks = range.select([](const Row& row) { return row.rank; });
        const auto labels = composite.offset(1).select([](const Row& row) { return row.label; });
        const auto uncachedLabels = composite.keyBufferBudget(0).select([](const Row& row) { return row.label; });
        const auto equalLabels = equal.select([](const Row& row) { return row.label; });
        const auto impossible = table.query([first = 1U, second = 2U](const Row& row) {
            return row.bucket == first && row.bucket == second;
        });
        const auto report = composite.explainAnalyzeSelect([](const Row& row) { return row.label; });
        const auto fallbackReport = composite.keyBufferBudget(0).explainAnalyzeSelect([](const Row& row) { return row.label; });
        const auto counted = composite.explainAnalyze(akkaradb::query::ExplainTerminal::count);
        const auto keys = composite.offset(1).limit(1).explainAnalyze(akkaradb::query::ExplainTerminal::primaryKeys);
        AKK_TEST_CHECK(!impossible.any());
        AKK_TEST_CHECK(counted.find("matched_rows=3\n") != std::string::npos);
        AKK_TEST_CHECK(keys.find("matched_rows=1\n") != std::string::npos);
        AKK_TEST_CHECK((range.primaryKeys().toVector() == std::vector<uint64_t>{3, 4, 5}));
        AKK_TEST_CHECK((chained.erase().offset(1).limit(1).primaryKeys().toVector() == std::vector<uint64_t>{4}));
        AKK_TEST_CHECK((mixed.primaryKeys().toVector() == std::vector<uint64_t>{3, 5}));
        AKK_TEST_CHECK((ranks.toVector() == std::vector<unsigned>{6, 5, 4}));
        AKK_TEST_CHECK(range.offset(2).count() == 1 && !range.offset(3).any());
        AKK_TEST_CHECK((labels.toVector() == std::vector<std::string>{"middle", embedded}));
        AKK_TEST_CHECK((composite.keyBufferBudget(0).primaryKeys().toVector() == std::vector<uint64_t>{1, 4, 5}));
        AKK_TEST_CHECK((uncachedLabels.toVector() == std::vector<std::string>{embedded, "middle", embedded}));
        AKK_TEST_CHECK((equal.primaryKeys().toVector() == std::vector<uint64_t>{1, 5}));
        AKK_TEST_CHECK((equalLabels.toVector() == std::vector<std::string>{embedded, embedded}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        AKK_TEST_CHECK(impossible.explain().starts_with("access=empty"));
        AKK_TEST_CHECK(report.find("actual_covering=yes") != std::string::npos &&
            report.find("primary_row_lookups=0\n") != std::string::npos);
        AKK_TEST_CHECK(fallbackReport.find("actual_access=table_scan") != std::string::npos &&
            fallbackReport.find("actual_covering=no") != std::string::npos &&
            fallbackReport.find("fallback=key_buffer_budget") != std::string::npos);
        AKK_TEST_CHECK(counted.find("actual_covering=yes") != std::string::npos);
        const auto chainedTrace = chained.erase().explainAnalyze(akkaradb::query::ExplainTerminal::count);
        AKK_TEST_CHECK(chainedTrace.find("actual_covering=yes") != std::string::npos);
        AKK_TEST_CHECK(chainedTrace.find("primary_row_lookups=0\n") != std::string::npos);
        AKK_TEST_CHECK(mixed.explainAnalyze(akkaradb::query::ExplainTerminal::count).find("actual_covering=no") != std::string::npos);
        for (const auto& plan : {range.explain(), composite.explain(), equal.explain()}) {
            AKK_TEST_CHECK(plan.find("covering_terminals=primaryKeys,count,any") != std::string::npos);
        }
#endif
    }

    void checkCostBasedUnion() {
        struct Row { uint64_t id; unsigned rank; std::string label; std::string payload; };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("query_union_cost");
        auto writer = db->table<&Row::id>("query_union_cost");
        table.indexed<&Row::label>().prefixIndexed<&Row::label>();
        writer.indexed<&Row::label>().prefixIndexed<&Row::label>().indexed<&Row::rank>();
        const std::string payload(4096, 'x');
        const std::string label{"a\0b", 3};
        for (uint64_t i = 1; i <= 200; ++i) {
            writer.put({i, i == 2 ? 1U : 0U, i <= 2 ? label : "common", payload});
        }
        const auto prefix = table.query([label](const Row& row) { return row.label.starts_with(label); });
        const auto either = table.query([label](const Row& row) { return row.label == label || row.id == 2ULL; });
        table.analyzeQueryStatistics();
        AKK_TEST_CHECK((either.primaryKeys().toVector() == std::vector<uint64_t>{1, 2}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        const auto prefixPlan = prefix.explain();
        AKK_TEST_CHECK(prefixPlan.starts_with("access=prefix_index"));
        AKK_TEST_CHECK(prefixPlan.find("index_distinct_values=2\n") != std::string::npos);
        AKK_TEST_CHECK(prefixPlan.find("index_mean_value_bytes=") != std::string::npos);
        const auto plan = either.explain();
        AKK_TEST_CHECK(plan.starts_with("access=index_union"));
        AKK_TEST_CHECK(plan.find("index=label\n") != std::string::npos);
        const auto lower = prefixPlan.find("lower_bound=");
        AKK_TEST_CHECK(lower != std::string::npos);
        const auto prefixLower = prefixPlan.substr(lower, prefixPlan.find('\n', lower) - lower);
        AKK_TEST_CHECK(plan.find(prefixLower + "0000\n") != std::string::npos);
        AKK_TEST_CHECK(plan.find("estimated_cost=") != std::string::npos);
        AKK_TEST_CHECK(either.explainAnalyze().find("primary_row_lookups=2\n") != std::string::npos);
#endif
        table.indexed<&Row::rank>();
        const auto partiallySampled = table.query([label](const Row& row) { return row.rank == 1U && row.label == label; });
        AKK_TEST_CHECK((partiallySampled.primaryKeys().toVector() == std::vector<uint64_t>{2}));
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        const auto partialPlan = partiallySampled.explain();
        AKK_TEST_CHECK(partialPlan.find("reason=estimated_cost\n") != std::string::npos);
        AKK_TEST_CHECK(partialPlan.find("index=label\n") != std::string::npos);
#endif
    }
}

static void checkPhaseFiveIndexPipelines() {
    struct Row { uint64_t id; unsigned bucket; int rank; std::string name; };
    auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
    auto table = db->table<&Row::id>("phase5_index_pipeline");
    table.indexed<&Row::bucket, &Row::rank, &Row::name>();
    table.put({1, 1, 8, "Z"});
    table.put({2, 1, 3, "B"});
    table.put({3, 2, 1, "A"});
    table.put({4, 1, 3, "A"});
    table.put({5, 1, 3, "A"});
    const auto query = table.query([](const Row& row) { return row.bucket == 1U; }).erase();
    const auto projected = query.select([](const Row& row) { return std::pair{row.id, row.name}; });
    const auto profile = query.explainAnalyzeSelect([](const Row& row) { return std::pair{row.id, row.name}; });
    const auto tupleProfile = table.query().explainAnalyzeSelect([](const Row& row) { return std::tuple{row.name, row.id, row.rank}; });
    const auto ordered = query.orderBy([](const Row& row) { return row.rank; }).thenBy([](const Row& row) { return row.name; });
    const auto firstIDs = ordered.offset(1).limit(2).select([](const Row& row) { return row.id; }).toVector();
    const auto orderProfile = ordered.limit(2).explainAnalyze();
    const auto desc = query.topK(2, [](const Row& row) { return row.rank; }, std::greater<>{});
    const auto descIDs = desc.select([](const Row& row) { return row.id; }).toVector();
    const auto total = query.sum([](const Row& row) { return row.rank; });
    AKK_TEST_CHECK((projected.toVector() == std::vector<std::pair<uint64_t, std::string>>{{1, "Z"}, {2, "B"}, {4, "A"}, {5, "A"}}));
    AKK_TEST_CHECK((firstIDs == std::vector<uint64_t>{5, 2}));
    AKK_TEST_CHECK((descIDs == std::vector<uint64_t>{1, 2}));
    AKK_TEST_CHECK(total == 17);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
    AKK_TEST_CHECK(profile.find("actual_covering=yes") != std::string::npos);
    AKK_TEST_CHECK(profile.find("primary_row_lookups=0") != std::string::npos);
    AKK_TEST_CHECK(tupleProfile.find("actual_covering=yes") != std::string::npos);
    AKK_TEST_CHECK(tupleProfile.find("primary_row_lookups=0") != std::string::npos);
    AKK_TEST_CHECK(orderProfile.find("ordering=index_order") != std::string::npos);
    AKK_TEST_CHECK(orderProfile.find("rows_read=2\n") != std::string::npos);
    AKK_TEST_CHECK(orderProfile.find("peak_order_buffer_bytes=0") != std::string::npos);
    AKK_TEST_CHECK(desc.explainAnalyze().find("ordering=top_k_heap") != std::string::npos);
#endif
    const auto exceedsBudget = [](const auto& pipeline) {
        try { (void)pipeline.toVector(); }
        catch (const std::length_error&) { return true; }
        return false;
    };
    AKK_TEST_CHECK(exceedsBudget(desc.byteBufferBudget(0)));
    const auto unique = query.distinct([](const Row& row) { return row.name; }, std::less<>{}, 10, 0);
    const auto grouped = query.groupBy([](const Row& row) { return row.name; }, std::less<>{}, 10, 10, 0);
    const auto reduced = query.groupReduce([](const Row& row) { return row.bucket; }, std::string{},
        [](std::string& state, const Row&) { state.append(1024, 'x'); }, std::less<>{}, 10, 512);
    AKK_TEST_CHECK(exceedsBudget(unique));
    AKK_TEST_CHECK(exceedsBudget(grouped));
    AKK_TEST_CHECK(exceedsBudget(reduced));
}

int main() {
    checkPhaseFiveIndexPipelines();
    checkQuery();
    checkStandardLibrary();
    checkIndexedQuery();
    checkAdvancedIndexes();
    checkAutomaticCollectionIndex();
    checkNestedCollectionIndex();
    checkCompositePrefixes();
    checkIndexDuringWrite();
    checkConcurrentQueryTraversals();
    checkSharedFieldCache();
    checkScalarCacheMaterialization();
    checkDifferential();
    checkNumericSemantics();
    checkPredicateEffects();
    checkLibraryViewsAndProjections();
    checkEvaluationPathParity();
    checkPartialOperations();
    checkCustomContainerAdapters();
    checkStageTwoEvaluation();
    checkBorrowedStringComparisons();
    checkNestedStandardFields();
    checkVariableWidthStringRange();
    checkAggregateElementRanges();
    checkArrayElementRanges();
    checkRecursiveAggregateRanges();
    overloadRegression::check();
    checkImmutableOrdering();
    checkRawOrdering();
    checkJoinsAndReferences();
    checkRawJoinResidual();
    checkOuterJoins();
    checkJoinAlgorithms();
    checkReferenceReadCut();
    checkRefBatchAndProjection();
    checkBufferedReferences();
    checkExtendedPredicatesAndRelationalQuery();
    checkCostBasedIntersection();
    checkRangeAndCompositeCoverage();
    checkCostBasedUnion();
    checkRangePlansAndCoveringProjection();
    checkMalformedRawField();
}
