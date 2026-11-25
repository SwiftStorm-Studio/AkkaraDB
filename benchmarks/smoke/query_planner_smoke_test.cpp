/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// benchmarks/smoke/query_planner_smoke_test.cpp
#include "TestErrorHandlers.hpp"

#include "akkaradb/AkkaraDB.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {
    struct PlannerRecord {
        uint64_t id;
        uint32_t age;
        uint32_t group;
    };

    AKKARADB_QUERYABLE(PlannerRecord, id, age, group)

    struct MixedRecord {
        uint64_t id;
        uint32_t age;
        int32_t signedValue;
        uint64_t wideValue;
        float measurement;
        double wideMeasurement;
        std::optional<int32_t> score;
    };

    AKKARADB_QUERYABLE(MixedRecord, id, age, signedValue, wideValue, measurement, wideMeasurement, score)

    struct CompareRecord {
        uint64_t id;
        double number;
        int64_t integer;
        bool active;
    };

    struct JoinLeft { uint64_t id; uint64_t key; };
    struct JoinRight { uint8_t id; uint8_t matchingValue; };

    struct StringKeyRecord { std::string id; uint32_t age; };
    AKKARADB_QUERYABLE(StringKeyRecord, id, age)

    template <typename View, typename Key>
    void checkLookup(
        akkaradb::engine::AkkEngine& engine, const View& view, const std::optional<Key>& expected, uint64_t expectedGets = 1
    ) {
        const auto before = engine.stats();
        const auto rows = view.toVector();
        const auto after = engine.stats();
        AKK_TEST_CHECK(rows.size() == (expected ? 1U : 0U));
        if (expected) { AKK_TEST_CHECK(rows.front().id == *expected); }
        AKK_TEST_CHECK(after.getsTotal - before.getsTotal == expectedGets);
        AKK_TEST_CHECK(after.scansTotal == before.scansTotal);
    }

    void testPrimaryKeyPointLookup() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_pk_point");
        table.indexed<&PlannerRecord::age>();
        constexpr uint64_t wideKey = uint64_t{1} << 53;
        constexpr uint64_t maxKey = std::numeric_limits<uint64_t>::max();
        table.put({5, 10, 1});
        table.put({6, 20, 2});
        table.put({wideKey, 30, 2});
        table.put({wideKey + 1, 40, 2});
        table.put({maxKey, 50, 2});

        auto& engine = db->engine();
        const auto five = std::optional<uint64_t>{5};
        const auto missing = std::optional<uint64_t>{};
        checkLookup(engine, table.query([](auto row) { return row.id == 5; }), five);
        checkLookup(engine, table.query([](auto row) { return 5 == row.id; }), five);
        checkLookup(engine, table.query([](auto row) { return row.id == 7; }), missing);
        checkLookup(engine, table.query([maxKey](auto row) { return row.id == maxKey; }), std::optional{maxKey});
        checkLookup(engine, table.query([](auto row) { return row.age == 10U; })
                                 .where([](auto row) { return row.id == 5; }), five);
        checkLookup(engine, table.query([](auto row) { return row.id == 5 && row.age == 20U; }), missing);
        checkLookup(engine, table.query([](auto row) { return row.id == 5; }).limit(0), missing, 0);

        AKK_TEST_CHECK(table.query([](auto row) { return row.id == 5 || row.age == 20U; }).count() == 2);
        AKK_TEST_CHECK(table.query([](auto row) { return !(row.id == 5); }).count() == 4);
        AKK_TEST_CHECK(table.query([](auto row) { return row.id == -1; }).count() == 0);
        AKK_TEST_CHECK(table.query([](auto row) { return row.id == static_cast<double>(wideKey); }).count() == 2);

        auto strings = db->table<&StringKeyRecord::id>("planner_pk_string");
        strings.put({"", 11});
        const std::string binaryKey{"key\0value", 9};
        strings.put({binaryKey, 16});
        checkLookup(engine, strings.query([](auto row) { return row.id == ""; }), std::optional{std::string{}});
        checkLookup(engine, strings.query([&](auto row) { return std::string_view{binaryKey} == row.id; }),
                    std::optional{binaryKey});
    }

    void testBytecodePrimaryKeyPointLookup() {
        namespace bc = akkaradb::query::bytecode;
        using bc::Opcode;
        static constexpr std::array<uint8_t, 8> code{
            uint8_t(Opcode::LoadField), 0, 0, uint8_t(Opcode::PushConst), 0, 0,
            uint8_t(Opcode::Eq), uint8_t(Opcode::Return)
        };
        static constexpr std::array hints{bc::PlanHint{bc::PlanHintOp::RequiredEq, 0, 0}};
        static constexpr std::array legacyHints{bc::PlanHint{bc::PlanHintOp::Eq, 0, 0}};
        static constexpr std::array rawPk{bc::makeTopLevelFieldBinding<&PlannerRecord::id, 0>("id")};
        static constexpr std::array decodedPk{bc::makeFieldBinding<&PlannerRecord::id>("id")};
        static constexpr std::array age{bc::makeTopLevelFieldBinding<&PlannerRecord::age, 1>("age")};
        const std::array five{bc::Value::integer(5)};
        const std::array seven{bc::Value::integer(7)};
        const std::array twenty{bc::Value::uinteger(20)};
        constexpr uint64_t wideKey = uint64_t{1} << 53;
        const std::array wide{bc::Value::uinteger(wideKey)};
        const auto descriptor = [&](auto& field, auto& constant) -> bc::CompiledQueryDescriptor<PlannerRecord> {
            return {.code = code, .constants = constant, .fields = field, .hostCalls = {}, .customOpcodes = {}, .planHints = hints};
        };

        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_bc_pk_point");
        table.indexed<&PlannerRecord::age>();
        table.put({5, 10, 1});
        table.put({6, 20, 2});
        table.put({wideKey, 30, 2});
        table.put({wideKey + 1, 40, 2});
        auto& engine = db->engine();

        checkLookup(engine, table.query(descriptor(rawPk, five)), std::optional<uint64_t>{5});
        checkLookup(engine, table.query(descriptor(decodedPk, five)), std::optional<uint64_t>{5});
        checkLookup(engine, table.query(descriptor(rawPk, seven)), std::optional<uint64_t>{});
        checkLookup(engine, table.query(descriptor(rawPk, five)).limit(0), std::optional<uint64_t>{}, 0);
        checkLookup(engine, table.query(descriptor(age, twenty)).where(descriptor(rawPk, five)), std::optional<uint64_t>{});

        auto legacyDescriptor = descriptor(rawPk, five);
        legacyDescriptor.planHints = legacyHints;
        const auto beforeLegacy = engine.stats();
        AKK_TEST_CHECK(table.query(legacyDescriptor).count() == 1);
        AKK_TEST_CHECK(engine.stats().scansTotal == beforeLegacy.scansTotal + 1);

        if constexpr (std::numeric_limits<long double>::digits == 53) {
            AKK_TEST_CHECK(table.query(descriptor(rawPk, wide)).count() == 2);
        }
        else {
            checkLookup(engine, table.query(descriptor(rawPk, wide)), std::optional{wideKey});
        }
    }

    void testScanModesAndExplain() {
        namespace bc = akkaradb::query::bytecode;
        using akkaradb::query::ScanMode;
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_scan_modes");
        table.indexed<&PlannerRecord::age>();
        table.put({1, 10, 1});
        table.put({2, 20, 2});
        table.put({3, 20, 3});
        table.put({4, 30, 1});
        auto& engine = db->engine();

        const auto verify = [&](const auto& view, std::string_view access, std::string_view predicate, uint64_t gets) {
            const auto before = engine.stats();
            const auto plan = view.explain();
            AKK_TEST_CHECK(plan.starts_with(access));
            AKK_TEST_CHECK(plan.find(predicate) != std::string::npos);
            if (gets != 0) { AKK_TEST_CHECK(plan.find("indexes=age\n") != std::string::npos); }
            const auto explained = engine.stats();
            AKK_TEST_CHECK(explained.scansTotal == before.scansTotal && explained.getsTotal == before.getsTotal);
            const auto rows = view.toVector();
            AKK_TEST_CHECK(rows.size() == 2);
            AKK_TEST_CHECK((rows[0].id == 2 && rows[1].id == 3) || (rows[0].id == 3 && rows[1].id == 2));
            const auto after = engine.stats();
            AKK_TEST_CHECK(after.scansTotal == before.scansTotal + 1);
            AKK_TEST_CHECK(after.getsTotal == before.getsTotal + gets);
        };

        const auto typed = table.query([](auto row) { return row.age == 20U; });
        verify(typed, "access=index_scan", "predicate=typed_expression", 2);
        verify(typed.scanMode(ScanMode::FORCE_INDEX), "access=index_scan", "scan_mode=force_index", 2);
        verify(typed.scanMode(ScanMode::FORCE_TABLE_SCAN).where([](auto row) { return row.group >= 2U; }).limit(3),
               "access=table_scan", "reason=table_scan_requested", 0);

        const auto point = table.query([](auto row) { return row.id == 2U; });
        AKK_TEST_CHECK(point.scanMode(ScanMode::FORCE_INDEX).explain().starts_with("access=primary_key"));
        const auto beforeTablePoint = engine.stats();
        AKK_TEST_CHECK(point.scanMode(ScanMode::FORCE_TABLE_SCAN).count() == 1);
        AKK_TEST_CHECK(engine.stats().scansTotal == beforeTablePoint.scansTotal + 1);
        AKK_TEST_CHECK(engine.stats().getsTotal == beforeTablePoint.getsTotal);

        const auto unindexed = table.query([](auto row) { return row.group == 1U; });
        AKK_TEST_CHECK(unindexed.explain().starts_with("access=table_scan\nreason=no_usable_index"));
        const auto required = unindexed.scanMode(ScanMode::FORCE_INDEX);
        AKK_TEST_CHECK(required.explain().starts_with("access=unavailable\nreason=no_usable_index"));
        const auto beforeFailure = engine.stats();
        bool rejected = false;
        try { (void)required.count(); }
        catch (const std::logic_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
        AKK_TEST_CHECK(required.limit(0).explain().starts_with("access=empty\nreason=limit_zero"));
        AKK_TEST_CHECK(required.limit(0).count() == 0);
        AKK_TEST_CHECK(engine.stats().scansTotal == beforeFailure.scansTotal);
        AKK_TEST_CHECK(engine.stats().getsTotal == beforeFailure.getsTotal);

        using bc::Opcode;
        static constexpr std::array<uint8_t, 8> code{
            uint8_t(Opcode::LoadField), 0, 0, uint8_t(Opcode::PushConst), 0, 0, uint8_t(Opcode::Eq), uint8_t(Opcode::Return)
        };
        static constexpr std::array<uint8_t, 4> hostCode{uint8_t(Opcode::HostCallBool), 0, 0, uint8_t(Opcode::Return)};
        static constexpr std::array<bc::HostCallThunk<PlannerRecord>, 1> hostCalls{
            +[](const PlannerRecord& row, const void*) { return row.age == 20U; }
        };
        static constexpr std::array constants{bc::Value::uinteger(20)};
        static constexpr std::array fields{bc::makeTopLevelFieldBinding<&PlannerRecord::age, 1>("age")};
        static constexpr std::array hints{bc::PlanHint{bc::PlanHintOp::RequiredEq, 0, 0}};
        const bc::CompiledQueryDescriptor<PlannerRecord> descriptor{
            .code = code, .constants = constants, .fields = fields, .hostCalls = {}, .customOpcodes = {}, .planHints = hints
        };
        decltype(table)::QueryPlan defaultPlan;
        table.makeBytecodeQueryPlan(bc::PreparedQuery{descriptor}, defaultPlan);
        AKK_TEST_CHECK(defaultPlan.kind == decltype(table)::QuerySourceKind::INDEX);

        const auto bytecode = table.query(descriptor);
        verify(bytecode.scanMode(ScanMode::FORCE_INDEX), "access=index_scan", "predicate=raw_bytecode", 2);
        verify(bytecode.scanMode(ScanMode::FORCE_TABLE_SCAN).where(descriptor), "access=table_scan", "predicate=raw_bytecode", 0);
        verify(bytecode.where([](const PlannerRecord& row) { return row.group >= 2U; }).scanMode(ScanMode::FORCE_TABLE_SCAN),
               "access=table_scan", "filter=decoded_cpp", 0);
        auto host = descriptor;
        host.code = hostCode;
        host.hostCalls = hostCalls;
        verify(table.query(host).scanMode(ScanMode::FORCE_INDEX), "access=index_scan", "predicate=bytecode_with_cpp", 2);
    }

    void testCostBasedQueryPlanning() {
        namespace bc = akkaradb::query::bytecode;
        using akkaradb::query::ScanMode;
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto writer = db->table<&PlannerRecord::id>("planner_cost");
        writer.indexed<&PlannerRecord::age>();
        for (uint32_t id = 1; id <= 2000; ++id) { writer.put({id, id % 1000, 0}); }

        auto table = db->table<&PlannerRecord::id>("planner_cost");
        table.indexed<&PlannerRecord::age>();
        const auto broad = table.query([](auto row) { return row.age < 500U; });
        const auto narrow = table.query([](auto row) { return row.age == 997U; });
        AKK_TEST_CHECK(broad.explain().starts_with("access=index_scan\nreason=indexed_predicate"));
        table.analyzeQueryStatistics();

        auto& engine = db->engine();
        const auto before = engine.stats();
        const auto plan = broad.explain();
        AKK_TEST_CHECK(plan.starts_with("access=table_scan\nreason=cost_prefers_table_scan"));
        AKK_TEST_CHECK(plan.contains("estimated_table_rows=2000\n"));
        AKK_TEST_CHECK(plan.contains("estimated_index_candidates="));
        AKK_TEST_CHECK(broad.limit(8).explain().starts_with("access=index_scan\nreason=cost_prefers_index"));
        AKK_TEST_CHECK(narrow.explain().starts_with("access=index_scan\nreason=cost_prefers_index"));
        AKK_TEST_CHECK(broad.scanMode(ScanMode::FORCE_INDEX).explain().starts_with("access=index_scan\nreason=indexed_predicate"));
        AKK_TEST_CHECK(broad.scanMode(ScanMode::FORCE_TABLE_SCAN).limit(1).explain().starts_with(
            "access=table_scan\nreason=table_scan_requested"
        ));
        AKK_TEST_CHECK(engine.stats().scansTotal == before.scansTotal);
        AKK_TEST_CHECK(engine.stats().getsTotal == before.getsTotal);
        AKK_TEST_CHECK(!broad.limit(0).first());
        AKK_TEST_CHECK(engine.stats().scansTotal == before.scansTotal);
        AKK_TEST_CHECK(broad.count() == 1000);
        AKK_TEST_CHECK(engine.stats().scansTotal == before.scansTotal + 1);
        AKK_TEST_CHECK(engine.stats().getsTotal == before.getsTotal);
        AKK_TEST_CHECK(narrow.count() == 2);
        AKK_TEST_CHECK(engine.stats().getsTotal == before.getsTotal + 2);
        AKK_TEST_CHECK(broad.limit(8).count() == 8);

        static constexpr std::array code{
            uint8_t(bc::Opcode::LoadField), uint8_t{0}, uint8_t{0},
            uint8_t(bc::Opcode::PushConst), uint8_t{0}, uint8_t{0},
            uint8_t(bc::Opcode::Lt), uint8_t(bc::Opcode::Return)
        };
        static constexpr std::array constants{bc::Value::uinteger(500)};
        static constexpr std::array fields{bc::makeTopLevelFieldBinding<&PlannerRecord::age, 1>("age")};
        static constexpr std::array hints{bc::PlanHint{bc::PlanHintOp::Lt, 0, 0}};
        const auto compiled = table.query(bc::CompiledQueryDescriptor<PlannerRecord>{
            .code = code, .constants = constants, .fields = fields, .planHints = hints
        });
        AKK_TEST_CHECK(compiled.explain().starts_with("access=table_scan\nreason=cost_prefers_table_scan"));
        AKK_TEST_CHECK(compiled.limit(8).explain().starts_with("access=index_scan\nreason=cost_prefers_index"));
        const auto beforeCompiled = engine.stats();
        AKK_TEST_CHECK(compiled.count() == 1000);
        AKK_TEST_CHECK(engine.stats().getsTotal == beforeCompiled.getsTotal);

        const auto checkFirst = [&](const auto& view) {
            const auto beforeFirst = engine.stats();
            const auto first = view.first();
            AKK_TEST_CHECK(first && first->value.age == 0);
            AKK_TEST_CHECK(engine.stats().scansTotal == beforeFirst.scansTotal + 1);
            AKK_TEST_CHECK(engine.stats().getsTotal > beforeFirst.getsTotal);
        };
        checkFirst(broad);
        checkFirst(compiled);
        const auto filtered = compiled.limit(4).where([](const PlannerRecord& row) { return row.age == 1; }).first();
        AKK_TEST_CHECK(filtered && filtered->value.age == 1);
        checkLookup(engine, table.query([](auto row) { return row.id == 2U; }), std::optional<uint64_t>{2});
    }

    void testNumericIndexBoundaries() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto plain = db->table<&CompareRecord::id>("comparison_plain");
        auto indexed = db->table<&CompareRecord::id>("comparison_indexed");
        indexed.indexed<&CompareRecord::number>().indexed<&CompareRecord::integer>().indexed<&CompareRecord::active>();
        const double nan = std::numeric_limits<double>::quiet_NaN();
        for (auto* table : {&plain, &indexed}) {
            table->put({1, -0.0, 1, true});
            table->put({2, +0.0, std::numeric_limits<int64_t>::max(), false});
            table->put({3, -nan, 1, false});
            table->put({4, +nan, 1, false});
            table->put({5, -1.0, 1, false});
            table->put({6, +1.0, 1, false});
        }
        const auto check = [&](const auto& expr, std::vector<uint64_t> expected) {
            for (auto* table : {&plain, &indexed}) {
                std::vector<uint64_t> actual;
                for (const auto& row : table->query(expr)) { actual.push_back(row.id); }
                std::sort(actual.begin(), actual.end());
                AKK_TEST_CHECK(actual == expected);
            }
        };
        const akkaradb::query::Column<&CompareRecord::number> number;
        const akkaradb::query::Column<&CompareRecord::integer> integer;
        const akkaradb::query::Column<&CompareRecord::active> active;
        check(number == +0.0, {1, 2});
        check(number.in({-0.0, +0.0}), {1, 2});
        check(number >= +0.0, {1, 2, 6});
        check(number <= -0.0, {1, 2, 5});
        check(number > -0.0, {6});
        check(number < +0.0, {5});
        check(number >= 1.0, {6});
        check(number <= -1.0, {5});
        check(integer < (uint64_t{1} << 63), {1, 2, 3, 4, 5, 6});
        check(integer >= (uint64_t{1} << 63), {});
        check(active == true, {1});
    }

    void testMixedWidthPrimaryKeyJoin() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto left = db->table<&JoinLeft::id>("mixed_join_left");
        auto right = db->table<&JoinRight::id>("mixed_join_right");
        left.put({1, 1});
        left.put({2, 257});
        right.put({1, 1});
        const auto byKey = left.join<&JoinLeft::key, &JoinRight::id>(right).toVector();
        const auto byField = left.join<&JoinLeft::key, &JoinRight::matchingValue>(right).toVector();
        AKK_TEST_CHECK(byKey.size() == 1 && byKey.front().left.id == 1);
        AKK_TEST_CHECK(byField.size() == 1 && byField.front().left.id == 1);
    }

    void testMixedNumericAndNegatedNull() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto plain = db->table<&MixedRecord::id>("planner_mixed_plain");
        auto indexed = db->table<&MixedRecord::id>("planner_mixed_indexed");
        indexed.indexed<&MixedRecord::age>().indexed<&MixedRecord::signedValue>()
            .indexed<&MixedRecord::wideValue>().indexed<&MixedRecord::measurement>()
            .indexed<&MixedRecord::wideMeasurement>().indexed<&MixedRecord::score>();

        for (auto* table : {&plain, &indexed}) {
            table->put(MixedRecord{1, 1, -3, 9007199254740992ULL, 1.0F, 9007199254740992.0, 7});
            table->put(MixedRecord{2, 2, -2, 9007199254740993ULL, 2.0F, 0.0, std::nullopt});
            table->put(MixedRecord{3, 3, -1, 0, 3.0F, 0.0, 9});
        }

        const auto check = [&](const auto& expr, std::vector<uint64_t> expected) {
            const auto ids = [&](const auto& table) {
                std::vector<uint64_t> result;
                for (const auto& row : table.query(expr)) { result.push_back(row.value.id); }
                std::sort(result.begin(), result.end());
                return result;
            };
            AKK_TEST_CHECK(ids(plain) == expected);
            AKK_TEST_CHECK(ids(indexed) == expected);
        };

        const akkaradb::query::Column<&MixedRecord::age> age;
        const akkaradb::query::Column<&MixedRecord::signedValue> signedValue;
        const akkaradb::query::Column<&MixedRecord::wideValue> wideValue;
        const akkaradb::query::Column<&MixedRecord::measurement> measurement;
        const akkaradb::query::Column<&MixedRecord::wideMeasurement> wideMeasurement;
        const akkaradb::query::Column<&MixedRecord::score> score;
        check(age < 2.5, {1, 2});
        check(age >= 2.5, {3});
        check(2.5 > age, {1, 2});
        check(signedValue > -2.5, {2, 3});
        check(signedValue <= -2.5, {1});
        check(age.in({2.0, 3.5}), {2});
        check(wideValue == 9007199254740992.0, {1, 2});
        check(measurement < 2.00000001, {1, 2});
        check(wideMeasurement == 9007199254740993ULL, {1});
        check(!score.isNull(), {1, 3});
        check(!score.isNotNull(), {2});
        check(!score.isNull() && age < 2.5, {1});
    }

    void testAndRangeIntersection() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_and");
        table.indexed<&PlannerRecord::age>();

        for (uint32_t i = 0; i < 100; ++i) { table.put(PlannerRecord{i, i, i % 3}); }

        const auto expr = akkaradb::query::Column<&PlannerRecord::age>{} >= 20U
            && akkaradb::query::Column<&PlannerRecord::age>{} < 30U;
        const auto rows = table.query(expr).toVector();
        AKK_TEST_CHECK(rows.size() == 10);
        for (const auto& row : rows) {
            AKK_TEST_CHECK(row.value.age >= 20U);
            AKK_TEST_CHECK(row.value.age < 30U);
        }
    }

    void testAndContradiction() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_and_contradiction");
        table.indexed<&PlannerRecord::age>();

        for (uint32_t i = 0; i < 100; ++i) { table.put(PlannerRecord{i, i, i % 3}); }

        const auto expr = akkaradb::query::Column<&PlannerRecord::age>{} == 5U
            && akkaradb::query::Column<&PlannerRecord::age>{} == 6U;
        const auto rows = table.query(expr).toVector();
        AKK_TEST_CHECK(rows.empty());
    }

    void testAndInRangeIntersection() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_and_in_range");
        table.indexed<&PlannerRecord::age>();

        for (uint32_t i = 0; i < 100; ++i) { table.put(PlannerRecord{i, i, i % 3}); }

        const auto expr = akkaradb::query::Column<&PlannerRecord::age>{}.in({10U, 20U, 30U})
            && akkaradb::query::Column<&PlannerRecord::age>{} >= 20U
            && akkaradb::query::Column<&PlannerRecord::age>{} < 30U;
        const auto rows = table.query(expr).toVector();
        AKK_TEST_CHECK(rows.size() == 1);
        AKK_TEST_CHECK(rows.front().value.age == 20U);
    }

    void testOrRangeMerge() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_or");
        table.indexed<&PlannerRecord::age>();

        for (uint32_t i = 0; i < 100; ++i) { table.put(PlannerRecord{i, i, i % 3}); }

        const auto expr = akkaradb::query::Column<&PlannerRecord::age>{} < 20U
            || akkaradb::query::Column<&PlannerRecord::age>{} < 30U;
        const auto rows = table.query(expr).toVector();
        AKK_TEST_CHECK(rows.size() == 30);
        for (const auto& row : rows) { AKK_TEST_CHECK(row.value.age < 30U); }
    }

    void testOrInDedupe() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&PlannerRecord::id>("planner_or_in_dedupe");
        table.indexed<&PlannerRecord::age>();

        for (uint32_t i = 0; i < 100; ++i) { table.put(PlannerRecord{i, i, i % 3}); }

        const auto expr = akkaradb::query::Column<&PlannerRecord::age>{}.in({1U, 2U, 3U})
            || akkaradb::query::Column<&PlannerRecord::age>{}.in({3U, 4U});
        const auto rows = table.query(expr).toVector();
        AKK_TEST_CHECK(rows.size() == 4);
    }
}

int main() {
    akkaradb::test::installMsvcTestErrorHandlers();

    testAndRangeIntersection();
    testAndContradiction();
    testAndInRangeIntersection();
    testOrRangeMerge();
    testOrInDedupe();
    testPrimaryKeyPointLookup();
    testBytecodePrimaryKeyPointLookup();
    testScanModesAndExplain();
    testCostBasedQueryPlanning();
    testMixedNumericAndNegatedNull();
    testNumericIndexBoundaries();
    testMixedWidthPrimaryKeyJoin();
    std::printf("AkkaraDB query planner smoke test passed\n");
    return 0;
}
