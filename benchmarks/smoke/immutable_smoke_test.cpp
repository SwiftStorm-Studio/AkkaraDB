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

#include <cstdint>
#include <array>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>

namespace {
    struct Record {
        uint64_t id;
        akkaradb::Immutable<std::string> value;
    };


    template <typename F>
    void requireRejected(F&& f) {
        bool rejected = false;
        try { f(); }
        catch (const std::runtime_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
    }

    void testAssignments() {
        auto value = akkaradb::Immutable<std::string>::persisted("first");
        akkaradb::Immutable<std::string> replacement{"second"};
        requireRejected([&] { value = replacement; });
        requireRejected([&] { value = akkaradb::Immutable<std::string>{"second"}; });
        AKK_TEST_CHECK(value.get() == "first" && value.sealed());

        value = akkaradb::Immutable<std::string>{"first"};
        AKK_TEST_CHECK(value.get() == "first" && value.sealed());

        akkaradb::Immutable<std::string> fresh{"original"};
        fresh = akkaradb::Immutable<std::string>{"updated"};
        AKK_TEST_CHECK(fresh.get() == "updated" && !fresh.sealed());
    }

    void testGetIntoReusesEntity() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Record::id>("immutable_read_into");
        table.put(Record{1, "first"});
        table.put(Record{2, "second"});
        Record out{};
        AKK_TEST_CHECK(table.getInto(1, out));
        AKK_TEST_CHECK(out.value.get() == "first" && out.value.sealed());
        AKK_TEST_CHECK(table.getInto(2, out));
        AKK_TEST_CHECK(out.value.get() == "second" && out.value.sealed());
        requireRejected([&] { out.value = std::string{"changed"}; });
    }

    void testPutChecksNestedImmutableWithoutIndexes() {
        struct Payload {
            akkaradb::Immutable<std::string> fixed;
            uint32_t ordinary;
        };
        struct Row {
            uint64_t id;
            std::optional<Payload> payload;
        };
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("immutable_nested_put");
        table.put({1, Payload{"fixed", 1}});
        table.put({1, Payload{"fixed", 2}});
        requireRejected([&] { table.put({1, Payload{"changed", 3}}); });
        const auto row = table.get(1);
        AKK_TEST_CHECK(row && row->payload && row->payload->fixed.get() == "fixed" && row->payload->ordinary == 2);
    }

    void testNestedDecodeInto() {
        using Value = akkaradb::Immutable<std::string>;
        struct Nested {
            std::optional<Value> optional;
            std::array<Value, 1> array;
            std::pair<Value, int32_t> pair;
            std::tuple<Value, int32_t> tuple;
        };
        const auto first = akkaradb::binpack::BinPack::encode(Nested{"one", {"one"}, {"one", 1}, {"one", 1}});
        const auto second = akkaradb::binpack::BinPack::encode(Nested{"two", {"two"}, {"two", 2}, {"two", 2}});
        Nested out{};
        AKK_TEST_CHECK(akkaradb::binpack::BinPack::decodeInto(std::span<const uint8_t>{first}, out));
        AKK_TEST_CHECK(akkaradb::binpack::BinPack::decodeInto(std::span<const uint8_t>{second}, out));
        AKK_TEST_CHECK(out.optional->get() == "two" && out.optional->sealed());
        AKK_TEST_CHECK(out.array[0].get() == "two" && out.array[0].sealed());
        AKK_TEST_CHECK(out.pair.first.get() == "two" && out.pair.first.sealed());
        AKK_TEST_CHECK(std::get<0>(out.tuple).get() == "two" && std::get<0>(out.tuple).sealed());
    }
}

int main() {
    akkaradb::test::installMsvcTestErrorHandlers();
    testAssignments();
    testGetIntoReusesEntity();
    testPutChecksNestedImmutableWithoutIndexes();
    testNestedDecodeInto();
    return 0;
}
