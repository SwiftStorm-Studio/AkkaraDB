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
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#endif

struct Parent {
    uint64_t id;
    uint64_t code;
};
struct Child {
    uint64_t id;
    uint64_t parent;
    uint64_t group;
    std::string name;
};
struct OptionalChild {
    uint64_t id;
    std::optional<uint64_t> parent;
};
struct SelfReference {
    uint64_t id;
    uint64_t code;
    std::optional<uint64_t> parent;
};
AKKARADB_REF_ENTITY(Parent, id);
AKKARADB_REF_ENTITY(Child, id);
AKKARADB_REF_ENTITY(OptionalChild, id);
AKKARADB_REF_ENTITY(SelfReference, id);

struct NarrowParent { uint32_t id; uint64_t code; };
struct MixedChild { uint64_t id; uint64_t parent; uint32_t code; };
struct SharedKeyChild { uint64_t id; uint64_t group; };
AKKARADB_REF_ENTITY(NarrowParent, id);
AKKARADB_REF_ENTITY(MixedChild, id);
AKKARADB_REF_ENTITY(SharedKeyChild, id);

namespace {
    void testParallelInserts() {
        constexpr uint64_t workers = 8, perWorker = 256;
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        std::barrier start{static_cast<std::ptrdiff_t>(workers)};
        std::vector<std::future<void>> tasks;
        for (uint64_t n = 0; n < workers; ++n) {
            tasks.push_back(std::async(std::launch::async, [&, n] {
                auto table = db->table<&Parent::id>("parallel_insert");
                start.arrive_and_wait();
                table.put({0, n});
                for (uint64_t i = 0; i < perWorker; ++i) {
                    const uint64_t key = 1 + n * perWorker + i;
                    table.put({key, key * 2});
                }
            }));
        }
        for (auto& task : tasks) { task.get(); }
        auto table = db->table<&Parent::id>("parallel_insert");
        std::unordered_set<akkaradb::RowId> rowIds;
        for (uint64_t key = 0; key <= workers * perWorker; ++key) {
            const auto row = table.get(key);
            const auto rowId = table.rowIdOf(key);
            AKK_TEST_CHECK(row && row->id == key && (key == 0 ? row->code < workers : row->code == key * 2));
            AKK_TEST_CHECK(rowId && rowIds.insert(*rowId).second && table.primaryKeyOf(*rowId) == key);
        }
    }

    namespace fs = std::filesystem;

    void crashDuringInsert(const fs::path& dir, const char* point) {
        auto db = akkaradb::AkkaraDB::open(dir);
        auto table = db->table<&Parent::id>("crash_insert");
        table.indexed<&Parent::code>();
#ifdef _WIN32
        AKK_TEST_CHECK(_putenv_s("AKKARADB_TEST_CRASH_POINT", point) == 0);
#else
        AKK_TEST_CHECK(setenv("AKKARADB_TEST_CRASH_POINT", point, 1) == 0);
#endif
        table.put({2, 22});
        std::quick_exit(87);
    }

    void testAtomicInsertRecovery(const fs::path& executable) {
        const auto root = fs::temp_directory_path() / ("akkaradb-packed-publication-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        for (const std::string point : {"packed.insert.before_wal_commit", "packed.insert.after_wal_commit", "packed.insert.after_apply_record"}) {
            const auto dir = root / point;
            akkaradb::RowId reserved = 0;
            uint64_t lastSeedSequence = 0;
            {
                auto db = akkaradb::AkkaraDB::open(dir);
                auto table = db->table<&Parent::id>("crash_insert");
                table.indexed<&Parent::code>();
                table.put({1, 11});
                std::array<uint8_t, 8> counterKey{};
                akkaradb::detail::writeLe64(akkaradb::detail::fnv1a64("crash_insert:sys:nextrow"), counterKey.data());
                const auto upperBound = db->engine().get(counterKey);
                AKK_TEST_CHECK(upperBound.has_value());
                reserved = akkaradb::binpack::BinPack::decode<akkaradb::RowId>(*upperBound);
                lastSeedSequence = db->engine().stats().currentSeq;
            }
            const std::string command = "\"" + executable.string() + "\" --crash-insert \"" + dir.string() + "\" " + point;
#ifdef _WIN32
            AKK_TEST_CHECK(std::system(("\"" + command + "\"").c_str()) == 86);
#else
            const int code = std::system(command.c_str());
            AKK_TEST_CHECK(WIFEXITED(code) && WEXITSTATUS(code) == 86);
#endif
            auto db = akkaradb::AkkaraDB::open(dir);
            AKK_TEST_CHECK(db->engine().stats().currentSeq == lastSeedSequence + 2);
            auto table = db->table<&Parent::id>("crash_insert");
            table.indexed<&Parent::code>();
            const bool committed = point != "packed.insert.before_wal_commit";
            AKK_TEST_CHECK(table.get(2).has_value() == committed);
            AKK_TEST_CHECK(table.rowIdOf(2) == (committed ? std::optional{reserved} : std::nullopt));
            AKK_TEST_CHECK(table.primaryKeyOf(reserved) == (committed ? std::optional<uint64_t>{2} : std::nullopt));
            AKK_TEST_CHECK(table.findBy<&Parent::code>(22).has_value() == committed);
            table.put({3, 33});
            AKK_TEST_CHECK(table.rowIdOf(3) > reserved);
        }
        fs::remove_all(root);
    }

    void testAtomicInsertWithBlob() {
        akkaradb::AkkaraDB::Options options;
        options.dataDir = fs::temp_directory_path() / ("akkaradb-packed-publication-blob-" +
            std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        options.overrides.blobThresholdBytes = 128;
        const std::string payload(8'192, 'a');
        akkaradb::RowId id;
        {
            auto db = akkaradb::AkkaraDB::open(options);
            auto table = db->table<&Child::id>("group_blob");
            table.put({10, 0, 0, payload});
            id = table.rowIdOf(10).value();
            AKK_TEST_CHECK(db->engine().stats().blobPutsTotal == 1);
            db->engine().forceFlush();
        }
        {
            auto db = akkaradb::AkkaraDB::open(options);
            auto table = db->table<&Child::id>("group_blob");
            const auto recovered = table.getByRowId(id);
            AKK_TEST_CHECK(recovered && recovered->id == 10 && recovered->name == payload && table.rowIdOf(10) == id);
        }
        fs::remove_all(options.dataDir);
    }

    template <typename F>
    void expectRejected(F&& fn) {
        bool rejected = false;
        try { fn(); }
        catch (const std::runtime_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
    }

    // Inspect the prefix index itself so a table scan cannot hide missing or stale entries.
    template <typename Table>
    size_t countNameIndexEntries(Table& table, std::string_view prefix) {
        using namespace akkaradb;
        std::vector<uint8_t> start(8);
        detail::writeLe64(detail::fnv1a64(std::string{table.tableName()} + ":pfx:name"), start.data());
        for (const unsigned char ch : prefix) {
            start.push_back(ch);
            if (ch == 0) { start.push_back(0xff); }
        }
        auto end = start;
        if (!detail::incrementLexicographicBytes(end.data(), end.size())) { end.clear(); }
        return table.engine().count(start, end);
    }

    void testPutUpdatesOnlyChangedIndexes() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Child::id>("put_index_changes");
        table.indexed<&Child::group>().prefixIndexed<&Child::name>();
        const std::string beforeName{"a\0old", 5};
        const std::string afterName{"a\0new", 5};
        table.put({10, 1, 42, beforeName});
        const auto rowId = table.rowIdOf(10);
        AKK_TEST_CHECK(rowId.has_value());

        const auto update = [&](const Child& row, uint64_t expectedPuts, uint64_t expectedRemoves) {
            const auto before = db->engine().stats();
            table.put(row);
            const auto after = db->engine().stats();
            AKK_TEST_CHECK(after.putsTotal - before.putsTotal == expectedPuts);
            AKK_TEST_CHECK(after.removesTotal - before.removesTotal == expectedRemoves);
            const auto updated = table.getByRowId(*rowId);
            AKK_TEST_CHECK(updated && updated->id == row.id && updated->parent == row.parent &&
                           updated->group == row.group && updated->name == row.name);
            AKK_TEST_CHECK(table.rowIdOf(row.id) == rowId);
        };
        const auto prefixCount = [&](const std::string& name) {
            return countNameIndexEntries(table, name);
        };
        update({10, 2, 42, beforeName}, 1, 0);
        AKK_TEST_CHECK(table.findBy<&Child::group>(42).has_value());
        AKK_TEST_CHECK(prefixCount(beforeName) == 1);

        update({10, 2, 43, beforeName}, 2, 1);
        AKK_TEST_CHECK(!table.findBy<&Child::group>(42).has_value());
        AKK_TEST_CHECK(table.findBy<&Child::group>(43).has_value());
        AKK_TEST_CHECK(prefixCount(beforeName) == 1);

        update({10, 2, 43, afterName}, 2, 1);
        AKK_TEST_CHECK(table.findBy<&Child::group>(43).has_value());
        AKK_TEST_CHECK(prefixCount(beforeName) == 0 && prefixCount(afterName) == 1);

        table.put({20, 1, 44, "next"});
        AKK_TEST_CHECK(table.rowIdOf(20) == *rowId + 1);
    }

    void testPutKeepsAndRepairsRowIdMapping() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Parent::id>("row_id_repair");
        auto& engine = db->engine();
        table.put({1, 10});
        const auto rowId = table.rowIdOf(1);
        AKK_TEST_CHECK(rowId.has_value());

        const auto update = [&](uint64_t code, uint64_t expectedPuts) {
            const auto before = engine.stats();
            table.put({1, code});
            const auto after = engine.stats();
            AKK_TEST_CHECK(after.getsTotal - before.getsTotal == 2);
            AKK_TEST_CHECK(after.putsTotal - before.putsTotal == expectedPuts);
            AKK_TEST_CHECK(table.rowIdOf(1) == rowId && table.primaryKeyOf(*rowId) == 1);
            const auto row = table.getByRowId(*rowId);
            AKK_TEST_CHECK(row && row->id == 1 && row->code == code);
        };
        update(11, 1);

        std::array<uint8_t, 16> reverseKey{};
        akkaradb::detail::writeLe64(akkaradb::detail::fnv1a64("row_id_repair:sys:row2pk"), reverseKey.data());
        for (size_t i = 0; i < 8; ++i) { reverseKey[8 + i] = static_cast<uint8_t>(*rowId >> (8 * (7 - i))); }
        engine.remove(reverseKey);
        AKK_TEST_CHECK(!table.primaryKeyOf(*rowId));
        update(12, 2);

        const std::array<uint8_t, 8> wrongPk{0, 0, 0, 0, 0, 0, 0, 9};
        engine.put(reverseKey, wrongPk);
        AKK_TEST_CHECK(table.primaryKeyOf(*rowId) == 9);
        update(13, 2);
        update(14, 1);
    }

    void testUpdateHookCanReenterTable() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Parent::id>("row_id_reentrant_hook");
        table.put({1, 10});
        const auto rowId = table.rowIdOf(1);
        AKK_TEST_CHECK(rowId.has_value());
        table.onUpdate<&Parent::code>([&](const Parent& oldRow, Parent&) { table.remove(oldRow.id); });
        table.put({1, 20});
        AKK_TEST_CHECK(table.rowIdOf(1) == rowId && table.primaryKeyOf(*rowId) == 1);
        const auto row = table.getByRowId(*rowId);
        AKK_TEST_CHECK(row && row->code == 20);
    }

    void testPutAddsLateRegisteredIndexes() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Child::id>("put_late_indexes");
        table.put({1, 1, 42, "before"});
        table.indexed<&Child::group>().prefixIndexed<&Child::name>();
        AKK_TEST_CHECK(!table.findBy<&Child::group>(42).has_value() && countNameIndexEntries(table, "bef") == 0);
        table.put({1, 2, 42, "before"});
        const auto row = table.findBy<&Child::group>(42);
        AKK_TEST_CHECK(row && row->id == 1 && row->parent == 2);
        AKK_TEST_CHECK(countNameIndexEntries(table, "bef") == 1);
    }

    void testMixedWidthForeignKeys() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&NarrowParent::id>("mixed_parents").table<&MixedChild::id>("mixed_children")
            .foreignKey<&MixedChild::parent, &NarrowParent::id>()
            .foreignKey<&MixedChild::code, &NarrowParent::code>({}, akkaradb::OnUpdate::Cascade).open();
        auto& parents = schema.table<NarrowParent>();
        auto& children = schema.table<MixedChild>();
        constexpr auto high = uint64_t{1} << 32;
        parents.put({1, 42});
        children.put({10, 1, 42});
        AKK_TEST_CHECK(children.exists(10));
        expectRejected([&] { children.put({11, high + 1, 42}); });
        expectRejected([&] { children.put({12, 1, 43}); });
        AKK_TEST_CHECK(!children.exists(11) && !children.exists(12));
        expectRejected([&] { parents.put({1, high + 42}); });
        AKK_TEST_CHECK(parents.get(1)->code == 42 && children.get(10)->code == 42);
        parents.put({1, 43});
        AKK_TEST_CHECK(children.get(10)->code == 43);
    }

    void testCascadeMovesChildPrimaryKey() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&Parent::id>("shared_parents").table<&SharedKeyChild::id>("shared_children")
            .foreignKey<&SharedKeyChild::id, &Parent::code>({}, akkaradb::OnUpdate::Cascade).open();
        auto& parents = schema.table<Parent>();
        auto& children = schema.table<SharedKeyChild>();
        children.indexed<&SharedKeyChild::group>();
        parents.put({1, 42});
        parents.put({2, 44});
        children.put({42, 5});
        children.put({44, 6});
        const auto rowId = children.rowIdOf(42);
        AKK_TEST_CHECK(rowId.has_value());

        expectRejected([&] { parents.put({1, 44}); });
        AKK_TEST_CHECK(parents.get(1)->code == 42 && children.rowIdOf(42) == rowId);
        parents.put({1, 43});
        AKK_TEST_CHECK(!children.exists(42) && !children.rowIdOf(42));
        AKK_TEST_CHECK(children.rowIdOf(43) == rowId && children.primaryKeyOf(*rowId) == 43);
        AKK_TEST_CHECK(children.findBy<&SharedKeyChild::group>(5)->id == 43);
        AKK_TEST_CHECK(children.get(44)->group == 6);
    }

    void testUpdateHookCannotRewritePrimaryKey() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Parent::id>("hook_pk");
        table.indexed<&Parent::code>();
        table.put({1, 10});
        const auto rowId = table.rowIdOf(1);
        table.onUpdate<&Parent::code>([](const Parent&, Parent& row) {
            if (row.code == 20) { row.id = 2; }
        });
        expectRejected([&] { table.put({1, 20}); });
        expectRejected([&] { table.updatePrimaryKey(1, {3, 20}); });
        AKK_TEST_CHECK(table.get(1)->id == 1 && table.rowIdOf(1) == rowId);
        AKK_TEST_CHECK(!table.exists(2) && !table.rowIdOf(2) && !table.exists(3) && !table.rowIdOf(3));
        AKK_TEST_CHECK(table.findBy<&Parent::code>(10)->id == 1);
        table.updatePrimaryKey(1, {3, 30});
        AKK_TEST_CHECK(table.get(3)->id == 3 && table.rowIdOf(3) == rowId);
    }

    void testRejectedPutPreservesIndexes() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto parents = db->table<&Parent::id>("parents");
        auto children = db->table<&Child::id>("children");
        children.indexed<&Child::group>().prefixIndexed<&Child::name>().foreignKey<&Child::parent>(parents);
        parents.put({1, 10});
        children.put({1, 1, 42, "before"});
        AKK_TEST_CHECK(children.findBy<&Child::group>(42).has_value());
        AKK_TEST_CHECK(countNameIndexEntries(children, "bef") == 1);

        bool rejected = false;
        try { children.put({1, 999, 43, "after"}); }
        catch (const std::runtime_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
        const auto row = children.get(1);
        AKK_TEST_CHECK(row && row->parent == 1 && row->group == 42 && row->name == "before");
        AKK_TEST_CHECK(children.findBy<&Child::group>(42).has_value());
        AKK_TEST_CHECK(countNameIndexEntries(children, "bef") == 1);

        children.put({1, 1, 43, "after"});
        AKK_TEST_CHECK(!children.findBy<&Child::group>(42).has_value());
        AKK_TEST_CHECK(children.findBy<&Child::group>(43).has_value());
        AKK_TEST_CHECK(countNameIndexEntries(children, "bef") == 0);
        AKK_TEST_CHECK(countNameIndexEntries(children, "aft") == 1);
    }

    void testCascadeNonPrimaryKeyUpdate() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&Parent::id>("parents").table<&Child::id>("children")
            .foreignKey<&Child::parent, &Parent::code>({}, akkaradb::OnUpdate::Cascade).open();
        auto& parents = schema.table<Parent>();
        auto& children = schema.table<Child>();
        parents.put({1, 10});
        parents.put({2, 30});
        children.put({1, 10, 42, "one"});
        children.put({2, 10, 43, "two"});
        children.put({3, 30, 44, "other"});
        const auto rowId = parents.rowIdOf(1);

        parents.put({1, 20});
        AKK_TEST_CHECK(parents.get(1)->code == 20);
        AKK_TEST_CHECK(parents.rowIdOf(1) == rowId);
        AKK_TEST_CHECK(children.get(1)->parent == 20);
        AKK_TEST_CHECK(children.get(2)->parent == 20);
        AKK_TEST_CHECK(children.get(3)->parent == 30);
        children.put({4, 20, 45, "new"});
        bool rejected = false;
        try { children.put({5, 10, 46, "old"}); }
        catch (const std::runtime_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
    }

    void testRestrictNonPrimaryKeyUpdate() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&Parent::id>("parents").table<&Child::id>("children")
            .foreignKey<&Child::parent, &Parent::code>({}, akkaradb::OnUpdate::Restrict).open();
        auto& parents = schema.table<Parent>();
        auto& children = schema.table<Child>();
        parents.put({1, 10});
        children.put({1, 10, 42, "child"});
        parents.put({1, 10});
        bool rejected = false;
        try { parents.put({1, 20}); }
        catch (const std::runtime_error&) { rejected = true; }
        AKK_TEST_CHECK(rejected);
        AKK_TEST_CHECK(parents.get(1)->code == 10);
        AKK_TEST_CHECK(parents.findBy<&Parent::code>(10).has_value());
        AKK_TEST_CHECK(!parents.findBy<&Parent::code>(20).has_value());
        AKK_TEST_CHECK(children.get(1)->parent == 10);
    }

    void testSetNullNonPrimaryKeyUpdate() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&Parent::id>("parents").table<&OptionalChild::id>("children")
            .foreignKey<&OptionalChild::parent, &Parent::code>({}, akkaradb::OnUpdate::SetNull).open();
        auto& parents = schema.table<Parent>();
        auto& children = schema.table<OptionalChild>();
        parents.put({1, 10});
        children.put({1, 10});
        parents.put({1, 20});
        AKK_TEST_CHECK(parents.get(1)->code == 20);
        AKK_TEST_CHECK(!children.get(1)->parent.has_value());
    }

    void testSelfReferencingCascade() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto schema = db->schema().table<&SelfReference::id>("nodes")
            .foreignKey<&SelfReference::parent, &SelfReference::code>({}, akkaradb::OnUpdate::Cascade).open();
        auto& nodes = schema.table<SelfReference>();
        nodes.put({1, 10, std::nullopt});
        nodes.put({2, 30, 10});
        nodes.put({1, 20, std::nullopt});
        AKK_TEST_CHECK(nodes.get(1)->code == 20);
        AKK_TEST_CHECK(nodes.get(2)->parent == 20);
    }
    void testTableTransaction() {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto parents = db->table<&Parent::id>("transaction_parents");
        auto children = db->table<&Child::id>("transaction_children");
        (void)parents.index<&Parent::code>();
        parents.put({1, 10});
        const auto rowId = parents.rowIdOf(1);
        {
            auto tx = db->begin();
            parents.put({1, 20});
            parents.put({2, 30});
            children.put({1, 20, 42, "child"});
            AKK_TEST_CHECK(parents.get(1)->code == 20);
            AKK_TEST_CHECK(parents.findBy<&Parent::code>(20).has_value());
            AKK_TEST_CHECK(parents.count() == 2);
            AKK_TEST_CHECK(parents.rowIdOf(1) == rowId);
        }
        AKK_TEST_CHECK(parents.get(1)->code == 10);
        AKK_TEST_CHECK(!parents.exists(2) && !children.exists(1));
        AKK_TEST_CHECK(!parents.findBy<&Parent::code>(20));
        {
            auto tx = db->begin();
            parents.updatePrimaryKey(1, {3, 40});
            children.put({1, 40, 42, "child"});
            tx.commit();
        }
        AKK_TEST_CHECK(!parents.exists(1) && parents.get(3)->code == 40);
        AKK_TEST_CHECK(parents.rowIdOf(3) == rowId && children.exists(1));
        {
            auto tx = db->begin();
            parents.remove(3);
            AKK_TEST_CHECK(!parents.exists(3));
            tx.rollback();
        }
        AKK_TEST_CHECK(parents.exists(3));
        {
            auto tx = db->begin();
            bool nestedRejected = false;
            try { auto nested = db->begin(); }
            catch (const std::logic_error&) { nestedRejected = true; }
            AKK_TEST_CHECK(nestedRejected);
            parents.put({4, 50});
            bool mutationRejected = false;
            try { parents.updatePrimaryKey(999, {5, 60}); }
            catch (const std::runtime_error&) { mutationRejected = true; }
            AKK_TEST_CHECK(mutationRejected);
            bool commitRejected = false;
            try { tx.commit(); }
            catch (const std::logic_error&) { commitRejected = true; }
            AKK_TEST_CHECK(commitRejected);
        }
        AKK_TEST_CHECK(!parents.exists(4));
        parents.put({4, 50});
        AKK_TEST_CHECK(parents.rowIdOf(4) != rowId);
    }

}

int main(int argc, char** argv) {
    akkaradb::test::installMsvcTestErrorHandlers();
    if (argc == 4 && std::string_view{argv[1]} == "--crash-insert") { crashDuringInsert(argv[2], argv[3]); }
    testTableTransaction();
    testParallelInserts();
    testAtomicInsertRecovery(fs::absolute(argv[0]));
    testAtomicInsertWithBlob();
    testPutUpdatesOnlyChangedIndexes();
    testPutKeepsAndRepairsRowIdMapping();
    testUpdateHookCanReenterTable();
    testPutAddsLateRegisteredIndexes();
    testRejectedPutPreservesIndexes();
    testCascadeNonPrimaryKeyUpdate();
    testRestrictNonPrimaryKeyUpdate();
    testSetNullNonPrimaryKeyUpdate();
    testSelfReferencingCascade();
    testMixedWidthForeignKeys();
    testCascadeMovesChildPrimaryKey();
    testUpdateHookCannotRewritePrimaryKey();
    std::printf("AkkaraDB packed table mutation smoke test passed\n");
    return 0;
}
