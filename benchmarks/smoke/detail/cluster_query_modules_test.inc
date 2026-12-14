/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

struct ModuleRow { uint64_t id; int score; std::string label; };
struct ModuleTag { uint64_t id; int score; };

struct ScoreProjection {
    using Input = ModuleRow;
    using Capture = int;
    using Output = std::pair<uint64_t, int>;
    static constexpr uint64_t id = 71, version = 1, schemaFingerprint = 0x7101;

    static std::optional<Output> map(const Input& row, Capture threshold) {
        if (row.score < threshold) { return {}; }
        return Output{row.id, row.score * 2};
    }
};

struct ScoreOrder : ScoreProjection {
    static constexpr uint64_t id = 72;
    static bool before(const Output& a, const Output& b) { return a.second > b.second; }
};

struct ScoreTotals : ScoreProjection {
    static constexpr uint64_t id = 73;
    static std::optional<Output> map(const Input& row, Capture threshold) {
        if (row.score < threshold) { return {}; }
        return Output{1, row.score};
    }
    static Output merge(const Output& a, const Output& b) {
        return {a.first + b.first, a.second + b.second};
    }
};

struct ScoreJoin : ScoreProjection {
    using Right = ModuleTag;
    static constexpr uint64_t id = 74, schemaFingerprint = 0x7401;
    static std::optional<Output> map(const Input& row, const Right& tag, Capture threshold) {
        if (row.score < threshold || row.score != tag.score) { return {}; }
        return Output{row.id, static_cast<int>(tag.id)};
    }
};
struct OrderedScoreJoin : ScoreJoin {
    static constexpr uint64_t id = 75;
    static bool before(const Output& a, const Output& b) { return a.first > b.first; }
};
struct IncompatibleScore : ScoreProjection { static constexpr uint64_t version = 2; };
struct WrongSchema : ScoreProjection { static constexpr uint64_t schemaFingerprint = 0x7102; };
struct TrailingCapture : ScoreProjection { using Capture = uint64_t; };

void testDistributedModules(bool streaming) {
    using namespace akkaradb;
    using Values = std::vector<ScoreProjection::Output>;
    GlobalQueryFactoryScope factory;
    ClusterTransactionFixture fixture{makeTempDir(streaming ? "modules-stream" : "modules-prepared"),
        true, false, 300000, false, 0, [streaming](size_t, engine::AkkEngineOptions& options) {
            auto& runtime = options.cluster.runtime;
            runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
            runtime.queryResultMode = streaming ? QueryResultMode::STREAMING : QueryResultMode::PREPARED;
            runtime.forwardingTimeoutMs = 15000;
            runtime.queryMaxOpenCursors = 4;
        }};
    auto ready = fixture.begin();
    ready.rollback();
    std::vector<std::unique_ptr<AkkaraDB>> nodes;
    for (auto& engine : fixture.engines) { nodes.push_back(AkkaraDB::fromEngine(std::move(engine))); }
    auto table = nodes.front()->table<&ModuleRow::id>("scores");
    auto tags = nodes.front()->table<&ModuleTag::id>("tags");
    auto writer = nodes.back()->table<&ModuleRow::id>("scores");
    const auto expectFailure = [](auto operation, std::string_view reason) {
        try { operation(); }
        catch (const std::exception& error) {
            if (std::string_view{error.what()}.find(reason) == std::string_view::npos) { throw; }
            return;
        }
        throw std::runtime_error("Expected module failure: " + std::string{reason});
    };
    expectFailure([&] { (void)table.distributedQuery<ScoreProjection>(0).count(); }, "not installed");
    for (auto& db : nodes) {
        auto local = db->table<&ModuleRow::id>("scores");
        local.installQueryModule<ScoreProjection>();
        local.installQueryModule<ScoreOrder>();
        local.installQueryModule<ScoreTotals>();
        local.installQueryModule<ScoreJoin>();
        local.installQueryModule<OrderedScoreJoin>();
    }
    table.installQueryModule<ScoreProjection>();
    expectFailure([&] { table.installQueryModule<IncompatibleScore>(); }, "conflicting");
    expectFailure([&] { (void)table.distributedQuery<WrongSchema>(0).first(); }, "incompatible");
    expectFailure([&] { (void)table.distributedQuery<IncompatibleScore>(0).first(); }, "incompatible");
    expectFailure([&] { (void)table.distributedQuery<TrailingCapture>(0).first(); }, "trailing BinPack data");
    expectFailure([&] { (void)table.distributedQuery<ScoreOrder>(0).first(); }, "incompatible module options");
    AKK_CLUSTER_CHECK(!table.distributedQuery<ScoreTotals>(0).first());
    writer.put({1, -1, "a"});
    writer.put({2, 9, "b"});
    writer.put({3, 7, "c"});
    writer.put({4, 9, "d"});
    writer.put({5, 9, "e"});
    AKK_CLUSTER_CHECK(!table.distributedJoin<ScoreJoin>(tags, 0).any());
    tags.put({11, 9});
    tags.put({12, 7});
    tags.put({13, 9});
    const auto projected = table.distributedQuery<ScoreProjection>(0);
    AKK_CLUSTER_CHECK((projected.toVector() == Values{{2,18},{3,14},{4,18},{5,18}}));
    AKK_CLUSTER_CHECK((projected.where([](const auto& v) { return v.first > 3; }).limit(1).toVector() == Values{{4,18}}));
    AKK_CLUSTER_CHECK((table.distributedQuery<ScoreTotals>(0).toVector() == Values{{4,34}}));
    AKK_CLUSTER_CHECK((table.distributedQuery<ScoreOrder>(0, {.topK = 2}).toVector() == Values{{2,18},{4,18}}));
    AKK_CLUSTER_CHECK((table.distributedQuery<ScoreOrder>(0, {.topK = 4}).offset(2).toVector() == Values{{5,18},{3,14}}));
    AKK_CLUSTER_CHECK((table.distributedJoin<ScoreJoin>(tags, 0).toVector() ==
        Values{{2,11},{2,13},{3,12},{4,11},{4,13},{5,11},{5,13}}));
    AKK_CLUSTER_CHECK((table.distributedJoin<OrderedScoreJoin>(tags, 0, {.topK = 3}).toVector() ==
        Values{{5,11},{5,13},{4,11}}));
    expectFailure([&] { (void)table.distributedQuery<ScoreOrder>(0, {.topK = 128, .bufferBytes = 256}).count(); }, "top-K");
    expectFailure([&] { (void)table.distributedJoin<ScoreJoin>(tags, 0, {.bufferBytes = 100}).count(); }, "budget");
    std::stop_source stop;
    const auto cancelled = table.distributedQuery<ScoreProjection>(0, {.cancellation = stop.get_token()});
    expectFailure([&] { cancelled.visitWhile([&](const auto&) { stop.request_stop(); return true; }); }, "cancelled");
    expectFailure([&] { (void)cancelled.first(); }, "cancelled");
    for (int i = 0; i < 5; ++i) { AKK_CLUSTER_CHECK(projected.first()->first == 2); }

    unsigned attempts = 0;
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] {
            if (attempts++ == 0) {
                writer.put({3, 8, "changed"});
                tags.put({12, 8});
                tags.put({14, 8});
            }
        };
    }
    const auto joined = table.distributedJoin<ScoreJoin>(tags, 0).toVector();
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = {};
    }
    AKK_CLUSTER_CHECK(attempts >= 2);
    AKK_CLUSTER_CHECK((joined == Values{{2,11},{2,13},{3,12},{3,14},{4,11},{4,13},{5,11},{5,13}}));
    AKK_CLUSTER_CHECK((table.distributedQuery<ScoreTotals>(0).toVector() == Values{{4,35}}));
}
