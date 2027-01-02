/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

struct GlobalQueryInterception {
    std::mutex mutex;
    std::function<void()> beforeValidation;
    std::map<uint64_t, ClusterEngineCallbacks> callbacks;
    std::atomic<unsigned> captures{0};
    std::atomic<bool> failTransactionRelease{false};
    std::atomic<unsigned> rejectedProjections{0};
    std::atomic<unsigned> partialExtrema{0};
    std::atomic<bool> useLegacyQueryOwner{false};
};
std::shared_ptr<GlobalQueryInterception> globalQueryInterception;
struct GlobalQueryFactoryScope {
    std::shared_ptr<GlobalQueryInterception> hook = std::make_shared<GlobalQueryInterception>();
    GlobalQueryFactoryScope() {
        globalQueryInterception = hook;
        AKK_CLUSTER_CHECK(registerClusterRuntimeFactory([](std::filesystem::path dir, ClusterConfig config,
            uint64_t id, ClusterEngineCallbacks callbacks, ClusterRuntimeOptions options) -> std::unique_ptr<IClusterRuntime> {
            if (config.mode() == ReplicationMode::MIRROR) {
                std::lock_guard lock{globalQueryInterception->mutex};
                globalQueryInterception->callbacks.emplace(id, callbacks);
            }
            if (callbacks.forward) {
                callbacks.forward = [hook = globalQueryInterception, forward = std::move(callbacks.forward)](const ForwardRequest& request) {
                    if (hook->failTransactionRelease.load() && request.operation == ForwardOperation::TRANSACTION && request.entries.size() == 1 &&
                        akkaradb::engine::cluster::detail::decodeTransactionMessage(request.entries[0].value).action ==
                            akkaradb::engine::cluster::detail::TransactionAction::RELEASE) {
                        throw ClusterRoutingError(ClusterRoutingCode::TRANSACTION_CONFLICT, {}, "injected query reservation release failure");
                    }
                    if (request.operation == ForwardOperation::READ_QUERY && request.entries.size() == 1 && !request.entries[0].value.empty()) {
                        // Wire actions SNAPSHOT_SCAN/COUNT and VALIDATE. Injection
                        // runs only after the coordinator has captured all sources.
                        const auto action = request.entries[0].value[0];
                        const auto& payload = request.entries[0].value;
                        constexpr std::array<uint8_t, 4> offsetMagic{'A', 'K', 'O', '1'};
                        const auto hasProjection = [&](size_t extensionSize) {
                            return action == 8 && payload.size() >= extensionSize &&
                                std::ranges::equal(std::span{payload}.subspan(payload.size() - extensionSize, 4), offsetMagic);
                        };
                        const bool extremum = hasProjection(20);
                        if (extremum) { hook->partialExtrema.fetch_add(1); }
                        if (hook->useLegacyQueryOwner.load() && (hasProjection(16) || extremum)) {
                            hook->rejectedProjections.fetch_add(1);
                            throw std::invalid_argument("Cluster query: trailing query payload");
                        }
                        if (action == 8 || action == 9) { hook->captures.fetch_add(1); }
                        if (action == 10) {
                            std::lock_guard lock{hook->mutex};
                            if (hook->beforeValidation) { hook->beforeValidation(); }
                        }
                    }
                    return forward(request);
                };
            }
            return ClusterRuntime::create(std::move(dir), std::move(config), id, std::move(callbacks), std::move(options));
        }));
    }
    ~GlobalQueryFactoryScope() {
        globalQueryInterception.reset();
        (void)registerClusterRuntimeFactory([](std::filesystem::path dir, ClusterConfig config,
            uint64_t id, ClusterEngineCallbacks callbacks, ClusterRuntimeOptions options) -> std::unique_ptr<IClusterRuntime> {
            return ClusterRuntime::create(std::move(dir), std::move(config), id, std::move(callbacks), std::move(options));
        });
    }
};

void testGlobalQueryRetries(bool streaming, bool secure) {
    using Engine = akkaradb::engine::AkkEngine;
    using Options = akkaradb::engine::AkkEngineOptions;
    using namespace std::chrono_literals;
    std::fprintf(stderr, "[global queries] retries, pins and deadlines (%d/%d)\n", streaming, secure);
    GlobalQueryFactoryScope factory;
    const auto dir = makeTempDir("global-query-retries");
    const ClusterConfig config{{node(1, 28901, 28911), node(2, 28902, 28912), node(3, 28903, 28913)},
        ReplicationMode::PARTITIONED, {}, {.mode = ConsistencyMode::PRIMARY_ACK, .ackTimeoutMs = 1000}, {}, {}, 0,
        testClusterId(9592), {.replicationFactor = 1}};
    std::vector<ClusterPeerPublicKeyPin> pins;
    if (secure) {
        for (uint64_t id = 1; id <= 3; ++id) {
            const auto identity = akkaradb::crypto::IdentityStore{dir / ("identity-" + std::to_string(id))}.loadOrCreate();
            pins.push_back({id, identity.publicKey});
        }
    }
    std::array<std::unique_ptr<Engine>, 3> engines;
    for (size_t i = 0; i < engines.size(); ++i) {
        Options options; options.paths.dataDir = dir / std::to_string(i + 1);
        options.components.clusterEnabled = true; options.components.blobEnabled = false;
        options.components.sstEnabled = options.components.manifestEnabled = false;
        options.cluster.config = config;
        auto& runtime = options.cluster.runtime;
        runtime.clusterGroupId = 9592; runtime.transportMode = secure ? TransportMode::SECURE : TransportMode::PLAIN;
        runtime.secure.pinnedPeers = pins; runtime.secure.identitySeedPath = dir / ("identity-" + std::to_string(i + 1));
        runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
        runtime.queryResultMode = streaming ? QueryResultMode::STREAMING : QueryResultMode::PREPARED;
        runtime.queryMaxPinnedSnapshots = 1; runtime.queryMaxOpenCursors = 2;
        runtime.queryCursorIdleTimeoutMs = 500; runtime.queryCursorMaxLifetimeMs = 2000;
        runtime.forwardingTimeoutMs = 1000;
        // The range policy must select authorities even with this point-read default.
        runtime.readMode = ClusterReadMode::LOCAL_STALE_OK;
        writeNodeIdFile(options.paths.dataDir / "node.id", i + 1);
        engines[i] = Engine::open(options);
    }
    auto& reader = *engines[2];
    AKK_CLUSTER_CHECK(waitUntil([&] { try { return reader.count() == 0; } catch (...) { return false; } }, 10s));
    const auto first = keyOwnedBy(config, 1, "global-a-");
    const auto second = keyOwnedBy(config, 2, "global-b-");
    const auto extra = keyOwnedBy(config, 1, "global-extra-");
    engines[0]->put(bytesOf(first), bytesOf("old")); engines[1]->put(bytesOf(second), bytesOf("old"));
    unsigned injections = 0;
    factory.hook->captures.store(0);
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] {
            if (injections++ == 0) {
                engines[0]->put(bytesOf(first), bytesOf("new"));
                engines[1]->put(bytesOf(second), bytesOf("new"));
            }
        };
    }
    {
        akkaradb::core::BufferArena arena;
        auto snapshot = reader.scan(arena);
        AKK_CLUSTER_CHECK(factory.hook->captures.load() >= 4);
        { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
        engines[0]->put(bytesOf(first), bytesOf("later")); engines[1]->remove(bytesOf(second));
        std::map<std::string, std::string> actual;
        for (const auto& row : snapshot) { actual.emplace(textOf(row.key), textOf(row.value)); }
        AKK_CLUSTER_CHECK((actual == std::map<std::string, std::string>{{first, "new"}, {second, "new"}}));
    }
    AKK_CLUSTER_CHECK(reader.count() == 1);
    injections = 0; factory.hook->captures.store(0);
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] { if (injections++ == 0) { engines[0]->put(bytesOf(extra), bytesOf("added")); } };
    }
    AKK_CLUSTER_CHECK(reader.count() == 2 && factory.hook->captures.load() >= 4);
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] { engines[0]->put(bytesOf(first), bytesOf("churn")); };
    }
    const auto started = std::chrono::steady_clock::now();
    bool failed = false;
    try { (void)reader.count(); } catch (const std::runtime_error&) { failed = true; }
    const auto elapsed = std::chrono::steady_clock::now() - started;
    AKK_CLUSTER_CHECK(failed && elapsed >= 800ms && elapsed < 3s);
    { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
    // Lost/expired CLOSE replies use the existing bounded server TTL. A tight
    // pin quota must become usable again, including after deadline failure.
    AKK_CLUSTER_CHECK(waitUntil([&] { try { return reader.count() == 2; } catch (...) { return false; } }, 5s));
    for (auto& engine : engines) { engine->close(); }
}

void testGlobalQueryValidation() {
    using Options = akkaradb::engine::AkkEngineOptions;
    const ClusterConfig config{{node(1, 28921, 28931)}, ReplicationMode::MIRROR, {}};
    ClusterRuntimeOptions runtime;
    AKK_CLUSTER_CHECK(runtime.queryConsistencyMode == QueryConsistencyMode::PER_PARTITION);
    runtime.globalSnapshotConflictPolicy = static_cast<GlobalSnapshotConflictPolicy>(255);
    bool policyRejected = false;
    try { config.validateRuntime(1, runtime); } catch (const std::invalid_argument&) { policyRejected = true; }
    AKK_CLUSTER_CHECK(policyRejected);
    runtime.globalSnapshotConflictPolicy = GlobalSnapshotConflictPolicy::BLOCK_WRITES;
    policyRejected = false;
    try { config.validateRuntime(1, runtime); } catch (const std::invalid_argument&) { policyRejected = true; }
    AKK_CLUSTER_CHECK(policyRejected);
    runtime.globalSnapshotConflictPolicy = GlobalSnapshotConflictPolicy::RETRY;
    runtime.queryConsistencyMode = static_cast<QueryConsistencyMode>(255);
    bool rejected = false;
    try { config.validateRuntime(1, runtime); } catch (const std::invalid_argument&) { rejected = true; }
    AKK_CLUSTER_CHECK(rejected);
    Options options; options.paths.dataDir = makeTempDir("global-query-invalid");
    options.components.clusterEnabled = true; options.components.blobEnabled = false;
    options.cluster.config = config; options.cluster.runtime.transportMode = TransportMode::PLAIN;
    options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
    options.runtime.writeVisibility = Options::WriteVisibilityMode::APPLIED;
    writeNodeIdFile(options.paths.dataDir / "node.id", 1);
    rejected = false;
    try { (void)akkaradb::engine::AkkEngine::open(options); } catch (const std::invalid_argument&) { rejected = true; }
    AKK_CLUSTER_CHECK(rejected);
}

void testGlobalQueryTransactionVisibility() {
    using namespace std::chrono_literals;
    std::fprintf(stderr, "[global queries] partial 2PC application stays hidden\n");
    ClusterTransactionFactoryScope factory;
    ClusterTransactionFixture fixture{makeTempDir("global-query-2pc"), true, false, 300000, false, 0,
        [](size_t, akkaradb::engine::AkkEngineOptions& options) {
            options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
            options.cluster.runtime.queryResultMode = QueryResultMode::STREAMING;
        }};
    auto& engine = *fixture.engines[0];
    auto [first, second] = clusterTransactionKeys(fixture.config, "global-2pc-");
    if (engine.revisionStreamId(bytesOf(first)) > engine.revisionStreamId(bytesOf(second))) { std::swap(first, second); }
    auto tx = fixture.begin(); tx.put(bytesOf(first), bytesOf("new")); tx.put(bytesOf(second), bytesOf("new"));
    clusterTransactionApplyGate->enable(static_cast<uint16_t>(engine.revisionStreamId(bytesOf(second)) - 1));
    auto commit = std::async(std::launch::async, [tx = std::move(tx)]() mutable { tx.commit(); });
    const bool paused = clusterTransactionApplyGate->await();
    bool rejected = false;
    if (paused) {
        try { akkaradb::core::BufferArena arena; (void)engine.scan(arena); }
        catch (const std::exception&) { rejected = true; }
    }
    clusterTransactionApplyGate->release(); commit.get();
    AKK_CLUSTER_CHECK(paused && rejected);
    AKK_CLUSTER_CHECK(waitUntil([&] { try { return engine.count() == 2; } catch (...) { return false; } }, 10s));
    akkaradb::core::BufferArena arena;
    size_t rows = 0;
    for (const auto& row : engine.scan(arena)) { AKK_CLUSTER_CHECK(textOf(row.value) == "new"); ++rows; }
    AKK_CLUSTER_CHECK(rows == 2);
}

void testGlobalQuerySnapshotReplacement() {
    using Engine = akkaradb::engine::AkkEngine;
    using namespace std::chrono_literals;
    std::fprintf(stderr, "[global queries] same-sequence snapshot replacement\n");
    GlobalQueryFactoryScope factory;
    const auto dir = makeTempDir("global-query-replacement");
    const ClusterConfig config{{node(1, 28941, 28951), node(2, 28942, 28952)},
        ReplicationMode::MIRROR, {}, {.mode = ConsistencyMode::PRIMARY_ACK}, {}, {}, 1, testClusterId(9593)};
    std::array<std::unique_ptr<Engine>, 2> engines;
    for (size_t i = 0; i < engines.size(); ++i) {
        akkaradb::engine::AkkEngineOptions options; options.paths.dataDir = dir / std::to_string(i + 1);
        options.components.clusterEnabled = true; options.components.blobEnabled = false;
        options.components.sstEnabled = options.components.manifestEnabled = false;
        options.cluster.config = config;
        auto& runtime = options.cluster.runtime;
        runtime.clusterGroupId = 9593; runtime.transportMode = TransportMode::PLAIN;
        runtime.startupRole = i == 0 ? NodeStartupRole::PRIMARY : NodeStartupRole::REPLICA;
        runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
        runtime.queryResultMode = QueryResultMode::STREAMING;
        writeNodeIdFile(options.paths.dataDir / "node.id", i + 1);
        engines[i] = Engine::open(options);
    }
    AKK_CLUSTER_CHECK(waitUntil([&] { try { return engines[1]->count() == 0; } catch (...) { return false; } }, 10s));
    engines[0]->put(bytesOf("key"), bytesOf("old"));
    bool replaced = false;
    factory.hook->captures.store(0);
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] {
            if (replaced) { return; }
            replaced = true;
            const auto& callbacks = factory.hook->callbacks.at(1);
            const auto seq = callbacks.getCurrentSeq();
            // A retransmitted prefix preserves the same sequence/content.
            // Installation must still invalidate the earlier capture stamp.
            const std::string oldValue = "old";
            const auto value = bytesOf(oldValue);
            callbacks.beginSnapshot(seq, 1);
            callbacks.beginSnapshotEntry(bytesOf("key"), value.size(), akkaradb::engine::blob::crc32c(value));
            callbacks.appendSnapshotEntryChunk(0, value); callbacks.finishSnapshotEntry();
            callbacks.prepareSnapshot(seq, 1); callbacks.finishSnapshot(seq, 1);
            AKK_CLUSTER_CHECK(callbacks.getCurrentSeq() == seq);
        };
    }
    akkaradb::core::BufferArena arena;
    auto snapshot = engines[1]->scan(arena);
    AKK_CLUSTER_CHECK(replaced && factory.hook->captures.load() >= 2);
    { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
    size_t rows = 0;
    for (const auto& row : snapshot) { AKK_CLUSTER_CHECK(textOf(row.value) == "old"); ++rows; }
    AKK_CLUSTER_CHECK(rows == 1);
    snapshot = {};
    for (auto& engine : engines) { engine->close(); }
}

void testGlobalQuerySingleSourceWrites() {
    using Engine = akkaradb::engine::AkkEngine;
    using namespace std::chrono_literals;
    GlobalQueryFactoryScope factory;
    auto dir = makeTempDir("global-query-single-source-writes");
    const ClusterConfig config{{node(1, 28961, 28971), node(2, 28962, 28972)}, ReplicationMode::MIRROR, {},
        {.mode = ConsistencyMode::PRIMARY_ACK}, {}, {}, 1, testClusterId(9594)};
    std::array<std::unique_ptr<Engine>, 2> engines;
    for (size_t i = 0; i < engines.size(); ++i) {
        akkaradb::engine::AkkEngineOptions options;
        options.paths.dataDir = dir / std::to_string(i + 1); options.components.clusterEnabled = true;
        options.components.blobEnabled = options.components.sstEnabled = options.components.manifestEnabled = false;
        options.cluster.config = config; options.cluster.runtime.transportMode = TransportMode::PLAIN;
        options.cluster.runtime.startupRole = i == 0 ? NodeStartupRole::PRIMARY : NodeStartupRole::REPLICA;
        options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
        writeNodeIdFile(options.paths.dataDir / "node.id", i + 1);
        engines[i] = Engine::open(options);
    }
    AKK_CLUSTER_CHECK(waitUntil([&] { try { return engines[1]->count() == 0; } catch (...) { return false; } }, 10s));
    auto& engine = engines[0];
    engine->put(bytesOf("key"), bytesOf("captured"));
    unsigned writes = 0;
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] { ++writes; engine->put(bytesOf("key"), bytesOf("later")); };
    }
    akkaradb::core::BufferArena arena;
    auto snapshot = engines[1]->scan(arena);
    AKK_CLUSTER_CHECK(writes == 1);
    { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
    size_t rows = 0;
    for (const auto& row : snapshot) { AKK_CLUSTER_CHECK(textOf(row.value) == "captured"); ++rows; }
    AKK_CLUSTER_CHECK(rows == 1 && textOf(*engine->get(bytesOf("key"))) == "later");
    snapshot = {}; for (auto& member : engines) { member->close(); }
}
void testGlobalQueryWriteBarrier(bool streaming) {
    using namespace std::chrono_literals;
    GlobalQueryFactoryScope factory;
    ClusterTransactionFixture fixture{makeTempDir("global-query-write-barrier"), true, false, 300000, false, 0,
        [streaming](size_t, akkaradb::engine::AkkEngineOptions& options) {
            options.cluster.runtime.queryResultMode = streaming ? QueryResultMode::STREAMING : QueryResultMode::PREPARED;
            options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
            options.cluster.runtime.globalSnapshotConflictPolicy = GlobalSnapshotConflictPolicy::BLOCK_WRITES;
            options.cluster.runtime.forwardingTimeoutMs = 60000;
        }};
    auto& engine = *fixture.engines[0];
    auto ready = fixture.begin(); ready.rollback();
    auto [first, second] = clusterTransactionKeys(fixture.config, "query-barrier-");
    engine.put(bytesOf(first), bytesOf("before")); engine.put(bytesOf(second), bytesOf("before"));
    AKK_CLUSTER_CHECK(engine.count(bytesOf(first), bytesOf(first)) == 0);
    {
        std::future<void> write;
        bool waited = false;
        {
            std::lock_guard lock{factory.hook->mutex};
            factory.hook->beforeValidation = [&] {
                if (write.valid()) { return; }
                engine.put(bytesOf("outside-query-range"), bytesOf("continues"));
                write = std::async(std::launch::async, [&] { engine.put(bytesOf(first), bytesOf("after")); });
                waited = write.wait_for(100ms) == std::future_status::timeout;
            };
        }
        akkaradb::core::BufferArena arena;
        auto snapshot = engine.scan(arena, bytesOf("query-barrier-"), bytesOf("query-barrier."));
        { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
        write.get(); AKK_CLUSTER_CHECK(waited);
        size_t rows = 0;
        for (const auto& row : snapshot) { AKK_CLUSTER_CHECK(textOf(row.value) == "before"); ++rows; }
        AKK_CLUSTER_CHECK(rows == 2 && textOf(*engine.get(bytesOf(first))) == "after");
        snapshot = {}; engine.put(bytesOf(first), bytesOf("before"));
    }
    {
        const auto& key = engine.revisionStreamId(bytesOf(first)) == 1 ? second : first;
        const auto start = bytesOf(key);
        std::vector<uint8_t> end{start.begin(), start.end()};
        end.push_back(0);
        const auto targets = ClusterRouter{fixture.config}.writeTargets(start);
        AKK_CLUSTER_CHECK(targets.size() == 1);
        auto& owner = *fixture.engines.at(targets.front().nodeId - 1);
        factory.hook->captures.store(0);
        akkaradb::core::BufferArena arena;
        auto snapshot = owner.scan(arena, start, end);
        AKK_CLUSTER_CHECK(factory.hook->captures.load() == 0);
        engine.put(start, bytesOf("after point snapshot"));
        size_t rows = 0;
        for (const auto& row : snapshot) {
            AKK_CLUSTER_CHECK(textOf(row.key) == key && textOf(row.value) == "before");
            ++rows;
        }
        AKK_CLUSTER_CHECK(rows == 1);
    }
    {
        using Reader = akkaradb::engine::detail::QueryIndexReader;
        engine.put(bytesOf(first), bytesOf("paired before"));
        engine.put(bytesOf(second), bytesOf("paired before"));
        const auto left = bytesOf(first);
        const auto right = bytesOf(second);
        std::vector<uint8_t> leftEnd{left.begin(), left.end()}, rightEnd{right.begin(), right.end()};
        leftEnd.push_back(0);
        rightEnd.push_back(0);
        std::array<akkaradb::core::BufferArena, 2> arenas;
        std::array<std::future<void>, 2> writes;
        bool bothReserved = false;
        {
            std::lock_guard lock{factory.hook->mutex};
            factory.hook->beforeValidation = [&] {
                if (writes[0].valid()) { return; }
                writes[0] = std::async(std::launch::async, [&] { engine.put(left, bytesOf("paired after")); });
                writes[1] = std::async(std::launch::async, [&] { engine.put(right, bytesOf("paired after")); });
                bothReserved = writes[0].wait_for(100ms) == std::future_status::timeout &&
                    writes[1].wait_for(100ms) == std::future_status::timeout;
            };
        }
        auto snapshots = Reader::scanConsistentPair(engine, {{{arenas[0], left, leftEnd}, {arenas[1], right, rightEnd}}});
        { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
        AKK_CLUSTER_CHECK(bothReserved);
        for (auto& write : writes) { write.get(); }
        const std::array keys{left, right};
        for (size_t i = 0; i < snapshots.size(); ++i) {
            size_t rows = 0;
            for (const auto& row : snapshots[i]) {
                AKK_CLUSTER_CHECK(std::ranges::equal(row.key, keys[i]) && textOf(row.value) == "paired before");
                ++rows;
            }
            AKK_CLUSTER_CHECK(rows == 1);
        }
    }
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [] { throw std::runtime_error("injected global query validation failure"); };
    }
    bool failed = false;
    try { (void)engine.count(); } catch (const std::exception&) { failed = true; }
    { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
    AKK_CLUSTER_CHECK(failed);
    engine.put(bytesOf(first), bytesOf("released"));
    AKK_CLUSTER_CHECK(engine.count() == 3);
    if (streaming) {
        // Leave an aborted query reservation durable, then reopen before recovery
        // can release it. The waiting-writer flag must survive decoding as well.
        factory.hook->failTransactionRelease.store(true);
        {
            akkaradb::core::BufferArena arena;
            auto snapshot = engine.scan(arena);
            size_t rows = 0;
            for (const auto& row : snapshot) { (void)row; ++rows; }
            AKK_CLUSTER_CHECK(rows == 3);
        }
        fixture.close(); fixture.open();
        bool pending = false;
        for (const auto& member : fixture.engines) { pending = pending || member->stats().cluster.pendingDistributedTransactions != 0; }
        factory.hook->failTransactionRelease.store(false);
        AKK_CLUSTER_CHECK(pending);
        fixture.engines[0]->put(bytesOf(first), bytesOf("reopened"));
        fixture.engines[0]->put(bytesOf(second), bytesOf("reopened"));
        AKK_CLUSTER_CHECK(fixture.engines[0]->count() == 3);
    }
}

void testPairedGlobalQueryRetry() {
    GlobalQueryFactoryScope factory;
    ClusterTransactionFixture fixture{makeTempDir("paired-global-query-retry"), true, false, 300000, false, 0,
        [](size_t, akkaradb::engine::AkkEngineOptions& options) {
            options.cluster.runtime.queryResultMode = QueryResultMode::STREAMING;
            options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
            options.cluster.runtime.forwardingTimeoutMs = 30000;
        }};
    auto& engine = *fixture.engines[0];
    auto ready = fixture.begin();
    ready.rollback();
    const auto [first, second] = clusterTransactionKeys(fixture.config, "paired-retry-");
    const auto left = bytesOf(first), right = bytesOf(second);
    engine.put(left, bytesOf("before"));
    engine.put(right, bytesOf("before"));
    unsigned validations = 0;
    {
        std::lock_guard lock{factory.hook->mutex};
        factory.hook->beforeValidation = [&] {
            if (validations++ != 0) { return; }
            engine.put(left, bytesOf("after"));
            engine.put(right, bytesOf("after"));
        };
    }
    std::vector<uint8_t> leftEnd{left.begin(), left.end()}, rightEnd{right.begin(), right.end()};
    leftEnd.push_back(0);
    rightEnd.push_back(0);
    std::array<akkaradb::core::BufferArena, 2> arenas;
    using Reader = akkaradb::engine::detail::QueryIndexReader;
    auto snapshots = Reader::scanConsistentPair(engine, {{{arenas[0], left, leftEnd}, {arenas[1], right, rightEnd}}});
    { std::lock_guard lock{factory.hook->mutex}; factory.hook->beforeValidation = {}; }
    AKK_CLUSTER_CHECK(validations >= 2);
    for (auto& snapshot : snapshots) {
        size_t rows = 0;
        for (const auto& row : snapshot) { AKK_CLUSTER_CHECK(textOf(row.value) == "after"); ++rows; }
        AKK_CLUSTER_CHECK(rows == 1);
    }
}

void testDistributedProjection() {
    using namespace akkaradb;
    GlobalQueryFactoryScope factory;
    ClusterTransactionFixture fixture{makeTempDir("distributed-projection"), true, false, 300000, false, 0,
        [](size_t, engine::AkkEngineOptions& options) {
            options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
            options.cluster.runtime.queryResultMode = QueryResultMode::STREAMING;
        }};
    auto ready = fixture.begin();
    ready.rollback();
    auto coordinator = AkkaraDB::fromEngine(std::move(fixture.engines[0]));
    auto other = AkkaraDB::fromEngine(std::move(fixture.engines[1]));
    {
        std::fprintf(stderr, "[global queries] field projection and integer extrema\n");
        struct ProjectionRow { uint64_t id; int64_t score; std::string label; };
        auto table = coordinator->table<&ProjectionRow::id>("projection_rows");
        auto writer = other->table<&ProjectionRow::id>("projection_rows");
        const std::string payload(16 * 1024, 'x');
        table.put({1, 7, payload});
        writer.put({2, -8, payload});
        writer.put({3, 9, payload});

        const auto decoded = [](const ProjectionRow& row) { return row.score; };
        const auto score = query::detail::makeAotSelector<ProjectionRow, &ProjectionRow::score>([](const auto& row) {
            return query::detail::makeAotField<1>(row, [](const ProjectionRow& value) -> const int64_t& { return value.score; }).get();
        });
        const auto product = query::detail::makeAotSelector<ProjectionRow,
            query::detail::QueryFields<&ProjectionRow::score, &ProjectionRow::id>{}>(
            [](const auto& row) {
                const auto score = query::detail::makeAotField<1>(row, [](const ProjectionRow& value) -> const int64_t& { return value.score; });
                const auto id = query::detail::makeAotField<0>(row, [](const ProjectionRow& value) -> const uint64_t& { return value.id; });
                return std::pair{score.get(), id.get()};
            });
        const auto all = table.query();
        AKK_CLUSTER_CHECK(all.select(score).toVector() == all.select(decoded).toVector());
        AKK_CLUSTER_CHECK((all.offset(1).limit(1).select(product).toVector() ==
            std::vector<std::pair<int64_t, uint64_t>>{{-8, 2}}));
        const auto selectBytes = [](const std::string& explain) {
            constexpr std::string_view marker{"candidate_encoded_bytes="};
            const auto start = explain.find(marker);
            AKK_CLUSTER_CHECK(start != std::string::npos);
            return std::stoull(explain.substr(start + marker.size()));
        };
        const auto projectedBytes = selectBytes(all.explainAnalyzeSelect(score));
        const auto fullBytes = selectBytes(all.explainAnalyzeSelect(decoded));
        AKK_CLUSTER_CHECK(projectedBytes > 0 && projectedBytes < fullBytes / 10);

        const auto residual = all.where([](const ProjectionRow& row) { return row.id > 1 && row.label.size() == 16 * 1024; }).limit(1);
        AKK_CLUSTER_CHECK(residual.select(score).first() == -8);
        AKK_CLUSTER_CHECK(all.min(score) == -8 && all.max(score) == 9);
        AKK_CLUSTER_CHECK(factory.hook->partialExtrema.load() > 0);
        AKK_CLUSTER_CHECK(all.limit(1).min(score) == 7 && all.offset(2).min(score) == 9);
        AKK_CLUSTER_CHECK(!coordinator->table<&ProjectionRow::id>("projection_empty").query().min(score));

        std::fprintf(stderr, "[global queries] fallback for a legacy owner\n");
        factory.hook->useLegacyQueryOwner.store(true);
        AKK_CLUSTER_CHECK(all.select(score).toVector() == all.select(decoded).toVector());
        AKK_CLUSTER_CHECK(all.min(score) == -8 && all.max(score) == 9);
        AKK_CLUSTER_CHECK(factory.hook->rejectedProjections.load() > 0);
        factory.hook->useLegacyQueryOwner.store(false);
    }
}

void testDistributedSecondaryIndex() {
    using namespace akkaradb;
    struct Row { uint64_t id; unsigned bucket; std::string label; };
    ClusterTransactionFixture fixture{makeTempDir("distributed-secondary-index"), true, false, 300000, false, 0,
        [](size_t, engine::AkkEngineOptions& options) {
            options.cluster.runtime.queryConsistencyMode = QueryConsistencyMode::GLOBAL_SNAPSHOT;
            options.cluster.runtime.queryResultMode = QueryResultMode::STREAMING;
            options.cluster.runtime.forwardingTimeoutMs = 30000;
        }};
    auto ready = fixture.begin();
    ready.rollback();
    auto coordinator = AkkaraDB::fromEngine(std::move(fixture.engines[0]));
    auto other = AkkaraDB::fromEngine(std::move(fixture.engines[1]));
    const auto resolveCommit = [&](const engine::TransactionOutcomeUnknown& error) {
        resolveClusterTestCommit(coordinator->engine(), error);
    };
    const auto commitChecked = [&](auto&& operation) {
        try { operation(); }
        catch (const engine::TransactionOutcomeUnknown& error) { resolveCommit(error); }
    };
    const auto openIndex = [&](auto& db) {
        for (unsigned attempt = 0; attempt < 3; ++attempt) {
            try { return db.template distributedIndexedTable<&Row::id, &Row::bucket, &Row::label>("rows"); }
            catch (const engine::TransactionOutcomeUnknown& error) { resolveCommit(error); }
        }
        throw std::runtime_error("Distributed index initialization did not complete");
    };
    {
        auto table = openIndex(*coordinator);
        auto writer = [&] {
            for (unsigned attempt = 0; attempt < 3; ++attempt) {
                try { return other->distributedIndexedTable<&Row::id, &Row::label, &Row::bucket>("rows"); }
                catch (const engine::TransactionOutcomeUnknown& error) { resolveCommit(error); }
            }
            throw std::runtime_error("Distributed index initialization did not complete");
        }();
        commitChecked([&] { table.put({1, 7, "red"}); });
        commitChecked([&] { writer.put({2, 7, "blue"}); });
        commitChecked([&] { writer.put({3, 8, "red"}); });

        const auto filter = query::detail::makeIndexedAotPredicate<Row>([](const auto& row) {
            if constexpr (query::detail::isIndexProbe<decltype(row)>) {
                return std::tuple{query::detail::makeIndexBound<&Row::bucket>(query::detail::IndexOp::equal, 7U)};
            }
            else {
                return query::detail::makeAotField<1>(row, [](const Row& decoded) -> const unsigned& {
                    return decoded.bucket;
                }).get() == 7U;
            }
        }, true);
        const auto selected = table.query(filter);
        AKK_CLUSTER_CHECK(selected.explainAnalyze().find("actual_access=secondary_index") != std::string::npos);
        AKK_CLUSTER_CHECK((selected.primaryKeys().toVector() == std::vector<uint64_t>{1, 2}));
        AKK_CLUSTER_CHECK((selected.offset(1).limit(1).primaryKeys().toVector() == std::vector<uint64_t>{2}));
        const auto postingCount = selected.explainAnalyze(query::ExplainTerminal::count);
        AKK_CLUSTER_CHECK(postingCount.find("actual_access=engine_count") != std::string::npos);
        AKK_CLUSTER_CHECK(postingCount.find("actual_snapshot=global") != std::string::npos);
        AKK_CLUSTER_CHECK(postingCount.find("actual_covering=yes") != std::string::npos);
        AKK_CLUSTER_CHECK(postingCount.find("primary_row_lookups=0\n") != std::string::npos);
        const auto selectBucket = query::detail::makeAotSelector<Row, &Row::bucket>([](const auto& row) {
            return query::detail::makeAotField<1>(row, [](const Row& value) -> const unsigned& { return value.bucket; }).get();
        });
        AKK_CLUSTER_CHECK((selected.select(selectBucket).toVector() == std::vector<unsigned>{7, 7}));

        const auto primary = table.query(query::detail::makeIndexedAotPredicate<Row>([](const auto& row) {
            if constexpr (query::detail::isIndexProbe<decltype(row)>) {
                return std::tuple{query::detail::makeIndexBound<&Row::id>(query::detail::IndexOp::greaterEqual, uint64_t{2}),
                    query::detail::makeIndexBound<&Row::id>(query::detail::IndexOp::lessEqual, uint64_t{3})};
            }
            else {
                const auto id = query::detail::makeAotField<0>(row, [](const Row& value) -> const uint64_t& { return value.id; });
                return id.get() >= 2 && id.get() <= 3;
            }
        }, true));
        const auto primaryCount = primary.explainAnalyze(query::ExplainTerminal::count);
        AKK_CLUSTER_CHECK(primaryCount.find("actual_access=engine_count") != std::string::npos);
        AKK_CLUSTER_CHECK(primary.count() == 2 && primary.offset(1).limit(1).count() == 1 && !primary.offset(2).any());
        AKK_CLUSTER_CHECK((primary.select(selectBucket).toVector() == std::vector<unsigned>{7, 8}));
        AKK_CLUSTER_CHECK(primary.min(selectBucket) == 7 && primary.max(selectBucket) == 8);
        AKK_CLUSTER_CHECK((primary.erase().primaryKeys().toVector() == std::vector<uint64_t>{2, 3}));
        const auto selectId = query::detail::makeAotSelector<Row, &Row::id>([](const auto& row) {
            return query::detail::makeAotField<0>(row, [](const Row& value) -> const uint64_t& { return value.id; }).get();
        });
        AKK_CLUSTER_CHECK((primary.select(selectId).toVector() == std::vector<uint64_t>{2, 3}));
        const auto top = primary.topK(1, selectId);
        AKK_CLUSTER_CHECK(top.first()->id == 2 && top.explainAnalyze().find("ordering=primary_order") != std::string::npos);

        commitChecked([&] { writer.put({5, 6, "blue"}); });
        const auto range = table.query(query::detail::makeIndexedAotPredicate<Row>([](const auto& row) {
            if constexpr (query::detail::isIndexProbe<decltype(row)>) {
                return std::tuple{query::detail::makeIndexBound<&Row::bucket>(query::detail::IndexOp::greaterEqual, 6U),
                    query::detail::makeIndexBound<&Row::bucket>(query::detail::IndexOp::less, 9U)};
            }
            else {
                const auto bucket = query::detail::makeAotField<1>(row, [](const Row& value) -> const unsigned& { return value.bucket; });
                return bucket.get() >= 6U && bucket.get() < 9U;
            }
        }, true));
        AKK_CLUSTER_CHECK(range.explainAnalyze().find("actual_access=secondary_index") != std::string::npos);
        AKK_CLUSTER_CHECK((range.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 3, 5}));
        AKK_CLUSTER_CHECK((range.offset(2).limit(1).primaryKeys().toVector() == std::vector<uint64_t>{3}));
        AKK_CLUSTER_CHECK(range.offset(2).limit(1).count() == 1 && !range.offset(4).any());
        AKK_CLUSTER_CHECK(range.explainAnalyze(query::ExplainTerminal::count).find("actual_access=engine_count") != std::string::npos);
        const std::string missingMarkerName = "unpublished-count-marker";
        const auto missingMarker = bytesOf(missingMarkerName);
        std::vector<uint8_t> markerEnd{missingMarker.begin(), missingMarker.end()};
        markerEnd.push_back(0);
        AKK_CLUSTER_CHECK(!engine::detail::QueryIndexReader::countWithMarker(coordinator->engine(), missingMarker,
            bytesOf("expected"), missingMarker, markerEnd));
        const auto budget = range.keyBufferBudget(0);
        AKK_CLUSTER_CHECK(budget.explainAnalyze().find("fallback=key_buffer_budget") != std::string::npos);
        AKK_CLUSTER_CHECK((budget.primaryKeys().toVector() == std::vector<uint64_t>{1, 2, 3, 5}));
        commitChecked([&] { writer.remove(5); });
        uint64_t firstError = 0;
        try {
            (void)selected.where([](const Row& row) -> bool { throw row.id; }).count();
        }
        catch (uint64_t id) { firstError = id; }
        AKK_CLUSTER_CHECK(firstError == 1);
        AKK_CLUSTER_CHECK(table.findBy<&Row::label>(std::string{"red"})->id == 1);
        {
            auto labels = table.index<&Row::label>().find(std::string{"red"});
            AKK_CLUSTER_CHECK(labels.hasNext() && labels.next().id == 1);
            AKK_CLUSTER_CHECK(labels.hasNext() && labels.next().id == 3 && !labels.hasNext());
        }

        const auto oldRowId = table.rowIdOf(3);
        commitChecked([&] { writer.put({1, 9, "green"}); });
        commitChecked([&] { writer.remove(2); });
        commitChecked([&] { writer.updatePrimaryKey(3, {4, 7, "red"}); });
        AKK_CLUSTER_CHECK((selected.primaryKeys().toVector() == std::vector<uint64_t>{4}));
        AKK_CLUSTER_CHECK(table.rowIdOf(4) == oldRowId && !table.get(3) && !table.get(2));
        {
            const auto held = selected.begin();
            AKK_CLUSTER_CHECK(held != selected.end() && (*held).id == 4);
            bool conflicted = false;
            try { writer.put({4, 99, "red"}); }
            catch (const engine::TransactionConflict&) { conflicted = true; }
            AKK_CLUSTER_CHECK(conflicted);
            AKK_CLUSTER_CHECK(selected.explainAnalyze().find("actual_access=table_scan") != std::string::npos);
        }

        core::BufferArena arena;
        size_t postings = 0;
        for (const auto& entry : coordinator->engine().scan(arena)) {
            const auto primary = engine::cluster::detail::colocatedIndexPrimaryKey(entry.key);
            if (!primary.empty()) {
                AKK_CLUSTER_CHECK(coordinator->engine().revisionStreamId(entry.key) ==
                    coordinator->engine().revisionStreamId(primary));
                ++postings;
            }
        }
        AKK_CLUSTER_CHECK(postings == 4);

        auto source = coordinator->table<&Row::id>("legacy-rows");
        source.put({11, 7, "legacy"});
        source.put({22, 8, "legacy"});
        auto rebuilt = [&] {
            try { return coordinator->rebuildDistributedIndexedTable<&Row::id, &Row::bucket>("legacy-rows", "rebuilt"); }
            catch (const engine::TransactionOutcomeUnknown& error) { resolveCommit(error); }
            return coordinator->distributedIndexedTable<&Row::id, &Row::bucket>("rebuilt");
        }();
        AKK_CLUSTER_CHECK((rebuilt.query(filter).primaryKeys().toVector() == std::vector<uint64_t>{11}));
        AKK_CLUSTER_CHECK(rebuilt.count() == 2 && source.count() == 2);
        bool reused = false;
        try {
            (void)coordinator->rebuildDistributedIndexedTable<&Row::id, &Row::bucket>("legacy-rows", "rebuilt");
        }
        catch (const std::invalid_argument&) { reused = true; }
        AKK_CLUSTER_CHECK(reused);
    }
    other->close();
    coordinator->close();
    fixture.close();
    fixture.open();
    auto reopenedReady = fixture.begin();
    reopenedReady.rollback();
    auto reopened = AkkaraDB::fromEngine(std::move(fixture.engines[0]));
    auto table = reopened->distributedIndexedTable<&Row::id, &Row::bucket, &Row::label>("rows");
    AKK_CLUSTER_CHECK(table.findBy<&Row::label>(std::string{"red"})->id == 4);
    AKK_CLUSTER_CHECK(table.get(1)->bucket == 9 && table.count() == 2);
}

void runGlobalQueryConsistencyTests() {
    testGlobalQueryValidation();
    testGlobalQueryRetries(false, false); testGlobalQueryRetries(true, true);
    testGlobalQueryTransactionVisibility(); testGlobalQuerySnapshotReplacement();
}
void runGlobalQueryDeliveryTests() {
    testQueryDeliverySnapshots(false, true); testQueryDeliverySnapshots(true, true);
    testPartitionQueryDelivery(true);
    testPairedGlobalQueryRetry();
    testDistributedSecondaryIndex();
}
void runGlobalQueryMirrorTests() {
    testNativeClusterQueries(ReplicationMode::MIRROR, false, false, false, true);
}
void runGlobalQueryStripeTests() {
    testNativeClusterQueries(ReplicationMode::STRIPE, false, true, true, true);
}
void runGlobalQueryTests() {
    runGlobalQueryConsistencyTests(); runGlobalQueryDeliveryTests();
    runGlobalQueryMirrorTests(); runGlobalQueryStripeTests();
}
