/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// Observable placement, history and deadline contracts; no mock storage behavior.
void testReconfigurationDeadlineBudget() {
    using Budget = akkaradb::engine::cluster::detail::ReconfigurationDeadline;
    using namespace std::chrono_literals;
    const auto started = Budget::Clock::now();
    std::timed_mutex mutex;
    std::promise<void> locked, release;
    auto released = release.get_future();
    auto holder = std::async(std::launch::async, [&] { std::lock_guard lock{mutex}; locked.set_value(); released.wait(); });
    locked.get_future().wait();
    bool expired = false;
    {
        Budget outer{150};
        const auto deadline = Budget::current().deadline;
        Budget nested{30000};
        AKK_CLUSTER_CHECK(Budget::current().deadline == deadline);
        bool zeroRejected = false;
        try { (void)Budget::remaining(0); } catch (const std::invalid_argument&) { zeroRejected = true; }
        AKK_CLUSTER_CHECK(zeroRejected && Budget::remaining(1) == 1);
        try { auto lock = Budget::lock(mutex); } catch (const std::runtime_error&) { expired = true; }
    }
    release.set_value(); holder.get();
    AKK_CLUSTER_CHECK(expired && Budget::Clock::now() - started < 1s);
    AKK_CLUSTER_CHECK(Budget::current().deadline == Budget::Clock::time_point::max());
}

// Observe the real runtime's durable placement counters without widening the public status API.
struct StripePlacementFixture {
    static inline std::array<ClusterRuntime*, 4> authorities{};

    StripePlacementFixture() {
        AKK_CLUSTER_CHECK(registerClusterRuntimeFactory([](auto dir, auto config, uint64_t id, auto callbacks,
            auto options) -> std::unique_ptr<IClusterRuntime> {
            auto runtime = ClusterRuntime::create(std::move(dir), std::move(config), id, std::move(callbacks), std::move(options));
            authorities.at(id - 1) = runtime.get();
            return runtime;
        }));
    }

    ~StripePlacementFixture() {
        (void)registerClusterRuntimeFactory([](auto dir, auto config, uint64_t id, auto callbacks,
            auto options) -> std::unique_ptr<IClusterRuntime> {
            return ClusterRuntime::create(std::move(dir), std::move(config), id, std::move(callbacks), std::move(options));
        });
        authorities.fill(nullptr);
    }
};

void testStripePlacementOptions(bool secure) {
    using akkaradb::engine::AkkEngine;
    using akkaradb::engine::AkkEngineOptions;
    using namespace std::chrono_literals;
    std::fprintf(stderr, "[placement options] %s live copy / cancellation / deadline\n", secure ? "SECURE" : "PLAIN");
    StripePlacementFixture fixture;
    const auto dir = makeTempDir("stripe-placement-options");
    std::vector<NodeInfo> members;
    for (uint64_t id = 1; id <= 4; ++id) { members.push_back(node(id, 28600 + id, 28610 + id)); }
    const auto configFor = [&](std::vector<NodeInfo> selected) {
        return ClusterConfig{std::move(selected), ReplicationMode::STRIPE, {},
            {.mode = ConsistencyMode::PRIMARY_ACK, .ackTimeoutMs = 5000}, {},
            {.dataShards = 2, .parityShards = 1}, 0, testClusterId(9580)};
    };
    auto initial = members; initial.resize(3);
    auto joining = members; joining.back().capabilities |= PLACEMENT_STANDBY;
    auto cancelled = std::make_shared<std::atomic<bool>>(false);
    ClusterSecureOptions security;
    if (secure) {
        for (uint64_t id = 1; id <= 4; ++id) {
            const auto identity = akkaradb::crypto::IdentityStore{dir / ("identity-" + std::to_string(id))}.loadOrCreate();
            security.pinnedPeers.push_back({id, identity.publicKey});
        }
    }
    std::array<AkkEngineOptions, 4> options;
    std::array<std::unique_ptr<AkkEngine>, 4> engines;
    for (size_t i = 0; i < 4; ++i) {
        auto& opt = options[i];
        opt.paths.dataDir = dir / std::to_string(i + 1);
        opt.components.blobEnabled = opt.components.sstEnabled = opt.components.manifestEnabled = false;
        opt.components.versionLogEnabled = opt.components.clusterEnabled = true;
        opt.cluster.config = configFor(i == 3 ? joining : initial);
        opt.cluster.runtime.transportMode = secure ? TransportMode::SECURE : TransportMode::PLAIN;
        if (secure) { opt.cluster.runtime.secure = security; opt.cluster.runtime.secure.identitySeedPath = dir / ("identity-" + std::to_string(i + 1)); }
        opt.cluster.runtime.clusterGroupId = 9580;
        opt.cluster.runtime.routingMode = ClusterRoutingMode::FORWARD;
        opt.cluster.runtime.readMode = ClusterReadMode::OWNER_LINEARIZABLE;
        opt.cluster.runtime.raftHeartbeatIntervalMs = 30;
        opt.cluster.runtime.raftMaxForwardRequests = 1;
        opt.cluster.runtime.raftSnapshot.minLogEntries = 1;
        auto& migration = opt.cluster.runtime.reconfiguration;
        migration.stripeMigrationMode = StripeMigrationMode::LIVE_COPY;
        migration.stripeInterruptionPolicy = StripeInterruptionPolicy::CANCEL;
        migration.writePolicy = ReconfigurationWritePolicy::REJECT;
        migration.resumePendingChanges = false; // CANCEL cleanup remains enabled.
        migration.timeoutMs = 2000;
        migration.maxTransferBytesPerSecond = 256;
        migration.cancelled = [cancelled] { return cancelled->load(); };
        writeNodeIdFile(opt.paths.dataDir / "node.id", i + 1);
        if (i < 3) { engines[i] = AkkEngine::open(opt); }
    }
    const auto keyText = keyOwnedBy(configFor(initial), 3, "live-copy-");
    const auto key = bytesOf(keyText);
    const std::vector<uint8_t> original(2048, 73);
    waitForStripeReady({engines[0].get(), engines[1].get(), engines[2].get()});
    engines[2]->put(key, original);
    const auto checkpoint = engines[0]->createClusterCheckpoint();
    engines[3] = AkkEngine::open(options[3]);
    waitForStripeReady({engines[0].get(), engines[1].get(), engines[2].get()});
    const auto stateAtAuthority = [&] {
        const auto leader = engines[0]->stats().cluster.stripeMetadataLeaderNodeId;
        if (leader == 0 || leader > engines.size()) { throw std::runtime_error("placement authority is unavailable"); }
        auto state = StripePlacementFixture::authorities[leader - 1]->placementState(true);
        if (state.leaderNodeId != leader) { throw std::runtime_error("placement authority changed during observation"); }
        return state;
    };
    const auto waitForPlacement = [&](uint64_t active, uint64_t pending, uint64_t lastIssued,
        std::chrono::milliseconds budget = 15s, std::source_location site = std::source_location::current()) {
        ClusterPlacementState observed;
        std::string error;
        bool superseded = false;
        const bool reached = waitUntil([&] {
            try {
                observed = stateAtAuthority();
                error.clear();
                superseded = observed.generation > active || observed.lastIssuedGeneration > lastIssued;
                return superseded || (observed.generation == active && observed.pendingGeneration == pending &&
                    observed.lastIssuedGeneration == lastIssued);
            }
            catch (const std::exception& failure) { error = failure.what(); return false; }
        }, budget, site);
        if (!reached || superseded) {
            std::fprintf(stderr, "[placement options] expected active=%llu pending=%llu issued=%llu; got %llu/%llu/%llu: %s\n",
                static_cast<unsigned long long>(active), static_cast<unsigned long long>(pending),
                static_cast<unsigned long long>(lastIssued), static_cast<unsigned long long>(observed.generation),
                static_cast<unsigned long long>(observed.pendingGeneration), static_cast<unsigned long long>(observed.lastIssuedGeneration),
                error.c_str());
        }
        AKK_CLUSTER_CHECK(reached && !superseded);
        return observed.leaderNodeId;
    };
    auto authority = waitForPlacement(1, 0, 1);
    auto authorityStableSince = std::chrono::steady_clock::now();
    const bool authorityStable = waitUntil([&] {
        try {
            const auto state = stateAtAuthority();
            if (state.leaderNodeId != authority || state.generation != 1 || state.pendingGeneration != 0 ||
                state.lastIssuedGeneration != 1) {
                authority = state.leaderNodeId;
                authorityStableSince = std::chrono::steady_clock::now();
                return false;
            }
            return std::chrono::steady_clock::now() - authorityStableSince >= 200ms;
        } catch (...) {
            authority = 0;
            authorityStableSince = std::chrono::steady_clock::now();
            return false;
        }
    }, 15s);
    AKK_CLUSTER_CHECK(authorityStable && authority >= 1 && authority <= 3);
    // Exercise forwarding with a shorter caller budget than shard ACK timeout.
    const auto caller = authority == 1 ? 1u : 0u;
    const auto started = std::chrono::steady_clock::now();
    using PlacementClock = std::chrono::steady_clock;
    std::atomic<PlacementClock::duration::rep> migrationFinishedTicks{0};
    std::string reconfigurationError;
    auto migration = std::async(std::launch::async, [&] {
        const auto finishMigration = [&](bool interrupted) {
            migrationFinishedTicks.store(PlacementClock::now().time_since_epoch().count(), std::memory_order_release);
            return interrupted;
        };
        for (unsigned attempt = 0; attempt < 3; ++attempt) {
            try { engines[caller]->reconfigureCluster(configFor(members)); return finishMigration(false); }
            catch (const ClusterRoutingError& error) {
                if (!error.outcomeUnknown()) { throw; }
                reconfigurationError = error.what();
                auto observed = stateAtAuthority();
                if (observed.generation == 1 && observed.pendingGeneration == 0 && observed.lastIssuedGeneration == 1) {
                    // A linearizable read confirms the ambiguous request never began. Reissuing now is safe.
                    std::this_thread::sleep_for(25ms);
                    continue;
                }
                if (observed.generation == 1 && observed.pendingGeneration == 2 && observed.lastIssuedGeneration == 2) {
                    const bool settled = waitUntil([&] {
                        try {
                            const auto current = stateAtAuthority();
                            return current.generation != 1 || current.pendingGeneration != 2 || current.lastIssuedGeneration != 2;
                        } catch (...) { return false; }
                    }, 10s);
                    if (!settled) { return finishMigration(false); }
                    observed = stateAtAuthority();
                }
                return finishMigration(observed.generation == 1 && observed.pendingGeneration == 0 &&
                    observed.lastIssuedGeneration == 2);
            }
        }
        return finishMigration(false);
    });
    auto copyStarted = std::chrono::steady_clock::time_point{};
    const bool sawCopy = waitUntil([&] {
        try {
            const auto state = stateAtAuthority();
            if (state.generation != 1 || state.pendingGeneration != 2 || state.lastIssuedGeneration != 2 ||
                state.stripeWritesBlocked) { return false; }
            copyStarted = std::chrono::steady_clock::now();
            return true;
        } catch (...) { return false; }
    }, 5s);
    if (sawCopy) { engines[0]->put(key, bytesOf("during-copy")); }
    const bool interrupted = migration.get();
    const auto migrationFinished = PlacementClock::time_point{
        PlacementClock::duration{migrationFinishedTicks.load(std::memory_order_acquire)}};
    const auto elapsed = migrationFinished - (sawCopy ? copyStarted : started);
    if (!sawCopy || !interrupted || elapsed >= 5s) {
        std::fprintf(stderr, "[placement options] copy=%d interrupted=%d elapsed=%lldms\n", sawCopy, interrupted,
            static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()));
        if (!reconfigurationError.empty()) { std::fprintf(stderr, "[placement options] forwarded outcome: %s\n", reconfigurationError.c_str()); }
    }
    AKK_CLUSTER_CHECK(sawCopy && interrupted && elapsed < 5s);
    (void)waitForPlacement(1, 0, 2, 10s);
    AKK_CLUSTER_CHECK(textOf(*engines[0]->get(key)) == "during-copy");
    AKK_CLUSTER_CHECK(!engines[0]->cancelClusterReconfiguration());
    for (auto& engine : engines) { engine->close(); engine.reset(); }
    for (size_t i = 0; i < 4; ++i) {
        options[i].cluster.config.reset();
        options[i].cluster.runtime.reconfiguration.timeoutMs = 30000;
        options[i].cluster.runtime.reconfiguration.maxTransferBytesPerSecond = 4096;
        options[i].cluster.runtime.reconfiguration.stripeInterruptionPolicy = StripeInterruptionPolicy::RETAIN;
        engines[i] = AkkEngine::open(options[i]);
    }
    waitForStripeReady({engines[0].get(), engines[1].get(), engines[2].get()});
    const auto secondAuthority = waitForPlacement(1, 0, 2);
    auto activation = std::async(std::launch::async, [&] {
        engines[secondAuthority - 1]->reconfigureCluster(configFor(members));
    });
    const bool sawSecondCopy = waitUntil([&] {
        try { const auto state = stateAtAuthority(); return state.generation == 1 && state.pendingGeneration == 3 && !state.stripeWritesBlocked; }
        catch (...) { return false; }
    }, 5s);
    if (sawSecondCopy) {
        engines[0]->put(key, bytesOf("tail"));
        engines[0]->put(bytesOf("new-during-copy"), bytesOf("new"));
        engines[0]->put(bytesOf("deleted-during-copy"), bytesOf("old"));
        engines[0]->remove(bytesOf("deleted-during-copy"));
    }
    activation.get();
    AKK_CLUSTER_CHECK(sawSecondCopy);
    const auto activatedBy = waitForPlacement(3, 0, 3); // Aborted generation 2 is never reused.
    const auto status = engines[activatedBy - 1]->clusterReconfigurationStatus();
    engines[activatedBy - 1]->reconfigureCluster(configFor(members));
    (void)waitForPlacement(3, 0, 3); // Repeating the active configuration is idempotent.
    AKK_CLUSTER_CHECK(textOf(*engines[3]->get(key)) == "tail");
    AKK_CLUSTER_CHECK(textOf(*engines[3]->get(bytesOf("new-during-copy"))) == "new");
    AKK_CLUSTER_CHECK(!engines[3]->get(bytesOf("deleted-during-copy")));
    std::vector<akkaradb::engine::VersionEntry> history;
    AKK_CLUSTER_CHECK(waitUntil([&] {
        try { history = akk_test::collectHistory(engines[3]->history(key)); return history.size() == 3; } catch (...) { return false; }
    }, 10s));
    AKK_CLUSTER_CHECK(history.size() == 3 && history.front().value == original && textOf(history[1].value) == "during-copy" && textOf(history[2].value) == "tail");
    const auto rollback = engines[0]->rollbackTo(checkpoint, {.conflict = akkaradb::engine::RollbackConflictPolicy::OVERWRITE_LATEST});
    AKK_CLUSTER_CHECK(rollback.complete() && *engines[3]->get(key) == original);
    // Stage aliases after an earlier successful placement, then cancel them.
    // The previous active aliases must remain readable on every participant.
    const auto retainedHistory = akk_test::collectHistory(engines[3]->history(key));
    migration = std::async(std::launch::async, [&] {
        try { engines[activatedBy - 1]->reconfigureCluster(configFor(initial)); return false; }
        catch (const std::runtime_error& error) {
            if (std::string_view{error.what()} != "Cluster reconfiguration: cancelled") { throw; }
            return true;
        }
    });
    const bool staged = waitUntil([&] {
        try {
            const auto progress = engines[0]->clusterReconfigurationStatus();
            return progress.pendingGeneration == 4 && progress.completedRecords != 0 &&
                progress.transferredBytes != 0 && progress.transferredBytes < status.transferredBytes && !progress.activationStarted;
        } catch (...) { return false; }
    }, 5s);
    cancelled->store(true);
    AKK_CLUSTER_CHECK(migration.get() && staged);
    (void)waitForPlacement(3, 4, 4);
    for (auto& engine : engines) { engine->close(); engine.reset(); }
    cancelled->store(false);
    for (size_t i = 0; i < engines.size(); ++i) { engines[i] = AkkEngine::open(options[i]); }
    const auto recoveredAuthority = waitForPlacement(3, 4, 4);
    AKK_CLUSTER_CHECK(*engines[3]->get(key) == original);
    AKK_CLUSTER_CHECK(engines[recoveredAuthority - 1]->cancelClusterReconfiguration());
    const auto afterCancel = waitForPlacement(3, 0, 4);
    AKK_CLUSTER_CHECK(*engines[3]->get(key) == original && akk_test::collectHistory(engines[3]->history(key)).size() == retainedHistory.size());
    // Replace the cancelled plan without introducing an unrelated authority handoff.
    const size_t retired = afterCancel == 2 ? 2 : 1;
    auto different = members; different.erase(different.begin() + retired);
    engines[afterCancel - 1]->reconfigureCluster(configFor(different));
    (void)waitForPlacement(5, 0, 5);
    AKK_CLUSTER_CHECK(*engines[3]->get(key) == original);
    for (auto& engine : engines) { engine->close(); engine.reset(); }
    for (size_t i = 0; i < engines.size(); ++i) {
        if (i == retired) { continue; }
        options[i].cluster.config.reset();
        engines[i] = AkkEngine::open(options[i]);
    }
    AKK_CLUSTER_CHECK(waitUntil([&] { try { const auto value = engines[3]->get(key); return value && *value == original; } catch (...) { return false; } }, 15s));
    for (auto& engine : engines) { if (engine) { engine->close(); } }
    std::filesystem::remove_all(dir);
}
