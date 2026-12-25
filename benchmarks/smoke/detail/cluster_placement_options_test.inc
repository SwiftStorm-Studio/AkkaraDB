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

void testStripePlacementOptions(bool secure) {
    using akkaradb::engine::AkkEngine;
    using akkaradb::engine::AkkEngineOptions;
    using namespace std::chrono_literals;
    std::fprintf(stderr, "[placement options] %s live copy / cancellation / deadline\n", secure ? "SECURE" : "PLAIN");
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
    AKK_CLUSTER_CHECK(waitUntil([&] { try { engines[0]->put(key, original); return true; } catch (...) { return false; } }, 15s));
    waitForStripeReady({engines[0].get(), engines[1].get(), engines[2].get()});
    const auto checkpoint = engines[0]->createClusterCheckpoint();
    engines[3] = AkkEngine::open(options[3]);
    waitForStripeReady({engines[0].get(), engines[1].get(), engines[2].get()});
    AKK_CLUSTER_CHECK(waitUntil([&] {
        try { const auto id = engines[0]->clusterReconfigurationStatus().authorityNodeId; return id >= 1 && id <= 3; }
        catch (...) { return false; }
    }, 15s));
    uint64_t authority = 0;
    auto authorityStableSince = std::chrono::steady_clock::now();
    AKK_CLUSTER_CHECK(waitUntil([&] {
        try {
            const auto current = engines[0]->clusterReconfigurationStatus().authorityNodeId;
            if (current == 0) { authority = 0; return false; }
            if (current != authority) { authority = current; authorityStableSince = std::chrono::steady_clock::now(); return false; }
            return std::chrono::steady_clock::now() - authorityStableSince >= 200ms;
        } catch (...) { authority = 0; return false; }
    }, 15s));
    // Exercise forwarding with a shorter caller budget than shard ACK timeout.
    const auto caller = authority == 1 ? 1u : 0u;
    const auto started = std::chrono::steady_clock::now();
    using PlacementClock = std::chrono::steady_clock;
    std::atomic<PlacementClock::duration::rep> migrationFinishedTicks{0};
    auto migration = std::async(std::launch::async, [&] {
        const auto finishMigration = [&](bool interrupted) {
            migrationFinishedTicks.store(PlacementClock::now().time_since_epoch().count(), std::memory_order_release);
            return interrupted;
        };
        const auto authorityDeadline = started + 3s;
        for (;;) {
            try { engines[caller]->reconfigureCluster(configFor(members)); return finishMigration(false); }
            catch (const std::exception& error) {
                if (std::string_view{error.what()} == "Cluster placement: authority unavailable" &&
                    std::chrono::steady_clock::now() < authorityDeadline) {
                    std::this_thread::sleep_for(25ms);
                    continue;
                }
                if (std::string_view{error.what()} == "Cluster placement: authority unavailable") {
                    std::fprintf(stderr, "[placement options] authority did not stabilize before migration\n");
                    return finishMigration(false);
                }
                std::fprintf(stderr, "[placement options] interrupted: %s\n", error.what());
                return finishMigration(true);
            }
        }
    });
    auto copyStarted = std::chrono::steady_clock::time_point{};
    const bool sawCopy = waitUntil([&] {
        try {
            const auto status = engines[0]->clusterReconfigurationStatus();
            if (status.pendingGeneration == 0 || status.stripeWritesBlocked) { return false; }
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
    }
    AKK_CLUSTER_CHECK(sawCopy && interrupted && elapsed < 5s);
    AKK_CLUSTER_CHECK(waitUntil([&] {
        try { const auto status = engines[0]->clusterReconfigurationStatus(); return status.pendingGeneration == 0 && status.activeGeneration == 1; }
        catch (...) { return false; }
    }, 10s));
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
    const auto waitForAuthorityPlacement = [&](uint64_t generation) {
        akkaradb::engine::ClusterReconfigurationStatus observed;
        std::string error;
        const bool reached = waitUntil([&] {
            try {
                const auto leader = engines[0]->stats().cluster.stripeMetadataLeaderNodeId;
                if (leader == 0 || leader > engines.size()) { return false; }
                observed = engines[leader - 1]->clusterReconfigurationStatus();
                error.clear();
                return observed.authorityNodeId == leader && observed.activeGeneration == generation &&
                    observed.pendingGeneration == 0;
            }
            catch (const std::exception& failure) { error = failure.what(); return false; }
        }, 15s);
        if (!reached) {
            std::fprintf(stderr, "[placement options] expected generation %llu, observed active=%llu pending=%llu authority=%llu: %s\n",
                static_cast<unsigned long long>(generation), static_cast<unsigned long long>(observed.activeGeneration),
                static_cast<unsigned long long>(observed.pendingGeneration), static_cast<unsigned long long>(observed.authorityNodeId),
                error.c_str());
        }
        AKK_CLUSTER_CHECK(reached);
        return observed;
    };
    const auto secondAuthority = waitForAuthorityPlacement(1).authorityNodeId;
    migration = std::async(std::launch::async, [&] {
        try { engines[secondAuthority - 1]->reconfigureCluster(configFor(members)); return false; }
        catch (const std::exception& error) { std::fprintf(stderr, "[placement options] activation failed: %s\n", error.what()); return true; }
    });
    const bool sawSecondCopy = waitUntil([&] {
        try { const auto status = engines[0]->clusterReconfigurationStatus(); return status.pendingGeneration != 0 && !status.stripeWritesBlocked; }
        catch (...) { return false; }
    }, 5s);
    if (sawSecondCopy) {
        engines[0]->put(key, bytesOf("tail"));
        engines[0]->put(bytesOf("new-during-copy"), bytesOf("new"));
        engines[0]->put(bytesOf("deleted-during-copy"), bytesOf("old"));
        engines[0]->remove(bytesOf("deleted-during-copy"));
    }
    const auto activationInterrupted = migration.get();
    std::string activationError;
    const bool resumed = !activationInterrupted || waitUntil([&] {
        try { engines[0]->reconfigureCluster(configFor(members)); return true; }
        catch (const std::exception& error) { activationError = error.what(); return false; }
    }, 15s);
    if (!resumed) { std::fprintf(stderr, "[placement options] resume failed: %s\n", activationError.c_str()); }
    AKK_CLUSTER_CHECK(resumed && sawSecondCopy);
    const auto status = waitForAuthorityPlacement(3); // Aborted generation 2 is never reused.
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
        try { engines[0]->reconfigureCluster(configFor(initial)); return false; }
        catch (const std::exception&) { return true; }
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
    AKK_CLUSTER_CHECK(engines[0]->clusterReconfigurationStatus().pendingGeneration == 4);
    AKK_CLUSTER_CHECK(engines[0]->cancelClusterReconfiguration());
    cancelled->store(false);
    AKK_CLUSTER_CHECK(engines[0]->clusterReconfigurationStatus().activeGeneration == 3);
    AKK_CLUSTER_CHECK(*engines[3]->get(key) == original && akk_test::collectHistory(engines[3]->history(key)).size() == retainedHistory.size());
    // A different plan can now replace the cancelled plan.
    auto different = members; different.erase(different.begin() + 1);
    AKK_CLUSTER_CHECK(waitUntil([&] {
        try { engines[0]->reconfigureCluster(configFor(different)); return true; } catch (...) { return false; }
    }, 30s));
    (void)waitForAuthorityPlacement(5);
    AKK_CLUSTER_CHECK(*engines[3]->get(key) == original);
    for (auto& engine : engines) { engine->close(); engine.reset(); }
    for (const size_t i : {size_t{0}, size_t{2}, size_t{3}}) { options[i].cluster.config.reset(); engines[i] = AkkEngine::open(options[i]); }
    AKK_CLUSTER_CHECK(waitUntil([&] { try { const auto value = engines[3]->get(key); return value && *value == original; } catch (...) { return false; } }, 15s));
    for (auto& engine : engines) { if (engine) { engine->close(); } }
    std::filesystem::remove_all(dir);
}
