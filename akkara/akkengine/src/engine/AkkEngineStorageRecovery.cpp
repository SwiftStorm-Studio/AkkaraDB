/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/AkkEngineStorageRecovery.cpp
#include "akk/engine/detail/AkkEngineImpl.hpp"

#include <charconv>

namespace akkaradb::engine {
    namespace {
        [[nodiscard]] std::array<uint8_t, 9> supplementMarker(bool pending) {
            std::array<uint8_t, 9> marker{'A', 'K', 'V', static_cast<uint8_t>(pending ? 'R' : 'C'), '2', 0, 0, 0, 0};
            const uint32_t crc = cpu::CRC32C(reinterpret_cast<const std::byte*>(marker.data()), 5);
            for (size_t i = 0; i < 4; ++i) { marker[5 + i] = static_cast<uint8_t>(crc >> (8 * i)); }
            return marker;
        }

        [[nodiscard]] bool readSupplementMarker(const fs::path& path) {
            std::ifstream input{path, std::ios::binary};
            if (!input) { throw std::runtime_error("AkkEngine: failed to read WAL supplement intent"); }
            const std::string state{std::istreambuf_iterator<char>{input}, std::istreambuf_iterator<char>{}};
            if (input.bad()) { throw std::runtime_error("AkkEngine: failed to read WAL supplement intent"); }
            // Markers written by the earlier implementation have no checksum.
            if (state == "AKVR1") { return true; }
            if (state == "AKVC1") { return false; }
            if (state.size() == 9) {
                for (bool pending : {true, false}) {
                    const auto expected = supplementMarker(pending);
                    if (std::memcmp(state.data(), expected.data(), expected.size()) == 0) { return pending; }
                }
            }
            throw std::runtime_error("AkkEngine: invalid WAL supplement intent");
        }

        [[nodiscard]] std::vector<fs::path> validateSequenceRecovery(
            const fs::path& directory, const AkkEngineOptions& options
        ) {
            if (directory.empty() || !fs::exists(directory)) { return {}; }
            std::vector<fs::path> markers;
            std::unordered_set<uint64_t> unresolved;
            for (const auto& entry : fs::directory_iterator(directory)) {
                const auto name = entry.path().stem().string();
                uint64_t seq = 0;
                const auto [end, error] = std::from_chars(name.data(), name.data() + name.size(), seq);
                if (error != std::errc{} || end != name.data() + name.size() || seq == 0 || !entry.is_regular_file()) {
                    throw std::runtime_error("AkkEngine: invalid sequence recovery marker");
                }
                markers.push_back(entry.path());
                unresolved.insert(seq);
            }
            if (unresolved.empty()) { return {}; }
            if (options.components.walEnabled && options.runtime.recoverWal) {
                // Read-only validation before either log can compact or repair
                // its storage. recoverInto checks complete snapshot batches.
                (void)wal::WalRecovery::recover(wal::WalRecoveryOptions{.walDir = options.paths.walDir}, [&](const auto& entry) {
                    if ((entry.flags & wal::WAL_FLAG_SNAPSHOT_RECORD) == 0) { unresolved.erase(entry.seq); }
                });
            }
            if (!unresolved.empty()) {
                throw std::runtime_error(
                    "AkkEngine: sequence "
                    + std::to_string(*std::ranges::min_element(unresolved))
                    + " requires recovery; complete WAL redo is missing"
                    );
            }
            return markers;
        }
    }

    void AkkEngine::Impl::initializeStorage() {
        auto& impl = *this;
        const auto sequenceMarkers = validateSequenceRecovery(impl.sequenceRecoveryDirectory(), impl.opts);
        impl.loadRollbackJournal();
        if (!impl.deferredRollbacks.empty() && !impl.opts.components.versionLogEnabled) {
            throw std::runtime_error("AkkEngine: deferred rollback journal requires the version log to remain enabled");
        }
        impl.nodeId = loadOrCreateNodeId(impl.opts.paths.nodeIdPath);
        if (impl.opts.components.clusterEnabled) {
            if (!impl.opts.cluster.config) { impl.opts.cluster.config = cluster::ClusterConfig::load(impl.opts.paths.clusterConfigPath); }
            impl.opts.cluster.config->validateRuntime(impl.nodeId, impl.opts.cluster.runtime);
            if ((impl.opts.cluster.config->usesDataConsensus() || impl.opts.cluster.config->mode() == cluster::ReplicationMode::PARTITIONED ||
                 impl.opts.cluster.config->mode() == cluster::ReplicationMode::STRIPE) &&
                (!impl.opts.components.walEnabled || !impl.opts.runtime.recoverWal ||
                 (impl.opts.components.sstEnabled && !impl.opts.runtime.recoverSst) ||
                 impl.opts.runtime.truncateCorruptWalOnRecovery)) {
                throw std::invalid_argument("AkkEngine: data Raft, PARTITIONED and STRIPE require WAL/SST recovery and reject corrupt-WAL truncation");
            }
            if (impl.opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT && (impl.opts.runtime.writeVisibility !=
                AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER || impl.opts.runtime.sequence.allocation !=
                AkkEngineOptions::SequenceAllocationMode::GLOBAL_ATOMIC)) {
                throw std::invalid_argument("AkkEngine: GLOBAL_SNAPSHOT requires COMMIT_ORDER and GLOBAL_ATOMIC");
            }
            if (impl.opts.cluster.runtime.mirrorFencing.mode == cluster::MirrorFencingMode::QUORUM_FENCED && (!impl.opts.components.walEnabled || !impl.opts.
                runtime.recoverWal)) { throw std::invalid_argument("AkkEngine: MIRROR quorum fencing requires WAL durability and WAL recovery"); }
        }
        for (const auto& task : impl.deferredRollbacks) {
            if (task.clusterTask != impl.opts.components.clusterEnabled) {
                throw std::runtime_error("AkkEngine: deferred rollback journal does not match the current cluster mode");
            }
            if (task.clusterTask) {
                const uint64_t epoch = impl.opts.cluster.runtime.clusterGroupEpoch == 0 ? 1 : impl.opts.cluster.runtime.clusterGroupEpoch;
                if (task.clusterId != impl.opts.cluster.config->clusterId() || task.configEpoch != epoch) {
                    throw std::runtime_error("AkkEngine: deferred rollback journal belongs to a different cluster configuration");
                }
            }
        }
        if (!impl.opts.components.clusterEnabled || !impl.opts.cluster.config || !impl.opts.cluster.config->usesDataConsensus()) {
            removeFileIfExists(impl.replicaSnapshotStagingPath());
        }
        impl.loadLocalRequests();
        {
            std::error_code ec;
            fs::remove_all(impl.clusterSnapshotExportDirectory(), ec);
        }
        if (impl.opts.components.manifestEnabled && !impl.opts.paths.manifestPath.empty()) {
            impl.manifest = manifest::Manifest::create(impl.opts.paths.manifestPath, impl.opts.manifest.fastMode);
            impl.manifest->start();
        }

        if (impl.opts.components.sstEnabled && !impl.opts.paths.sstDir.empty()) {
            std::function<uint64_t()> compactionVisibilitySeq;
            if (impl.opts.runtime.writeVisibility == AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER) {
                compactionVisibilitySeq = [&impl] { return impl.committedSeq.load(std::memory_order_acquire); };
            }
            impl.sstManager = sst::SSTManager::create(
                impl.opts.paths.sstDir, impl.opts.sst, impl.manifest.get(), std::move(compactionVisibilitySeq));
            if (impl.opts.runtime.recoverSst) { impl.sstManager->recover(); }
        }

        if (impl.sstManager) {
            impl.opts.memtable.onFlushComplete = [&impl] {
                std::lock_guard checkpointLock{impl.sstCheckpointMu};
                // Sample publication first: every seq at or below this cut is already
                // in a MemTable (or durably flushed). Later publications cannot extend it.
                if (!impl.memtable || !impl.sstManager || impl.sequenceFailed()) { return; }
                uint64_t checkpointSeq = impl.committedSeq.load(std::memory_order_acquire);
                const uint64_t pending = impl.memtable->minimumUnflushedSequence();
                if (pending != UINT64_MAX) { checkpointSeq = std::min(checkpointSeq, pending == 0 ? 0 : pending - 1); }
                checkpointSeq = std::min(checkpointSeq, impl.sstManager->maxSequence());
                if (checkpointSeq > impl.sstCheckpointSeq) {
                    // Persist the recovery boundary before retiring any WAL files.
                    // checkpoint() also drains preceding SST seals in fast mode.
                    if (impl.manifest) { impl.manifest->checkpoint(std::optional<std::string>{"flush"}, std::nullopt, checkpointSeq); }
                    crashAtTestPoint("engine.flush.after_manifest_checkpoint");
                    if (impl.walWriter && impl.opts.runtime.pruneWalOnFlush) { impl.walWriter->pruneUntil(checkpointSeq); }
                    crashAtTestPoint("engine.flush.after_wal_prune");
                    impl.sstCheckpointSeq = checkpointSeq;
                }
                if (impl.blobManager && impl.opts.blob.gcOnFlush) { impl.runBlobGcIfSafe(); }
            };
            if (impl.opts.memtable.flushInputMode == memtable::MemTableFlushInputMode::STREAMING) {
                impl.opts.memtable.onFlushStream = [&impl](size_t estimatedRecordCount, ArenaGenerator<RecordView> records) {
                    const auto resolved = [](Impl& engine, ArenaGenerator<RecordView> source) -> ArenaGenerator<RecordView> {
                        for (const auto& record : source) {
                            engine.waitForFlushResolution(record.seq());
                            co_yield record;
                        }
                    };
                    (void)impl.sstManager->flush(estimatedRecordCount, resolved(impl, std::move(records)));
                    crashAtTestPoint("engine.flush.after_sst_flush");
                };
                impl.opts.memtable.onFlush = {};
            }
            else {
                impl.opts.memtable.onFlush = [&impl](std::span<const RecordView> records) {
                    if (records.empty()) { return; }
                    for (const auto& record : records) { impl.waitForFlushResolution(record.seq()); }
                    (void)impl.sstManager->flush(records);
                    crashAtTestPoint("engine.flush.after_sst_flush");
                };
                impl.opts.memtable.onFlushStream = {};
            }
        }
        else {
            impl.opts.memtable.onFlush = {};
            impl.opts.memtable.onFlushStream = {};
            impl.opts.memtable.onFlushComplete = {};
        }
        std::function<uint64_t()> retentionVisibilitySeq;
        if (impl.opts.runtime.writeVisibility == AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER) {
            retentionVisibilitySeq = [&impl] { return impl.committedSeq.load(std::memory_order_acquire); };
        }
        if (impl.sstManager) { impl.opts.memtable.sequenceOrderedVersions = true; }
        impl.memtable = memtable::MemTable::create(impl.opts.memtable, std::move(retentionVisibilitySeq));
        uint64_t manifestCheckpointSeq = 0;
        if (impl.manifest) {
            if (const auto checkpoint = impl.manifest->lastCheckpoint(); checkpoint.has_value() && checkpoint->lastSeq.has_value()) {
                manifestCheckpointSeq = *checkpoint->lastSeq;
            }
        }
        uint64_t walRecoveryCheckpointSeq = 0;
        if (manifestCheckpointSeq > 0 && impl.sstManager && impl.opts.runtime.recoverSst) {
            const uint64_t sstMaxSeq = impl.sstManager->maxSequence();
            if (manifestCheckpointSeq > sstMaxSeq) {
                throw std::runtime_error(
                    "AkkEngine: manifest checkpoint sequence exceeds recovered SST sequence (checkpoint=" + std::to_string(manifestCheckpointSeq) +
                    ", sstMaxSeq=" + std::to_string(sstMaxSeq) + ")"
                );
            }
            walRecoveryCheckpointSeq = manifestCheckpointSeq;
            impl.sstCheckpointSeq = manifestCheckpointSeq;
        }
        uint64_t preWalRecoveredSeq = 0;
        if (impl.sstManager) { preWalRecoveredSeq = std::max(preWalRecoveredSeq, impl.sstManager->maxSequence()); }
        std::exception_ptr versionLogStartupError;
        if (impl.opts.components.versionLogEnabled) {
            impl.opts.vlog.initialCommittedSeq = std::max(impl.opts.vlog.initialCommittedSeq, preWalRecoveredSeq);
            try { impl.versionLog = vlog::VersionLog::createImpl(impl.opts.paths.versionLogPath, impl.opts.vlog, true); }
            catch (...) { versionLogStartupError = std::current_exception(); }
        }
        if (versionLogStartupError && !impl.opts.runtime.ignoreVersionLogSupplementErrors) {
            // Do not repair the WAL until VersionLog is available to supplement it.
            std::rethrow_exception(versionLogStartupError);
        }
        bool walRecoveryHadCorruption = false;
        const auto supplementIntent = impl.opts.paths.walDir / "versionlog-supplement.pending";
        bool supplementPending = false;
        if (fs::exists(supplementIntent)) {
            supplementPending = readSupplementMarker(supplementIntent);
            if (!supplementPending) { fs::remove(supplementIntent); }
        }
        if (supplementPending && (!impl.opts.components.walEnabled || !impl.opts.runtime.recoverWal || !impl.opts.components.versionLogEnabled)) {
            throw std::runtime_error("AkkEngine: pending WAL recovery requires WAL recovery and VersionLog");
        }
        std::vector<vlog::VersionRecord> supplementedRecords;
        bool supplementComplete = false;
        if (impl.opts.components.walEnabled && impl.opts.runtime.recoverWal) {
            if (impl.opts.runtime.truncateCorruptWalOnRecovery && impl.opts.components.versionLogEnabled && !supplementPending) {
                // Publish the intent before destructive WAL repair, so a crash at any
                // later point retries VersionLog supplementation on the next open.
                const auto validation = wal::WalRecovery::recover(
                    wal::WalRecoveryOptions{.walDir = impl.opts.paths.walDir, .checkpointSeq = walRecoveryCheckpointSeq},
                    [](const auto&) {});
                if (validation.corruptSegments > 0) {
                    writeFileAtomicallyDurable(supplementIntent, supplementMarker(true));
                    supplementPending = true;
                }
            }
            const auto recovery = wal::WalRecovery::recoverInto(
                wal::WalRecoveryOptions{
                    .walDir = impl.opts.paths.walDir,
                    .checkpointSeq = walRecoveryCheckpointSeq,
                    .truncateCorruptTail = impl.opts.runtime.truncateCorruptWalOnRecovery,
                    .requestApplication = impl.opts.cluster.runtime.requests.persistLocalApplication
                                              ? std::function<void(std::span<const uint8_t>, uint64_t)>{
                                                  [&impl](auto metadata, uint64_t seq) { impl.recordLocalRequest(metadata, seq); }
                                              }
                                              : std::function<void(std::span<const uint8_t>, uint64_t)>{}
                },
                *impl.memtable
            );
            walRecoveryHadCorruption = recovery.corruptSegments > 0;
            if (supplementPending) { crashAtTestPoint("engine.wal_supplement.after_recovery"); }
            if (walRecoveryHadCorruption && impl.opts.components.clusterEnabled &&
                (impl.opts.cluster.config->usesDataConsensus() || impl.opts.cluster.config->mode() == cluster::ReplicationMode::PARTITIONED ||
                 impl.opts.cluster.config->mode() == cluster::ReplicationMode::STRIPE)) {
                throw std::runtime_error("AkkEngine: corrupt WAL prevents reliable Cluster state-machine recovery");
            }
            if (walRecoveryHadCorruption && impl.opts.cluster.runtime.requests.persistLocalApplication) {
                throw std::runtime_error("Local request: corrupt WAL prevents reliable application recovery");
            }
            if ((walRecoveryHadCorruption || supplementPending) && impl.versionLog) {
                try {
                    // Another WAL shard can have a newer sequence than the
                    // missing record, so only the SST checkpoint is a safe bound.
                    const auto records = impl.versionLog->collectRecoverySince(walRecoveryCheckpointSeq);
                    for (const auto& record : records) {
                        const uint8_t flags = record.entry.flags & (MemHdr16::FLAG_TOMBSTONE | MemHdr16::FLAG_BLOB);
                        const std::span<const uint8_t> key{record.key.data(), record.key.size()};
                        const uint64_t fp64 = computeKeyFp64(key);
                        RecordView recovered;
                        if (impl.memtable->get(key, UINT64_MAX, &recovered, fp64) && recovered.seq() >= record.entry.seq) { continue; }
                        const uint64_t mini = buildMiniKey(key);
                        if ((flags & MemHdr16::FLAG_TOMBSTONE) != 0) { impl.memtable->remove(key, record.entry.seq, fp64, mini); }
                        else {
                            impl.memtable->put(
                                key,
                                std::span<const uint8_t>{record.entry.value.data(), record.entry.value.size()},
                                record.entry.seq,
                                flags,
                                fp64,
                                mini
                            );
                        }
                        if (supplementPending) { supplementedRecords.push_back(record); }
                    }
                    supplementComplete = true;
                }
                catch (...) {
                    if (!impl.opts.runtime.ignoreVersionLogSupplementErrors) { throw; }
                    impl.versionLog.reset();
                }
            }
        }
        if (versionLogStartupError) {
            if ((!walRecoveryHadCorruption && !supplementPending) || !impl.opts.runtime.ignoreVersionLogSupplementErrors) {
                std::rethrow_exception(versionLogStartupError);
            }
        }
        uint64_t recoveredSeq = 0;
        if (impl.memtable) {
            const uint64_t nextMemtableSeq = impl.memtable->lastSeq();
            recoveredSeq = nextMemtableSeq > 0 ? nextMemtableSeq - 1 : 0;
        }
        if (impl.sstManager) { recoveredSeq = std::max(recoveredSeq, impl.sstManager->maxSequence()); }
        if (impl.memtable && recoveredSeq > 0) { impl.memtable->advanceSeq(recoveredSeq); }
        impl.resetCommittedSeq(recoveredSeq);
        impl.replicationStorageSeq = recoveredSeq;
        if (impl.versionLog) { impl.versionLog->seedCommittedSeq(recoveredSeq); }

        if (supplementPending && supplementComplete) {
            auto repairOptions = impl.opts.wal;
            repairOptions.syncPolicy = wal::WalSyncPolicy::ON_SYNC_ACK;
            auto repairWriter = wal::WalWriter::create(impl.opts.paths.walDir, repairOptions);
            for (const auto& record : supplementedRecords) {
                const uint16_t walFlags = (record.entry.flags & (MemHdr16::FLAG_TOMBSTONE | MemHdr16::FLAG_BLOB)) |
                    ((record.entry.flags & vlog::VLOG_FLAG_ROLLBACK) != 0 ? wal::WAL_FLAG_ROLLBACK : 0);
                repairWriter->append(record.key, record.entry.value, record.entry.seq, walFlags,
                                     computeKeyFp64(record.key), wal::WalAppendAck::SYNCED);
                crashAtTestPoint("engine.wal_supplement.after_append");
            }
            repairWriter->forceSync();
            repairWriter->close();
            writeFileAtomicallyDurable(supplementIntent, supplementMarker(false));
            fs::remove(supplementIntent);
        }
        if (impl.opts.components.walEnabled) { impl.walWriter = wal::WalWriter::create(impl.opts.paths.walDir, impl.opts.wal); }
        if (impl.walWriter && impl.opts.runtime.pruneWalOnFlush && walRecoveryCheckpointSeq > 0) { impl.walWriter->pruneUntil(walRecoveryCheckpointSeq); }

        uint64_t highestLocalBlobId = 0;
        if (impl.opts.components.blobEnabled) {
            impl.opts.blob.onBlobPut = [&impl](uint64_t blobId, uint64_t totalSize, uint64_t storedSize, uint32_t contentCrc32c, uint32_t codec) {
                if (impl.manifest) { impl.manifest->blobPut(blobId, totalSize, storedSize, contentCrc32c, codec); }
            };
            impl.opts.blob.onBlobDelete = [&impl](uint64_t blobId) {
                if (!impl.manifest) { return; }
                try { impl.manifest->blobDelete(blobId); }
                catch (...) {}
            };
            auto blobs = blob::BlobManager::create(impl.opts.paths.blobDir, impl.opts.blob);
            const uint64_t localIdLimit = impl.opts.components.clusterEnabled ? 0 : LOCAL_BLOB_ID_LIMIT;
            highestLocalBlobId = blobs->startAndFindHighestId(localIdLimit);
            impl.blobManager = std::move(blobs);
        }

        impl.recoverTransactions();
        // Blob payloads can reach disk before their WAL references. Retire
        // their sequence numbers without replaying any unreferenced payload.
        if (highestLocalBlobId > impl.committedSeq.load(std::memory_order_acquire)) {
            impl.memtable->advanceSeq(highestLocalBlobId);
            impl.resetCommittedSeq(highestLocalBlobId);
            if (impl.versionLog) { impl.versionLog->seedCommittedSeq(highestLocalBlobId); }
        }
        for (const auto& marker : sequenceMarkers) { fs::remove(marker); }

    }
}
