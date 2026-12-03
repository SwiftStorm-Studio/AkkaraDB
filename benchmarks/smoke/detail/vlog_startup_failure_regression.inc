/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// Included in engine_recovery_smoke_test.cpp's anonymous namespace.
void runVersionLogStartupFailurePreservesWalRecoveryCase(bool ignoreSupplementErrors) {
    namespace engine = akkaradb::engine;
    namespace wal = engine::wal;
    const fs::path dir = fs::temp_directory_path() / (ignoreSupplementErrors
        ? "akkaradb_vlog_startup_failure_ignored_smoke"
        : "akkaradb_vlog_startup_failure_recovery_smoke");
    std::error_code ec;
    fs::remove_all(dir, ec);
    fs::create_directories(dir, ec);
    require(!ec, "failed to create VersionLog startup failure test directory");

    engine::AkkEngineOptions options;
    options.paths.dataDir = dir;
    options.components.walEnabled = true;
    options.components.blobEnabled = false;
    options.components.manifestEnabled = false;
    options.components.sstEnabled = false;
    options.components.versionLogEnabled = true;
    options.memtable.shardCount = 1;
    options.memtable.flushMode = engine::memtable::MemTableFlushMode::MANUAL_ONLY;
    options.runtime.forceFlushOnClose = false;
    options.runtime.forceSyncOnClose = true;
    options.runtime.writeDurability = engine::AkkEngineOptions::WriteDurabilityMode::SYNCED;
    options.runtime.truncateCorruptWalOnRecovery = true;
    options.runtime.ignoreVersionLogSupplementErrors = ignoreSupplementErrors;
    options.wal.shardCount = 1;
    options.wal.execution = wal::WalExecutionMode::INLINE;
    options.wal.syncPolicy = wal::WalSyncPolicy::ALWAYS;
    options.vlog.syncMode = engine::vlog::VLogSyncMode::SYNC;

    const std::string key = "startup-failure-key";
    const std::string value = "durable-value";
    {
        auto db = engine::AkkEngine::open(options);
        db->put(bytes(key), bytes(value));
        db->forceSync();
        db->close();
    }

    const auto walFiles = findWalSegments(dir / "wal");
    require(walFiles.size() == 1 && fs::file_size(walFiles[0]) > wal::WalSegmentHeader::SIZE,
            "startup failure test expected one nonempty WAL segment");
    flipByte(walFiles[0], static_cast<std::streamoff>(fs::file_size(walFiles[0]) - 1));
    const auto history = dir / "history.akvlog";
    const auto backup = dir / "history.backup";
    fs::copy_file(history, backup);
    flipByte(history, 48);

    if (!ignoreSupplementErrors) {
        bool versionLogError = false;
        try { (void)engine::AkkEngine::open(options); }
        catch (const std::runtime_error& error) { versionLogError = std::string_view{error.what()}.find("VersionLog") != std::string_view::npos; }
        require(versionLogError, "corrupt VersionLog must fail open before WAL recovery is discarded");
    }
    else {
        // The option allows a WAL-prefix-only open, including a later open
        // after the damaged WAL has already been truncated.
        for (int attempt = 0; attempt < 2; ++attempt) {
            auto db = engine::AkkEngine::open(options);
            require(!db->get(bytes(key)), "ignored VersionLog error must expose the valid WAL prefix only");
            require(!db->stats().vlog.enabled, "ignored VersionLog error must disable VersionLog for the open engine");
            db->close();
        }
    }

    // Repair only VersionLog; reopening must still recover the WAL-damaged key.
    fs::copy_file(backup, history, fs::copy_options::overwrite_existing);
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto db = engine::AkkEngine::open(options);
        const auto actual = db->get(bytes(key));
        require(actual && std::string(actual->begin(), actual->end()) == value,
                "VersionLog initialization failure lost the subsequent WAL supplement");
        db->close();
    }
    fs::remove_all(dir, ec);
}

void runVersionLogStartupFailurePreservesWalRecoveryTest() {
    runVersionLogStartupFailurePreservesWalRecoveryCase(false);
    runVersionLogStartupFailurePreservesWalRecoveryCase(true);
}
