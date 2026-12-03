/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// Included in engine_recovery_smoke_test.cpp's anonymous namespace.
void runVersionLogSupplementsRollbackTest() {
    namespace engine = akkaradb::engine;
    namespace wal = engine::wal;
    const fs::path dir = fs::temp_directory_path() / "akkaradb_vlog_rollback_wal_recovery_smoke";
    setTestWalSegmentBytes(120);
    try {
        for (const bool deleteOnRollback : {false, true}) {
            std::error_code ec;
            fs::remove_all(dir, ec);
            fs::create_directories(dir, ec);
            require(!ec, "failed to create rollback recovery directory");
            auto options = shardedVlogRecoveryOptions(dir);
            options.wal.shardCount = 1;
            const std::string key = "key";
            const std::string first = "first";
            const std::string second = "second";
            {
                auto db = engine::AkkEngine::open(options);
                if (deleteOnRollback) { db->put(bytes("anchor"), bytes("v")); }
                else { db->put(bytes(key), bytes(first)); }
                db->put(bytes(key), bytes(second));
                require(db->rollbackKey(bytes(key), 1).complete(), "rollback did not complete");
                db->forceSync();
                db->close();
            }
            fs::path damaged;
            for (const auto& path : findWalSegments(dir / "wal")) {
                std::ifstream in(path, std::ios::binary);
                std::array<uint8_t, wal::WalSegmentHeader::SIZE> data{};
                in.read(reinterpret_cast<char*>(data.data()), static_cast<std::streamsize>(data.size()));
                require(static_cast<bool>(in), "failed to read rollback WAL segment header");
                const auto header = wal::WalSegmentHeader::deserialize(data.data());
                if (header.firstSeq == 3 && header.lastSeq == 3) { damaged = path; break; }
            }
            require(!damaged.empty(), "failed to find rollback WAL segment");
            flipByte(damaged, static_cast<std::streamoff>(fs::file_size(damaged) - 1));
            for (int attempt = 0; attempt != 2; ++attempt) {
                auto db = engine::AkkEngine::open(options);
                const auto restored = db->get(bytes(key));
                if (deleteOnRollback) { require(!restored, "rollback tombstone was lost on recovery"); }
                else {
                    require(restored == std::optional<std::vector<uint8_t>>{{'f', 'i', 'r', 's', 't'}},
                            "rollback value was lost on recovery");
                }
                require(db->stats().currentSeq == 3, "rollback recovery restored the wrong sequence");
                db->close();
            }
            bool sawRollback = false;
            (void)wal::WalRecovery::recover({.walDir = dir / "wal"}, [&](const auto& entry) {
                if (entry.seq == 3 && (entry.flags & wal::WAL_FLAG_ROLLBACK) != 0) { sawRollback = true; }
            });
            require(sawRollback, "repaired WAL did not preserve rollback flag");
            fs::remove_all(dir, ec);
        }
    }
    catch (...) {
        clearTestWalSegmentBytes();
        throw;
    }
    clearTestWalSegmentBytes();
}
