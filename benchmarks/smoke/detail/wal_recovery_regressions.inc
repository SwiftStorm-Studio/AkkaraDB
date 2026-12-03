/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

void testRecoveryStopsAfterInvalidSegmentHeader() {
    const fs::path root = fs::temp_directory_path() / "akkaradb_wal_header_prefix_regression";
    fs::remove_all(root);
    setWalSegmentBytes("120");
    try {
        for (const bool checkpoint : {false, true}) {
            for (const int damage : {0, 1, 2, 3, 4}) {
                if (damage == 4 && !checkpoint) { continue; }
                const auto dir = root / (std::to_string(checkpoint) + "-" + std::to_string(damage));
                wal::WalOptions options;
                options.shardCount = 2;
                options.execution = wal::WalExecutionMode::INLINE;
                options.syncPolicy = wal::WalSyncPolicy::ALWAYS;
                {
                    auto writer = wal::WalWriter::create(dir, options);
                    for (uint64_t seq = 1; seq <= 3; ++seq) {
                        writer->append(bytes("key"), bytes("value"), seq, 0, 2, wal::WalAppendAck::SYNCED);
                    }
                    writer->append(bytes("other"), bytes("shard"), 4, 0, 1, wal::WalAppendAck::SYNCED);
                    writer->close();
                }
                const auto middle = dir / "0000_0000000000000001.akwal";
                if (!checkpoint) { fs::remove(fs::path{middle.string() + ".checkpoint"}); }
                if (damage == 0) {
                    std::fstream file{middle, std::ios::binary | std::ios::in | std::ios::out};
                    file.seekg(36);
                    char crc = 0;
                    file.read(&crc, 1);
                    crc ^= 1;
                    file.seekp(36);
                    file.write(&crc, 1);
                    require(bool(file), "failed to corrupt WAL header CRC");
                }
                else if (damage == 4) { fs::remove(middle); }
                else { fs::resize_file(middle, damage == 1 ? 0 : damage == 2 ? 24 : 48); }

                const auto checkPrefix = [&](const auto& result, const std::vector<uint64_t>& sequences) {
                    require(result.corruptSegments == 1, "WAL header loss was not reported");
                    require(sequences == std::vector<uint64_t>{1, 4}, "WAL replay crossed a corrupt header or skipped another shard");
                };
                std::vector<uint64_t> sequences;
                auto result = wal::WalRecovery::recover({.walDir = dir}, [&](const auto& entry) { sequences.push_back(entry.seq); });
                checkPrefix(result, sequences);
                require(fs::exists(dir / "0000_0000000000000002.akwal"), "read-only recovery removed a WAL segment");
                sequences.clear();
                result = wal::WalRecovery::recover({.walDir = dir, .truncateCorruptTail = true},
                    [&](const auto& entry) { sequences.push_back(entry.seq); });
                checkPrefix(result, sequences);
                require(result.segmentsRemoved == (damage == 4 ? 1u : 2u), "WAL repair did not remove the corrupt header and its successors");
                sequences.clear();
                result = wal::WalRecovery::recover({.walDir = dir}, [&](const auto& entry) { sequences.push_back(entry.seq); });
                require(result.corruptSegments == 0 && sequences == std::vector<uint64_t>{1, 4}, "WAL header repair did not leave a clean prefix");
                auto writer = wal::WalWriter::create(dir, options);
                writer->append(bytes("after"), bytes("repair"), 5, 0, 2, wal::WalAppendAck::SYNCED);
                writer->close();
                result = wal::WalRecovery::recover({.walDir = dir}, [](const auto&) {});
                require(result.corruptSegments == 0 && result.entriesReplayed == 3, "WAL could not resume after header repair");
            }
        }
    }
    catch (...) { clearWalSegmentBytes(); throw; }
    clearWalSegmentBytes();
    fs::remove_all(root);
}

void testSnapshotRecoveryPreservesWalOrder() {
    namespace memtable = akkaradb::engine::memtable;
    const fs::path root = fs::temp_directory_path() / "akkaradb_wal_snapshot_order_regression";
    fs::remove_all(root);
    for (const auto execution : {wal::WalExecutionMode::INLINE, wal::WalExecutionMode::ASYNC}) {
        const auto dir = root / std::to_string(static_cast<int>(execution));
        wal::WalOptions options;
        options.shardCount = 2;
        options.execution = execution;
        options.syncPolicy = wal::WalSyncPolicy::ON_SYNC_ACK;
        const auto appendCommit = [](auto& writer, uint64_t seq, uint64_t count) {
            std::vector<uint8_t> value{'A', 'K', 'S', 'C', '1'};
            for (unsigned i = 0; i < 8; ++i) { value.push_back(static_cast<uint8_t>(count >> (i * 8))); }
            writer.append(bytes("AKSC1"), bytes(value), seq, wal::WAL_FLAG_SNAPSHOT_COMMIT, 0, wal::WalAppendAck::SYNCED);
        };
        {
            auto writer = wal::WalWriter::create(dir, options);
            std::vector<uint8_t> application{'A', 'K', 'L', 'A', '1'};
            application.resize(5 + wal::WAL_REQUEST_METADATA_SIZE);
            application.push_back('v');
            writer->append(bytes("application"), bytes(application), 1, wal::WAL_FLAG_REQUEST_APPLICATION);
            writer->append(bytes("updated"), bytes("before"), 9, 0);
            writer->append(bytes("updated"), bytes("snapshot"), 10, wal::WAL_FLAG_SNAPSHOT_RECORD);
            writer->append(bytes("removed"), bytes("snapshot"), 10, wal::WAL_FLAG_SNAPSHOT_RECORD);
            writer->append(bytes("only-snapshot"), bytes("first"), 10, wal::WAL_FLAG_SNAPSHOT_RECORD);
            appendCommit(*writer, 10, 3);
            // An interrupted install can leave identical records for the same snapshot.
            writer->append(bytes("updated"), bytes("snapshot"), 10, wal::WAL_FLAG_SNAPSHOT_RECORD);
            appendCommit(*writer, 10, 3);
            writer->append(bytes("updated"), bytes("new"), 11, 0);
            writer->append(bytes("removed"), {}, 12, akkaradb::core::MemHdr16::FLAG_TOMBSTONE);
            writer->append(bytes("only-snapshot"), bytes("second"), 20, wal::WAL_FLAG_SNAPSHOT_RECORD);
            appendCommit(*writer, 20, 1);
            // Application order remains meaningful when sequence order is disabled.
            writer->append(bytes("physical-order"), bytes("first"), 40, 0);
            writer->append(bytes("physical-order"), bytes("last"), 35, 0);
            writer->append(bytes("updated"), bytes("uncommitted"), 50, wal::WAL_FLAG_SNAPSHOT_RECORD);
            writer->close();
        }
        for (const bool sequenceOrdered : {false, true}) {
            for (const bool retainAll : {false, true}) {
                memtable::MemTable::Options memOptions;
                memOptions.shardCount = 1;
                memOptions.sequenceOrderedVersions = sequenceOrdered;
                auto table = retainAll ? memtable::MemTable::create(memOptions, [] { return UINT64_MAX; }) : memtable::MemTable::create(memOptions);
                unsigned applications = 0;
                const auto result = wal::WalRecovery::recoverInto({.walDir = dir, .checkpointSeq = 1,
                    .requestApplication = [&](auto, uint64_t) { ++applications; }}, *table);
                const auto expect = [&](std::string_view key, std::string_view expected) {
                    const auto record = table->getPinned(bytes(key), UINT64_MAX);
                    require(record.has_value() && !record->view.isTombstone(), "WAL snapshot recovery lost a value");
                    const auto value = record->view.value();
                    require(std::string_view{reinterpret_cast<const char*>(value.data()), value.size()} == expected, "WAL snapshot recovery changed mutation order");
                };
                require(result.corruptSegments == 0, "valid snapshot WAL was reported corrupt");
                require(applications == 1, "WAL recovery duplicated request application callbacks");
                expect("updated", "new");
                expect("only-snapshot", "second");
                expect("physical-order", sequenceOrdered ? "first" : "last");
                const auto removed = table->getPinned(bytes("removed"), UINT64_MAX);
                require(removed && removed->view.isTombstone(), "WAL snapshot recovery resurrected a deleted value");
                if (retainAll) {
                    const auto old = table->getPinned(bytes("updated"), 10);
                    require(old && old->view.seq() == 10, "snapshot recovery lost the older visible version");
                }
            }
        }
        for (const bool conflicting : {false, true}) {
            const auto invalidDir = dir / (conflicting ? "conflicting" : "incomplete");
            {
                auto writer = wal::WalWriter::create(invalidDir, options);
                writer->append(bytes("key"), bytes("snapshot"), 10, wal::WAL_FLAG_SNAPSHOT_RECORD);
                if (conflicting) {
                    writer->append(bytes("key"), bytes("different"), 10, wal::WAL_FLAG_SNAPSHOT_RECORD);
                }
                appendCommit(*writer, 10, conflicting ? 1 : 2);
                writer->close();
            }
            auto table = memtable::MemTable::create();
            bool rejected = false;
            try { (void)wal::WalRecovery::recoverInto({.walDir = invalidDir}, *table); }
            catch (const std::runtime_error& error) {
                rejected = std::string_view{error.what()}.find(conflicting ? "conflicting snapshot records" : "incomplete committed snapshot") != std::string_view::npos;
            }
            require(rejected, "WAL recovery accepted an invalid committed snapshot");
        }
    }
    fs::remove_all(root);
}
