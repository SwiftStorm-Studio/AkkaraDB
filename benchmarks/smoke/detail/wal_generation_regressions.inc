/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

wal::WalOptions generationOptions(uint16_t count, wal::WalExecutionMode execution = wal::WalExecutionMode::INLINE) {
    wal::WalOptions options;
    options.shardCount = count;
    options.execution = execution;
    options.syncPolicy = wal::WalSyncPolicy::ON_SYNC_ACK;
    return options;
}

std::string generationKey() {
    for (unsigned i = 0; ; ++i) {
        const auto key = "generation-key-" + std::to_string(i);
        if (akkaradb::core::computeKeyFp64(bytes(key)) % 2 == 1) { return key; }
    }
}

std::string recoveredGenerationValue(const fs::path& dir) {
    auto table = akkaradb::engine::memtable::MemTable::create();
    const auto result = wal::WalRecovery::recoverInto({.walDir = dir}, *table);
    require(result.corruptSegments == 0, "valid WAL generations were reported corrupt");
    std::vector<uint8_t> value;
    const auto hit = table->getInto(bytes(generationKey()), UINT64_MAX, value);
    require(hit && *hit, "WAL generation recovery lost a value");
    return {value.begin(), value.end()};
}

std::vector<uint8_t> readGenerationMetadata(const fs::path& dir) {
    std::ifstream input{dir / "wal.generations", std::ios::binary};
    require(bool(input), "WAL generation metadata is missing");
    return {std::istreambuf_iterator<char>{input}, std::istreambuf_iterator<char>{}};
}

void testWalShardGenerations() {
    const auto root = fs::temp_directory_path() / "akkaradb_wal_generation_regression";
    fs::remove_all(root);
    setWalSegmentBytes("180");
    try {
        for (const auto execution : {wal::WalExecutionMode::INLINE, wal::WalExecutionMode::ASYNC}) {
            const auto dir = root / std::to_string(static_cast<int>(execution));
            const auto key = generationKey();
            {
                auto writer = wal::WalWriter::create(dir, generationOptions(2, execution));
                writer->append(bytes(key), bytes("old"), 100, 0, 0, wal::WalAppendAck::SYNCED);
                writer->append(bytes(key), bytes("snapshot-base"), 99, wal::WAL_FLAG_SNAPSHOT_RECORD);
                const std::vector<uint8_t> commit{'A', 'K', 'S', 'C', '1', 1, 0, 0, 0, 0, 0, 0, 0};
                writer->append(bytes("AKSC1"), bytes(commit), 99, wal::WAL_FLAG_SNAPSHOT_COMMIT, 0, wal::WalAppendAck::SYNCED);
                writer->close();
            }
            unsigned stage = 0;
            for (const uint16_t count : {1, 4, 2, 1}) {
                const auto expected = "stage-" + std::to_string(++stage);
                {
                    auto writer = wal::WalWriter::create(dir, generationOptions(count, execution));
                    // Sequence sorting cannot substitute for layout generations.
                    writer->append(bytes(key), bytes("earlier"), 100 - stage * 10, 0, 0, wal::WalAppendAck::SYNCED);
                    writer->append(bytes(key), bytes(expected), 99 - stage * 10, 0, 0, wal::WalAppendAck::SYNCED);
                    writer->close();
                }
                require(recoveredGenerationValue(dir) == expected, "shard-count change restored an older generation or sequence");
                const auto metadata = readGenerationMetadata(dir);
                auto writer = wal::WalWriter::create(dir, generationOptions(count, execution));
                writer->close();
                require(readGenerationMetadata(dir) == metadata, "same-layout reopen created a new WAL generation");
                require(recoveredGenerationValue(dir) == expected, "same-layout reopen changed recovered data");
            }
            auto writer = wal::WalWriter::create(dir, generationOptions(1, execution));
            writer->pruneUntil(100);
            writer->close();
            require(recoveredGenerationValue(dir) == "stage-4", "pruning retired a current-generation value");
            for (const auto& segment : findWalSegments(dir)) {
                std::ifstream input{segment, std::ios::binary};
                std::array<uint8_t, wal::WalSegmentHeader::SIZE> bytes{};
                input.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
                const auto header = wal::WalSegmentHeader::deserialize(bytes.data());
                require(header.shardId == 0 || header.lastSeq == 0, "pruning retained an obsolete nonempty retired shard");
            }
        }
    }
    catch (...) { clearWalSegmentBytes(); throw; }
    clearWalSegmentBytes();
    fs::remove_all(root);
}

void testWalGenerationMetadataFailures() {
    const auto root = fs::temp_directory_path() / "akkaradb_wal_generation_metadata_regression";
    fs::remove_all(root);
    for (const bool missing : {false, true}) {
        const auto dir = root / std::to_string(missing);
        {
            auto writer = wal::WalWriter::create(dir, generationOptions(2));
            writer->append(bytes(generationKey()), bytes("old"), 1, 0, 0, wal::WalAppendAck::SYNCED);
            writer->close();
        }
        if (missing) { fs::remove(dir / "wal.generations"); }
        else {
            std::fstream output{dir / "wal.generations", std::ios::binary | std::ios::in | std::ios::out};
            output.seekg(12); char crc = 0; output.read(&crc, 1); crc ^= 1; output.seekp(12); output.put(crc);
        }
        requireRuntimeError([&] { (void)wal::WalRecovery::recover({.walDir = dir}, [](const auto&) {}); }, "WAL recovery ignored lost generation metadata");
        requireRuntimeError([&] { (void)wal::WalWriter::create(dir, generationOptions(1)); }, "WAL writer ignored lost generation metadata");
    }
    const auto dir = root / "publication-failure";
    { auto writer = wal::WalWriter::create(dir, generationOptions(2)); writer->close(); }
    const auto previous = readGenerationMetadata(dir);
    fs::create_directory(dir / "wal.generations.tmp");
    requireRuntimeError([&] { (void)wal::WalWriter::create(dir, generationOptions(1)); }, "WAL layout change ignored metadata publication failure");
    require(readGenerationMetadata(dir) == previous, "failed layout publication modified committed metadata");
    fs::remove(dir / "wal.generations.tmp");
    { auto writer = wal::WalWriter::create(dir, generationOptions(1)); writer->close(); }
    fs::remove_all(root);
}

void testWalCorruptionFencesLaterGenerations() {
    const auto dir = fs::temp_directory_path() / "akkaradb_wal_generation_corruption_regression";
    fs::remove_all(dir);
    setWalSegmentBytes("120");
    try {
        {
            auto writer = wal::WalWriter::create(dir, generationOptions(2));
            for (uint64_t seq = 1; seq <= 3; ++seq) { writer->append(bytes("key"), bytes("value"), seq, 0, 2, wal::WalAppendAck::SYNCED); }
            writer->append(bytes("other"), bytes("value"), 4, 0, 1, wal::WalAppendAck::SYNCED);
            writer->close();
        }
        { auto writer = wal::WalWriter::create(dir, generationOptions(1)); writer->append(bytes("key"), bytes("new"), 5, 0, 2, wal::WalAppendAck::SYNCED); writer->close(); }
        {
            std::fstream output{dir / "0000_0000000000000001.akwal", std::ios::binary | std::ios::in | std::ios::out};
            output.seekg(36); char crc = 0; output.read(&crc, 1); crc ^= 1; output.seekp(36); output.put(crc);
        }
        std::vector<uint64_t> sequences;
        auto result = wal::WalRecovery::recover({.walDir = dir}, [&](const auto& entry) { sequences.push_back(entry.seq); });
        require(result.corruptSegments == 1 && sequences == std::vector<uint64_t>{1, 4}, "corrupt generation did not fence a remapped successor");
        result = wal::WalRecovery::recover({.walDir = dir, .truncateCorruptTail = true}, [](const auto&) {});
        require(result.segmentsRemoved == 3, "WAL repair did not retire later generations");
        { auto writer = wal::WalWriter::create(dir, generationOptions(1)); writer->append(bytes("key"), bytes("repaired"), 6, 0, 2, wal::WalAppendAck::SYNCED); writer->close(); }
        sequences.clear();
        result = wal::WalRecovery::recover({.walDir = dir}, [&](const auto& entry) { sequences.push_back(entry.seq); });
        require(result.corruptSegments == 0 && sequences == std::vector<uint64_t>{1, 4, 6}, "repaired generation could not accept new writes");
    }
    catch (...) { clearWalSegmentBytes(); throw; }
    clearWalSegmentBytes();
    fs::remove_all(dir);
}

void testEngineWalShardChanges() {
    namespace engine = akkaradb::engine;
    const auto dir = fs::temp_directory_path() / "akkaradb_engine_wal_generation_regression";
    fs::remove_all(dir);
    engine::AkkEngineOptions options;
    options.paths.dataDir = dir;
    options.components.blobEnabled = options.components.sstEnabled = options.components.manifestEnabled = options.components.versionLogEnabled = false;
    options.memtable.shardCount = 1;
    options.memtable.thresholdBytesPerShard = 0;
    const auto key = generationKey();
    std::string previous;
    for (const uint16_t count : {2, 1, 3, 1}) {
        options.wal.shardCount = count;
        auto database = engine::AkkEngine::open(options);
        if (!previous.empty()) { require(database->get(bytes(key)) == std::optional{std::vector<uint8_t>(previous.begin(), previous.end())}, "Engine reopen restored an obsolete WAL generation"); }
        previous += 'v';
        database->put(bytes(key), bytes(previous));
        database->close();
    }
    auto database = engine::AkkEngine::open(options);
    require(database->get(bytes(key)) == std::optional{std::vector<uint8_t>(previous.begin(), previous.end())}, "Engine lost its newest WAL generation");
    database->remove(bytes(key)); database->close();
    options.wal.shardCount = 2;
    database = engine::AkkEngine::open(options);
    require(!database->get(bytes(key)), "shard-count change resurrected a deleted Engine value");
    database->close();
    fs::remove_all(dir);
}

int runWalGenerationCrashChild(const char* mode, const fs::path& dir) {
    if (std::string_view{mode} == "before-segments") {
#ifdef _WIN32
        require(_putenv_s("AKKARADB_TEST_CRASH_POINT", "wal.generation.after_publish") == 0, "failed to set WAL generation crash point");
#else
        require(::setenv("AKKARADB_TEST_CRASH_POINT", "wal.generation.after_publish", 1) == 0, "failed to set WAL generation crash point");
#endif
    }
    auto writer = wal::WalWriter::create(dir, generationOptions(1));
    writer->append(bytes(generationKey()), bytes("synced"), 2, 0, 0, wal::WalAppendAck::SYNCED);
    std::quick_exit(86);
}

void testWalGenerationCrashRecovery(const fs::path& executable) {
    const auto root = fs::temp_directory_path() / "akkaradb_wal_generation_crash_regression";
    fs::remove_all(root);
    for (const std::string mode : {"before-segments", "after-synced-write"}) {
        const auto dir = root / mode;
        { auto writer = wal::WalWriter::create(dir, generationOptions(2)); writer->append(bytes(generationKey()), bytes("old"), 1, 0, 0, wal::WalAppendAck::SYNCED); writer->close(); }
        std::string command = "\"" + executable.string() + "\" --wal-generation-crash " + mode + " \"" + dir.string() + "\"";
#ifdef _WIN32
        command = "\"" + command + "\"";
        constexpr int expectedStatus = 86;
#else
        constexpr int expectedStatus = 86 << 8;
#endif
        require(std::system(command.c_str()) == expectedStatus, "WAL generation child did not crash at the requested boundary");
        require(recoveredGenerationValue(dir) == (mode == "before-segments" ? "old" : "synced"), "WAL generation crash lost an acknowledged value");
        auto writer = wal::WalWriter::create(dir, generationOptions(1));
        writer->append(bytes(generationKey()), bytes("after-recovery"), 3, 0, 0, wal::WalAppendAck::SYNCED);
        writer->close();
        require(recoveredGenerationValue(dir) == "after-recovery", "WAL generation crash reused an old-generation segment");
    }
    fs::remove_all(root);
}
