/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/engine/sstable/SSTManager.hpp
/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/engine/sstable/SSTManager.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "akk/core/record/RecordView.hpp"
#include "akk/engine/manifest/Manifest.hpp"
#include "akk/engine/sstable/SSTReader.hpp"
#include "akk/engine/sstable/SSTWriter.hpp"

namespace akkaradb::engine { class AkkEngine; }

namespace akkaradb::engine::sst {
    enum class SSTCompactionMode : uint8_t {
        AUTO = 0, BACKGROUND = 1, DISABLED = 2,
    };

    class AKDB_API SSTManager {
        private:
            class Impl;
            struct ReadState;

        public:
            struct Options {
                // Sorted storage level layout and compaction trigger policy.
                int maxLevels = 7;
                int maxL0Files = 4;
                uint64_t l1MaxBytes = 64ULL * 1024ULL * 1024ULL;
                double levelSizeMultiplier = 10.0;
                SSTCompactionMode compactionMode = SSTCompactionMode::AUTO;
                // Flush/compaction target in aligned, uncompressed record bytes.
                // Metadata adds overhead; one key's retained versions stay together.
                uint64_t targetFileSize = SST_DEFAULT_TARGET_FILE_SIZE;
                uint32_t blockSize = SST_DEFAULT_BLOCK_SIZE;
                uint32_t bloomBitsPerKey = SST_DEFAULT_BLOOM_BITS_PER_KEY;
                // Shared budget for cached decoded blocks across this manager,
                // including readers retained by snapshots. Active pins are extra.
                uint64_t blockCacheBytes = 64ULL * 1024ULL * 1024ULL;
                // AUTO compaction uses this worker count. 0 disables background compaction in AUTO mode.
                int compactThreads = 2;
                SSTWriter::Codec codec = SSTWriter::Codec::ZSTD;
                int zstdCompressionLevel = 1;
                // Disabling tracking requires every written record to be free of Blob references.
                bool trackBlobReferences = true;
            };

            struct LevelStats {
                int level = 0;
                size_t fileCount = 0;
                uint64_t bytes = 0;
                uint64_t budgetBytes = 0;
            };

            struct CompactionSnapshot {
                uint64_t compactionsCompleted = 0;
                uint64_t filesCompacted = 0;
                uint64_t bytesCompactedIn = 0;
                uint64_t bytesCompactedOut = 0;
                uint64_t compactionFailures = 0;
            };

            class AKDB_API Iterator;

            class AKDB_API ReadSnapshot {
                public:
                    ReadSnapshot() = default;
                    [[nodiscard]] std::optional<SSTRecord> get(std::span<const uint8_t> key, uint64_t snapshotSeq = UINT64_MAX) const;
                    [[nodiscard]] std::optional<bool> contains(std::span<const uint8_t> key, uint64_t snapshotSeq = UINT64_MAX) const;
                    [[nodiscard]] std::optional<bool> getInto(
                        std::span<const uint8_t> key, std::vector<uint8_t>& out, uint64_t snapshotSeq = UINT64_MAX) const;
                    [[nodiscard]] uint64_t maxSequence() const noexcept;
                    [[nodiscard]] Iterator scanIter(
                        std::span<const uint8_t> startKey = {},
                        std::span<const uint8_t> endKey = {},
                        uint64_t snapshotSeq = UINT64_MAX,
                        bool includeTombstones = false
                    ) const;

                private:
                    friend class Impl;
                    friend class ::akkaradb::engine::AkkEngine;
                    [[nodiscard]] Iterator scanKeys(
                        std::span<const uint8_t> startKey, std::span<const uint8_t> endKey, uint64_t snapshotSeq
                    ) const;
                    explicit ReadSnapshot(std::shared_ptr<const ReadState> state) : state_{std::move(state)} {}
                    std::shared_ptr<const ReadState> state_;
            };

            class AKDB_API Iterator {
                public:
                    Iterator();
                    ~Iterator();
                    Iterator(Iterator&&) noexcept;
                    Iterator& operator=(Iterator&&) noexcept;
                    Iterator(const Iterator&) = delete;
                    Iterator& operator=(const Iterator&) = delete;

                    [[nodiscard]] bool hasNext() const noexcept;
                    [[nodiscard]] std::optional<SSTRecord> next();
                    [[nodiscard]] std::optional<SSTRecord> get(std::span<const uint8_t> key) const;
                    [[nodiscard]] Iterator fork(std::span<const uint8_t> startKey = {}, std::span<const uint8_t> endKey = {}) const;

                private:
                    friend class Impl;
                    friend class ReadSnapshot;
                    class Impl;
                    explicit Iterator(std::unique_ptr<Impl> impl);
                    std::unique_ptr<Impl> impl_;
            };

            // Without an external Manifest, sstDir/sst-state.akmf owns the durable
            // live-file catalog. Its state must be retained with the SST directory.
            // Retain sst-catalog.akid with either kind of catalog; mismatched
            // catalog identities are rejected before SST cleanup.
            // Exclusively owns sstDir until destruction; duplicate owners fail
            // before catalog recovery, temporary writes or orphan cleanup.
            [[nodiscard]] static std::unique_ptr<SSTManager> create(
                std::filesystem::path sstDir, const Options& options,
                manifest::Manifest* manifest = nullptr
            );
            // Retain the newest version <= the monotonic visibility frontier and
            // every newer version. The provider must be thread-safe and remain
            // valid until shutdown; an empty provider permits full collapse.
            [[nodiscard]] static std::unique_ptr<SSTManager> create(
                std::filesystem::path sstDir, const Options& options,
                manifest::Manifest* manifest, std::function<uint64_t()> compactionVisibilitySeq
            );

            ~SSTManager();
            SSTManager(const SSTManager&) = delete;
            SSTManager& operator=(const SSTManager&) = delete;

            // Rejects live SST levels outside maxLevels before cleanup or state publication.
            void recover();
            void shutdown();
            uint64_t flush(std::span<const core::RecordView> records);
            // Flushes split by targetFileSize and publish the complete file set
            // atomically. The estimate is only a sizing hint, including zero.
            // An empty stream returns zero without writing an SST.
            uint64_t flush(size_t estimatedRecordCount, core::ArenaGenerator<core::RecordView> records);
            void throwIfBackgroundFailed() const;

            // Keeps the current file set readable across flushes and compaction.
            [[nodiscard]] ReadSnapshot readSnapshot() const;

            [[nodiscard]] std::optional<SSTRecord> get(std::span<const uint8_t> key, uint64_t snapshotSeq = UINT64_MAX) const;
            [[nodiscard]] std::optional<bool> contains(std::span<const uint8_t> key, uint64_t snapshotSeq = UINT64_MAX) const;
            [[nodiscard]] std::optional<bool> getInto(
                std::span<const uint8_t> key,
                std::vector<uint8_t>& out,
                uint64_t snapshotSeq = UINT64_MAX
            ) const;
            [[nodiscard]] Iterator scanIter(
                std::span<const uint8_t> startKey = {},
                std::span<const uint8_t> endKey = {},
                uint64_t snapshotSeq = UINT64_MAX,
                bool includeTombstones = false
            ) const;

            [[nodiscard]] std::vector<LevelStats> levelStats() const;
            [[nodiscard]] uint64_t maxSequence() const noexcept;
            [[nodiscard]] bool compactionPending() const noexcept;
            [[nodiscard]] CompactionSnapshot compactionSnapshot() const noexcept;
            [[nodiscard]] SSTReader::CacheStats blockCacheStats() const;

        private:
            friend class akkaradb::engine::AkkEngine;

            class PointReadGuard {
                public:
                    PointReadGuard() = default;
                    ~PointReadGuard();
                    PointReadGuard(PointReadGuard&& other) noexcept;
                    PointReadGuard(const PointReadGuard&) = delete;
                    PointReadGuard& operator=(const PointReadGuard&) = delete;

                    [[nodiscard]] std::optional<SSTRecord> get(std::span<const uint8_t> key, uint64_t snapshotSeq) const;
                    [[nodiscard]] uint64_t maxSequence() const noexcept;

                private:
                    friend class Impl;
                    const Impl* owner_ = nullptr;
                    const ReadState* state_ = nullptr;
                    std::atomic<const void*>* hazard_ = nullptr;
                    std::shared_ptr<const ReadState> fallback_;
            };

            // Scoped to an admitted Engine point read that keeps this manager alive.
            [[nodiscard]] PointReadGuard borrowPointRead() const noexcept;
            [[nodiscard]] bool hasEverPublishedFiles() const noexcept;
            SSTManager(std::filesystem::path sstDir, Options options, manifest::Manifest* manifest,
                std::function<uint64_t()> compactionVisibilitySeq);
            std::unique_ptr<Impl> impl_;
    };
} // namespace akkaradb::engine::sst
