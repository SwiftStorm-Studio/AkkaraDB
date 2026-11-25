/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/engine/blob/BlobManager.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include "akk/engine/blob/BlobFraming.hpp"

#include <filesystem>
#include <functional>
#include <memory>
#include <span>
#include <vector>

namespace akkaradb::engine { class AkkEngine; }

namespace akkaradb::engine::blob {
    class AKDB_API BlobManager {
        public:
            class ReadPin {
                public:
                    ReadPin() = default;
                    ReadPin(ReadPin&&) noexcept = default;
                    ReadPin& operator=(ReadPin&&) noexcept = default;

                    ReadPin(const ReadPin&) = delete;
                    ReadPin& operator=(const ReadPin&) = delete;

                private:
                    friend class BlobManager;
                    explicit ReadPin(std::shared_ptr<void> lease) : lease_{std::move(lease)} {}

                    std::shared_ptr<void> lease_;
            };

            struct Options {
                uint64_t thresholdBytes = DEFAULT_THRESHOLD_BYTES;
                BlobCodec codec = BlobCodec::NONE;
                bool gcOnFlush = false;
                bool gcOnClose = false;
                std::function<void(
uint64_t blobId,
 uint64_t totalSize,
 uint64_t storedSize,
 uint32_t contentCrc32c,
 uint32_t codec
                )> onBlobPut;
                std::function<void(uint64_t blobId)> onBlobDelete;
            };

            struct Snapshot {
                uint64_t blobsWritten = 0;
                uint64_t bytesUncompressed = 0;
                uint64_t bytesOnDisk = 0;
                uint64_t blobsDeleted = 0;
                uint64_t gcCycles = 0;
            };

            [[nodiscard]] static std::unique_ptr<BlobManager> create(std::filesystem::path blobDir, Options options);

            ~BlobManager();

            BlobManager(const BlobManager&) = delete;
            BlobManager& operator=(const BlobManager&) = delete;
            BlobManager(BlobManager&&) = delete;
            BlobManager& operator=(BlobManager&&) = delete;

            void start();
            void close();

            [[nodiscard]] uint64_t threshold() const noexcept;
            [[nodiscard]] std::filesystem::path blobPath(uint64_t blobId) const;

            void write(uint64_t blobId, std::span<const uint8_t> content);
            void beginWrite(uint64_t blobId, uint64_t totalSize, uint32_t contentCrc32c);
            void appendWriteChunk(uint64_t blobId, uint64_t offset, std::span<const uint8_t> chunk);
            void finishWrite(uint64_t blobId);
            void abortWrite(uint64_t blobId) noexcept;

            [[nodiscard]] std::vector<uint8_t> read(uint64_t blobId) const;
            [[nodiscard]] std::vector<uint8_t> read(uint64_t blobId, uint32_t expectedCrc32c) const;
            // Reads and validates the logical (decompressed) value without
            // materializing the complete Blob. An empty Blob emits one empty chunk.
            [[nodiscard]] bool streamRead(
                uint64_t blobId,
                uint32_t expectedCrc32c,
                size_t chunkBytes,
                const std::function<bool(uint64_t offset, std::span<const uint8_t> chunk)>& visitor
            ) const;
            // Prevents the background collector from unlinking Blob files
            // while a caller resolves a fixed multi-record view.
            [[nodiscard]] ReadPin pinReads() const;

            void scheduleDelete(uint64_t blobId);
            void scanOrphans(std::function<bool(uint64_t)> isReferenced);
            [[nodiscard]] Snapshot snapshot() const noexcept;

        private:
            friend class akkaradb::engine::AkkEngine;

            BlobManager();
            [[nodiscard]] uint64_t startAndFindHighestId(uint64_t exclusiveIdLimit);

            class Impl;
            std::unique_ptr<Impl> impl_;
    };
} // namespace akkaradb::engine::blob
