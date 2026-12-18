/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/engine/memtable/BPTreeMemTable.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>
#include <optional>
#include <shared_mutex>
#include <span>
#include <utility>
#include <vector>

#include "akk/core/buffer/BufferArena.hpp"
#include "akk/core/record/OwnedRecord.hpp"
#include "akk/engine/memtable/IMemTable.hpp"
#include "akk/engine/memtable/detail/VersionHistory.hpp"

namespace akkaradb::engine::memtable {
    class AKDB_API BPTreeMemTable final : public IMemTable {
        public:
            static constexpr uint16_t MAX_KEYS = 63;
            static constexpr size_t DEFAULT_MAX_VERSIONS_PER_KEY = 4;
            static constexpr size_t DEFAULT_ITERATOR_BATCH_SIZE = 1024;
            static constexpr size_t MAX_CONFIGURED_VERSIONS_PER_KEY = 65535;

            explicit BPTreeMemTable(
                size_t dataArenaInitialBlockSize = core::BufferArena::DEFAULT_INITIAL_BLOCK_SIZE,
                size_t dataArenaMaxBlockSize = core::BufferArena::DEFAULT_MAX_BLOCK_SIZE,
                size_t generatorArenaInitialBlockSize = 64 * 1024,
                size_t generatorArenaMaxBlockSize = 2 * 1024 * 1024,
                const MemTableBackendOptions& backendOptions = {}
            );

            [[nodiscard]] Status put(
                ByteView key,
                ByteView value,
                uint64_t seq,
                uint8_t flags,
                uint64_t precomputedFp64 = 0,
                uint64_t precomputedMk = 0
            ) override;
            [[nodiscard]] bool get(ByteView key, uint64_t snapshotSeq, RecordView* out) const override;
            [[nodiscard]] ArenaGenerator<RecordView> iterator(ByteView startKey, ByteView endKey, uint64_t snapshotSeq) const override;
            void retainAllVersions() override;
            void useSequenceOrder() override;
            [[nodiscard]] ArenaGenerator<RecordView> flushIterator() const override;
            void freeze() override;

            [[nodiscard]] size_t sizeBytes() const override;
            [[nodiscard]] size_t entryCount() const override;

        private:
            bool retainAllVersions_ = false;
            bool sequenceOrderedVersions_ = false;

            struct VersionChain {
                detail::VersionHistory history;
                std::atomic<uint64_t> version{0};
                uint16_t capacity{0};
                std::atomic<uint16_t> head{0};
                std::atomic<uint16_t> count{0};

                [[nodiscard]] std::atomic<const core::OwnedRecord*>* ring() noexcept {
                    return std::launder(reinterpret_cast<std::atomic<const core::OwnedRecord*>*>(this + 1));
                }

                [[nodiscard]] const std::atomic<const core::OwnedRecord*>* ring() const noexcept {
                    return std::launder(reinterpret_cast<const std::atomic<const core::OwnedRecord*>*>(this + 1));
                }
            };

            struct Node {
                std::atomic<uint64_t> version{0};
                bool isLeaf{true};
                const bool searchKeysEnabled;
                std::atomic<uint16_t> keyCount{0};

                // These caches are read/written under treeMutex_, or after freeze.
                // The experimental unlocked traversal keeps using the atomic record pointers.
                std::array<uint64_t, MAX_KEYS> searchHeads{};
                std::array<uint64_t, MAX_KEYS> searchTails{};
                std::array<uint16_t, MAX_KEYS> searchLengths{};
                std::array<uint8_t, 16> prefixBytes{};
                const uint8_t* prefixData{nullptr};
                uint16_t prefixLength{0};

                std::array<std::atomic<const core::OwnedRecord*>, MAX_KEYS> keys{};
                std::array<std::atomic<VersionChain*>, MAX_KEYS> chains{};
                std::array<std::atomic<Node*>, MAX_KEYS + 1> children{};

                std::atomic<Node*> nextLeaf{nullptr};

                explicit Node(bool leaf, bool indexKeys) noexcept : isLeaf{leaf}, searchKeysEnabled{indexKeys} {}
            };

            struct SearchKey {
                uint64_t head, tail;
                size_t length;
            };

            struct SplitResult {
                const core::OwnedRecord* separator{nullptr};
                Node* right{nullptr};
            };

            core::BufferArena dataArena_;
            mutable std::shared_mutex treeMutex_;
            size_t generatorArenaInitialBlockSize_{64 * 1024};
            size_t generatorArenaMaxBlockSize_{2 * 1024 * 1024};

            std::atomic<Node*> root_{nullptr};
            std::atomic<bool> frozen_{false};
            std::atomic<size_t> bytes_{0};
            std::atomic<size_t> entries_{0};
            MutableScanMode mutableScanMode_;
            BPTreeConcurrencyMode concurrencyMode_{BPTreeConcurrencyMode::LOCKED};
            BPTreeIteratorMode iteratorMode_{BPTreeIteratorMode::MATERIALIZE_ALL};
            uint16_t maxVersionsPerKey_{DEFAULT_MAX_VERSIONS_PER_KEY};
            size_t iteratorBatchSize_{DEFAULT_ITERATOR_BATCH_SIZE};

            [[nodiscard]] static std::span<const uint8_t> asU8(ByteView view) noexcept;

            template <typename T, typename... Args>
            [[nodiscard]] T* arenaNew(Args&&... args) {
                std::byte* mem = dataArena_.allocate(sizeof(T), alignof(T));
                return new(mem) T(std::forward<Args>(args)...);
            }

            [[nodiscard]] Node* makeNode(bool leaf);
            [[nodiscard]] VersionChain* makeChain(const core::OwnedRecord* initial);
            [[nodiscard]] core::OwnedRecord* makeRecord(
                std::span<const uint8_t> key,
                std::span<const uint8_t> value,
                uint64_t seq,
                uint8_t flags,
                uint64_t precomputedFp64,
                uint64_t precomputedMk
            );

            static void beginWrite(Node* node) noexcept;
            static void endWrite(Node* node) noexcept;

            [[nodiscard]] static int compareRecordKey(const core::OwnedRecord* record, std::span<const uint8_t> key) noexcept;
            [[nodiscard]] static int compareRecordRecord(const core::OwnedRecord* lhs, const core::OwnedRecord* rhs) noexcept;
            [[nodiscard]] static SearchKey searchKey(std::span<const uint8_t> key) noexcept;
            [[nodiscard]] static int compareSearchKey(const Node* node, uint16_t position,
                const SearchKey& search, std::span<const uint8_t> fullKey) noexcept;
            [[nodiscard]] static uint16_t findPosition(const Node* node, std::span<const uint8_t> key,
                uint16_t keyCount, bool upperBound) noexcept;
            static void cacheSearchKey(Node* node, uint16_t position) noexcept;
            static void insertSearchKey(Node* node, uint16_t position, uint16_t oldCount) noexcept;
            static void rebuildSearchKeys(Node* node) noexcept;
            [[nodiscard]] static uint16_t findLeafPosition(const Node* leaf, std::span<const uint8_t> key) noexcept;
            [[nodiscard]] static uint16_t findLeafPosition(const Node* leaf, std::span<const uint8_t> key, uint16_t keyCount) noexcept;
            [[nodiscard]] static uint16_t findChildIndex(const Node* internal, std::span<const uint8_t> key) noexcept;

            void appendVersion(VersionChain* chain, const core::OwnedRecord* record, std::atomic<size_t>& entries);
            [[nodiscard]] static bool visibleRecord(VersionChain* chain, uint64_t snapshotSeq, RecordView* out) noexcept;
            [[nodiscard]] static RecordView toView(const core::OwnedRecord& record) noexcept;

            struct InsertPath {
                Node* node;
                InsertPath* parent;
                Node* right = nullptr;
            };

            [[nodiscard]] std::optional<SplitResult> insertRecursive(Node* node, const core::OwnedRecord* record, InsertPath* parent, Node*& newRoot);
            [[nodiscard]] Node* descendToCandidateLeaf(std::span<const uint8_t> key) const noexcept;
            [[nodiscard]] ArenaGenerator<RecordView> iterateFrozenSnapshot(uint64_t snapshotSeq, bool allVersions = false) const;
            [[nodiscard]] ArenaGenerator<RecordView> iterateFrozenSnapshotRange(
                uint64_t snapshotSeq,
                std::vector<uint8_t> startKey,
                std::vector<uint8_t> endKey
            ) const;
            [[nodiscard]] ArenaGenerator<RecordView> iterateSnapshot(uint64_t snapshotSeq) const;
            [[nodiscard]] ArenaGenerator<RecordView> iterateSnapshotRange(
                uint64_t snapshotSeq,
                std::vector<uint8_t> startKey,
                std::vector<uint8_t> endKey
            ) const;
            [[nodiscard]] ArenaGenerator<RecordView> iterateStreamingSnapshot(uint64_t snapshotSeq) const;
            [[nodiscard]] ArenaGenerator<RecordView> iterateStreamingSnapshotRange(
                uint64_t snapshotSeq,
                std::vector<uint8_t> startKey,
                std::vector<uint8_t> endKey
            ) const;
            [[nodiscard]] std::vector<RecordView> materializeWithReadLock(
                uint64_t snapshotSeq,
                std::shared_lock<std::shared_mutex> lock
            ) const;
            [[nodiscard]] std::vector<RecordView> materializeRangeWithReadLock(
                uint64_t snapshotSeq,
                std::vector<uint8_t> startKey,
                std::vector<uint8_t> endKey,
                const std::shared_lock<std::shared_mutex>& lock
            ) const;
            [[nodiscard]] static ArenaGenerator<RecordView> iterateMaterialized(std::vector<RecordView> records);
            [[nodiscard]] std::vector<RecordView> materializeBatchWithReadLock(
                uint64_t snapshotSeq,
                const std::vector<uint8_t>& startKey,
                const std::vector<uint8_t>& endKey,
                bool startExclusive,
                size_t batchSize,
                const std::shared_lock<std::shared_mutex>& lock
            ) const;
            [[nodiscard]] ArenaGenerator<RecordView> iterateBatchedUnpinned(
                uint64_t snapshotSeq,
                std::vector<uint8_t> startKey,
                std::vector<uint8_t> endKey
            ) const;
    };
} // namespace akkaradb::engine::memtable
