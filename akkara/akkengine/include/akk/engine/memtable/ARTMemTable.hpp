/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/engine/memtable/ARTMemTable.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <shared_mutex>
#include <span>
#include <utility>
#include <vector>

#include "akk/core/buffer/BufferArena.hpp"
#include "akk/core/record/OwnedRecord.hpp"
#include "akk/engine/memtable/IMemTable.hpp"
#include "akk/engine/memtable/detail/VersionHistory.hpp"

namespace akkaradb::engine::memtable {
    class AKDB_API ARTMemTable final : public IMemTable {
        public:
            static constexpr uint8_t MAX_VERSIONS_PER_KEY = 4;

            // A zero generator initial size uses a heap-allocated scan frame and the BufferArena default for flushes.
            explicit ARTMemTable(
                size_t dataArenaInitialBlockSize = core::BufferArena::DEFAULT_INITIAL_BLOCK_SIZE,
                size_t dataArenaMaxBlockSize = core::BufferArena::DEFAULT_MAX_BLOCK_SIZE,
                size_t generatorArenaInitialBlockSize = 0,
                size_t generatorArenaMaxBlockSize = 2 * 1024 * 1024,
                MemTableBackendOptions backendOptions = {}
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
                uint64_t epoch{0};
                uint8_t head{0};
                uint8_t count{0};
                std::array<const core::OwnedRecord*, MAX_VERSIONS_PER_KEY> ring{};

                VersionChain() noexcept = default;
            };

            struct NodeBase {
                enum class Kind : uint8_t {
                    NODE4, NODE16, NODE48, NODE256
                };

                Kind kind{Kind::NODE4};
                uint16_t childCount{0};
                uint16_t prefixLen{0};
                const uint8_t* prefix{nullptr};
                VersionChain* terminal{nullptr};
                uint64_t epoch{0};

                NodeBase(Kind k, uint16_t count, const uint8_t* pfx, uint16_t pfxLen, VersionChain* term) noexcept
                    : kind{k}, childCount{count}, prefixLen{pfxLen}, prefix{pfx}, terminal{term} {}
            };

            struct Node4 final : NodeBase {
                std::array<uint8_t, 4> keys{};
                std::array<NodeBase*, 4> children{};

                Node4(const uint8_t* pfx, uint16_t pfxLen, VersionChain* term) noexcept : NodeBase{Kind::NODE4, 0, pfx, pfxLen, term} {}
            };

            struct Node16 final : NodeBase {
                std::array<uint8_t, 16> keys{};
                std::array<NodeBase*, 16> children{};

                Node16(const uint8_t* pfx, uint16_t pfxLen, VersionChain* term) noexcept : NodeBase{Kind::NODE16, 0, pfx, pfxLen, term} {}
            };

            static_assert((MAX_VERSIONS_PER_KEY & (MAX_VERSIONS_PER_KEY - 1)) == 0, "version ring size must be a power of two");

            struct Node48 final : NodeBase {
                std::array<uint8_t, 256> childIndex{};
                std::array<uint8_t, 48> orderedKeys{};
                std::array<NodeBase*, 48> children{};

                Node48(const uint8_t* pfx, uint16_t pfxLen, VersionChain* term) noexcept : NodeBase{Kind::NODE48, 0, pfx, pfxLen, term} {}
            };

            struct Node256 final : NodeBase {
                std::array<uint8_t, 256> orderedKeys{};
                std::array<NodeBase*, 256> children{};

                Node256(const uint8_t* pfx, uint16_t pfxLen, VersionChain* term) noexcept : NodeBase{Kind::NODE256, 0, pfx, pfxLen, term} {}
            };

            struct InsertResult {
                NodeBase* node{nullptr};
                bool entryAdded{false};
            };

            // Iterators pin an immutable root without holding a lock across a
            // yield. Writes copy a protected node only on its first change in
            // the current epoch; with no iterators, all updates are in place.
            struct SnapshotPin {
                const ARTMemTable& owner;
                const NodeBase* root;
                bool registered;

                explicit SnapshotPin(const ARTMemTable& table);
                ~SnapshotPin();
                SnapshotPin(const SnapshotPin&) = delete;
                SnapshotPin& operator=(const SnapshotPin&) = delete;
            };

            using ChildEntry = std::pair<uint8_t, NodeBase*>;
            using ChildVec = std::vector<ChildEntry>;

            core::BufferArena dataArena_;
            size_t generatorArenaInitialBlockSize_{0};
            size_t generatorArenaMaxBlockSize_{2 * 1024 * 1024};

            mutable std::shared_mutex treeMutex_;
            mutable uint64_t writeEpoch_{0};
            mutable size_t activeSnapshots_{0};

            std::atomic<NodeBase*> root_{nullptr};
            std::atomic<bool> frozen_{false};
            std::atomic<size_t> bytes_{0};
            std::atomic<size_t> entries_{0};

            [[nodiscard]] static std::span<const uint8_t> asU8(ByteView view) noexcept;
            [[nodiscard]] static int compareKeyBytes(std::span<const uint8_t> lhs, std::span<const uint8_t> rhs) noexcept;
            [[nodiscard]] static size_t commonPrefix(std::span<const uint8_t> a, std::span<const uint8_t> b) noexcept;

            template <typename T, typename... Args>
            [[nodiscard]] T* arenaNew(Args&&... args) {
                std::byte* mem = dataArena_.allocate(sizeof(T), alignof(T));
                bytes_.fetch_add(sizeof(T), std::memory_order_relaxed);
                return new(mem) T(std::forward<Args>(args)...);
            }

            [[nodiscard]] const uint8_t* copyPrefix(std::span<const uint8_t> prefix);
            [[nodiscard]] VersionChain* makeChain(const core::OwnedRecord* initial);
            [[nodiscard]] VersionChain* appendChain(VersionChain* previous, const core::OwnedRecord* record, bool& grew);
            [[nodiscard]] core::OwnedRecord* makeRecord(
                std::span<const uint8_t> key,
                std::span<const uint8_t> value,
                uint64_t seq,
                uint8_t flags,
                uint64_t precomputedFp64,
                uint64_t precomputedMk
            );

            [[nodiscard]] static bool visibleRecord(const VersionChain* chain, uint64_t snapshotSeq, RecordView* out) noexcept;
            [[nodiscard]] static RecordView toView(const core::OwnedRecord& record) noexcept;

            static void exportChildren(const NodeBase* node, ChildVec& out);
            static void insertChildSorted(ChildVec& children, uint8_t edge, NodeBase* child);
            [[nodiscard]] static NodeBase* findChild(const NodeBase* node, uint8_t key) noexcept;
            static void replaceChild(NodeBase* node, uint8_t edge, NodeBase* child) noexcept;
            [[nodiscard]] NodeBase* addChild(NodeBase* node, uint8_t edge, NodeBase* child);
            [[nodiscard]] static bool childAt(const NodeBase* node, uint16_t index, uint8_t* edge, const NodeBase** child) noexcept;
            [[nodiscard]] static uint16_t lowerBoundChild(const NodeBase* node, uint8_t edge) noexcept;
            template <typename Fn>
            static void forEachChild(const NodeBase* node, Fn&& fn);

            [[nodiscard]] NodeBase* buildNode(std::span<const uint8_t> prefix, VersionChain* terminal, const ChildVec& children);
            [[nodiscard]] NodeBase* buildLeaf(std::span<const uint8_t> suffix, const core::OwnedRecord* record);
            [[nodiscard]] NodeBase* writableNode(NodeBase* node);

            [[nodiscard]] InsertResult insertRecursive(
                NodeBase* node,
                std::span<const uint8_t> key,
                size_t depth,
                const core::OwnedRecord* record
            );

            [[nodiscard]] bool getFromRoot(const NodeBase* root, std::span<const uint8_t> key, uint64_t snapshotSeq, RecordView* out) const;

            [[nodiscard]] ArenaGenerator<RecordView> iterateSnapshotRange(
                uint64_t snapshotSeq,
                std::vector<uint8_t> startKey,
                std::vector<uint8_t> endKey,
                bool allVersions = false
            ) const;
    };
} // namespace akkaradb::engine::memtable

namespace akkaradb::engine::memtable {
    template <typename Fn>
    void ARTMemTable::forEachChild(const NodeBase* node, Fn&& fn) {
        if (node == nullptr) { return; }

        switch (node->kind) {
            case NodeBase::Kind::NODE4: {
                const auto* n = static_cast<const Node4*>(node);
                for (uint16_t i = 0; i < n->childCount; ++i) { fn(n->keys[i], n->children[i]); }
                return;
            }
            case NodeBase::Kind::NODE16: {
                const auto* n = static_cast<const Node16*>(node);
                for (uint16_t i = 0; i < n->childCount; ++i) { fn(n->keys[i], n->children[i]); }
                return;
            }
            case NodeBase::Kind::NODE48: {
                const auto* n = static_cast<const Node48*>(node);
                for (uint16_t i = 0; i < n->childCount; ++i) { fn(n->orderedKeys[i], n->children[i]); }
                return;
            }
            case NodeBase::Kind::NODE256: {
                const auto* n = static_cast<const Node256*>(node);
                for (uint16_t i = 0; i < n->childCount; ++i) {
                    const uint8_t key = n->orderedKeys[i];
                    fn(key, n->children[key]);
                }
                return;
            }
        }
    }
} // namespace akkaradb::engine::memtable
