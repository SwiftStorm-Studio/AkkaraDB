/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/memtable/SkipListMemTable.cpp
#include "akk/engine/memtable/SkipListMemTable.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>
#include <vector>

#include "akk/core/record/KeyFingerprint.hpp"
#include "akk/core/record/MemHdr16.hpp"

namespace akkaradb::engine::memtable {
    namespace {
        [[nodiscard]] int compareKeyBytes(std::span<const uint8_t> lhs, std::span<const uint8_t> rhs) noexcept {
            const size_t minLen = std::min(lhs.size(), rhs.size());
            if (minLen > 0) {
                const int cmp = std::memcmp(lhs.data(), rhs.data(), minLen);
                if (cmp != 0) { return cmp < 0 ? -1 : 1; }
            }
            if (lhs.size() < rhs.size()) { return -1; }
            if (lhs.size() > rhs.size()) { return 1; }
            return 0;
        }

        [[nodiscard]] uint16_t resolveMaxVersionsPerKey(size_t value) {
            if (value == 0 || value > SkipListMemTable::MAX_CONFIGURED_VERSIONS_PER_KEY) {
                throw std::invalid_argument("SkipListMemTable: maxVersionsPerKey must be in [1, 65535]");
            }
            return static_cast<uint16_t>(value);
        }
    } // namespace

    SkipListMemTable::SkipListMemTable(
        size_t dataArenaInitialBlockSize,
        size_t dataArenaMaxBlockSize,
        size_t generatorArenaInitialBlockSize,
        size_t generatorArenaMaxBlockSize,
        MemTableBackendOptions backendOptions
    )
        : dataArena_{dataArenaInitialBlockSize, dataArenaMaxBlockSize},
          generatorArenaInitialBlockSize_{generatorArenaInitialBlockSize},
          generatorArenaMaxBlockSize_{generatorArenaMaxBlockSize},
          maxVersionsPerKey_{resolveMaxVersionsPerKey(backendOptions.maxVersionsPerKey)} {
        head_ = newNode(nullptr, MAX_LEVEL);
        currentMaxLevel_.store(1, std::memory_order_relaxed);
    }

    std::span<const uint8_t> SkipListMemTable::asU8(ByteView view) noexcept {
        return {reinterpret_cast<const uint8_t*>(view.data()), view.size()};
    }

    SkipListMemTable::SearchKey::SearchKey(std::span<const uint8_t> key) noexcept
        : bytes{key} {
        const size_t length = std::min(key.size(), sizeof(prefix));
        if (length != 0) { std::memcpy(prefix.data(), key.data(), length); }
        if constexpr (std::endian::native == std::endian::little) {
            prefix[0] = std::byteswap(prefix[0]);
            prefix[1] = std::byteswap(prefix[1]);
        }
    }

    uint64_t SkipListMemTable::nextRandom() noexcept {
        uint64_t x = rngState_;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        rngState_ = x;
        return x;
    }

    uint8_t SkipListMemTable::randomLevel() noexcept {
        uint8_t level = 1;
        while (level < MAX_LEVEL && ((nextRandom() & 0x3ULL) == 0ULL)) { ++level; }
        return level;
    }

    SkipListMemTable::VersionChain* SkipListMemTable::makeChain(const core::OwnedRecord* initialRecord) {
        const size_t slotBytes = static_cast<size_t>(maxVersionsPerKey_) * sizeof(std::atomic<const core::OwnedRecord*>);
        const size_t bytes = sizeof(VersionChain) + slotBytes;
        std::byte* mem = dataArena_.allocate(bytes, alignof(VersionChain));
        VersionChain* chain = new(mem) VersionChain{};
        chain->history.sequenceOrdered = sequenceOrderedVersions_;
        if (retainAllVersions_) { chain->history.append(initialRecord, dataArena_, bytes_); }
        chain->capacity = maxVersionsPerKey_;
        auto* ring = chain->ring();
        for (uint16_t i = 0; i < maxVersionsPerKey_; ++i) { new(&ring[i]) std::atomic<const core::OwnedRecord*>{nullptr}; }
        ring[0].store(initialRecord, std::memory_order_relaxed);
        chain->head.store(0, std::memory_order_relaxed);
        chain->count.store(1, std::memory_order_relaxed);
        entries_.fetch_add(1, std::memory_order_relaxed);
        bytes_.fetch_add(bytes, std::memory_order_relaxed);
        return chain;
    }

    SkipListMemTable::Node* SkipListMemTable::newNode(const core::OwnedRecord* initialRecord, uint8_t level) {
        const size_t bytes = sizeof(Node) + static_cast<size_t>(level) * sizeof(std::atomic<Node*>);
        std::byte* mem = dataArena_.allocate(bytes, alignof(Node));
        VersionChain* chain = initialRecord != nullptr ? makeChain(initialRecord) : nullptr;
        Node* node = new(mem) Node{level, initialRecord, chain};
        if (initialRecord != nullptr) {
            node->keyLength = initialRecord->hdr.kLen;
            node->keyPrefix = SearchKey{initialRecord->key()}.prefix;
        }
        auto* nextSlots = reinterpret_cast<std::atomic<Node*>*>(node + 1);
        for (uint8_t i = 0; i < level; ++i) { new(&nextSlots[i]) std::atomic<Node*>{nullptr}; }
        bytes_.fetch_add(bytes, std::memory_order_relaxed);
        return node;
    }

    core::OwnedRecord* SkipListMemTable::makeRecord(
        std::span<const uint8_t> key,
        std::span<const uint8_t> value,
        uint64_t seq,
        uint8_t flags,
        uint64_t precomputedFp64,
        uint64_t precomputedMk
    ) {
        const uint64_t fp64 = precomputedFp64 != 0 ? precomputedFp64 : (key.empty() ? 0 : core::computeKeyFp64(key.data(), key.size()));
        const uint64_t mini = precomputedMk != 0 ? precomputedMk : (key.empty() ? 0 : core::buildMiniKey(key.data(), key.size()));

        std::byte* mem = dataArena_.allocate(sizeof(core::OwnedRecord), alignof(core::OwnedRecord));
        core::OwnedRecord* record = new(mem) core::OwnedRecord{};
        core::OwnedRecord::createInplace(*record, key, value, seq, flags, dataArena_, fp64, mini);
        bytes_.fetch_add(sizeof(core::OwnedRecord) + key.size() + value.size(), std::memory_order_relaxed);
        return record;
    }

    int SkipListMemTable::compareNodeKey(const Node* node, const SearchKey& key) noexcept {
        for (size_t i = 0; i < node->keyPrefix.size(); ++i) { if (node->keyPrefix[i] != key.prefix[i]) { return node->keyPrefix[i] < key.prefix[i] ? -1 : 1; } }
        const size_t minLength = std::min(static_cast<size_t>(node->keyLength), key.bytes.size());
        constexpr size_t cachedBytes = sizeof(node->keyPrefix);
        if (minLength > cachedBytes) {
            const int cmp = std::memcmp(node->keyRecord->key().data() + cachedBytes, key.bytes.data() + cachedBytes, minLength - cachedBytes);
            if (cmp != 0) { return cmp < 0 ? -1 : 1; }
        }
        if (node->keyLength < key.bytes.size()) { return -1; }
        if (node->keyLength > key.bytes.size()) { return 1; }
        return 0;
    }

    SkipListMemTable::Node* SkipListMemTable::findNodeForWrite(
        const SearchKey& key,
        std::array<Node*, MAX_LEVEL>& update
    ) noexcept {
        Node* current = head_;
        Node* bound = nullptr;
        const uint8_t topLevel = currentMaxLevel_.load(std::memory_order_relaxed);
        for (int level = static_cast<int>(topLevel) - 1; level >= 0; --level) {
            Node* next = current->nextAt(static_cast<uint8_t>(level)).load(std::memory_order_relaxed);
            while (next != nullptr && next != bound) {
                const int cmp = compareNodeKey(next, key);
                // Existing-key updates do not need insertion predecessors.
                if (cmp == 0) { return next; }
                if (cmp > 0) {
                    bound = next;
                    break;
                }
                current = next;
                next = current->nextAt(static_cast<uint8_t>(level)).load(std::memory_order_relaxed);
            }
            update[static_cast<size_t>(level)] = current;
        }
        return current->nextAt(0).load(std::memory_order_relaxed);
    }

    SkipListMemTable::Node* SkipListMemTable::findNodeForRead(const SearchKey& key) const noexcept {
        Node* current = head_;
        Node* bound = nullptr;
        Node* next = nullptr;
        const uint8_t topLevel = currentMaxLevel_.load(std::memory_order_acquire);
        for (int level = static_cast<int>(topLevel) - 1; level >= 0; --level) {
            next = current->nextAt(static_cast<uint8_t>(level)).load(std::memory_order_acquire);
            while (next != nullptr && next != bound) {
                const int cmp = compareNodeKey(next, key);
                if (cmp == 0) { return next; }
                if (cmp > 0) {
                    bound = next;
                    break;
                }
                current = next;
                next = current->nextAt(static_cast<uint8_t>(level)).load(std::memory_order_acquire);
            }
        }
        return next;
    }

    void SkipListMemTable::appendVersion(VersionChain* chain, const core::OwnedRecord* record, std::atomic<size_t>& entries) {
        if (retainAllVersions_) {
            chain->history.append(record, dataArena_, bytes_);
            entries.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        if (sequenceOrderedVersions_) {
            chain->version.fetch_add(1, std::memory_order_acq_rel);
            auto head = chain->head.load(std::memory_order_relaxed);
            auto count = chain->count.load(std::memory_order_relaxed);
            const bool grew = detail::insertSequenceOrdered(chain->capacity, head, count, record,
                [&](uint16_t index) { return chain->ring()[index].load(std::memory_order_relaxed); },
                [&](uint16_t index, const core::OwnedRecord* value) { chain->ring()[index].store(value, std::memory_order_relaxed); });
            chain->head.store(head, std::memory_order_relaxed);
            chain->count.store(count, std::memory_order_relaxed);
            if (grew) { entries.fetch_add(1, std::memory_order_relaxed); }
            chain->version.fetch_add(1, std::memory_order_release);
            return;
        }
        chain->version.fetch_add(1, std::memory_order_acq_rel);
        const uint16_t capacity = chain->capacity;
        const uint16_t prevHead = chain->head.load(std::memory_order_relaxed);
        const uint16_t prevCount = chain->count.load(std::memory_order_relaxed);
        const uint16_t nextHead = static_cast<uint16_t>((prevHead + 1) % capacity);
        chain->ring()[nextHead].store(record, std::memory_order_release);
        if (prevCount < capacity) {
            chain->count.store(static_cast<uint16_t>(prevCount + 1), std::memory_order_relaxed);
            entries.fetch_add(1, std::memory_order_relaxed);
        }
        chain->head.store(nextHead, std::memory_order_release);
        chain->version.fetch_add(1, std::memory_order_release);
    }

    bool SkipListMemTable::visibleRecord(const VersionChain* chain, uint64_t snapshotSeq, RecordView* out) noexcept {
        if (chain == nullptr || out == nullptr) { return false; }
        if (chain->history.latest.load(std::memory_order_acquire)) { return chain->history.get(snapshotSeq, out); }
        for (;;) {
            const uint64_t begin = chain->version.load(std::memory_order_acquire);
            if ((begin & 1ULL) != 0ULL) { continue; }
            const uint16_t capacity = chain->capacity;
            const uint16_t head = chain->head.load(std::memory_order_relaxed);
            const uint16_t count = chain->count.load(std::memory_order_relaxed);
            const core::OwnedRecord* selected = nullptr;
            if (count > 0) {
                const core::OwnedRecord* newest = chain->ring()[head].load(std::memory_order_relaxed);
                if (newest != nullptr && newest->seq() <= snapshotSeq) { selected = newest; }
                else {
                    for (uint16_t i = 1; i < count; ++i) {
                        const uint16_t index = static_cast<uint16_t>((head + capacity - i) % capacity);
                        const core::OwnedRecord* candidate = chain->ring()[index].load(std::memory_order_relaxed);
                        if (candidate != nullptr && candidate->seq() <= snapshotSeq) {
                            selected = candidate;
                            break;
                        }
                    }
                }
            }
            const uint64_t end = chain->version.load(std::memory_order_acquire);
            if (begin == end && (end & 1ULL) == 0ULL) {
                if (selected == nullptr) { return false; }
                *out = toView(*selected);
                return true;
            }
        }
    }

    bool SkipListMemTable::visibleFrozenRecord(const VersionChain* chain, uint64_t snapshotSeq, RecordView* out) noexcept {
        if (chain == nullptr || out == nullptr) { return false; }
        if (chain->history.latest.load(std::memory_order_acquire)) { return chain->history.get(snapshotSeq, out); }
        const uint16_t capacity = chain->capacity;
        const uint16_t head = chain->head.load(std::memory_order_acquire);
        const uint16_t count = chain->count.load(std::memory_order_acquire);
        for (uint16_t i = 0; i < count; ++i) {
            const uint16_t index = static_cast<uint16_t>((head + capacity - i) % capacity);
            const core::OwnedRecord* candidate = chain->ring()[index].load(std::memory_order_acquire);
            if (candidate != nullptr && candidate->seq() <= snapshotSeq) {
                *out = toView(*candidate);
                return true;
            }
        }
        return false;
    }

    RecordView SkipListMemTable::toView(const core::OwnedRecord& record) noexcept {
        const auto key = record.key();
        const auto value = record.value();
        return {
            key.data(),
            record.hdr.kLen,
            value.data(),
            record.hdr.vLen,
            record.hdr.seq,
            record.hdr.flags,
            record.keyFp64,
            record.miniKey
        };
    }

    Status SkipListMemTable::put(
        ByteView key,
        ByteView value,
        uint64_t seq,
        uint8_t flags,
        uint64_t precomputedFp64,
        uint64_t precomputedMk
    ) {
        if (frozen_.load(std::memory_order_acquire)) { return Status::Error(Status::Code::INVALID_ARGUMENT, "memtable is frozen"); }
        if (key.size() > std::numeric_limits<uint16_t>::max() || value.size() > std::numeric_limits<uint16_t>::max()) {
            return Status::Error(Status::Code::INVALID_ARGUMENT, "key/value too large for MemHdr16");
        }

        const std::span<const uint8_t> keyU8 = asU8(key);
        const std::span<const uint8_t> valueU8 = asU8(value);
        const SearchKey searchKey{keyU8};
        std::array<Node*, MAX_LEVEL> update{};
        Node* candidate = findNodeForWrite(searchKey, update);
        const core::OwnedRecord* record = makeRecord(keyU8, valueU8, seq, flags, precomputedFp64, precomputedMk);

        if (candidate != nullptr && compareNodeKey(candidate, searchKey) == 0) {
            appendVersion(candidate->versions, record, entries_);
            return Status::OK();
        }

        const uint8_t level = randomLevel();
        const uint8_t observedMax = currentMaxLevel_.load(std::memory_order_relaxed);
        for (uint8_t i = observedMax; i < level; ++i) { update[i] = head_; }
        Node* node = newNode(record, level);
        for (uint8_t i = 0; i < level; ++i) {
            Node* next = update[i]->nextAt(i).load(std::memory_order_relaxed);
            node->nextAt(i).store(next, std::memory_order_relaxed);
        }
        // Publish level zero first so an upper-level exact match can return
        // immediately without exposing a node absent from ordered iteration.
        for (uint8_t i = 0; i < level; ++i) { update[i]->nextAt(i).store(node, std::memory_order_release); }
        if (level > observedMax) { currentMaxLevel_.store(level, std::memory_order_release); }
        return Status::OK();
    }

    bool SkipListMemTable::get(ByteView key, uint64_t snapshotSeq, RecordView* out) const {
        if (out == nullptr) { return false; }
        const SearchKey searchKey{asU8(key)};
        const Node* node = findNodeForRead(searchKey);
        if (node == nullptr || compareNodeKey(node, searchKey) != 0) { return false; }
        return frozen_.load(std::memory_order_acquire)
                   ? visibleFrozenRecord(node->versions, snapshotSeq, out)
                   : visibleRecord(node->versions, snapshotSeq, out);
    }

    ArenaGenerator<RecordView> SkipListMemTable::iterateSnapshot(uint64_t snapshotSeq, bool frozen, bool allVersions) const {
        Node* current = head_->nextAt(0).load(std::memory_order_acquire);
        while (current != nullptr) {
            RecordView visible;
            const bool found = frozen
                                   ? visibleFrozenRecord(current->versions, snapshotSeq, &visible)
                                   : visibleRecord(current->versions, snapshotSeq, &visible);
            if (allVersions) {
                const auto* chain = current->versions;
                if (retainAllVersions_) {
                    for (const auto& record : chain->history.records()) { co_yield record; }
                }
                else {
                    const auto head = chain->head.load(std::memory_order_relaxed);
                    const auto count = chain->count.load(std::memory_order_relaxed);
                    for (uint16_t i = 0; i < count; ++i) {
                        const auto index = static_cast<uint16_t>((head + chain->capacity - i) % chain->capacity);
                        co_yield toView(*chain->ring()[index].load(std::memory_order_relaxed));
                    }
                }
            }
            else if (found) { co_yield visible; }
            current = current->nextAt(0).load(std::memory_order_acquire);
        }
    }

    ArenaGenerator<RecordView> SkipListMemTable::iterateSnapshotRange(
        uint64_t snapshotSeq,
        std::vector<uint8_t> startKey,
        std::vector<uint8_t> endKey,
        bool frozen
    ) const {
        const std::span<const uint8_t> start{startKey.data(), startKey.size()};
        const std::span<const uint8_t> end{endKey.data(), endKey.size()};
        if (!start.empty() && !end.empty() && compareKeyBytes(start, end) >= 0) { co_return; }

        const SearchKey lower{start}, upper{end};
        Node* current = start.empty() ? head_->nextAt(0).load(std::memory_order_acquire) : findNodeForRead(lower);
        while (current != nullptr) {
            if (!end.empty() && compareNodeKey(current, upper) >= 0) { break; }
            RecordView visible;
            const bool found = frozen
                                   ? visibleFrozenRecord(current->versions, snapshotSeq, &visible)
                                   : visibleRecord(current->versions, snapshotSeq, &visible);
            if (found && (start.empty() || visible.compareKey(start) >= 0)) { co_yield visible; }
            current = current->nextAt(0).load(std::memory_order_acquire);
        }
    }

    ArenaGenerator<RecordView> SkipListMemTable::iterator(ByteView startKey, ByteView endKey, uint64_t snapshotSeq) const {
        constexpr size_t defaultScanArenaInitialBlockSize = 4 * 1024;
        const size_t initialBlockSize = generatorArenaInitialBlockSize_ == 0
                                            ? defaultScanArenaInitialBlockSize
                                            : generatorArenaInitialBlockSize_;
        const std::span<const uint8_t> start = asU8(startKey);
        const std::span<const uint8_t> end = asU8(endKey);
        const bool frozen = frozen_.load(std::memory_order_acquire);
        if (start.empty() && end.empty()) {
            return ArenaGenerator<RecordView>::withOwnedArena(
                initialBlockSize,
                generatorArenaMaxBlockSize_,
                [this, snapshotSeq, frozen] { return iterateSnapshot(snapshotSeq, frozen); }
            );
        }
        std::vector<uint8_t> startOwned(start.begin(), start.end());
        std::vector<uint8_t> endOwned(end.begin(), end.end());
        return ArenaGenerator<RecordView>::withOwnedArena(
            initialBlockSize,
            generatorArenaMaxBlockSize_,
            [this, snapshotSeq, frozen, startOwned = std::move(startOwned), endOwned = std::move(endOwned)]() mutable {
                return iterateSnapshotRange(snapshotSeq, std::move(startOwned), std::move(endOwned), frozen);
            }
        );
    }

    void SkipListMemTable::retainAllVersions() {
        if (entryCount() != 0) { throw std::logic_error("MemTable: retention must be configured before writing"); }
        retainAllVersions_ = true;
    }

    void SkipListMemTable::useSequenceOrder() {
        if (entryCount() != 0) { throw std::logic_error("MemTable: version order must be configured before writing"); }
        sequenceOrderedVersions_ = true;
    }

    ArenaGenerator<RecordView> SkipListMemTable::flushIterator() const {
        if (!frozen_.load(std::memory_order_acquire)) { throw std::logic_error("MemTable: flush requires a frozen backend"); }
        return ArenaGenerator<RecordView>::withOwnedArena(
            generatorArenaInitialBlockSize_, generatorArenaMaxBlockSize_,
            [this] { return iterateSnapshot(UINT64_MAX, true, true); });
    }

    void SkipListMemTable::freeze() { frozen_.store(true, std::memory_order_release); }

    size_t SkipListMemTable::sizeBytes() const { return bytes_.load(std::memory_order_acquire); }

    size_t SkipListMemTable::entryCount() const { return entries_.load(std::memory_order_acquire); }
} // namespace akkaradb::engine::memtable
