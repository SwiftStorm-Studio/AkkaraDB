/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEngineScanSupport.inc
// Included inside detail::runtime by AkkEngineSupport.hpp.
    [[nodiscard]] inline int compareKey(std::span<const uint8_t> a, std::span<const uint8_t> b) {
        const int cmp = std::ranges::lexicographical_compare(a, b) ? -1 : std::ranges::lexicographical_compare(b, a) ? 1 : 0;
        return cmp;
    }

    [[nodiscard]] inline std::span<const uint8_t> copySpanToArena(std::span<const uint8_t> in, BufferArena& arena) {
        if (in.empty()) { return {}; }
        auto* raw = arena.allocate(in.size(), alignof(uint8_t));
        auto* bytes = reinterpret_cast<uint8_t*>(raw);
        std::memcpy(bytes, in.data(), in.size());
        return {bytes, in.size()};
    }

    [[nodiscard]] inline std::optional<uint64_t> decodeBlobIdIfReference(uint8_t flags, std::span<const uint8_t> value) noexcept {
        if ((flags & MemHdr16::FLAG_BLOB) == 0 || value.size() < blob::BLOB_REF_SIZE) { return std::nullopt; }
        return blob::decodeBlobRef(value.data()).blobId;
    }
    [[nodiscard]] inline std::optional<std::span<const uint8_t>> resolveScanValue(
        uint8_t flags,
        std::span<const uint8_t> value,
        blob::BlobManager* blobManager,
        BufferArena& arena
    ) {
        if ((flags & MemHdr16::FLAG_BLOB) == 0) { return value; }
        if (!blobManager || value.size() < blob::BLOB_REF_SIZE) { return std::nullopt; }
        const auto ref = blob::decodeBlobRef(value.data());
        auto out = blobManager->read(ref.blobId, ref.contentCrc32c);
        if (out.empty() && ref.totalSize != 0) { return std::nullopt; }
        return copySpanToArena(std::span<const uint8_t>{out.data(), out.size()}, arena);
    }

    struct StoredScanRecordView {
        std::span<const uint8_t> key;
        std::span<const uint8_t> value;
        uint8_t flags = 0;
    };

    class StoredScanCursor {
        public:
            StoredScanCursor(memtable::MemTable::RangeIterator memory, sst::SSTManager::Iterator disk)
                : memory_{std::move(memory)}, disk_{std::move(disk)} {}

            // The returned spans remain valid until the next call or destruction.
            [[nodiscard]] std::optional<StoredScanRecordView> next() {
                for (;;) {
                    if (advanceMemory_) { memoryRow_ = memory_.next(); }
                    if (advanceDisk_) { diskRow_ = disk_.next(); }
                    if (!memoryRow_ && !diskRow_) { return std::nullopt; }

                    const int order = !diskRow_ ? -1 : !memoryRow_ ? 1 : compareKey(memoryRow_->key(), diskRow_->key);
                    advanceMemory_ = order <= 0;
                    advanceDisk_ = order >= 0;
                    // Resolve overlapping generations before interpreting tombstones.
                    if (order < 0 || (order == 0 && memoryRow_->seq() >= diskRow_->seq)) {
                        if (!memoryRow_->isTombstone()) {
                            return StoredScanRecordView{memoryRow_->key(), memoryRow_->value(), memoryRow_->flags()};
                        }
                    }
                    else if (!diskRow_->isTombstone()) {
                        return StoredScanRecordView{diskRow_->key, diskRow_->value, diskRow_->flags};
                    }
                }
            }

        private:
            memtable::MemTable::RangeIterator memory_;
            sst::SSTManager::Iterator disk_;
            std::optional<RecordView> memoryRow_;
            std::optional<sst::SSTRecord> diskRow_;
            bool advanceMemory_ = true;
            bool advanceDisk_ = true;
    };

    [[nodiscard]] inline ArenaGenerator<StoredScanRecordView> storedScanGenerator(
        memtable::MemTable::RangeIterator memtableIter,
        sst::SSTManager::Iterator sstIter
    ) {
        StoredScanCursor rows{std::move(memtableIter), std::move(sstIter)};
        while (const auto row = rows.next()) { co_yield *row; }
    }

    [[nodiscard]] inline ArenaGenerator<AkkEngine::ScanRecordView> scanGenerator(
        BufferArena& arena,
        memtable::MemTable::RangeIterator memtableIter,
        sst::SSTManager::Iterator sstIter,
        blob::BlobManager* blobManager,
        blob::BlobManager::ReadPin blobReadPin,
        std::shared_ptr<void> operationLifetime = {}
    ) {
        // The parameter protects even an unstarted generator. Moving it into
        // a local releases the lease at completion or exception, before the
        // caller destroys an already exhausted generator.
        auto operation = std::move(operationLifetime);
        auto readPin = std::move(blobReadPin);
        (void)readPin;
        StoredScanCursor rows{std::move(memtableIter), std::move(sstIter)};
        while (const auto row = rows.next()) {
            if (auto v = resolveScanValue(row->flags, row->value, blobManager, arena)) {
                co_yield AkkEngine::ScanRecordView{.key = row->key, .value = *v};
            }
        }
    }
