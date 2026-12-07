/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "akk/engine/AkkEngine.hpp"
#include <array>

namespace akkaradb::engine::detail {
    // Keeps secondary candidates and primary value lookups on one local read cut.
    class AKDB_API QueryIndexReader {
        public:
            struct ReadRange {
                core::BufferArena& arena;
                std::span<const uint8_t> start;
                std::span<const uint8_t> end;
            };

            [[nodiscard]] static bool supported(const AkkEngine& engine) noexcept;
            [[nodiscard]] static bool supportsClusterTransactions(const AkkEngine& engine) noexcept;
            [[nodiscard]] static bool supportsDistributedIndexes(const AkkEngine& engine) noexcept;
            [[nodiscard]] static core::ArenaGenerator<AkkEngine::ScanRecordView> scanRange(AkkEngine& engine,
                core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end,
                bool keysOnly, size_t maxRows);
            // Prepare both ranges on one global read cut before either stream
            // can yield a row. Each stream uses its own result arena.
            [[nodiscard]] static std::array<core::ArenaGenerator<AkkEngine::ScanRecordView>, 2>
            scanConsistentPair(AkkEngine& engine, const std::array<ReadRange, 2>& ranges);
            [[nodiscard]] static std::optional<QueryIndexReader> begin(AkkEngine& engine);
            [[nodiscard]] std::optional<std::vector<uint8_t>> get(std::span<const uint8_t> key) const;
            [[nodiscard]] bool getInto(std::span<const uint8_t> key, std::vector<uint8_t>& value) const;
            [[nodiscard]] std::vector<AkkEngine::BatchGetResult> getBatch(std::span<const std::span<const uint8_t>> keys) const;
            [[nodiscard]] core::ArenaGenerator<AkkEngine::ScanRecordView> scan(
                core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end) const;

        private:
            class State;
            explicit QueryIndexReader(std::shared_ptr<State> state) : state_{std::move(state)} {}
            std::shared_ptr<State> state_;
    };
}
