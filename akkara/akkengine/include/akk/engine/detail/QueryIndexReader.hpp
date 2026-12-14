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
#include "akk/engine/detail/QueryModule.hpp"
#include <array>
#include <bit>

namespace akkaradb::engine::detail {
    // Keeps secondary candidates and primary value lookups on one local read cut.
    class AKDB_API QueryIndexReader {
        public:
            struct ReadRange {
                core::BufferArena& arena;
                std::span<const uint8_t> start;
                std::span<const uint8_t> end;
            };
            // A little-endian magic and payload size precede the uint32_t
            // field offsets. The mask selects fields to retain in the payload.
            struct OffsetProjection {
                enum class Reduction : uint8_t { none, minimum, maximum };
                uint32_t magic = 0;
                uint32_t fieldCount = 0;
                uint64_t mask = 0;
                Reduction reduction = Reduction::none;
                uint8_t width = 0;
                bool signedOrder = false;
                [[nodiscard]] bool valid() const noexcept {
                    if (fieldCount == 0 || fieldCount > 64 || mask == 0 ||
                        (fieldCount < 64 && (mask >> fieldCount) != 0)) { return false; }
                    if (reduction == Reduction::none) { return width == 0 && !signedOrder; }
                    return (reduction == Reduction::minimum || reduction == Reduction::maximum) &&
                        std::has_single_bit(mask) && (width == 1 || width == 2 || width == 4 || width == 8);
                }
            };

            [[nodiscard]] static bool supported(const AkkEngine& engine) noexcept;
            static void installModule(AkkEngine& engine, QueryModule module);
            static bool visitModule(AkkEngine& engine, const QueryModule& module,
                std::optional<QueryModule::Prefix> right, ModuleView capture, query::DistributedOptions options,
                size_t goal, const std::function<bool(ModuleView)>& yield);
            [[nodiscard]] static bool clustered(const AkkEngine& engine) noexcept;
            [[nodiscard]] static bool supportsClusterTransactions(const AkkEngine& engine) noexcept;
            [[nodiscard]] static bool supportsDistributedIndexes(const AkkEngine& engine) noexcept;
            [[nodiscard]] static core::ArenaGenerator<AkkEngine::ScanRecordView> scanRange(AkkEngine& engine,
                core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end,
                bool keysOnly, size_t maxRows);
            [[nodiscard]] static core::ArenaGenerator<AkkEngine::ScanRecordView> scanProjected(AkkEngine& engine,
                core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end,
                size_t maxRows, OffsetProjection projection);
            // Prepare both ranges on one global read cut before either stream
            // can yield a row. Each stream uses its own result arena.
            [[nodiscard]] static std::array<core::ArenaGenerator<AkkEngine::ScanRecordView>, 2>
            scanConsistentPair(AkkEngine& engine, const std::array<ReadRange, 2>& ranges);
            [[nodiscard]] static std::optional<size_t> countWithMarker(AkkEngine& engine,
                std::span<const uint8_t> markerKey, std::span<const uint8_t> markerValue,
                std::span<const uint8_t> start, std::span<const uint8_t> end);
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
