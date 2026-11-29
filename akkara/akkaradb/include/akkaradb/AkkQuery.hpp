/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "binpack/TypeAdapter.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>

namespace akkaradb::query::detail {
    template <typename Entity>
    class RawRecord {
        public:
            explicit RawRecord(std::span<const uint8_t> bytes) : offsets_{bytes} {
                if (binpack::detail::readU32(offsets_) != binpack::detail::aggregateOffsetTableMagic) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack aggregate magic");
                }
                const auto payloadSize = binpack::detail::readU32(offsets_);
                if (offsets_.size() < offsetBytes || offsets_.size() - offsetBytes != payloadSize) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack aggregate size");
                }
                payload_ = offsets_.subspan(offsetBytes);
            }

            template <size_t Index>
            [[nodiscard]] auto field() const {
                static_assert(Index < fieldCount);
                const size_t start = binpack::detail::readU32At(offsets_.data() + Index * 4);
                const size_t end = Index + 1 == fieldCount ? payload_.size() :
                    binpack::detail::readU32At(offsets_.data() + (Index + 1) * 4);
                if (start > end || end > payload_.size()) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack field offsets");
                }
                auto bytes = payload_.subspan(start, end - start);
                using Field = std::remove_cvref_t<boost::pfr::tuple_element_t<Index, Entity>>;
                auto value = binpack::TypeAdapter<Field>::read(bytes);
                if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing BinPack field bytes"); }
                return value;
            }

        private:
            static constexpr size_t fieldCount = boost::pfr::tuple_size_v<Entity>;
            static constexpr size_t offsetBytes = fieldCount * 4;
            std::span<const uint8_t> offsets_;
            std::span<const uint8_t> payload_;
    };

    template <size_t Index, typename Entity>
    class LazyField {
        public:
            explicit LazyField(const RawRecord<Entity>& row) : row_{row} {}

            [[nodiscard]] const auto& get() {
                if (!value_) { value_.emplace(row_.template field<Index>()); }
                return *value_;
            }

        private:
            using Value = decltype(std::declval<const RawRecord<Entity>&>().template field<Index>());
            const RawRecord<Entity>& row_;
            std::optional<Value> value_;
    };

    template <size_t Index, typename Entity, typename Getter>
    [[nodiscard]] auto makeAotField(const RawRecord<Entity>& row, Getter) { return LazyField<Index, Entity>{row}; }

    template <size_t Index, typename Entity, typename Getter>
    [[nodiscard]] auto makeAotField(const Entity& row, Getter get) {
        struct Field {
            const Entity& row;
            Getter accessor;

            [[nodiscard]] decltype(auto) get() const { return accessor(row); }
        };
        return Field{row, get};
    }

    enum class IndexOp { equal, less, lessEqual, greater, greaterEqual, prefix };

    struct IndexProbe {};

    template <typename T>
    inline constexpr bool isIndexProbe = std::is_same_v<std::remove_cvref_t<T>, IndexProbe>;

    template <auto Field, typename Value>
    struct IndexBound {
        static constexpr auto member = Field;
        IndexOp op;
        Value value;
    };

    template <auto Field, typename Value>
    [[nodiscard]] auto makeIndexBound(IndexOp op, const Value& value) {
        if constexpr (std::is_array_v<Value>) {
            return IndexBound<Field, std::string>{op, std::string{value}};
        }
        else { return IndexBound<Field, Value>{op, value}; }
    }

    template <typename... Bounds>
    struct IndexUnion {
        std::tuple<Bounds...> terms;
    };

    template <typename... Bounds>
    [[nodiscard]] auto makeIndexUnion(Bounds... bounds) {
        return IndexUnion<Bounds...>{std::tuple{std::move(bounds)...}};
    }

    template <typename Entity, typename Predicate, typename Bounds = std::tuple<>>
    struct AotPredicate {
        Predicate evaluate;
        Bounds bounds;
        bool guardsOnly = false;
    };

    template <typename Entity, typename Predicate>
    [[nodiscard]] auto makeAotPredicate(Predicate predicate) {
        return AotPredicate<Entity, Predicate>{std::move(predicate), {}};
    }

    template <typename Entity, typename Predicate>
    [[nodiscard]] auto makeIndexedAotPredicate(Predicate predicate, bool guardsOnly) {
        auto bounds = predicate(IndexProbe{});
        return AotPredicate<Entity, Predicate, decltype(bounds)>{std::move(predicate), std::move(bounds), guardsOnly};
    }
}
