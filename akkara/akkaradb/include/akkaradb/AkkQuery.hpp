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
#include "akk/core/buffer/BufferArena.hpp"

#include <algorithm>
#include <array>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace akkaradb::query::detail {
    template <typename Entity>
    class RawRecord {
        public:
            explicit RawRecord(std::span<const uint8_t> bytes, core::BufferArena* cacheArena = nullptr)
                : offsets_{bytes}, cacheArena_{cacheArena} {
                if (binpack::detail::readU32(offsets_) != binpack::detail::aggregateOffsetTableMagic) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack aggregate magic");
                }
                const auto payloadSize = binpack::detail::readU32(offsets_);
                if (offsets_.size() < offsetBytes || offsets_.size() - offsetBytes != payloadSize) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack aggregate size");
                }
                payload_ = offsets_.subspan(offsetBytes);
            }

            RawRecord(const RawRecord&) = delete;
            RawRecord& operator=(const RawRecord&) = delete;

            ~RawRecord() {
                while (cleanup_) {
                    auto* current = cleanup_;
                    cleanup_ = current->next;
                    current->destroy(current);
                }
            }

            template <size_t Index>
            [[nodiscard]] std::span<const uint8_t> fieldBytes() const {
                static_assert(Index < fieldCount);
                const size_t start = binpack::detail::readU32At(offsets_.data() + Index * 4);
                const size_t end = Index + 1 == fieldCount ? payload_.size() :
                    binpack::detail::readU32At(offsets_.data() + (Index + 1) * 4);
                if (start > end || end > payload_.size()) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack field offsets");
                }
                return payload_.subspan(start, end - start);
            }

            template <size_t Index>
            [[nodiscard]] auto field() const {
                auto bytes = fieldBytes<Index>();
                using Field = std::remove_cvref_t<boost::pfr::tuple_element_t<Index, Entity>>;
                auto value = binpack::TypeAdapter<Field>::read(bytes);
                if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing BinPack field bytes"); }
                return value;
            }

            template <size_t Index>
            [[nodiscard]] const auto& cachedField() const {
                using Value = decltype(field<Index>());
                auto& slot = cache_[Index];
                if constexpr (std::is_trivially_copyable_v<Value> && sizeof(Value) <= sizeof(slot.storage) &&
                    alignof(Value) <= alignof(Slot)) {
                    auto* value = reinterpret_cast<Value*>(slot.storage);
                    if (!cached_[Index]) {
                        std::construct_at(value, field<Index>());
                        cached_.set(Index);
                    }
                    return *std::launder(static_cast<const Value*>(value));
                }
                else {
                    auto** value = reinterpret_cast<const Value**>(slot.storage);
                    if (!cached_[Index]) {
                        if (!cacheArena_) { cacheArena_ = &ownedArena_.emplace(1024); }
                        using Node = CachedValue<Value>;
                        auto* storage = cacheArena_->allocate(sizeof(Node), alignof(Node));
                        auto* node = std::construct_at(reinterpret_cast<Node*>(storage), cleanup_, field<Index>());
                        cleanup_ = node;
                        std::construct_at(value, &node->value);
                        cached_.set(Index);
                    }
                    return **std::launder(value);
                }
            }

        private:
            static constexpr size_t fieldCount = [] {
                if constexpr (requires { requires binpack::TypeAdapter<Entity>::usesAggregateOffsets; }) {
                    return boost::pfr::tuple_size_v<Entity>;
                }
                else { return size_t{0}; }
            }();
            static constexpr size_t offsetBytes = fieldCount * 4;

            struct Slot {
                alignas(uint64_t) alignas(void*) std::byte storage[std::max(sizeof(uint64_t), sizeof(void*))];
            };

            struct Cleanup {
                Cleanup* next;
                void (*destroy)(Cleanup*) noexcept;
            };

            template <typename Value>
            struct CachedValue : Cleanup {
                Value value;

                CachedValue(Cleanup* next, Value&& initial)
                    : Cleanup{next, [](Cleanup* base) noexcept { std::destroy_at(static_cast<CachedValue*>(base)); }},
                      value{std::move(initial)} {}
            };

            std::span<const uint8_t> offsets_;
            std::span<const uint8_t> payload_;
            mutable std::array<Slot, fieldCount> cache_;
            mutable std::bitset<fieldCount> cached_;
            mutable Cleanup* cleanup_ = nullptr;
            mutable core::BufferArena* cacheArena_;
            mutable std::optional<core::BufferArena> ownedArena_;
    };

    template <typename T>
    inline constexpr bool fixedQueryWireType =
        std::is_same_v<T, bool> || std::is_same_v<T, int8_t> || std::is_same_v<T, uint8_t> ||
        std::is_same_v<T, int16_t> || std::is_same_v<T, uint16_t> || std::is_same_v<T, int32_t> ||
        std::is_same_v<T, uint32_t> || std::is_same_v<T, int64_t> || std::is_same_v<T, uint64_t> ||
        std::is_same_v<T, float> || std::is_same_v<T, double>;

    template <typename Field>
    struct DecodedFieldOperations {
        [[nodiscard]] std::string_view stringView() const { return field().get(); }
        [[nodiscard]] auto size() const { return field().get().size(); }
        [[nodiscard]] bool empty() const { return size() == 0; }
        [[nodiscard]] bool has_value() const { return field().get().has_value(); }

        private:
            [[nodiscard]] const Field& field() const { return static_cast<const Field&>(*this); }
    };

    template <size_t Index, typename Entity>
    struct LazyField {
        explicit LazyField(const RawRecord<Entity>& row) : row{row} {}
        const RawRecord<Entity>& row;

        [[nodiscard]] const auto& get() const { return row.template cachedField<Index>(); }

        [[nodiscard]] std::string_view stringView() const {
            auto bytes = row.template fieldBytes<Index>();
            const auto size = binpack::detail::readU32(bytes);
            if (bytes.size() != size) { throw std::runtime_error("AkkaraDB query: invalid BinPack string size"); }
            return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
        }

        [[nodiscard]] auto size() const {
            using Container = std::remove_cvref_t<decltype(get())>;
            using Value = typename Container::value_type;
            if constexpr (fixedQueryWireType<Value> && requires { requires binpack::TypeAdapter<Container>::hasQueryCountPrefix; }) {
                constexpr auto width = std::is_same_v<Value, bool> ? 1 : sizeof(Value);
                auto bytes = row.template fieldBytes<Index>();
                const auto count = binpack::detail::readU32(bytes);
                if (bytes.size() % width != 0 || bytes.size() / width != count) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack vector size");
                }
                return static_cast<typename Container::size_type>(count);
            }
            else { return get().size(); }
        }

        [[nodiscard]] bool empty() const { return size() == 0; }

        [[nodiscard]] bool has_value() const {
            using Optional = std::remove_cvref_t<decltype(get())>;
            if constexpr (requires { requires binpack::TypeAdapter<Optional>::hasQueryPresenceFlag; }) {
                auto bytes = row.template fieldBytes<Index>();
                const bool present = binpack::detail::readU8(bytes) != 0;
                if (!present) {
                    if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing bytes in empty optional"); }
                    return false;
                }
                using Value = typename Optional::value_type;
                if constexpr (fixedQueryWireType<Value>) {
                    constexpr auto width = std::is_same_v<Value, bool> ? 1 : sizeof(Value);
                    if (bytes.size() != width) { throw std::runtime_error("AkkaraDB query: invalid BinPack optional size"); }
                    return true;
                }
            }
            return get().has_value();
        }
    };

    template <size_t Index, typename Entity, typename Getter>
    [[nodiscard]] auto makeAotField(const RawRecord<Entity>& row, Getter) { return LazyField<Index, Entity>{row}; }

    template <size_t Index, typename Entity, typename Getter>
    [[nodiscard]] auto makeAotField(const Entity& row, Getter get) {
        struct Field : DecodedFieldOperations<Field> {
            const Entity& row;
            Getter accessor;

            [[nodiscard]] decltype(auto) get() const { return accessor(row); }
        };
        return Field{{}, row, get};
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
