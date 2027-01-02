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
#include "binpack/detail/MemberPtrTraits.hpp"
#include "akk/core/buffer/BufferArena.hpp"

#include <algorithm>
#include <array>
#include <bitset>
#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace akkaradb::query::detail {
    template <typename T>
    inline constexpr bool usesQueryOffsets = requires { requires binpack::TypeAdapter<T>::usesAggregateOffsets; };

    template <auto Member>
    [[nodiscard]] consteval std::optional<size_t> queryFieldIndex() {
#if BOOST_PFR_CORE_NAME_ENABLED
        using Entity = binpack::detail::classOf<Member>;
        if constexpr (std::is_aggregate_v<Entity> && usesQueryOffsets<Entity>) {
            constexpr auto names = boost::pfr::names_as_array<Entity>();
            constexpr auto name = binpack::detail::memberName<Member>();
            constexpr auto index = static_cast<size_t>(std::ranges::find(names, name) - names.begin());
            if constexpr (index < names.size()) {
                using Field = std::remove_cvref_t<boost::pfr::tuple_element_t<index, Entity>>;
                if constexpr (std::same_as<Field, binpack::detail::memberOf<Member>>) { return index; }
            }
        }
#endif
        return std::nullopt;
    }

    template <typename T>
    inline constexpr size_t queryWireWidth = binpack::detail::fixedEncodedWidth<T>;

    template <typename T>
    [[nodiscard]] T readQueryScalar(const uint8_t* data) {
        static_assert(queryWireWidth<T> != 0);
        std::span<const uint8_t> bytes{data, queryWireWidth<T>};
        auto value = binpack::TypeAdapter<T>::read(bytes);
        if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing BinPack scalar bytes"); }
        return value;
    }

    // The row owns the bytes. Iterators decode by value and never expose a wire
    // buffer as an object or let a reference to a decoded temporary escape.
    template <typename T>
    class BinPackRangeView : public std::ranges::view_interface<BinPackRangeView<T>> {
        static constexpr size_t width = queryWireWidth<T>;
        static_assert(width != 0);

        public:
            class Iterator {
                public:
                    using value_type = T;
                    using difference_type = std::ptrdiff_t;
                    using iterator_concept = std::random_access_iterator_tag;
                    using iterator_category = std::input_iterator_tag;

                    Iterator() = default;
                    [[nodiscard]] T operator*() const {
                        return readQueryScalar<T>(bytes_.data() + static_cast<size_t>(index_) * width);
                    }
                    [[nodiscard]] T operator[](difference_type offset) const { return *(*this + offset); }
                    Iterator& operator++() { return *this += 1; }
                    Iterator operator++(int) { auto saved = *this; ++*this; return saved; }
                    Iterator& operator--() { return *this -= 1; }
                    Iterator operator--(int) { auto saved = *this; --*this; return saved; }
                    Iterator& operator+=(difference_type offset) { index_ += offset; return *this; }
                    Iterator& operator-=(difference_type offset) { index_ -= offset; return *this; }
                    friend Iterator operator+(Iterator it, difference_type offset) { return it += offset; }
                    friend Iterator operator+(difference_type offset, Iterator it) { return it += offset; }
                    friend Iterator operator-(Iterator it, difference_type offset) { return it -= offset; }
                    friend difference_type operator-(Iterator left, Iterator right) { return left.index_ - right.index_; }
                    friend bool operator==(Iterator left, Iterator right) { return left.index_ == right.index_; }
                    friend auto operator<=>(Iterator left, Iterator right) { return left.index_ <=> right.index_; }

                private:
                    friend class BinPackRangeView;
                    Iterator(std::span<const uint8_t> bytes, difference_type index) : bytes_{bytes}, index_{index} {}
                    std::span<const uint8_t> bytes_;
                    difference_type index_ = 0;
            };

            BinPackRangeView(std::span<const uint8_t> bytes, size_t count) : bytes_{bytes} {
                if (bytes.size() % width != 0 || bytes.size() / width != count ||
                    count > static_cast<size_t>(PTRDIFF_MAX)) { throw std::runtime_error("AkkaraDB query: invalid BinPack collection size"); }
            }
            [[nodiscard]] Iterator begin() const { return {bytes_, 0}; }
            [[nodiscard]] Iterator end() const { return {bytes_, static_cast<std::ptrdiff_t>(size())}; }
            [[nodiscard]] size_t size() const { return bytes_.size() / width; }
            [[nodiscard]] T operator[](size_t index) const {
                if (index >= size()) { throw std::out_of_range("AkkaraDB query: collection index out of range"); }
                return begin()[static_cast<std::ptrdiff_t>(index)];
            }

        private:
            std::span<const uint8_t> bytes_;
    };

    // This range is only used by compiler-proven string observers. Its
    // iterator values borrow encoded bytes from the current row.
    template <typename Adapter>
    class BinPackStringRangeView : public std::ranges::view_interface<BinPackStringRangeView<Adapter>> {
        public:
            class Iterator {
                public:
                    using value_type = std::string_view;
                    using difference_type = std::ptrdiff_t;
                    using iterator_concept = std::forward_iterator_tag;
                    using iterator_category = std::input_iterator_tag;

                    Iterator() = default;
                    [[nodiscard]] std::string_view operator*() const { return readCurrent(); }

                    Iterator& operator++() {
                        (void)readCurrent();
                        bytes_ = next_;
                        --remaining_;
                        current_.reset();
                        return *this;
                    }
                    Iterator operator++(int) { auto saved = *this; ++*this; return saved; }

                    [[nodiscard]] bool operator==(const Iterator& other) const noexcept {
                        return remaining_ == other.remaining_ && (remaining_ == 0 || bytes_.data() == other.bytes_.data());
                    }

                private:
                    friend class BinPackStringRangeView;
                    Iterator(std::span<const uint8_t> bytes, size_t remaining) : bytes_{bytes}, remaining_{remaining} {}

                    [[nodiscard]] std::string_view readCurrent() const {
                        if (!current_) {
                            auto next = bytes_;
                            const auto text = Adapter::readView(next);
                            if (remaining_ == 1 && !next.empty()) {
                                throw std::runtime_error("AkkaraDB query: trailing BinPack collection bytes");
                            }
                            next_ = next;
                            current_.emplace(text);
                        }
                        return *current_;
                    }

                    std::span<const uint8_t> bytes_;
                    size_t remaining_ = 0;
                    mutable std::span<const uint8_t> next_;
                    mutable std::optional<std::string_view> current_;
            };

            BinPackStringRangeView(std::span<const uint8_t> bytes, size_t count) : bytes_{bytes}, count_{count} {
                if (count > bytes.size() / Adapter::minimumEncodedWidth || (count == 0 && !bytes.empty())) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack collection size");
                }
            }

            [[nodiscard]] Iterator begin() const { return {bytes_, count_}; }
            [[nodiscard]] Iterator end() const noexcept { return {}; }

        private:
            std::span<const uint8_t> bytes_;
            size_t count_;
    };

    template <typename T, size_t Depth = 8>
    consteval size_t queryElementMinimumWidth() {
        using Adapter = binpack::TypeAdapter<T>;
        if constexpr (Depth == 0) { return 0; }
        else if constexpr (queryWireWidth<T> != 0 && binpack::detail::supportsPartialFixedDecode<T>) {
            return queryWireWidth<T>;
        }
        else if constexpr (std::is_same_v<T, std::string> && requires { Adapter::minimumEncodedWidth; }) {
            return Adapter::minimumEncodedWidth;
        }
        else if constexpr (requires { requires Adapter::hasQueryCountPrefix; }) {
            return queryElementMinimumWidth<typename T::value_type, Depth - 1>() != 0 ? 4 : 0;
        }
        else if constexpr (requires { requires Adapter::hasQueryPresenceFlag; }) {
            return queryElementMinimumWidth<typename T::value_type, Depth - 1>() != 0 ? 1 : 0;
        }
        else if constexpr (requires { requires Adapter::hasQueryAggregateElementEncoding; }) {
            return []<size_t... I>(std::index_sequence<I...>) {
                const bool known = ((queryElementMinimumWidth<
                    std::remove_cv_t<boost::pfr::tuple_element_t<I, T>>, Depth - 1>() != 0) && ...);
                return known ? 8 + 4 * sizeof...(I) : 0;
            }(std::make_index_sequence<boost::pfr::tuple_size_v<T>>{});
        }
        else { return 0; }
    }

    template <typename T, typename Reader = binpack::TypeAdapter<T>>
    class BinPackElementRangeView : public std::ranges::view_interface<BinPackElementRangeView<T, Reader>> {
        public:
            class Iterator {
                public:
                    using value_type = T;
                    using difference_type = std::ptrdiff_t;
                    using iterator_concept = std::input_iterator_tag;
                    using iterator_category = std::input_iterator_tag;

                    Iterator() = default;
                    [[nodiscard]] const T& operator*() const {
                        if (!value_) {
                            auto next = bytes_;
                            auto value = Reader::read(next);
                            if (remaining_ == 1 && !next.empty()) {
                                throw std::runtime_error("AkkaraDB query: trailing BinPack collection bytes");
                            }
                            value_.emplace(std::move(value));
                            next_ = next;
                        }
                        return *value_;
                    }
                    Iterator& operator++() {
                        (void)**this;
                        bytes_ = next_;
                        --remaining_;
                        value_.reset();
                        return *this;
                    }
                    void operator++(int) { ++*this; }
                    [[nodiscard]] bool operator==(std::default_sentinel_t) const noexcept { return remaining_ == 0; }

                private:
                    friend class BinPackElementRangeView;
                    Iterator(std::span<const uint8_t> bytes, size_t remaining) : bytes_{bytes}, remaining_{remaining} {}
                    std::span<const uint8_t> bytes_;
                    size_t remaining_ = 0;
                    mutable std::span<const uint8_t> next_;
                    mutable std::optional<T> value_;
            };

            BinPackElementRangeView(std::span<const uint8_t> bytes, size_t count) : bytes_{bytes}, count_{count} {
                constexpr auto width = [] {
                    if constexpr (requires { Reader::minimumEncodedWidth; }) { return Reader::minimumEncodedWidth; }
                    else { return queryElementMinimumWidth<T>(); }
                }();
                static_assert(width > 0);
                if (count > bytes.size() / width || (count == 0 && !bytes.empty())) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack collection size");
                }
            }
            [[nodiscard]] Iterator begin() const { return {bytes_, count_}; }
            [[nodiscard]] std::default_sentinel_t end() const noexcept { return {}; }

        private:
            std::span<const uint8_t> bytes_;
            size_t count_;
    };

    template <typename Entity>
    struct EncodedAggregateElement {
        std::span<const uint8_t> bytes;
        static constexpr size_t minimumEncodedWidth = 8 + 4 * boost::pfr::tuple_size_v<Entity>;

        [[nodiscard]] static EncodedAggregateElement read(std::span<const uint8_t>& input) {
            auto header = input;
            if (binpack::detail::readU32(header) != binpack::detail::aggregateOffsetTableMagic) {
                throw std::runtime_error("AkkaraDB query: invalid BinPack element aggregate magic");
            }
            const auto payload = binpack::detail::readU32(header);
            if (input.size() < minimumEncodedWidth || payload > input.size() - minimumEncodedWidth) {
                throw std::runtime_error("AkkaraDB query: invalid BinPack element aggregate size");
            }
            const auto size = minimumEncodedWidth + payload;
            const auto element = input.first(size);
            input = input.subspan(size);
            return {element};
        }
    };

    struct QueryReadTrace {
        size_t rawFieldReads = 0;
        size_t materializedFields = 0;
        size_t cacheHits = 0;
        size_t cacheMisses = 0;
        size_t fieldCacheArenaBytes = 0;
    };

    /**
     * Borrowed BinPack row with offset-based field access and per-row decoding cache.
     * The encoded bytes and any supplied cache arena must outlive the record.
     */
    template <typename Entity>
    class RawRecord {
        public:
            template <size_t Index>
            using Field = std::remove_cvref_t<boost::pfr::tuple_element_t<Index, Entity>>;

            explicit RawRecord(std::span<const uint8_t> bytes, core::BufferArena* cacheArena = nullptr,
                QueryReadTrace* trace = nullptr)
                : encoded_{bytes}, cacheArena_{cacheArena}, trace_{trace} {
                if (binpack::detail::readU32(bytes) != binpack::detail::aggregateOffsetTableMagic) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack aggregate magic");
                }
                const auto payloadSize = binpack::detail::readU32(bytes);
                if (bytes.size() < offsetBytes || bytes.size() - offsetBytes != payloadSize) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack aggregate size");
                }
                payload_ = bytes.subspan(offsetBytes);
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
                if (trace_) { ++trace_->rawFieldReads; }
                const auto* offsets = encoded_.data() + 2 * sizeof(uint32_t);
                const size_t start = binpack::detail::readU32At(offsets + Index * 4);
                const size_t end = Index + 1 == fieldCount ? payload_.size() :
                    binpack::detail::readU32At(offsets + (Index + 1) * 4);
                if (start > end || end > payload_.size()) {
                    throw std::runtime_error("AkkaraDB query: invalid BinPack field offsets");
                }
                return payload_.subspan(start, end - start);
            }

            template <size_t Index>
            [[nodiscard]] auto field() const {
                auto bytes = fieldBytes<Index>();
                using Value = Field<Index>;
                if constexpr (queryWireWidth<Value> != 0) {
                    if (bytes.size() != queryWireWidth<Value>) { throw std::runtime_error("AkkaraDB query: invalid BinPack scalar size"); }
                    return readQueryScalar<Value>(bytes.data());
                }
                else {
                    auto value = binpack::TypeAdapter<Value>::read(bytes);
                    if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing BinPack field bytes"); }
                    if (trace_) { ++trace_->materializedFields; }
                    return value;
                }
            }

            template <size_t Index>
            [[nodiscard]] const auto& cachedField() const {
                using Value = decltype(field<Index>());
                if (trace_) {
                    if (cached_[Index]) { ++trace_->cacheHits; }
                    else { ++trace_->cacheMisses; }
                }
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
                        std::construct_at(value, &store<Value>(field<Index>()));
                        cached_.set(Index);
                    }
                    return **std::launder(value);
                }
            }

            template <size_t Index>
            [[nodiscard]] const auto& nested() const {
                static_assert(usesQueryOffsets<Field<Index>>);
                using Nested = RawRecord<Field<Index>>;
                auto& nested = nested_[nestedCount(std::make_index_sequence<Index>{})];
                if (!nested) { nested = &store<Nested>(fieldBytes<Index>(), &arena(), trace_); }
                return *static_cast<const Nested*>(nested);
            }

            [[nodiscard]] Entity decode() const {
                using Adapter = binpack::TypeAdapter<Entity>;
                auto bytes = encoded_;
                const auto cached = [this](auto& field, auto index) {
                    return this->template reuseField<decltype(index)::value>(field);
                };
                if constexpr (requires (Entity& value) { Adapter::readWithCachedFields(bytes, value, cached); }) {
                    if (cached_.any() || std::ranges::any_of(nested_, [](const void* child) { return child != nullptr; })) {
                        Entity entity{};
                        Adapter::readWithCachedFields(bytes, entity, cached);
                        return entity;
                    }
                }
                return Adapter::read(bytes);
            }

        private:
            static constexpr size_t fieldCount = [] {
                if constexpr (usesQueryOffsets<Entity>) {
                    return boost::pfr::tuple_size_v<Entity>;
                }
                else { return size_t{0}; }
            }();
            static constexpr size_t offsetBytes = fieldCount * 4;

            template <size_t... Index>
            static consteval size_t nestedCount(std::index_sequence<Index...>) {
                return (size_t{0} + ... + static_cast<size_t>(usesQueryOffsets<Field<Index>>));
            }

            template <size_t Index, typename Value>
            [[nodiscard]] bool reuseField(Value& field) const {
                using FieldType = Field<Index>;
                using Adapter = binpack::TypeAdapter<FieldType>;
                if constexpr (binpack::detail::canReuseQueryScalar<FieldType> &&
                    std::is_same_v<Value, FieldType> && std::is_nothrow_copy_assignable_v<Value>) {
                    if (cached_[Index]) {
                        field = cachedField<Index>();
                        return true;
                    }
                }
                else if constexpr (requires (const FieldType& value) { Adapter::assignCachedQueryValue(field, value); }) {
                    if (cached_[Index]) {
                        Adapter::assignCachedQueryValue(field, cachedField<Index>());
                        return true;
                    }
                }
                else if constexpr (usesQueryOffsets<FieldType>) {
                    const auto* child = static_cast<const RawRecord<FieldType>*>(
                        nested_[nestedCount(std::make_index_sequence<Index>{})]);
                    if (child) {
                        auto bytes = fieldBytes<Index>();
                        const auto cached = [child](auto& value, auto index) {
                            return child->template reuseField<decltype(index)::value>(value);
                        };
                        if constexpr (requires { Adapter::readWithCachedFields(bytes, field, cached); }) {
                            Adapter::readWithCachedFields(bytes, field, cached);
                            if (!bytes.empty()) { throw std::runtime_error("BinPack: aggregate field decoder left trailing bytes"); }
                            return true;
                        }
                    }
                }
                return false;
            }

            template <typename>
            friend class RawRecord;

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

                template <typename... Args>
                CachedValue(Cleanup* next, Args&&... args)
                    : Cleanup{next, [](Cleanup* base) noexcept { std::destroy_at(static_cast<CachedValue*>(base)); }},
                      value(std::forward<Args>(args)...) {}
            };

            [[nodiscard]] core::BufferArena& arena() const {
                if (!cacheArena_) { cacheArena_ = &ownedArena_.emplace(1024); }
                return *cacheArena_;
            }

            template <typename Value, typename... Args>
            [[nodiscard]] const Value& store(Args&&... args) const {
                using Node = CachedValue<Value>;
                auto* storage = arena().allocate(sizeof(Node), alignof(Node));
                if (trace_) { trace_->fieldCacheArenaBytes += sizeof(Node); }
                auto* node = std::construct_at(reinterpret_cast<Node*>(storage), cleanup_, std::forward<Args>(args)...);
                cleanup_ = node;
                return node->value;
            }

            std::span<const uint8_t> encoded_;
            std::span<const uint8_t> payload_;
            mutable std::array<Slot, fieldCount> cache_;
            mutable std::bitset<fieldCount> cached_;
            mutable std::array<const void*, nestedCount(std::make_index_sequence<fieldCount>{})> nested_{};
            mutable Cleanup* cleanup_ = nullptr;
            mutable core::BufferArena* cacheArena_;
            mutable std::optional<core::BufferArena> ownedArena_;
            QueryReadTrace* trace_;
    };

    template <typename Entity, typename Callback>
    [[nodiscard]] bool withAotElement(const EncodedAggregateElement<Entity>& element, Callback&& callback) {
        const RawRecord<Entity> record{element.bytes};
        return std::invoke(std::forward<Callback>(callback), record);
    }

    template <typename Entity, typename Callback>
    [[nodiscard]] bool withAotElement(const Entity& entity, Callback&& callback) {
        return std::invoke(std::forward<Callback>(callback), entity);
    }

    template <typename Field>
    struct DecodedFieldOperations {
        [[nodiscard]] std::string_view stringView() const { return field().get(); }
        [[nodiscard]] std::string_view slice(size_t pos = 0, size_t count = std::string::npos) const {
            if (pos > field().get().size()) { (void)field().get().substr(pos, count); }
            return stringView().substr(pos, count);
        }
        [[nodiscard]] decltype(auto) range() const { return field().get(); }
        [[nodiscard]] decltype(auto) stringRange() const { return field().get(); }
        [[nodiscard]] decltype(auto) elementRange() const { return field().get(); }
        [[nodiscard]] decltype(auto) elementRecordRange() const { return field().get(); }
        [[nodiscard]] auto size() const { return field().get().size(); }
        [[nodiscard]] bool empty() const { return size() == 0; }
        [[nodiscard]] bool has_value() const { return field().get().has_value(); }
        template <size_t Part>
        [[nodiscard]] auto component() const { return std::get<Part>(field().get()); }
        template <bool Checked>
        [[nodiscard]] auto optionalValue() const {
            if constexpr (Checked) { return field().get().value(); }
            else { return *field().get(); }
        }

        private:
            [[nodiscard]] const Field& field() const { return static_cast<const Field&>(*this); }
    };

    template <typename T>
    inline constexpr bool querySkippableProductComponent = std::same_as<T, std::string> ||
        (queryWireWidth<T> != 0 && binpack::detail::supportsPartialFixedDecode<T>);

    /** Field proxy used by rewritten query expressions to decode only the values they access. */
    template <size_t Index, typename Entity>
    struct LazyField {
        explicit LazyField(const RawRecord<Entity>& row) : row{row} {}
        const RawRecord<Entity>& row;

        [[nodiscard]] const auto& get() const { return row.template cachedField<Index>(); }

        template <size_t Part>
        [[nodiscard]] auto component() const {
            using Product = typename RawRecord<Entity>::template Field<Index>;
            using Value = std::tuple_element_t<Part, Product>;
            if constexpr (queryWireWidth<Value> != 0 &&
                requires { requires binpack::TypeAdapter<Product>::hasQueryProductEncoding; }) {
                return [&]<size_t... I>(std::index_sequence<I...>) {
                    if constexpr ((querySkippableProductComponent<std::tuple_element_t<I, Product>> && ...)) {
                        auto bytes = row.template fieldBytes<Index>();
                        Value result{};
                        const auto consume = [&]<size_t Position>() {
                            using Component = std::tuple_element_t<Position, Product>;
                            if constexpr (std::same_as<Component, std::string>) {
                                (void)binpack::TypeAdapter<Component>::readView(bytes);
                            }
                            else {
                                constexpr auto width = queryWireWidth<Component>;
                                if (bytes.size() < width) { throw std::runtime_error("AkkaraDB query: truncated BinPack product field"); }
                                if constexpr (Position == Part) { result = readQueryScalar<Value>(bytes.data()); }
                                bytes = bytes.subspan(width);
                            }
                        };
                        (consume.template operator()<I>(), ...);
                        if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing BinPack product bytes"); }
                        return result;
                    }
                    else { return std::get<Part>(get()); }
                }(std::make_index_sequence<std::tuple_size_v<Product>>{});
            }
            else { return std::get<Part>(get()); }
        }

        template <bool Checked>
        [[nodiscard]] auto optionalValue() const {
            using Optional = typename RawRecord<Entity>::template Field<Index>;
            using Value = typename Optional::value_type;
            if constexpr (queryWireWidth<Value> != 0 && binpack::detail::supportsPartialFixedDecode<Value> &&
                requires { requires binpack::TypeAdapter<Optional>::hasQueryPresenceFlag; }) {
                auto bytes = row.template fieldBytes<Index>();
                if (binpack::detail::readU8(bytes) != 0) {
                    if (bytes.size() != queryWireWidth<Value>) { throw std::runtime_error("AkkaraDB query: invalid BinPack optional size"); }
                    return readQueryScalar<Value>(bytes.data());
                }
            }
            if constexpr (Checked) { return get().value(); }
            else { return *get(); }
        }

        [[nodiscard]] std::string_view stringView() const {
            using Adapter = binpack::TypeAdapter<typename RawRecord<Entity>::template Field<Index>>;
            auto bytes = row.template fieldBytes<Index>();
            if constexpr (requires { { Adapter::readView(bytes) } -> std::same_as<std::string_view>; }) {
                const auto value = Adapter::readView(bytes);
                if (!bytes.empty()) { throw std::runtime_error("AkkaraDB query: trailing BinPack string bytes"); }
                return value;
            }
            else { return get(); }
        }

        [[nodiscard]] std::string_view slice(size_t pos = 0, size_t count = std::string::npos) const {
            const auto view = stringView();
            if (pos > view.size()) { (void)get().substr(pos, count); }
            return view.substr(pos, count);
        }

        [[nodiscard]] decltype(auto) range() const {
            using Container = typename RawRecord<Entity>::template Field<Index>;
            using Value = typename Container::value_type;
            if constexpr (queryWireWidth<Value> != 0 && binpack::detail::supportsPartialFixedDecode<Value> &&
                requires { requires binpack::TypeAdapter<Container>::hasQueryCountPrefix; }) {
                auto bytes = row.template fieldBytes<Index>();
                const auto count = binpack::detail::readU32(bytes);
                return BinPackRangeView<Value>{bytes, count};
            }
            else if constexpr (queryWireWidth<Value> != 0 && binpack::detail::supportsPartialFixedDecode<Value> &&
                requires { requires binpack::TypeAdapter<Container>::hasQueryArrayEncoding; }) {
                return BinPackRangeView<Value>{row.template fieldBytes<Index>(), std::tuple_size_v<Container>};
            }
            else { return get(); }
        }

        [[nodiscard]] decltype(auto) stringRange() const {
            using Container = typename RawRecord<Entity>::template Field<Index>;
            using Sequence = binpack::TypeAdapter<Container>;
            using Adapter = binpack::TypeAdapter<typename Container::value_type>;
            if constexpr (requires(std::span<const uint8_t>& input) {
                requires Adapter::minimumEncodedWidth > 0;
                { Adapter::readView(input) } -> std::same_as<std::string_view>;
            } && (requires { requires Sequence::hasQueryCountPrefix; } ||
                  requires { requires Sequence::hasQueryArrayEncoding; })) {
                return sequenceRange<Container, BinPackStringRangeView<Adapter>>();
            }
            else { return get(); }
        }

        [[nodiscard]] decltype(auto) elementRange() const {
            using Container = typename RawRecord<Entity>::template Field<Index>;
            using Element = typename Container::value_type;
            if constexpr (queryElementMinimumWidth<Element>() != 0 &&
                requires { requires binpack::TypeAdapter<Container>::hasQueryCountPrefix; }) {
                auto bytes = row.template fieldBytes<Index>();
                const auto count = binpack::detail::readU32(bytes);
                return BinPackElementRangeView<Element>{bytes, count};
            }
            else { return get(); }
        }

        [[nodiscard]] decltype(auto) elementRecordRange() const {
            using Container = typename RawRecord<Entity>::template Field<Index>;
            using Sequence = binpack::TypeAdapter<Container>;
            using Element = typename Container::value_type;
            // The array decoder initializes its elements and assigns data into them.
            // Preserve those operations when they can have observable effects.
            constexpr bool passiveArray = requires { requires Sequence::hasQueryArrayEncoding; } &&
                std::is_trivially_default_constructible_v<Element> && std::is_trivially_move_assignable_v<Element>;
            if constexpr (requires { requires binpack::TypeAdapter<Element>::hasQueryAggregateElementEncoding; } &&
                usesQueryOffsets<Element> && queryElementMinimumWidth<Element>() != 0 &&
                (requires { requires Sequence::hasQueryCountPrefix; } || passiveArray)) {
                using Slice = EncodedAggregateElement<Element>;
                return sequenceRange<Container, BinPackElementRangeView<Slice, Slice>>();
            }
            else { return elementRange(); }
        }

        [[nodiscard]] auto size() const {
            using Container = std::remove_cvref_t<decltype(get())>;
            return static_cast<typename Container::size_type>(range().size());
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
                if constexpr (queryWireWidth<Value> != 0 && binpack::detail::supportsPartialFixedDecode<Value>) {
                    if (bytes.size() != queryWireWidth<Value>) { throw std::runtime_error("AkkaraDB query: invalid BinPack optional size"); }
                    return true;
                }
            }
            return get().has_value();
        }

        private:
            template <typename Container, typename Range>
            [[nodiscard]] Range sequenceRange() const {
                auto bytes = row.template fieldBytes<Index>();
                if constexpr (requires { requires binpack::TypeAdapter<Container>::hasQueryCountPrefix; }) {
                    const auto count = binpack::detail::readU32(bytes);
                    return Range{bytes, count};
                }
                else { return Range{bytes, std::tuple_size_v<Container>}; }
            }
    };

    template <typename Value>
    struct MaterializedField : DecodedFieldOperations<MaterializedField<Value>> {
        const Value& value;
        [[nodiscard]] const Value& get() const { return value; }
    };

    template <size_t Index, size_t... Rest, typename Value>
    [[nodiscard]] decltype(auto) materializedPath(const Value& value) {
        if constexpr (sizeof...(Rest) == 0) { return boost::pfr::get<Index>(value); }
        else { return materializedPath<Rest...>(boost::pfr::get<Index>(value)); }
    }

    template <typename Entity, size_t First, size_t... Rest>
    struct LazyPath {
        const RawRecord<Entity>& row;

        [[nodiscard]] const auto& get() const { return leaf().get(); }
        [[nodiscard]] std::string_view stringView() const { return leaf().stringView(); }
        [[nodiscard]] std::string_view slice(size_t pos = 0, size_t count = std::string::npos) const { return leaf().slice(pos, count); }
        [[nodiscard]] decltype(auto) range() const { return leaf().range(); }
        [[nodiscard]] decltype(auto) stringRange() const { return leaf().stringRange(); }
        [[nodiscard]] decltype(auto) elementRange() const { return leaf().elementRange(); }
        [[nodiscard]] decltype(auto) elementRecordRange() const { return leaf().elementRecordRange(); }
        [[nodiscard]] auto size() const { return leaf().size(); }
        [[nodiscard]] bool empty() const { return leaf().empty(); }
        [[nodiscard]] bool has_value() const { return leaf().has_value(); }
        template <size_t Part>
        [[nodiscard]] auto component() const { return leaf().template component<Part>(); }
        template <bool Checked>
        [[nodiscard]] auto optionalValue() const { return leaf().template optionalValue<Checked>(); }

        private:
            [[nodiscard]] auto leaf() const {
                using Child = typename RawRecord<Entity>::template Field<First>;
                if constexpr (usesQueryOffsets<Child>) {
                    if constexpr (sizeof...(Rest) == 1) {
                        return LazyField<std::array{Rest...}[0], Child>{row.template nested<First>()};
                    }
                    else { return LazyPath<Child, Rest...>{row.template nested<First>()}; }
                }
                else {
                    const auto& value = materializedPath<Rest...>(row.template cachedField<First>());
                    return MaterializedField<std::remove_cvref_t<decltype(value)>>{{}, value};
                }
            }
    };

    template <size_t Index, size_t... Rest, typename Entity, typename Getter>
    [[nodiscard]] auto makeAotField(const RawRecord<Entity>& row, Getter) {
        if constexpr (sizeof...(Rest) == 0) { return LazyField<Index, Entity>{row}; }
        else { return LazyPath<Entity, Index, Rest...>{row}; }
    }

    template <size_t Index, size_t... Rest, typename Entity, typename Getter>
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

    template <auto LeftField, auto RightField, typename Function>
    struct AotJoinPredicate { Function evaluate; };

    template <auto LeftField, auto RightField, typename Function>
    [[nodiscard]] auto makeAotJoinPredicate(Function function) {
        return AotJoinPredicate<LeftField, RightField, Function>{std::move(function)};
    }

    template <auto LeftField, auto RightField, typename Predicate>
    inline constexpr bool hasAotJoinGuard = false;

    template <auto LeftField, auto RightField, typename Function>
    inline constexpr bool hasAotJoinGuard<LeftField, RightField, AotJoinPredicate<LeftField, RightField, Function>> = true;

    template <typename T>
    inline constexpr bool isIndexProbe = std::is_same_v<std::remove_cvref_t<T>, IndexProbe>;

    template <auto Field, typename Value, auto Operation = nullptr>
    struct IndexBound {
        static constexpr auto member = Field;
        static constexpr IndexOp op = Operation;
        Value value;
    };

    template <auto Field, typename Value>
    struct IndexBound<Field, Value> {
        static constexpr auto member = Field;
        IndexOp op;
        Value value;
    };

    template <typename Value>
    using IndexBoundValue = std::conditional_t<std::is_array_v<Value>, std::string, Value>;

    template <typename Value>
    [[nodiscard]] IndexBoundValue<Value> ownIndexBoundValue(const Value& value) {
        if constexpr (std::is_array_v<Value>) { return std::string{value}; }
        else { return value; }
    }

    template <auto Field, typename Value>
    [[nodiscard]] auto makeIndexBound(IndexOp op, const Value& value) {
        return IndexBound<Field, IndexBoundValue<Value>>{op, ownIndexBoundValue<Value>(value)};
    }

    template <auto Field, IndexOp Operation, typename Value>
    [[nodiscard]] auto makeIndexBound(const Value& value) {
        return IndexBound<Field, IndexBoundValue<Value>, Operation>{ownIndexBoundValue<Value>(value)};
    }

    template <auto Field>
    using CollectionElement = typename binpack::detail::memberOf<Field>::value_type;

    template <auto ElementMember, typename Element>
    [[nodiscard]] decltype(auto) indexElement(const Element& element) {
        if constexpr (ElementMember == nullptr) { return (element); }
        else { return (element.*ElementMember); }
    }

    template <auto Field, typename Value, auto ElementMember = nullptr, auto Operation = nullptr, size_t Quantifier = 0>
    struct CollectionIndexBound {
        static constexpr auto collection = Field;
        static constexpr auto elementMember = ElementMember;
        static constexpr IndexOp op = Operation;
        static constexpr size_t quantifier = Quantifier;
        Value value;
    };

    template <auto Field, typename Value, auto ElementMember>
    struct CollectionIndexBound<Field, Value, ElementMember> {
        static constexpr auto collection = Field;
        static constexpr auto elementMember = ElementMember;
        IndexOp op;
        Value value;
        size_t quantifier = 0;
    };

    template <auto Field, auto ElementMember = nullptr, typename Value>
    [[nodiscard]] auto makeCollectionIndexBound(IndexOp op, const Value& value, size_t quantifier = 0) {
        return CollectionIndexBound<Field, IndexBoundValue<Value>, ElementMember>{op, ownIndexBoundValue<Value>(value), quantifier};
    }

    template <auto Field, IndexOp Operation, auto ElementMember = nullptr, size_t Quantifier = 0, typename Value>
    [[nodiscard]] auto makeCollectionIndexBound(const Value& value) {
        return CollectionIndexBound<Field, IndexBoundValue<Value>, ElementMember, Operation, Quantifier>{ownIndexBoundValue<Value>(value)};
    }

    template <typename... Bounds>
    struct IndexUnion {
        std::tuple<Bounds...> terms;
    };

    template <typename... Bounds>
    [[nodiscard]] auto makeIndexUnion(Bounds... bounds) {
        return IndexUnion<Bounds...>{std::tuple{std::move(bounds)...}};
    }

    /** Rewritten predicate and its optional index bounds. Bounds can narrow the candidate set before predicate evaluation. */
    template <typename Entity, typename Predicate, typename Bounds = std::tuple<>, bool ReuseDecoded = false, typename Guard = bool>
    struct AotPredicate {
        Predicate evaluate;
        Bounds bounds;
        Guard guardsOnly{};
    };

    template <typename Entity, bool ReuseDecoded = false, typename Predicate>
    [[nodiscard]] auto makeAotPredicate(Predicate predicate) {
        return AotPredicate<Entity, Predicate, std::tuple<>, ReuseDecoded>{std::move(predicate), {}};
    }

    template <typename Entity, bool ReuseDecoded = false, typename Predicate, typename Guard>
    [[nodiscard]] auto makeIndexedAotPredicate(Predicate predicate, Guard guardsOnly) {
        auto bounds = predicate(IndexProbe{});
        return AotPredicate<Entity, Predicate, decltype(bounds), ReuseDecoded, Guard>{std::move(predicate), std::move(bounds), guardsOnly};
    }

    /** Rewritten projection with optional metadata identifying the selected members. */
    template <typename Entity, typename Function, auto Member = nullptr>
    struct AotSelector {
        Function evaluate;

        [[nodiscard]] decltype(auto) operator()(const Entity& entity) const { return std::invoke(evaluate, entity); }
    };

    template <typename Selector>
    inline constexpr auto querySelectorMember = nullptr;

    template <auto... Members>
    struct QueryFields {};

    template <typename Entity, typename Function, auto Member>
    inline constexpr auto querySelectorMember<AotSelector<Entity, Function, Member>> = Member;

    template <typename Entity, auto Member = nullptr, typename Function>
    [[nodiscard]] auto makeAotSelector(Function function) {
        return AotSelector<Entity, Function, Member>{std::move(function)};
    }
}

namespace akkaradb::query {
    /** Non-row query terminals that can report their actual execution path. */
    enum class ExplainTerminal { primaryKeys, count, any };

    /** Prefetch unloaded references in batches at the active query's read cut. Ref objects retain their current state. */
    template <std::ranges::contiguous_range Range>
        requires std::ranges::sized_range<Range> && isRef<std::ranges::range_value_t<Range>>
    void prefetchRefs(Range&& references) {
        using Reference = std::ranges::range_value_t<Range>;
        using T = typename RefTarget<Reference>::Type;
        using Lookup = typename detail::QueryRefBinding<T>::Lookup;
        auto refs = std::span<const Reference>{references};
        while (!refs.empty()) {
            const auto chunk = refs.first(std::min(refs.size(), detail::refLookupBatchSize));
            std::map<const detail::QueryRefBinding<T>*, std::vector<Lookup>> groups;
            for (const auto& ref : chunk) {
                if (const auto* binding = detail::RefAccess::queryBinding(ref)) {
                    groups[binding].push_back(detail::RefAccess::lookup(ref));
                }
            }
            for (const auto& [binding, lookups] : groups) { binding->queryPrefetchRefs(lookups); }
            refs = refs.subspan(chunk.size());
        }
    }

    /** Read an owning field value at the active query's read cut when available. The source Ref retains its loaded state. */
    template <auto Member, typename T>
        requires std::same_as<binpack::detail::classOf<Member>, T>
    [[nodiscard]] auto refField(const Ref<T>& ref) {
        using Value = binpack::detail::memberOf<Member>;
        static_assert(std::is_arithmetic_v<Value> || std::is_enum_v<Value> || std::same_as<Value, std::string>,
            "AkkaraDB query Ref fields must be scalars, enums, or std::string");
        if constexpr (constexpr auto index = detail::queryFieldIndex<Member>()) {
            if (const auto* binding = detail::RefAccess::queryBinding(ref)) {
                if (const auto selected = binding->queryRefBytes(detail::RefAccess::lookup(ref))) {
                    if (!*selected) { throw std::runtime_error("AkkaraDB Ref: referenced entity was not found"); }
                    return detail::RawRecord<T>{**selected}.template field<*index>();
                }
            }
        }
        return detail::RefAccess::readMaterializedField<Member>(ref);
    }
}

template <typename T>
inline constexpr bool std::ranges::enable_borrowed_range<akkaradb::query::detail::BinPackRangeView<T>> = true;
