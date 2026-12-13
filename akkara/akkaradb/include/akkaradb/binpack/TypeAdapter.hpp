/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/binpack/TypeAdapter.hpp
#pragma once

#include "../Ref.hpp"
#include "detail/WireHelpers.hpp"

#include <array>
#include <cstring>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/pfr.hpp>

namespace akkaradb::binpack {
    namespace detail {
        template <typename T>
        inline constexpr bool alwaysFalse = false;

        template <typename T>
        inline constexpr bool aggregateMemcpyFastPath = false;

        inline constexpr uint32_t aggregateOffsetTableMagic = 0x314F4B41u; // AKO1

        // Width describes the layout. Skipping reads also requires a codec whose
        // validation and observable behavior do not depend on reading each value.
        template <typename T>
        inline constexpr size_t fixedEncodedWidth = [] {
            if constexpr (requires { std::integral_constant<size_t, TypeAdapter<T>::fixedEncodedWidth>{}; }) {
                return TypeAdapter<T>::fixedEncodedWidth;
            }
            else { return size_t{0}; }
        }();
        template <typename T>
        inline constexpr bool supportsPartialFixedDecode = requires { requires TypeAdapter<T>::supportsPartialFixedDecode; };

        template <typename T>
        inline constexpr bool isWireInteger = [] {
            if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) {
                return sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8;
            }
            else { return false; }
        }();

        template <size_t Width>
        using WireUnsigned = std::tuple_element_t<Width == 1 ? 0 : Width == 2 ? 1 : Width == 4 ? 2 : 3,
            std::tuple<uint8_t, uint16_t, uint32_t, uint64_t>>;

        // Assigning a previously read scalar must match readInto with no observable codec effects.
        template <typename T>
        inline constexpr bool canReuseQueryScalar = requires { requires TypeAdapter<T>::canReuseQueryScalar; };

        struct NoCachedFields {};

        template <typename T>
        void readFieldInto(std::span<const uint8_t>& in, T& out) {
            if constexpr (requires { TypeAdapter<T>::readInto(in, out); }) { TypeAdapter<T>::readInto(in, out); }
            else { out = TypeAdapter<T>::read(in); }
        }

        template <typename Out>
        void writeU32At(Out& out, size_t offset, uint32_t value) {
            if (offset + 4 > out.size()) { throw std::runtime_error("BinPack: internal offset patch out of range"); }
            out[offset + 0] = static_cast<uint8_t>(value);
            out[offset + 1] = static_cast<uint8_t>(value >> 8);
            out[offset + 2] = static_cast<uint8_t>(value >> 16);
            out[offset + 3] = static_cast<uint8_t>(value >> 24);
        }
    } // namespace detail

    /**
     * Customization point for a type's BinPack representation.
     * A specialization supplies a matching writer and reader. Readers advance the input span past the bytes they consume.
     * Supply readInto when decoding into existing objects and estimateSize to reserve encode storage.
     */
    template <typename T>
    struct TypeAdapter {
        static constexpr size_t fixedEncodedWidth = [] {
            if constexpr (std::is_enum_v<T>) { return detail::fixedEncodedWidth<std::underlying_type_t<T>>; }
            else if constexpr (detail::isWireInteger<T>) { return sizeof(T); }
            else { return size_t{0}; }
        }();
        static constexpr bool supportsPartialFixedDecode = [] {
            if constexpr (std::is_enum_v<T>) { return detail::supportsPartialFixedDecode<std::underlying_type_t<T>>; }
            else { return detail::isWireInteger<T>; }
        }();
        static constexpr bool canReuseQueryScalar = [] {
            if constexpr (std::is_enum_v<T>) { return detail::canReuseQueryScalar<std::underlying_type_t<T>>; }
            else { return detail::isWireInteger<T>; }
        }();
        static constexpr bool usesAggregateOffsets =
            std::is_aggregate_v<T> && !std::is_array_v<T> && !detail::aggregateMemcpyFastPath<T>;
        static constexpr bool hasQueryAggregateElementEncoding = usesAggregateOffsets;

        template <typename Out>
        static void write(const T& v, Out& out) {
            if constexpr (std::is_enum_v<T>) {
                TypeAdapter<std::underlying_type_t<T>>::write(static_cast<std::underlying_type_t<T>>(v), out);
            }
            else if constexpr (detail::isWireInteger<T>) {
                using Wire = detail::WireUnsigned<sizeof(T)>;
                TypeAdapter<Wire>::write(static_cast<Wire>(v), out);
            }
            else if constexpr (detail::aggregateMemcpyFastPath<T>) {
                const auto* p = reinterpret_cast<const uint8_t*>(&v);
                out.insert(out.end(), p, p + sizeof(T));
            }
            else if constexpr (std::is_aggregate_v<T> && !std::is_array_v<T>) {
                constexpr size_t fieldCount = boost::pfr::tuple_size_v<T>;
                const size_t headerOffset = out.size();
                detail::writeU32(detail::aggregateOffsetTableMagic, out);
                detail::writeU32(0, out);
                const size_t offsetsOffset = out.size();
                for (size_t i = 0; i < fieldCount; ++i) { detail::writeU32(0, out); }
                const size_t payloadOffset = out.size();
                size_t fieldIndex = 0;
                boost::pfr::for_each_field(
                    v,
                    [&](const auto& field) {
                        detail::writeU32At(out, offsetsOffset + fieldIndex * 4, static_cast<uint32_t>(out.size() - payloadOffset));
                        TypeAdapter<std::remove_cvref_t<decltype(field)>>::write(field, out);
                        ++fieldIndex;
                    }
                );
                detail::writeU32At(out, headerOffset + 4, static_cast<uint32_t>(out.size() - payloadOffset));
            }
            else { static_assert(detail::alwaysFalse<T>, "BinPack: no TypeAdapter for this type"); }
        }

        static T read(std::span<const uint8_t>& in) {
            if constexpr (std::is_enum_v<T>) { return static_cast<T>(TypeAdapter<std::underlying_type_t<T>>::read(in)); }
            else if constexpr (detail::isWireInteger<T>) {
                return static_cast<T>(TypeAdapter<detail::WireUnsigned<sizeof(T)>>::read(in));
            }
            else if constexpr (detail::aggregateMemcpyFastPath<T>) {
                if (in.size() < sizeof(T)) { throw std::runtime_error("BinPack: buffer underflow (trivial aggregate)"); }
                T out;
                std::memcpy(&out, in.data(), sizeof(T));
                in = in.subspan(sizeof(T));
                return out;
            }
            else if constexpr (std::is_aggregate_v<T> && !std::is_array_v<T>) {
                static_assert(std::is_default_constructible_v<T>, "BinPack aggregate read requires default construction");
                T out{};
                readAggregateInto(in, out);
                return out;
            }
            else { static_assert(detail::alwaysFalse<T>, "BinPack: no TypeAdapter for this type"); }
        }

        static bool readInto(std::span<const uint8_t>& in, T& out) {
            if constexpr (detail::aggregateMemcpyFastPath<T>) {
                if (in.size() < sizeof(T)) { throw std::runtime_error("BinPack: buffer underflow (trivial aggregate)"); }
                std::memcpy(&out, in.data(), sizeof(T));
                in = in.subspan(sizeof(T));
                return true;
            }
            else if constexpr (std::is_aggregate_v<T> && !std::is_array_v<T>) {
                readAggregateInto(in, out);
                return true;
            }
            else {
                out = read(in);
                return true;
            }
        }

        // A query may supply values it has already decoded from this exact payload.
        static void readWithCachedFields(std::span<const uint8_t>& in, T& out, const auto& cached)
            requires usesAggregateOffsets {
            readAggregateInto(in, out, cached);
        }

        private:
            template <typename Cached = detail::NoCachedFields>
            static void readAggregateInto(std::span<const uint8_t>& in, T& out, const Cached& cached = {}) {
                constexpr size_t fieldCount = boost::pfr::tuple_size_v<T>;
                const uint32_t magic = detail::readU32(in);
                if (magic != detail::aggregateOffsetTableMagic) {
                    throw std::runtime_error("BinPack: invalid aggregate offset table magic");
                }
                const uint32_t payloadSize = detail::readU32(in);
                std::array<uint32_t, fieldCount> offsets{};
                for (size_t i = 0; i < fieldCount; ++i) { offsets[i] = detail::readU32(in); }
                if (in.size() < payloadSize) { throw std::runtime_error("BinPack: buffer underflow (aggregate payload)"); }
                const std::span<const uint8_t> payload{in.data(), payloadSize};
                in = in.subspan(payloadSize);

                boost::pfr::for_each_field(
                    out,
                    [&](auto& field, auto index) {
                        constexpr size_t fieldIndex = decltype(index)::value;
                        const uint32_t begin = offsets[fieldIndex];
                        const uint32_t end = fieldIndex + 1 < fieldCount ? offsets[fieldIndex + 1] : payloadSize;
                        if (begin > end || end > payloadSize) { throw std::runtime_error("BinPack: invalid aggregate field offset"); }
                        if constexpr (!std::is_same_v<Cached, detail::NoCachedFields>) {
                            if (cached(field, index)) { return; }
                        }
                        std::span<const uint8_t> fieldBytes{payload.data() + begin, end - begin};
                        detail::readFieldInto(fieldBytes, field);
                        if (!fieldBytes.empty()) { throw std::runtime_error("BinPack: aggregate field decoder left trailing bytes"); }
                    }
                );
            }

        public:
        static size_t estimateSize(const T& v) {
            if constexpr (std::is_enum_v<T>) {
                using Underlying = std::underlying_type_t<T>;
                return TypeAdapter<Underlying>::estimateSize(static_cast<Underlying>(v));
            }
            else if constexpr (detail::isWireInteger<T>) { return sizeof(T); }
            else if constexpr (detail::aggregateMemcpyFastPath<T>) {
                (void)v;
                return sizeof(T);
            }
            else if constexpr (std::is_aggregate_v<T> && !std::is_array_v<T>) {
                size_t total = 0;
                boost::pfr::for_each_field(
                    v,
                    [&total](const auto& field) { total += TypeAdapter<std::remove_cvref_t<decltype(field)>>::estimateSize(field); }
                );
                return 8 + boost::pfr::tuple_size_v<T> * 4 + total;
            }
            else { static_assert(detail::alwaysFalse<T>, "BinPack: no TypeAdapter for this type"); }
        }
    };

    template <typename T>
    struct TypeAdapter<akkaradb::Ref<T>> {
        template <typename Out>
        static void write(const akkaradb::Ref<T>& v, Out& out) { detail::writeU64(v.rowId(), out); }

        static akkaradb::Ref<T> read(std::span<const uint8_t>& in) { return akkaradb::Ref<T>::fromRowId(detail::readU64(in)); }

        static bool readInto(std::span<const uint8_t>& in, akkaradb::Ref<T>& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(const akkaradb::Ref<T>&) { return sizeof(akkaradb::RowId); }
    };

    template <typename T>
    struct TypeAdapter<akkaradb::Immutable<T>> {
        template <typename Out>
        static void write(const akkaradb::Immutable<T>& v, Out& out) { TypeAdapter<T>::write(v.get(), out); }

        static akkaradb::Immutable<T> read(std::span<const uint8_t>& in) {
            return akkaradb::Immutable<T>::persisted(TypeAdapter<T>::read(in));
        }

        static bool readInto(std::span<const uint8_t>& in, akkaradb::Immutable<T>& out) {
            out.replacePersisted(TypeAdapter<T>::read(in));
            return true;
        }

        static size_t estimateSize(const akkaradb::Immutable<T>& v) { return TypeAdapter<T>::estimateSize(v.get()); }
    };

    template <>
    struct TypeAdapter<bool> {
        static constexpr size_t fixedEncodedWidth = 1;
        static constexpr bool supportsPartialFixedDecode = true;
        static constexpr bool canReuseQueryScalar = true;

        template <typename Out>
        static void write(bool v, Out& out) { out.push_back(v ? 1u : 0u); }

        static bool read(std::span<const uint8_t>& in) { return detail::readU8(in) != 0; }

        static bool readInto(std::span<const uint8_t>& in, bool& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(bool) { return 1; }
    };

    #define AKKARADB_BINPACK_INT_ADAPTER(Type, WriteFn, ReadFn) \
    template <> struct TypeAdapter<Type> { \
        static constexpr size_t fixedEncodedWidth = sizeof(Type); \
        static constexpr bool supportsPartialFixedDecode = true; \
        static constexpr bool canReuseQueryScalar = true; \
        template <typename Out> \
        static void write(Type v, Out& out) { detail::WriteFn(static_cast<std::make_unsigned_t<Type>>(v), out); } \
        static Type read(std::span<const uint8_t>& in) { return static_cast<Type>(detail::ReadFn(in)); } \
        static bool readInto(std::span<const uint8_t>& in, Type& out) { out = read(in); return true; } \
        static size_t estimateSize(Type) { return sizeof(Type); } \
    }

    AKKARADB_BINPACK_INT_ADAPTER(uint8_t, writeU8, readU8);

    AKKARADB_BINPACK_INT_ADAPTER(uint16_t, writeU16, readU16);

    AKKARADB_BINPACK_INT_ADAPTER(uint32_t, writeU32, readU32);

    AKKARADB_BINPACK_INT_ADAPTER(uint64_t, writeU64, readU64);

    AKKARADB_BINPACK_INT_ADAPTER(int8_t, writeU8, readU8);

    AKKARADB_BINPACK_INT_ADAPTER(int16_t, writeU16, readU16);

    AKKARADB_BINPACK_INT_ADAPTER(int32_t, writeU32, readU32);

    AKKARADB_BINPACK_INT_ADAPTER(int64_t, writeU64, readU64);

    #undef AKKARADB_BINPACK_INT_ADAPTER

    template <>
    struct TypeAdapter<float> {
        static constexpr size_t fixedEncodedWidth = 4;
        static constexpr bool supportsPartialFixedDecode = true;
        static constexpr bool canReuseQueryScalar = true;

        template <typename Out>
        static void write(float v, Out& out) {
            uint32_t bits;
            std::memcpy(&bits, &v, sizeof(bits));
            detail::writeU32(bits, out);
        }

        static float read(std::span<const uint8_t>& in) {
            const uint32_t bits = detail::readU32(in);
            float out;
            std::memcpy(&out, &bits, sizeof(out));
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, float& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(float) { return 4; }
    };

    template <>
    struct TypeAdapter<double> {
        static constexpr size_t fixedEncodedWidth = 8;
        static constexpr bool supportsPartialFixedDecode = true;
        static constexpr bool canReuseQueryScalar = true;

        template <typename Out>
        static void write(double v, Out& out) {
            uint64_t bits;
            std::memcpy(&bits, &v, sizeof(bits));
            detail::writeU64(bits, out);
        }

        static double read(std::span<const uint8_t>& in) {
            const uint64_t bits = detail::readU64(in);
            double out;
            std::memcpy(&out, &bits, sizeof(out));
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, double& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(double) { return 8; }
    };

    template <>
    struct TypeAdapter<std::string> {
        static constexpr size_t minimumEncodedWidth = 4;

        template <typename Out>
        static void write(const std::string& v, Out& out) {
            detail::writeU32(static_cast<uint32_t>(v.size()), out);
            out.insert(out.end(), reinterpret_cast<const uint8_t*>(v.data()), reinterpret_cast<const uint8_t*>(v.data()) + v.size());
        }

        static std::string_view readView(std::span<const uint8_t>& in) {
            const auto out = readPayload(in);
            in = in.subspan(out.size());
            return out;
        }

        static std::string read(std::span<const uint8_t>& in) {
            std::string out{readPayload(in)};
            in = in.subspan(out.size());
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, std::string& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(const std::string& v) { return 4 + v.size(); }

        private:
            static std::string_view readPayload(std::span<const uint8_t>& in) {
                const uint32_t len = detail::readU32(in);
                if (in.size() < len) { throw std::runtime_error("BinPack: buffer underflow (string)"); }
                return {reinterpret_cast<const char*>(in.data()), len};
            }
    };

    template <>
    struct TypeAdapter<std::string_view> {
        template <typename Out>
        static void write(std::string_view v, Out& out) {
            detail::writeU32(static_cast<uint32_t>(v.size()), out);
            out.insert(out.end(), reinterpret_cast<const uint8_t*>(v.data()), reinterpret_cast<const uint8_t*>(v.data()) + v.size());
        }

        static std::string_view read(std::span<const uint8_t>&) = delete;
        static size_t estimateSize(std::string_view v) { return 4 + v.size(); }
    };

    template <>
    struct TypeAdapter<std::vector<uint8_t>> {
        static constexpr bool hasQueryCountPrefix = true;

        template <typename Out>
        static void write(const std::vector<uint8_t>& v, Out& out) {
            detail::writeU32(static_cast<uint32_t>(v.size()), out);
            out.insert(out.end(), v.begin(), v.end());
        }

        static std::vector<uint8_t> read(std::span<const uint8_t>& in) {
            const uint32_t len = detail::readU32(in);
            if (in.size() < len) { throw std::runtime_error("BinPack: buffer underflow (bytes)"); }
            std::vector<uint8_t> out(in.data(), in.data() + len);
            in = in.subspan(len);
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, std::vector<uint8_t>& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(const std::vector<uint8_t>& v) { return 4 + v.size(); }
    };

    template <typename T>
    struct TypeAdapter<std::optional<T>> {
        static constexpr bool hasQueryPresenceFlag = true;

        template <typename Out>
        static void write(const std::optional<T>& v, Out& out) {
            out.push_back(v.has_value() ? 1u : 0u);
            if (v) { TypeAdapter<T>::write(*v, out); }
        }

        static std::optional<T> read(std::span<const uint8_t>& in) {
            if (detail::readU8(in) == 0) { return std::nullopt; }
            return TypeAdapter<T>::read(in);
        }

        static bool readInto(std::span<const uint8_t>& in, std::optional<T>& out) {
            auto decoded = read(in);
            out.reset();
            if (decoded) { out.emplace(std::move(*decoded)); }
            return true;
        }

        static size_t estimateSize(const std::optional<T>& v) { return 1 + (v ? TypeAdapter<T>::estimateSize(*v) : 0); }
    };

    template <typename T>
    struct TypeAdapter<std::vector<T>> {
        static constexpr bool hasQueryCountPrefix = true;

        template <typename Out>
        static void write(const std::vector<T>& v, Out& out) {
            detail::writeU32(static_cast<uint32_t>(v.size()), out);
            for (const auto& e : v) { TypeAdapter<T>::write(e, out); }
        }

        static std::vector<T> read(std::span<const uint8_t>& in) {
            const uint32_t count = detail::readU32(in);
            using ElementAdapter = TypeAdapter<T>;
            if constexpr (detail::fixedEncodedWidth<T> != 0) {
                if (count > in.size() / detail::fixedEncodedWidth<T>) {
                    throw std::runtime_error("BinPack: buffer underflow (vector payload)");
                }
            }
            else if constexpr (requires { requires ElementAdapter::minimumEncodedWidth > 0; }) {
                if (count > in.size() / ElementAdapter::minimumEncodedWidth) {
                    throw std::runtime_error("BinPack: buffer underflow (vector payload)");
                }
            }
            else if constexpr (requires { requires ElementAdapter::hasQueryCountPrefix; } ||
                requires { requires ElementAdapter::hasQueryPresenceFlag; } ||
                requires { requires ElementAdapter::usesAggregateOffsets; }) {
                if (count > in.size()) { throw std::runtime_error("BinPack: buffer underflow (vector payload)"); }
            }
            std::vector<T> out;
            out.reserve(count);
            for (uint32_t i = 0; i < count; ++i) { out.push_back(TypeAdapter<T>::read(in)); }
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, std::vector<T>& out) {
            out = read(in);
            return true;
        }

        static void assignCachedQueryValue(std::vector<T>& out, const std::vector<T>& cached)
            requires (detail::canReuseQueryScalar<T> && !std::is_same_v<T, bool>) {
            std::vector<T> value;
            value.reserve(cached.size());
            value.insert(value.end(), cached.begin(), cached.end());
            out = std::move(value);
        }

        static size_t estimateSize(const std::vector<T>& v) {
            size_t total = 4;
            for (const auto& e : v) { total += TypeAdapter<T>::estimateSize(e); }
            return total;
        }
    };

    template <typename T, size_t N>
    struct TypeAdapter<std::array<T, N>> {
        static constexpr bool hasQueryArrayEncoding = true;

        template <typename Out>
        static void write(const std::array<T, N>& v, Out& out) { for (const auto& e : v) { TypeAdapter<T>::write(e, out); } }

        static std::array<T, N> read(std::span<const uint8_t>& in) {
            std::array<T, N> out{};
            for (auto& e : out) { e = TypeAdapter<T>::read(in); }
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, std::array<T, N>& out) {
            for (auto& e : out) { detail::readFieldInto(in, e); }
            return true;
        }

        static size_t estimateSize(const std::array<T, N>& v) {
            size_t total = 0;
            for (const auto& e : v) { total += TypeAdapter<T>::estimateSize(e); }
            return total;
        }
    };

    template <typename K, typename V, typename C, typename A>
    struct TypeAdapter<std::map<K, V, C, A>> {
        template <typename Out>
        static void write(const std::map<K, V, C, A>& v, Out& out) {
            detail::writeU32(static_cast<uint32_t>(v.size()), out);
            for (const auto& [k, val] : v) {
                TypeAdapter<K>::write(k, out);
                TypeAdapter<V>::write(val, out);
            }
        }

        static std::map<K, V, C, A> read(std::span<const uint8_t>& in) {
            const uint32_t count = detail::readU32(in);
            std::map<K, V, C, A> out;
            for (uint32_t i = 0; i < count; ++i) {
                auto key = TypeAdapter<K>::read(in);
                auto value = TypeAdapter<V>::read(in);
                out.emplace(std::move(key), std::move(value));
            }
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, std::map<K, V, C, A>& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(const std::map<K, V, C, A>& v) {
            size_t total = 4;
            for (const auto& [k, val] : v) { total += TypeAdapter<K>::estimateSize(k) + TypeAdapter<V>::estimateSize(val); }
            return total;
        }
    };

    template <typename K, typename V, typename H, typename E, typename A>
    struct TypeAdapter<std::unordered_map<K, V, H, E, A>> {
        template <typename Out>
        static void write(const std::unordered_map<K, V, H, E, A>& v, Out& out) {
            detail::writeU32(static_cast<uint32_t>(v.size()), out);
            for (const auto& [k, val] : v) {
                TypeAdapter<K>::write(k, out);
                TypeAdapter<V>::write(val, out);
            }
        }

        static std::unordered_map<K, V, H, E, A> read(std::span<const uint8_t>& in) {
            const uint32_t count = detail::readU32(in);
            std::unordered_map<K, V, H, E, A> out;
            out.reserve(count);
            for (uint32_t i = 0; i < count; ++i) {
                auto key = TypeAdapter<K>::read(in);
                auto value = TypeAdapter<V>::read(in);
                out.emplace(std::move(key), std::move(value));
            }
            return out;
        }

        static bool readInto(std::span<const uint8_t>& in, std::unordered_map<K, V, H, E, A>& out) {
            out = read(in);
            return true;
        }

        static size_t estimateSize(const std::unordered_map<K, V, H, E, A>& v) {
            size_t total = 4;
            for (const auto& [k, val] : v) { total += TypeAdapter<K>::estimateSize(k) + TypeAdapter<V>::estimateSize(val); }
            return total;
        }
    };

    template <typename A, typename B>
    struct TypeAdapter<std::pair<A, B>> {
        static constexpr bool hasQueryProductEncoding = true;

        template <typename Out>
        static void write(const std::pair<A, B>& v, Out& out) {
            TypeAdapter<A>::write(v.first, out);
            TypeAdapter<B>::write(v.second, out);
        }

        static std::pair<A, B> read(std::span<const uint8_t>& in) {
            A a = TypeAdapter<A>::read(in);
            B b = TypeAdapter<B>::read(in);
            return {std::move(a), std::move(b)};
        }

        static bool readInto(std::span<const uint8_t>& in, std::pair<A, B>& out) {
            detail::readFieldInto(in, out.first);
            detail::readFieldInto(in, out.second);
            return true;
        }

        static size_t estimateSize(const std::pair<A, B>& v) {
            return TypeAdapter<A>::estimateSize(v.first) + TypeAdapter<B>::estimateSize(v.second);
        }
    };

    template <typename... Ts>
    struct TypeAdapter<std::tuple<Ts...>> {
        using Tuple = std::tuple<Ts...>;
        static constexpr bool hasQueryProductEncoding = true;

        template <typename Out>
        static void write(const Tuple& v, Out& out) {
            std::apply([&out](const auto&... args) { (TypeAdapter<std::remove_cvref_t<decltype(args)>>::write(args, out), ...); }, v);
        }

        static Tuple read(std::span<const uint8_t>& in) { return readImpl(in, std::index_sequence_for < Ts...>{}); }

        static bool readInto(std::span<const uint8_t>& in, Tuple& out) {
            readIntoImpl(in, out, std::index_sequence_for<Ts...>{});
            return true;
        }

        static size_t estimateSize(const Tuple& v) {
            size_t total = 0;
            std::apply(
                [&total](const auto&... args) { ((total += TypeAdapter<std::remove_cvref_t<decltype(args)>>::estimateSize(args)), ...); },
                v
            );
            return total;
        }

        private:
            template <size_t... Is>
            static void readIntoImpl(std::span<const uint8_t>& in, Tuple& out, std::index_sequence<Is...>) {
                (detail::readFieldInto(in, std::get<Is>(out)), ...);
            }

            template <size_t... Is>
            static Tuple readImpl(std::span<const uint8_t>& in, std::index_sequence<Is...>) {
                Tuple out{};
                ((std::get < Is > (out) = TypeAdapter<std::tuple_element_t<Is, Tuple>>::read(in)), ...);
                return out;
            }
    };
} // namespace akkaradb::binpack
