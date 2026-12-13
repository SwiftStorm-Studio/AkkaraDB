/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/binpack/BinPack.hpp
#pragma once

#include "TypeAdapter.hpp"

#include <span>
#include <vector>

namespace akkaradb::binpack {
    /** Encode and decode a single typed BinPack value through its TypeAdapter. */
    struct BinPack {
        /** Return an owning buffer containing the encoded value. */
        template <typename T>
        [[nodiscard]] static std::vector<uint8_t> encode(const T& value) {
            std::vector<uint8_t> out;
            out.reserve(TypeAdapter<T>::estimateSize(value));
            TypeAdapter<T>::write(value, out);
            return out;
        }

        /** Append the encoding to a caller-provided output buffer. */
        template <typename T, typename Out>
        static void encodeInto(const T& value, Out& out) { TypeAdapter<T>::write(value, out); }

        /** Decode one value from the beginning of the byte span using the selected adapter. */
        template <typename T>
        [[nodiscard]] static T decode(std::span<const uint8_t> bytes) { return TypeAdapter<T>::read(bytes); }

        /** Decode one value from an owning byte buffer. */
        template <typename T>
        [[nodiscard]] static T decode(const std::vector<uint8_t>& bytes) {
            return decode<T>(std::span<const uint8_t>{bytes.data(), bytes.size()});
        }

        /** Decode one value into existing storage and return the adapter's success result. */
        template <typename T>
        static bool decodeInto(std::span<const uint8_t> bytes, T& out) { return TypeAdapter<T>::readInto(bytes, out); }

        /** Return the adapter's size estimate for reserving encode storage. */
        template <typename T>
        [[nodiscard]] static size_t estimateSize(const T& value) { return TypeAdapter<T>::estimateSize(value); }

        BinPack() = delete;
    };
} // namespace akkaradb::binpack
