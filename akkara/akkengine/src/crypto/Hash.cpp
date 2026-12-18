/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "akk/crypto/Random.hpp"

#include <monocypher.h>

#include <algorithm>
#include <stdexcept>
#include <vector>

namespace akkaradb::crypto {
    std::array<uint8_t, 32> hash256(std::span<const std::span<const uint8_t>> parts) {
        crypto_blake2b_ctx context;
        crypto_blake2b_init(&context, 32);
        for (const auto part : parts) {
            std::array<uint8_t, 8> length{};
            for (size_t i = 0; i < length.size(); ++i) { length[i] = static_cast<uint8_t>(static_cast<uint64_t>(part.size()) >> (i * 8)); }
            crypto_blake2b_update(&context, length.data(), length.size());
            crypto_blake2b_update(&context, part.data(), part.size());
        }
        std::array<uint8_t, 32> digest{};
        crypto_blake2b_final(&context, digest.data());
        return digest;
    }

    std::array<uint8_t, 32> hash256StreamedSecondPart(
        std::span<const uint8_t> first,
        uint64_t secondSize,
        const std::function<bool(uint64_t, std::span<uint8_t>)>& readSecond,
        size_t chunkSize
    ) {
        if (!readSecond || chunkSize == 0) { throw std::invalid_argument("hash256: invalid streamed part reader"); }
        crypto_blake2b_ctx context;
        crypto_blake2b_init(&context, 32);
        const auto beginPart = [&](uint64_t size) {
            std::array<uint8_t, 8> length{};
            for (size_t i = 0; i < length.size(); ++i) { length[i] = static_cast<uint8_t>(size >> (i * 8)); }
            crypto_blake2b_update(&context, length.data(), length.size());
        };
        beginPart(first.size());
        crypto_blake2b_update(&context, first.data(), first.size());
        beginPart(secondSize);
        std::vector<uint8_t> buffer(static_cast<size_t>(std::min<uint64_t>(chunkSize, secondSize)));
        uint64_t offset = 0;
        while (offset < secondSize) {
            const size_t count = static_cast<size_t>(std::min<uint64_t>(buffer.size(), secondSize - offset));
            auto chunk = std::span<uint8_t>{buffer}.first(count);
            if (!readSecond(offset, chunk)) { throw std::runtime_error("hash256: streamed part read failed"); }
            crypto_blake2b_update(&context, chunk.data(), chunk.size());
            offset += count;
        }
        std::array<uint8_t, 32> digest{};
        crypto_blake2b_final(&context, digest.data());
        return digest;
    }
} // namespace akkaradb::crypto
