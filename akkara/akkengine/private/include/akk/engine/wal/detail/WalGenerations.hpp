/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "WalCheckpoint.hpp"
#include "akk/cpu/CRC32C.hpp"

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>

namespace akkaradb::engine::wal::detail {
    struct WalGeneration {
        uint64_t firstSegmentId;
        uint16_t shardCount;
    };

    using WalGenerations = std::vector<WalGeneration>;

    inline std::filesystem::path generationsPath(const std::filesystem::path& directory) {
        return directory / "wal.generations";
    }

    inline uint64_t readGenerationInteger(const uint8_t* data, size_t size) {
        uint64_t value = 0;
        for (size_t i = 0; i < size; ++i) { value |= uint64_t{data[i]} << (i * 8); }
        return value;
    }

    inline void writeGenerationInteger(uint8_t* data, size_t size, uint64_t value) {
        for (size_t i = 0; i < size; ++i) { data[i] = static_cast<uint8_t>(value >> (i * 8)); }
    }

    inline WalGenerations readGenerations(const std::filesystem::path& directory) {
        const auto path = generationsPath(directory);
        if (!std::filesystem::exists(path)) { return {}; }
        std::ifstream input{path, std::ios::binary | std::ios::ate};
        const auto length = static_cast<std::streamoff>(input.tellg());
        if (!input || length < 32 || (length - 16) % 16 != 0 ||
            static_cast<uint64_t>((length - 16) / 16) > UINT32_MAX) {
            throw std::runtime_error("WAL: invalid generation metadata size");
        }
        std::vector<uint8_t> bytes(static_cast<size_t>(length));
        input.seekg(0);
        input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        constexpr std::array<uint8_t, 8> magic{'A', 'K', 'W', 'G', '1', 0, 0, 0};
        if (!input || !std::equal(magic.begin(), magic.end(), bytes.begin()) ||
            readGenerationInteger(bytes.data() + 8, 4) != (bytes.size() - 16) / 16) {
            throw std::runtime_error("WAL: invalid generation metadata");
        }
        const auto checksum = readGenerationInteger(bytes.data() + 12, 4);
        writeGenerationInteger(bytes.data() + 12, 4, 0);
        if (checksum != cpu::CRC32C(reinterpret_cast<const std::byte*>(bytes.data()), bytes.size())) {
            throw std::runtime_error("WAL: corrupt generation metadata");
        }
        WalGenerations generations;
        for (size_t offset = 16; offset < bytes.size(); offset += 16) {
            const auto first = readGenerationInteger(bytes.data() + offset, 8);
            const auto count = readGenerationInteger(bytes.data() + offset + 8, 2);
            if (count == 0 || count > 16 || readGenerationInteger(bytes.data() + offset + 10, 6) != 0 ||
                (generations.empty() ? first != 0 : first <= generations.back().firstSegmentId)) {
                throw std::runtime_error("WAL: invalid generation boundary or shard count");
            }
            generations.push_back({first, static_cast<uint16_t>(count)});
        }
        return generations;
    }

    inline void publishGenerations(const std::filesystem::path& directory, const WalGenerations& generations) {
        if (generations.empty() || generations.size() > UINT32_MAX) { throw std::runtime_error("WAL: too many generations"); }
        std::vector<uint8_t> bytes(16 + 16 * generations.size(), 0);
        constexpr std::array<uint8_t, 8> magic{'A', 'K', 'W', 'G', '1', 0, 0, 0};
        std::copy(magic.begin(), magic.end(), bytes.begin());
        writeGenerationInteger(bytes.data() + 8, 4, generations.size());
        for (size_t i = 0; i < generations.size(); ++i) {
            writeGenerationInteger(bytes.data() + 16 + 16 * i, 8, generations[i].firstSegmentId);
            writeGenerationInteger(bytes.data() + 24 + 16 * i, 2, generations[i].shardCount);
        }
        writeGenerationInteger(bytes.data() + 12, 4, cpu::CRC32C(reinterpret_cast<const std::byte*>(bytes.data()), bytes.size()));
        const auto path = generationsPath(directory);
        auto temporary = path; temporary += ".tmp";
        try {
            std::ofstream output{temporary, std::ios::binary | std::ios::trunc};
            output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
            output.flush();
            if (!output) { throw std::runtime_error("WAL: failed to write generation metadata"); }
            output.close();
            if (!output) { throw std::runtime_error("WAL: failed to close generation metadata"); }
            syncRepairedSegment(temporary);
            replaceCheckpoint(temporary, path);
        }
        catch (...) {
            std::error_code ignored; std::filesystem::remove(temporary, ignored);
            throw;
        }
    }

    inline size_t generationFor(const WalGenerations& generations, uint64_t segmentId) {
        if (generations.empty()) { return 0; }
        const auto it = std::upper_bound(generations.begin(), generations.end(), segmentId,
            [](uint64_t id, const WalGeneration& generation) { return id < generation.firstSegmentId; });
        return static_cast<size_t>(it - generations.begin() - 1);
    }

    inline void validateGeneration(const WalGenerations& generations, const WalSegmentHeader& header) {
        if (generations.empty()) {
            throw std::runtime_error("WAL: required generation metadata is missing");
        }
        if (header.shardId >= generations[generationFor(generations, header.segmentId)].shardCount) {
            throw std::runtime_error("WAL: segment shard does not match its generation");
        }
    }

    inline WalSegmentHeader corruptSegmentIdentity(const std::filesystem::path& path) {
        const auto checkpoint = readCheckpoint(path);
        const std::string stem = path.stem().string();
        uint16_t shardId = 0;
        uint64_t segmentId = 0;
        bool named = false;
        if (stem.size() == 21 && stem[4] == '_') {
            const auto shard = std::from_chars(stem.data(), stem.data() + 4, shardId);
            const auto segment = std::from_chars(stem.data() + 5, stem.data() + stem.size(), segmentId, 16);
            named = shard.ec == std::errc{} && shard.ptr == stem.data() + 4 &&
                segment.ec == std::errc{} && segment.ptr == stem.data() + stem.size();
        }
        if (checkpoint) {
            if (named && (checkpoint->shardId != shardId || checkpoint->segmentId != segmentId)) {
                throw std::runtime_error("WAL recovery: foreign segment checkpoint");
            }
            return *checkpoint;
        }
        if (!named) { throw std::runtime_error("WAL recovery cannot identify corrupt segment: " + path.string()); }
        return WalSegmentHeader::build(shardId, segmentId, 0);
    }

    inline uint64_t prepareGeneration(const std::filesystem::path& directory, uint16_t shardCount) {
        std::filesystem::create_directories(directory);
        auto generations = readGenerations(directory);
        const bool fresh = generations.empty();
        uint64_t maximumId = 0;
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            const bool proof = entry.path().extension() == ".checkpoint";
            if (!entry.is_regular_file() || (!proof && entry.path().extension() != ".akwal")) { continue; }
            auto path = entry.path();
            if (proof) { path.replace_extension(); if (path.extension() != ".akwal") { continue; } }
            WalSegmentHeader header;
            std::array<uint8_t, WalSegmentHeader::SIZE> bytes{};
            std::ifstream input{path, std::ios::binary};
            if (proof) {
                const auto checkpoint = readCheckpoint(path);
                if (!checkpoint) { continue; }
                header = *checkpoint;
            }
            else {
                input.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
                if (input.gcount() == WalSegmentHeader::SIZE) {
                    header = WalSegmentHeader::deserialize(bytes.data());
                    if (header.verifyMagic() && !header.verifyVersion()) {
                        throw std::runtime_error("WAL: unsupported segment format; recreate the pre-release database");
                    }
                    if (!header.verifyMagic() || !header.verifyChecksum()) { header = corruptSegmentIdentity(path); }
                }
                else { header = corruptSegmentIdentity(path); }
            }
            validateGeneration(generations, header);
            maximumId = std::max(maximumId, header.segmentId);
            if (header.shardId >= 16) { throw std::runtime_error("WAL: invalid existing shard ID"); }
        }
        if (fresh) { generations.push_back({0, shardCount}); }
        if (generations.back().shardCount != shardCount) {
            maximumId = std::max(maximumId, generations.back().firstSegmentId);
            if (maximumId == UINT64_MAX) { throw std::runtime_error("WAL: segment ID exhausted"); }
            generations.push_back({maximumId + 1, shardCount});
            publishGenerations(directory, generations);
            // Match the engine's process-crash injection at persistence boundaries.
            if (const char* point = std::getenv("AKKARADB_TEST_CRASH_POINT"); point && std::strcmp(point, "wal.generation.after_publish") == 0) {
                std::quick_exit(86);
            }
        }
        else if (fresh) { publishGenerations(directory, generations); }
        return generations.back().firstSegmentId;
    }
}
