/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
#pragma once

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include <system_error>

namespace akk_test {
    inline uint16_t testPortBase() {
        static const uint16_t base = [] {
            const char* value = std::getenv("AKKARADB_TEST_PORT_BASE");
            if (!value || !*value) { return uint16_t{0}; }
            const std::string_view text{value};
            unsigned parsed = 0;
            const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), parsed);
            if (error != std::errc{} || end != text.data() + text.size() || parsed < 4096 || parsed > 32512 || parsed % 256 != 0) {
                throw std::invalid_argument("Invalid AKKARADB_TEST_PORT_BASE");
            }
            return static_cast<uint16_t>(parsed);
        }();
        return base;
    }

    // Logical ports remain consistent in child processes and in wire fixtures.
    inline uint16_t testPort(uint16_t port) {
        const auto base = testPortBase();
        return port == 0 || base == 0 ? port : static_cast<uint16_t>(base + (port % 128));
    }

    // Partition listeners require a contiguous range of partitionCount + 1.
    inline uint16_t partitionTestPort(uint64_t nodeId, uint16_t original) {
        const auto base = testPortBase();
        if (base == 0 || original == 0) { return original; }
        if (nodeId == 0 || nodeId > 7) { throw std::invalid_argument("Too many partition test nodes"); }
        return static_cast<uint16_t>(base + 128 + (nodeId - 1) * 18);
    }
}
