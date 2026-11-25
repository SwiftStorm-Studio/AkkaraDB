/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */
#pragma once

#include "akk/engine/AkkEngine.hpp"

#include <cstring>
#include <vector>

namespace akkaradb::engine::server::detail {
    inline void encodeScanResponse(core::ArenaGenerator<AkkEngine::ScanRecordView>& records, uint32_t limit,
                                   std::vector<uint8_t>& out) {
        out.clear();
        out.resize(sizeof(uint32_t) + sizeof(uint8_t), 0);
        uint32_t count = 0;
        bool truncated = false;
        const auto append = [&out](const void* data, size_t size) {
            const auto offset = out.size();
            out.resize(offset + size);
            if (size != 0) { std::memcpy(out.data() + offset, data, size); }
        };
        for (const auto& record : records) {
            if (limit != 0 && count >= limit) {
                truncated = true;
                break;
            }
            const auto keySize = static_cast<uint16_t>(record.key.size());
            const auto valueSize = static_cast<uint32_t>(record.value.size());
            append(&keySize, sizeof(keySize));
            append(&valueSize, sizeof(valueSize));
            append(record.key.data(), record.key.size());
            append(record.value.data(), record.value.size());
            ++count;
        }
        std::memcpy(out.data(), &count, sizeof(count));
        out[sizeof(count)] = truncated ? 1 : 0;
    }
}
