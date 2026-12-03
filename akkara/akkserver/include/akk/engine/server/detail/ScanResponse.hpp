/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 *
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
