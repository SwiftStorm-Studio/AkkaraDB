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
#include <limits>

namespace akkaradb::engine::server::detail {
    inline RollbackOptions parseRollbackOptions(uint64_t execution, uint64_t conflict) {
        if (execution > static_cast<uint8_t>(RollbackExecutionMode::NEXT_STARTUP) ||
            conflict > static_cast<uint8_t>(RollbackConflictPolicy::OVERWRITE_LATEST)) {
            throw std::invalid_argument("invalid rollback options");
        }
        return {static_cast<RollbackExecutionMode>(execution), static_cast<RollbackConflictPolicy>(conflict)};
    }

    inline void encodeRollbackResult(const RollbackResult& result, std::vector<uint8_t>& out) {
        constexpr auto max = std::numeric_limits<uint32_t>::max();
        if (result.items.size() > max) { throw std::length_error("too many rollback items"); }
        out.assign(result.operationId.begin(), result.operationId.end());
        const auto append = [&out](const void* data, size_t size) {
            if (size > max - out.size()) { throw std::length_error("rollback response too large"); }
            const size_t offset = out.size();
            out.resize(offset + size);
            if (size != 0) { std::memcpy(out.data() + offset, data, size); }
        };
        const auto count = static_cast<uint32_t>(result.items.size());
        append(&count, sizeof(count));
        for (const auto& item : result.items) {
            if (item.key.size() > max || item.message.size() > max) { throw std::length_error("rollback item too large"); }
            const auto status = static_cast<uint8_t>(item.status);
            const auto keySize = static_cast<uint32_t>(item.key.size());
            const auto messageSize = static_cast<uint32_t>(item.message.size());
            append(&status, sizeof(status));
            append(&keySize, sizeof(keySize));
            append(&messageSize, sizeof(messageSize));
            append(item.key.data(), item.key.size());
            append(item.message.data(), item.message.size());
        }
    }
}
