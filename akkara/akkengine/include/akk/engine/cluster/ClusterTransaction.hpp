/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once
#include <array>
#include <cstdint>

namespace akkaradb::engine::cluster {
    using ClusterTransactionId = std::array<uint8_t, 16>;
    enum class ClusterTransactionStatus : uint8_t { UNKNOWN = 0, OPEN = 2, PREPARING, COMMITTED, ABORTED };
    struct ClusterTransactionResult {
        ClusterTransactionStatus status = ClusterTransactionStatus::UNKNOWN;
        bool finished = false;
    };
}
