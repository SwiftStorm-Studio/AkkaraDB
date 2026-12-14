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
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <stop_token>
#include <vector>

namespace akkaradb::query {
    /** Per-execution limits for an installed module. Ordered modules require a positive topK. */
    struct DistributedOptions {
        size_t topK = 0;
        size_t bufferBytes = 8 * 1024 * 1024;
        std::stop_token cancellation{};
    };
}

namespace akkaradb::engine::detail {
    using ModuleBytes = std::vector<uint8_t>;
    using ModuleView = std::span<const uint8_t>;

    // Only the descriptor and encoded data cross the wire. The executable
    // callbacks come from the local process that registered the module.
    struct QueryModule {
        using Prefix = std::array<uint8_t, 8>;
        using Mapper = std::function<std::optional<ModuleBytes>(ModuleView left, ModuleView right, bool firstPair)>;
        enum Capability : uint64_t { project = 1, join = 2, aggregate = 4, ordered = 8 };
        struct Descriptor {
            uint64_t id, version, abi, schema, architecture, compiler, captureCodec, capabilities;
            bool operator==(const Descriptor&) const = default;
        };
        Descriptor descriptor;
        Prefix table;
        Mapper (*bind)(ModuleView capture);
        ModuleBytes (*merge)(ModuleView, ModuleView) = nullptr;
        bool (*before)(ModuleView, ModuleView) = nullptr;
    };
}
