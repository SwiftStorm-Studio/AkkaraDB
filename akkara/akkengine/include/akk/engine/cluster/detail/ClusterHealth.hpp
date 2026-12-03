/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once
#include "akkaradb/Stats.hpp"

namespace akkaradb::engine::cluster::detail {
    inline ClusterOperationAvailability combineAvailability(ClusterOperationAvailability a, ClusterOperationAvailability b) {
        using enum ClusterOperationAvailability;
        if (a == UNAVAILABLE || b == UNAVAILABLE) { return UNAVAILABLE; }
        if (a == UNKNOWN || b == UNKNOWN) { return UNKNOWN; }
        return AVAILABLE;
    }

    // Enum ordinals do not represent health severity (REBUILDING follows FAILED).
    inline ClusterHealthState combineHealth(ClusterHealthState a, ClusterHealthState b) {
        using enum ClusterHealthState;
        if (a == FAILED || b == FAILED) { return FAILED; }
        if (a == DEGRADED || b == DEGRADED) { return DEGRADED; }
        if (a == REBUILDING || b == REBUILDING) { return REBUILDING; }
        return HEALTHY;
    }

    template <typename Destination, typename Source>
    void mergeHealthObservation(Destination& out, const Source& source) {
        if (source.sampledAtUs > out.sampledAtUs) { out.sampledAtUs = source.sampledAtUs; }
        out.health = combineHealth(out.health, source.health);
        out.quorumAvailability = combineAvailability(out.quorumAvailability, source.quorumAvailability);
        out.writeAvailability = combineAvailability(out.writeAvailability, source.writeAvailability);
        out.linearizableReadAvailability = combineAvailability(out.linearizableReadAvailability, source.linearizableReadAvailability);
        if (source.lastFailureAtUs > out.lastFailureAtUs) {
            out.lastFailure = source.lastFailure; out.lastFailureAtUs = source.lastFailureAtUs;
        }
    }
}
