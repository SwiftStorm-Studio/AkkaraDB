/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once
#include "akk/engine/cluster/detail/ClusterConnection.hpp"

namespace akkaradb::engine::cluster::detail {
    class AKKARADB_CLUSTER_RUNTIME_API CancellableSocketReader {
    public:
        CancellableSocketReader();
        ~CancellableSocketReader();
        CancellableSocketReader(const CancellableSocketReader&) = delete;
        CancellableSocketReader& operator=(const CancellableSocketReader&) = delete;
        void cancel();
        // Only reset after the previous connection's read has finished.
        void reset();
        bool cancelled() const;
        bool readAll(ConnectionSocket socket, uint8_t* data, size_t size, ConnectionDeadline deadline);
    private:
        class Impl;
        std::unique_ptr<Impl> impl_;
    };
}
