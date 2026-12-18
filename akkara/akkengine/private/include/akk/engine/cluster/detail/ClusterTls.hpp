/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
#pragma once

#include "akk/engine/cluster/ClusterConfig.hpp"

#include <chrono>
#include <memory>
#include <span>

namespace akkaradb::crypto {
#ifdef _WIN32
    using ClusterSocket = std::uintptr_t;
#else
    using ClusterSocket = int;
#endif
    using TlsDeadline = std::chrono::steady_clock::time_point;

    class AKDB_API SecureSession {
        public:
            ~SecureSession();
            [[nodiscard]] bool read(std::span<uint8_t> bytes, TlsDeadline deadline);
            [[nodiscard]] bool write(std::span<const uint8_t> bytes, TlsDeadline deadline);
            [[nodiscard]] bool hasBufferedInput() const;
            void cancel() noexcept;
            [[nodiscard]] const PublicKey& remotePublicKey() const noexcept { return remoteKey_; }

        private:
            friend class ClusterTlsContext;
            struct Impl;
            SecureSession();
            std::unique_ptr<Impl> impl_;
            PublicKey remoteKey_{};
    };

    class AKDB_API ClusterTlsContext {
        public:
            explicit ClusterTlsContext(const engine::cluster::ClusterSecureOptions& options);
            ~ClusterTlsContext();

            [[nodiscard]] std::unique_ptr<SecureSession> open(ClusterSocket socket, TlsDeadline deadline, uint64_t expectedPeer = 0,
                                                            bool independentlyCancellable = false) const;
            void cancel() noexcept;
            // Reset only after all I/O from the previous start or connection has stopped.
            void resetCancellation() noexcept;

        private:
            struct Impl;
            std::unique_ptr<Impl> impl_;
    };

    [[nodiscard]] AKDB_API const PublicKey* pinnedPeerKey(const engine::cluster::ClusterSecureOptions& options, uint64_t nodeId) noexcept;
}
