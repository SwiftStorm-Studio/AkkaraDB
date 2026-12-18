/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/crypto/Identity.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include <array>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

struct evp_pkey_st;

namespace akkaradb::crypto {
    using IdentitySeed = std::array<std::uint8_t, 32>;
    using PublicKey = std::array<std::uint8_t, 2592>;
    using Fingerprint = std::array<std::uint8_t, 32>;
    using NodeId = std::array<std::uint8_t, 16>;

    class ClusterTlsContext;

    struct AKDB_API NodeIdentity {
        PublicKey publicKey{};
        Fingerprint fingerprint{};
        NodeId nodeId{};

        private:
            friend class ClusterTlsContext;
            friend AKDB_API NodeIdentity nodeIdentityFromSeed(const IdentitySeed& seed);
            std::shared_ptr<evp_pkey_st> key_;
    };

    /**
     * @brief Generate a fresh raw-public-key identity for one AkkaraDB node.
     */
    [[nodiscard]] AKDB_API NodeIdentity generateNodeIdentity();

    /**
     * @brief Deterministically derive a node identity from a secret random seed.
     *
     * The seed must be secret and high entropy.  This is useful for persistent
     * load/create flows, not for deriving keys from public instance IDs.
     */
    [[nodiscard]] AKDB_API NodeIdentity nodeIdentityFromSeed(const IdentitySeed& seed);

    [[nodiscard]] AKDB_API Fingerprint fingerprintPublicKey(const PublicKey& publicKey);
    [[nodiscard]] AKDB_API NodeId nodeIdFromPublicKey(const PublicKey& publicKey);
    [[nodiscard]] AKDB_API std::string publicKeyToHex(const PublicKey& bytes);
    [[nodiscard]] AKDB_API std::string fingerprintToHex(const Fingerprint& bytes);
    [[nodiscard]] AKDB_API std::string nodeIdToHex(const NodeId& bytes);

    /**
     * @brief Load or create the local node identity seed file.
     *
     * The file stores only the secret seed. The ML-DSA-87 signing key and public
     * fingerprint are derived from it at load time.
     * New seed files are private to the creating account from creation onward.
     */
    class AKDB_API IdentityStore {
        public:
            explicit IdentityStore(std::filesystem::path path);

            [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }
            [[nodiscard]] NodeIdentity loadOrCreate() const;
            /** @brief Persist a new seed. Fails if the destination already exists. */
            void saveSeed(const IdentitySeed& seed) const;
            /**
             * @brief Load the raw secret seed from disk.
             *
             * The returned seed is secret material. Callers that use this
             * low-level API must wipe it after deriving the identity.
             */
            [[nodiscard]] IdentitySeed loadSeed() const;

        private:
            [[nodiscard]] bool createSeed(const IdentitySeed& seed) const;
            std::filesystem::path path_;
    };
} // namespace akkaradb::crypto
