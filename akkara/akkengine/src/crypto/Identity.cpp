/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/crypto/Identity.cpp
#include "akk/crypto/Identity.hpp"

#include "akk/crypto/Random.hpp"

#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <openssl/params.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace akkaradb::crypto {
    namespace {
        constexpr std::array<std::uint8_t, 8> IDENTITY_FILE_MAGIC{'A', 'K', 'K', 'I', 'D', '0', '1', '\0'};
        constexpr std::string_view FINGERPRINT_CONTEXT = "AkkaraDB node identity ML-DSA-87 v2";

        struct WipeSeed {
            IdentitySeed& seed;
            ~WipeSeed() { secureWipe(seed); }
        };

        template <typename T>
        [[nodiscard]] std::string bytesToHex(const T& bytes) {
            std::ostringstream out;
            out << std::hex << std::setfill('0');
            for (const auto byte : bytes) { out << std::setw(2) << static_cast<unsigned>(byte); }
            return out.str();
        }

#ifdef _WIN32
        struct WindowsHandle {
            HANDLE value = INVALID_HANDLE_VALUE;
            ~WindowsHandle() { if (value != INVALID_HANDLE_VALUE && value != nullptr) { ::CloseHandle(value); } }
            WindowsHandle() = default;
            WindowsHandle(const WindowsHandle&) = delete;
            WindowsHandle& operator=(const WindowsHandle&) = delete;
        };

        HANDLE createPrivateSeedFile(const std::filesystem::path& path) {
            WindowsHandle token;
            if (!::OpenProcessToken(::GetCurrentProcess(), TOKEN_QUERY, &token.value)) {
                throw std::runtime_error("IdentityStore: cannot query file owner");
            }
            DWORD size = 0;
            if (::GetTokenInformation(token.value, TokenUser, nullptr, 0, &size) ||
                ::GetLastError() != ERROR_INSUFFICIENT_BUFFER || size == 0) {
                throw std::runtime_error("IdentityStore: cannot query file owner");
            }
            std::vector<uint8_t> tokenInfo(size);
            if (!::GetTokenInformation(token.value, TokenUser, tokenInfo.data(), size, &size)) {
                throw std::runtime_error("IdentityStore: cannot query file owner");
            }
            const auto user = reinterpret_cast<const TOKEN_USER*>(tokenInfo.data());
            alignas(ACL) std::array<uint8_t, sizeof(ACL) + sizeof(ACCESS_ALLOWED_ACE) + SECURITY_MAX_SID_SIZE> aclBytes{};
            const auto acl = reinterpret_cast<ACL*>(aclBytes.data());
            SECURITY_DESCRIPTOR descriptor{};
            // Protect the DACL so a shared parent cannot grant access to the seed.
            if (!::InitializeAcl(acl, static_cast<DWORD>(aclBytes.size()), ACL_REVISION) ||
                !::AddAccessAllowedAce(acl, ACL_REVISION, FILE_ALL_ACCESS, user->User.Sid) ||
                !::InitializeSecurityDescriptor(&descriptor, SECURITY_DESCRIPTOR_REVISION) ||
                !::SetSecurityDescriptorOwner(&descriptor, user->User.Sid, FALSE) ||
                !::SetSecurityDescriptorDacl(&descriptor, TRUE, acl, FALSE) ||
                !::SetSecurityDescriptorControl(&descriptor, SE_DACL_PROTECTED, SE_DACL_PROTECTED)) {
                throw std::runtime_error("IdentityStore: cannot restrict seed file access");
            }
            SECURITY_ATTRIBUTES attributes{sizeof(SECURITY_ATTRIBUTES), &descriptor, FALSE};
            return ::CreateFileW(path.c_str(), GENERIC_WRITE, 0, &attributes, CREATE_NEW, FILE_ATTRIBUTE_NORMAL, nullptr);
        }
#endif
    } // namespace

    NodeIdentity generateNodeIdentity() {
        IdentitySeed seed{};
        const WipeSeed wipe{seed};
        secureRandom(seed);
        return nodeIdentityFromSeed(seed);
    }

    NodeIdentity nodeIdentityFromSeed(const IdentitySeed& seed) {
        auto input = seed;
        const WipeSeed wipe{input};
        const std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx{
            EVP_PKEY_CTX_new_from_name(nullptr, "ML-DSA-87", nullptr), EVP_PKEY_CTX_free
        };
        OSSL_PARAM params[]{
            OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_ML_DSA_SEED, input.data(), input.size()),
            OSSL_PARAM_construct_end()
        };
        EVP_PKEY* key = nullptr;
        if (!ctx || EVP_PKEY_fromdata_init(ctx.get()) != 1 || EVP_PKEY_fromdata(ctx.get(), &key, EVP_PKEY_KEYPAIR, params) != 1) {
            throw std::runtime_error("NodeIdentity: cannot import ML-DSA-87 seed");
        }
        NodeIdentity identity{};
        identity.key_.reset(key, EVP_PKEY_free);
        size_t size = 0;
        if (EVP_PKEY_get_octet_string_param(key, OSSL_PKEY_PARAM_PUB_KEY, identity.publicKey.data(), identity.publicKey.size(), &size) != 1 ||
            size != identity.publicKey.size()) {
            throw std::runtime_error("NodeIdentity: cannot export ML-DSA-87 public key");
        }
        identity.fingerprint = fingerprintPublicKey(identity.publicKey);
        std::copy_n(identity.fingerprint.begin(), identity.nodeId.size(), identity.nodeId.begin());
        return identity;
    }

    Fingerprint fingerprintPublicKey(const PublicKey& publicKey) {
        Fingerprint fp{};
        std::array<std::uint8_t, FINGERPRINT_CONTEXT.size() + PublicKey{}.size()> input{};
        const auto pub = std::copy(FINGERPRINT_CONTEXT.begin(), FINGERPRINT_CONTEXT.end(), input.begin());
        std::copy(publicKey.begin(), publicKey.end(), pub);
        size_t size = 0;
        if (EVP_Q_digest(nullptr, "SHA3-256", nullptr, input.data(), input.size(), fp.data(), &size) != 1 || size != fp.size()) {
            throw std::runtime_error("NodeIdentity: cannot fingerprint ML-DSA-87 public key");
        }
        return fp;
    }

    NodeId nodeIdFromPublicKey(const PublicKey& publicKey) {
        const auto fp = fingerprintPublicKey(publicKey);
        NodeId id{};
        std::copy_n(fp.begin(), id.size(), id.begin());
        return id;
    }

    std::string publicKeyToHex(const PublicKey& bytes) { return bytesToHex(bytes); }
    std::string fingerprintToHex(const Fingerprint& bytes) { return bytesToHex(bytes); }
    std::string nodeIdToHex(const NodeId& bytes) { return bytesToHex(bytes); }

    IdentityStore::IdentityStore(std::filesystem::path path) : path_(std::move(path)) {}

    NodeIdentity IdentityStore::loadOrCreate() const {
        if (!std::filesystem::exists(path_)) {
            IdentitySeed seed{};
            const WipeSeed wipe{seed};
            secureRandom(seed);
            if (createSeed(seed)) { return nodeIdentityFromSeed(seed); }
        }
        auto seed = loadSeed();
        const WipeSeed wipe{seed};
        return nodeIdentityFromSeed(seed);
    }

    void IdentityStore::saveSeed(const IdentitySeed& seed) const {
        if (!createSeed(seed)) { throw std::runtime_error("IdentityStore: seed already exists"); }
    }

    bool IdentityStore::createSeed(const IdentitySeed& seed) const {
        const auto parent = path_.parent_path();
        if (!parent.empty()) { std::filesystem::create_directories(parent); }

        std::array<uint8_t, 16> nonce{};
        secureRandom(nonce);
        auto tmp = path_;
        tmp += ".tmp." + bytesToHex(nonce);
#ifdef _WIN32
        WindowsHandle file;
        file.value = createPrivateSeedFile(tmp);
        if (file.value == INVALID_HANDLE_VALUE) { throw std::runtime_error("IdentityStore: failed to create private seed file"); }
#else
        int flags = O_WRONLY | O_CREAT | O_EXCL;
#ifdef O_CLOEXEC
        flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
        flags |= O_NOFOLLOW;
#endif
        int file = ::open(tmp.c_str(), flags, S_IRUSR | S_IWUSR);
        if (file < 0) { throw std::runtime_error("IdentityStore: failed to create private seed file"); }
#endif
        try {
            const auto writeAll = [&](std::span<const uint8_t> bytes) {
                while (!bytes.empty()) {
#ifdef _WIN32
                    DWORD written = 0;
                    if (!::WriteFile(file.value, bytes.data(), static_cast<DWORD>(bytes.size()), &written, nullptr) || written == 0) {
                        throw std::runtime_error("IdentityStore: failed to write seed file");
                    }
#else
                    const auto written = ::write(file, bytes.data(), bytes.size());
                    if (written < 0 && errno == EINTR) { continue; }
                    if (written <= 0) { throw std::runtime_error("IdentityStore: failed to write seed file"); }
#endif
                    bytes = bytes.subspan(static_cast<size_t>(written));
                }
            };
            writeAll(IDENTITY_FILE_MAGIC);
            writeAll(seed);
#ifdef _WIN32
            if (!::FlushFileBuffers(file.value)) { throw std::runtime_error("IdentityStore: failed to sync seed file"); }
            if (!::CloseHandle(std::exchange(file.value, INVALID_HANDLE_VALUE))) {
                throw std::runtime_error("IdentityStore: failed to close seed file");
            }
#else
            if (::fsync(file) != 0) { throw std::runtime_error("IdentityStore: failed to sync seed file"); }
            if (::close(std::exchange(file, -1)) != 0) { throw std::runtime_error("IdentityStore: failed to close seed file"); }
#endif
#ifdef _WIN32
            if (::MoveFileExW(tmp.c_str(), path_.c_str(), MOVEFILE_WRITE_THROUGH)) { return true; }
            const auto error = ::GetLastError();
            if (error != ERROR_FILE_EXISTS && error != ERROR_ALREADY_EXISTS) {
                throw std::system_error(static_cast<int>(error), std::system_category(), "IdentityStore: cannot publish seed");
            }
            std::filesystem::remove(tmp);
            return false;
#else
            // Publish the completed seed without replacing a competing creator's file.
            const bool created = ::link(tmp.c_str(), path_.c_str()) == 0;
            if (!created && errno != EEXIST) {
                throw std::system_error(errno, std::generic_category(), "IdentityStore: cannot publish seed");
            }
            std::filesystem::remove(tmp);
            if (created) {
                const int directory = ::open(parent.empty() ? "." : parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
                if (directory < 0) { throw std::system_error(errno, std::generic_category(), "IdentityStore: cannot open parent directory"); }
                const bool synced = ::fsync(directory) == 0;
                const int error = errno;
                ::close(directory);
                if (!synced) { throw std::system_error(error, std::generic_category(), "IdentityStore: cannot sync parent directory"); }
            }
            return created;
#endif
        }
        catch (...) {
#ifdef _WIN32
            if (file.value != INVALID_HANDLE_VALUE) { ::CloseHandle(std::exchange(file.value, INVALID_HANDLE_VALUE)); }
#else
            if (file >= 0) { ::close(std::exchange(file, -1)); }
#endif
            std::error_code ec;
            std::filesystem::remove(tmp, ec);
            throw;
        }
    }

    IdentitySeed IdentityStore::loadSeed() const {
        std::ifstream in(path_, std::ios::binary);
        if (!in) { throw std::runtime_error("IdentityStore: failed to open seed file"); }

        std::array<std::uint8_t, IDENTITY_FILE_MAGIC.size()> magic{};
        IdentitySeed seed{};
        in.read(reinterpret_cast<char*>(magic.data()), static_cast<std::streamsize>(magic.size()));
        in.read(reinterpret_cast<char*>(seed.data()), static_cast<std::streamsize>(seed.size()));
        if (!in) {
            secureWipe(seed);
            throw std::runtime_error("IdentityStore: truncated seed file");
        }
        if (magic != IDENTITY_FILE_MAGIC) {
            secureWipe(seed);
            throw std::runtime_error("IdentityStore: expected an AKKID01 ML-DSA-87 seed file");
        }

        char extra = 0;
        if (in.read(&extra, 1)) {
            secureWipe(seed);
            throw std::runtime_error("IdentityStore: seed file has trailing bytes");
        }
        if (in.bad()) {
            secureWipe(seed);
            throw std::runtime_error("IdentityStore: failed to read seed file");
        }
        return seed;
    }
} // namespace akkaradb::crypto
