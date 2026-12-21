/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
#include "akk/engine/cluster/detail/ClusterTls.hpp"

#ifdef _WIN32
#include <winsock2.h>
#else
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include <openssl/core_names.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string_view>

namespace akkaradb::crypto {
    namespace {
        using Clock = std::chrono::steady_clock;
        using engine::cluster::ClusterSecureOptions;
        using engine::cluster::ClusterPeerPublicKeyPin;

        // Cluster transport security contract (CURRENT_ISSUE.md P2 "Crypto / Handshake"):
        //
        // - Key derivation: the transport delegates every traffic key to the
        //   standard TLS 1.3 key schedule (RFC 8446 sections 2.2 and 4; HKDF
        //   as specified by RFC 5869).  With TLS_AES_256_GCM_SHA384 the
        //   schedule uses HKDF-SHA384, derives independent keys per
        //   communication direction, and binds the handshake transcript into
        //   every key.  There is intentionally no application-level KDF: the
        //   former custom Noise-style schedule was removed by the ML-KEM-1024
        //   migration, and no proprietary derivation is reintroduced here.
        // - Mutual authentication completion: the TLS 1.3 Finished messages
        //   are the explicit client/server Finished exchange (RFC 8446 section
        //   4.4.4).  Each side verifies the peer's Finished over the complete
        //   transcript hash before any application frame is exchanged, so a
        //   connection becomes usable only after mutual authentication has
        //   completed.  A failed or truncated handshake (including a missing
        //   client Finished) fails the session here and is never admitted.
        // - Identity binding: on top of the transport-level mutual
        //   authentication, the application layer binds the authenticated
        //   remote key to the claimed cluster node id (Hello checks plus
        //   pinnedPeerKey verification) before admitting the peer.
        constexpr std::string_view ALPN = "akkaradb-cluster/1";
        constexpr std::string_view ALPN_WIRE = "\x12" "akkaradb-cluster/1";
        static_assert(ALPN_WIRE.size() == ALPN.size() + 1 && ALPN_WIRE[0] == ALPN.size());
        // The negotiated protocol and cipher suite are re-checked per session
        // (fail-closed) so a future configuration change cannot silently
        // weaken the standard key schedule.
        constexpr std::string_view EXPECTED_PROTOCOL = "TLSv1.3";
        constexpr std::string_view EXPECTED_CIPHER = "TLS_AES_256_GCM_SHA384";
        constexpr size_t TLS_RECORD_PAYLOAD = 16 * 1024;
        constexpr size_t TLS_BIO_CAPACITY = 32 * 1024;
        constexpr size_t MAX_HANDSHAKE_INPUT = 64 * 1024;

        enum class SocketResult { PROGRESS, BLOCKED, FAILED };
        enum class Operation { HANDSHAKE, READ, WRITE };

        bool makeNonblocking(ClusterSocket socket) {
#ifdef _WIN32
            u_long enabled = 1;
            return ::ioctlsocket(socket, FIONBIO, &enabled) == 0;
#else
            const auto flags = ::fcntl(socket, F_GETFL, 0);
            return flags >= 0 && ::fcntl(socket, F_SETFL, flags | O_NONBLOCK) == 0;
#endif
        }

        bool interrupted() {
#ifdef _WIN32
            return ::WSAGetLastError() == WSAEINTR;
#else
            return errno == EINTR;
#endif
        }

        SocketResult socketFailure() {
#ifdef _WIN32
            return ::WSAGetLastError() == WSAEWOULDBLOCK ? SocketResult::BLOCKED : SocketResult::FAILED;
#else
            return errno == EAGAIN || errno == EWOULDBLOCK ? SocketResult::BLOCKED : SocketResult::FAILED;
#endif
        }

        // Local shutdown alone does not wake a pending Winsock select(). A
        // readable signal interrupts all waiters while the worker owns the socket.
        class CancellationSignal {
            public:
                CancellationSignal() {
#ifdef _WIN32
                    static const bool initialized = [] {
                        WSADATA data{};
                        return ::WSAStartup(MAKEWORD(2, 2), &data) == 0;
                    }();
                    if (!initialized) { throw std::runtime_error("Cluster TLS: cannot initialize Winsock"); }
                    reader_ = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
                    writer_ = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
                    sockaddr_in endpoint{};
                    endpoint.sin_family = AF_INET;
                    endpoint.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
                    auto receiver = endpoint;
                    auto sender = endpoint;
                    int receiverSize = sizeof(receiver), senderSize = sizeof(sender);
                    if (reader_ == INVALID_SOCKET || writer_ == INVALID_SOCKET ||
                        ::bind(reader_, reinterpret_cast<const sockaddr*>(&receiver), sizeof(receiver)) != 0 ||
                        ::bind(writer_, reinterpret_cast<const sockaddr*>(&sender), sizeof(sender)) != 0 ||
                        ::getsockname(reader_, reinterpret_cast<sockaddr*>(&receiver), &receiverSize) != 0 ||
                        ::getsockname(writer_, reinterpret_cast<sockaddr*>(&sender), &senderSize) != 0 ||
                        ::connect(writer_, reinterpret_cast<const sockaddr*>(&receiver), sizeof(receiver)) != 0 ||
                        ::connect(reader_, reinterpret_cast<const sockaddr*>(&sender), sizeof(sender)) != 0) {
                        close();
                        throw std::runtime_error("Cluster TLS: cannot create socket cancellation channel");
                    }
#else
                    int pair[2];
                    if (::socketpair(AF_UNIX, SOCK_DGRAM, 0, pair) != 0) {
                        throw std::runtime_error("Cluster TLS: cannot create socket cancellation channel");
                    }
                    reader_ = pair[0];
                    writer_ = pair[1];
                    if (::fcntl(reader_, F_SETFD, FD_CLOEXEC) != 0 || ::fcntl(writer_, F_SETFD, FD_CLOEXEC) != 0) {
                        close();
                        throw std::runtime_error("Cluster TLS: cannot configure socket cancellation descriptors");
                    }
#endif
                    if (!makeNonblocking(reader_) || !makeNonblocking(writer_)) {
                        close();
                        throw std::runtime_error("Cluster TLS: cannot configure socket cancellation channel");
                    }
                }

                ~CancellationSignal() { close(); }
                [[nodiscard]] ClusterSocket socket() const noexcept { return reader_; }
                [[nodiscard]] bool cancelled() const noexcept { return cancelled_.load(); }

                void cancel() noexcept {
                    std::lock_guard lock{mutex_};
                    if (cancelled_.exchange(true)) { return; }
                    const char byte = 1;
                    while (::send(writer_, &byte, 1, 0) < 0 && interrupted()) {}
                }

                void reset() noexcept {
                    std::lock_guard lock{mutex_};
                    char byte;
                    for (;;) {
                        const auto count = ::recv(reader_, &byte, 1, 0);
                        if (count < 0 && !interrupted()) { break; }
                    }
                    cancelled_.store(false);
                }

            private:
#ifdef _WIN32
                ClusterSocket reader_ = INVALID_SOCKET, writer_ = INVALID_SOCKET;
                void close() noexcept {
                    if (reader_ != INVALID_SOCKET) { ::closesocket(reader_); }
                    if (writer_ != INVALID_SOCKET) { ::closesocket(writer_); }
                }
#else
                ClusterSocket reader_ = -1, writer_ = -1;
                void close() noexcept { ::close(reader_); ::close(writer_); }
#endif
                std::atomic<bool> cancelled_{false};
                std::mutex mutex_;
        };

        bool waitForSocket(ClusterSocket socket, bool readable, bool writable, TlsDeadline deadline,
                           const CancellationSignal& endpoint, const CancellationSignal* session) {
            for (;;) {
                if (endpoint.cancelled() || (session && session->cancelled())) { return false; }
                const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count();
                if (remaining <= 0) { return false; }
                const auto ms = static_cast<int>(std::min<int64_t>(remaining, std::numeric_limits<int>::max()));
#ifdef _WIN32
                fd_set readSet, writeSet;
                FD_ZERO(&readSet);
                FD_ZERO(&writeSet);
                FD_SET(endpoint.socket(), &readSet);
                if (session) { FD_SET(session->socket(), &readSet); }
                if (readable) { FD_SET(socket, &readSet); }
                if (writable) { FD_SET(socket, &writeSet); }
                timeval timeout{ms / 1000, (ms % 1000) * 1000};
                const auto ready = ::select(0, &readSet, writable ? &writeSet : nullptr, nullptr, &timeout);
#else
                pollfd fds[]{{socket, static_cast<short>((readable ? POLLIN : 0) | (writable ? POLLOUT : 0)), 0},
                    {endpoint.socket(), POLLIN, 0}, {session ? session->socket() : -1, POLLIN, 0}};
                const auto ready = ::poll(fds, 3, ms);
#endif
                if (ready >= 0 || !interrupted()) { return ready > 0 && !endpoint.cancelled() && (!session || !session->cancelled()); }
            }
        }

        bool exportPublicKey(const EVP_PKEY* key, PublicKey& out) {
            size_t size = 0;
            return key && EVP_PKEY_is_a(key, "ML-DSA-87") == 1 &&
                EVP_PKEY_get_octet_string_param(key, OSSL_PKEY_PARAM_PUB_KEY, out.data(), out.size(), &size) == 1 && size == out.size();
        }

        struct PeerPins {
            const ClusterSecureOptions& options;
            uint64_t expectedId;
        };

        int verifyPeer(X509_STORE_CTX* store, void*) {
            const auto sslIndex = SSL_get_ex_data_X509_STORE_CTX_idx();
            auto* ssl = static_cast<SSL*>(X509_STORE_CTX_get_ex_data(store, sslIndex));
            const auto* pins = ssl ? static_cast<const PeerPins*>(SSL_get_app_data(ssl)) : nullptr;
            PublicKey peer{};
            if (pins && exportPublicKey(X509_STORE_CTX_get0_rpk(store), peer)) {
                if (pins->expectedId == 0) {
                    if (std::ranges::find(pins->options.pinnedPeers, peer, &ClusterPeerPublicKeyPin::publicKey) != pins->options.pinnedPeers.end()) {
                        return 1;
                    }
                }
                else if (const auto* expected = pinnedPeerKey(pins->options, pins->expectedId); expected && *expected == peer) { return 1; }
            }
            X509_STORE_CTX_set_error(store, X509_V_ERR_APPLICATION_VERIFICATION);
            return 0;
        }

        int selectAlpn(SSL*, const unsigned char** out, unsigned char* outLen, const unsigned char* in, unsigned int inLen, void*) {
            unsigned char* selected = nullptr;
            if (SSL_select_next_proto(&selected, outLen, reinterpret_cast<const unsigned char*>(ALPN_WIRE.data()),
                static_cast<unsigned int>(ALPN_WIRE.size()), in, inLen) != OPENSSL_NPN_NEGOTIATED) {
                return SSL_TLSEXT_ERR_ALERT_FATAL;
            }
            *out = selected;
            return SSL_TLSEXT_ERR_OK;
        }
    }

    const PublicKey* pinnedPeerKey(const ClusterSecureOptions& options, uint64_t nodeId) noexcept {
        if (nodeId == 0) { return nullptr; }
        const auto pin = std::ranges::find(options.pinnedPeers, nodeId, &ClusterPeerPublicKeyPin::nodeId);
        return pin == options.pinnedPeers.end() ? nullptr : &pin->publicKey;
    }

    struct SecureSession::Impl {
        Impl(ClusterSocket handle, std::shared_ptr<CancellationSignal> stop, bool independentlyCancellable)
            : socket{handle}, endpointStop{std::move(stop)}, localStop{independentlyCancellable ? std::make_unique<CancellationSignal>() : nullptr} {}

        ClusterSocket socket;
        std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
        std::unique_ptr<BIO, decltype(&BIO_free)> network{nullptr, BIO_free};
        std::shared_ptr<CancellationSignal> endpointStop;
        std::unique_ptr<CancellationSignal> localStop;
        mutable std::mutex mutex;
        bool failed = false;
        size_t handshakeInput = 0;

        SocketResult flush() {
            char* data = nullptr;
            while (const auto available = BIO_nread0(network.get(), &data)) {
                if (available < 0) { break; }
                int sent;
                do {
#ifdef _WIN32
                    sent = ::send(socket, data, available, 0);
#elif defined(MSG_NOSIGNAL)
                    sent = static_cast<int>(::send(socket, data, static_cast<size_t>(available), MSG_NOSIGNAL));
#else
                    sent = static_cast<int>(::send(socket, data, static_cast<size_t>(available), 0));
#endif
                } while (sent < 0 && interrupted());
                if (sent < 0) { return socketFailure(); }
                if (sent == 0 || BIO_nread(network.get(), &data, sent) != sent) { return SocketResult::FAILED; }
            }
            return SocketResult::PROGRESS;
        }

        SocketResult receive(bool handshaking) {
            char* buffer = nullptr;
            auto room = BIO_nwrite0(network.get(), &buffer);
            if (handshaking) { room = std::min(room, static_cast<int>(MAX_HANDSHAKE_INPUT - handshakeInput)); }
            if (room <= 0) { return SocketResult::FAILED; }
            int got;
            do {
#ifdef _WIN32
                got = ::recv(socket, buffer, room, 0);
#else
                got = static_cast<int>(::recv(socket, buffer, static_cast<size_t>(room), 0));
#endif
            } while (got < 0 && interrupted());
            if (got < 0) { return socketFailure(); }
            if (got == 0 || BIO_nwrite(network.get(), &buffer, got) != got) { return SocketResult::FAILED; }
            if (handshaking) { handshakeInput += static_cast<size_t>(got); }
            return SocketResult::PROGRESS;
        }

        bool fail() {
            failed = true;
            if (localStop) { localStop->cancel(); }
#ifdef _WIN32
            (void)::shutdown(socket, SD_BOTH);
#else
            (void)::shutdown(socket, SHUT_RDWR);
#endif
            return false;
        }

        bool transfer(Operation operation, const uint8_t* input, uint8_t* output, size_t size, TlsDeadline deadline) {
            const bool writing = operation == Operation::WRITE;
            const bool handshaking = operation == Operation::HANDSHAKE;
            bool complete = false;
            while (Clock::now() < deadline) {
                bool waitReadable = false;
                bool waitWritable = false;
                {
                    std::lock_guard lock{mutex};
                    if (failed || endpointStop->cancelled() || (localStop && localStop->cancelled())) { return false; }
                    const auto flushed = flush();
                    if (flushed == SocketResult::FAILED) { return fail(); }
                    waitWritable = flushed == SocketResult::BLOCKED;
                    if (complete) {
                        if (!waitWritable) { return true; }
                    }
                    else if (!writing || !waitWritable) {
                        ERR_clear_error();
                        size_t count = 0;
                        int result;
                        if (handshaking) { result = SSL_do_handshake(ssl.get()); }
                        else if (writing) { result = SSL_write_ex(ssl.get(), input, std::min(size, TLS_RECORD_PAYLOAD), &count); }
                        else { result = SSL_read_ex(ssl.get(), output, size, &count); }

                        if (result == 1) {
                            size -= count;
                            if (writing) { input += count; }
                            else if (!handshaking) { output += count; }
                            complete = handshaking || size == 0;
                            if (complete && !writing && !handshaking) { return true; }
                            continue;
                        }

                        const auto error = SSL_get_error(ssl.get(), result);
                        const auto outgoing = flush();
                        if (outgoing == SocketResult::FAILED) { return fail(); }
                        waitWritable = outgoing == SocketResult::BLOCKED;
                        if (error == SSL_ERROR_WANT_READ) {
                            const auto received = receive(handshaking);
                            if (received == SocketResult::FAILED) { return fail(); }
                            if (received == SocketResult::PROGRESS) { continue; }
                            waitReadable = true;
                        }
                        else if (error == SSL_ERROR_WANT_WRITE) {
                            if (!waitWritable) { continue; }
                        }
                        else { return fail(); }
                    }
                }
                // The BIO pair bounds ciphertext and keeps socket waits outside the SSL lock.
                if (!waitForSocket(socket, waitReadable, waitWritable, deadline, *endpointStop, localStop.get())) { break; }
            }
            std::lock_guard lock{mutex};
            return fail();
        }
    };

    SecureSession::SecureSession() = default;
    SecureSession::~SecureSession() = default;

    void SecureSession::cancel() noexcept {
        if (impl_->localStop) { impl_->localStop->cancel(); }
    }

    bool SecureSession::read(std::span<uint8_t> bytes, TlsDeadline deadline) {
        return bytes.empty() || impl_->transfer(Operation::READ, nullptr, bytes.data(), bytes.size(), deadline);
    }

    bool SecureSession::write(std::span<const uint8_t> bytes, TlsDeadline deadline) {
        return bytes.empty() || impl_->transfer(Operation::WRITE, bytes.data(), nullptr, bytes.size(), deadline);
    }

    bool SecureSession::hasBufferedInput() const {
        std::lock_guard lock{impl_->mutex};
        return !impl_->failed && (SSL_has_pending(impl_->ssl.get()) == 1 || BIO_ctrl_pending(SSL_get_rbio(impl_->ssl.get())) > 0);
    }

    struct ClusterTlsContext::Impl {
        explicit Impl(const ClusterSecureOptions& secure) : options{secure} {}
        ClusterSecureOptions options;
        std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx{SSL_CTX_new(TLS_method()), SSL_CTX_free};
        std::shared_ptr<CancellationSignal> stop = std::make_shared<CancellationSignal>();
    };

    ClusterTlsContext::ClusterTlsContext(const ClusterSecureOptions& options)
        : impl_{std::make_unique<Impl>(options)} {
        auto* ctx = impl_->ctx.get();
        const auto identity = options.identitySeedPath.empty() ? generateNodeIdentity() : IdentityStore{options.identitySeedPath}.loadOrCreate();
        constexpr unsigned char rpk = TLSEXT_cert_type_rpk;
        if (!ctx || SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) != 1 || SSL_CTX_set_max_proto_version(ctx, TLS1_3_VERSION) != 1 ||
            SSL_CTX_set1_groups_list(ctx, "MLKEM1024") != 1 || SSL_CTX_set1_sigalgs_list(ctx, "mldsa87") != 1 ||
            SSL_CTX_set1_client_sigalgs_list(ctx, "mldsa87") != 1 || SSL_CTX_set_ciphersuites(ctx, "TLS_AES_256_GCM_SHA384") != 1 ||
            SSL_CTX_set1_client_cert_type(ctx, &rpk, 1) != 1 || SSL_CTX_set1_server_cert_type(ctx, &rpk, 1) != 1 ||
            SSL_CTX_set_num_tickets(ctx, 0) != 1 || SSL_CTX_set_max_early_data(ctx, 0) != 1 ||
            SSL_CTX_use_PrivateKey(ctx, identity.key_.get()) != 1) {
            throw std::runtime_error("Cluster TLS: OpenSSL cannot configure MLKEM1024 and mutual ML-DSA-87 raw public keys");
        }
        SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF);
        SSL_CTX_set_max_cert_list(ctx, 8 * 1024);
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
        SSL_CTX_set_cert_verify_callback(ctx, verifyPeer, nullptr);
        SSL_CTX_set_alpn_select_cb(ctx, selectAlpn, nullptr);
        if (SSL_CTX_set_alpn_protos(ctx, reinterpret_cast<const unsigned char*>(ALPN_WIRE.data()), static_cast<unsigned int>(ALPN_WIRE.size())) != 0) {
            throw std::runtime_error("Cluster TLS: cannot configure ALPN");
        }
    }

    ClusterTlsContext::~ClusterTlsContext() = default;

    void ClusterTlsContext::cancel() noexcept { impl_->stop->cancel(); }
    void ClusterTlsContext::resetCancellation() noexcept { impl_->stop->reset(); }

    std::unique_ptr<SecureSession> ClusterTlsContext::open(ClusterSocket socket, TlsDeadline deadline, uint64_t expectedPeer,
                                                         bool independentlyCancellable) const {
        const bool server = expectedPeer == 0;
        if ((!server && !pinnedPeerKey(impl_->options, expectedPeer)) || impl_->stop->cancelled() ||
            Clock::now() >= deadline || !makeNonblocking(socket)) { return {}; }
#if !defined(_WIN32) && defined(SO_NOSIGPIPE)
        const int noSigPipe = 1;
        if (::setsockopt(socket, SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, sizeof(noSigPipe)) != 0) { return {}; }
#endif
        auto session = std::unique_ptr<SecureSession>{new SecureSession};
        session->impl_ = std::make_unique<SecureSession::Impl>(socket, impl_->stop, independentlyCancellable);
        auto& transport = *session->impl_;
        transport.ssl.reset(SSL_new(impl_->ctx.get()));
        auto* ssl = transport.ssl.get();
        BIO* protocol = nullptr;
        BIO* network = nullptr;
        if (!ssl || BIO_new_bio_pair(&protocol, TLS_BIO_CAPACITY, &network, TLS_BIO_CAPACITY) != 1) { return {}; }
        transport.network.reset(network);
        SSL_set_bio(ssl, protocol, protocol);
        PeerPins pins{impl_->options, expectedPeer};
        if (SSL_set_app_data(ssl, &pins) != 1) { return {}; }
        if (server) { SSL_set_accept_state(ssl); }
        else { SSL_set_connect_state(ssl); }
        const bool established = transport.transfer(Operation::HANDSHAKE, nullptr, nullptr, 0, deadline);
        (void)SSL_set_app_data(ssl, nullptr);
        if (!established) { return {}; }

        // Fail closed unless the session negotiated the standard TLS 1.3
        // configuration that provides the HKDF-based key schedule.
        const auto* version = SSL_get_version(ssl);
        const auto* cipher = SSL_get_current_cipher(ssl);
        if (!version || std::string_view{version} != EXPECTED_PROTOCOL || !cipher ||
            std::string_view{SSL_CIPHER_get_name(cipher)} != EXPECTED_CIPHER) { return {}; }

        const auto* group = SSL_get0_group_name(ssl);
        const unsigned char* selected = nullptr;
        unsigned int selectedLen = 0;
        SSL_get0_alpn_selected(ssl, &selected, &selectedLen);
        if (!group || std::string_view{group} != "MLKEM1024" || SSL_session_reused(ssl) ||
            SSL_get_negotiated_client_cert_type(ssl) != TLSEXT_cert_type_rpk || SSL_get_negotiated_server_cert_type(ssl) != TLSEXT_cert_type_rpk ||
            !selected || std::string_view{reinterpret_cast<const char*>(selected), selectedLen} != ALPN ||
            !exportPublicKey(SSL_get0_peer_rpk(ssl), session->remoteKey_)) { return {}; }
        return session;
    }
}
