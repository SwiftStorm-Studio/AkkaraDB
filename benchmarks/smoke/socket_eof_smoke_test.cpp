/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// benchmarks/smoke/socket_eof_smoke_test.cpp
#include "akk/platform/socket/Socket.hpp"

#include <array>
#include <chrono>
#include <cstdio>
#include <exception>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace {
    constexpr int kIoTimeoutMs = 5000;

    void require(bool condition, const char* message) {
        if (!condition) { throw std::runtime_error(message); }
    }

#ifdef _WIN32
    struct WinsockInit {
        WinsockInit() {
            WSADATA data{};
            require(::WSAStartup(MAKEWORD(2, 2), &data) == 0, "WSAStartup failed");
        }
        ~WinsockInit() { ::WSACleanup(); }
    };
#endif

    // Minimal TCP listener; platform::Socket only provides connect(), so the
    // peer side of the test uses raw sockets.
    class TestListener {
        public:
#ifdef _WIN32
            using Handle = SOCKET;
            static constexpr Handle INVALID = INVALID_SOCKET;
#else
            using Handle = int;
            static constexpr Handle INVALID = -1;
#endif
            TestListener() {
#ifdef _WIN32
                static const WinsockInit winsock;
                (void)winsock;
#endif
                handle_ = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
                require(handle_ != INVALID, "listener socket() failed");
#ifndef _WIN32
                const int reuse = 1;
                require(::setsockopt(handle_, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&reuse), sizeof(reuse)) == 0,
                        "listener setsockopt(SO_REUSEADDR) failed");
#endif
                sockaddr_in address{};
                address.sin_family = AF_INET;
                require(::inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) == 1, "inet_pton() failed");
                address.sin_port = 0; // let the OS pick a free port
                require(::bind(handle_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0, "listener bind() failed");
                require(::listen(handle_, 4) == 0, "listener listen() failed");
                sockaddr_in bound{};
#ifdef _WIN32
                int boundLength = sizeof(bound);
#else
                socklen_t boundLength = sizeof(bound);
#endif
                require(::getsockname(handle_, reinterpret_cast<sockaddr*>(&bound), &boundLength) == 0, "listener getsockname() failed");
                port_ = ntohs(bound.sin_port);
            }
            ~TestListener() { close(); }
            TestListener(const TestListener&) = delete;
            TestListener& operator=(const TestListener&) = delete;

            [[nodiscard]] uint16_t port() const noexcept { return port_; }

            [[nodiscard]] Handle acceptOne() {
                const auto connection = ::accept(handle_, nullptr, nullptr);
                require(connection != INVALID, "listener accept() failed");
                return connection;
            }

            void close() {
                if (handle_ == INVALID) { return; }
#ifdef _WIN32
                ::closesocket(handle_);
#else
                ::close(handle_);
#endif
                handle_ = INVALID;
            }

        private:
            Handle handle_ = INVALID;
            uint16_t port_ = 0;
    };

    void closeNative(TestListener::Handle handle) {
        if (handle == TestListener::INVALID) { return; }
#ifdef _WIN32
        ::closesocket(handle);
#else
        ::close(handle);
#endif
    }

    // Polls a non-blocking operation until it settles or the deadline expires.
    template <typename Step>
    std::error_code untilSettled(Step&& step) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds{kIoTimeoutMs};
        std::error_code error;
        for (;;) {
            error = step();
            if (error != std::errc::operation_would_block) { return error; }
            if (std::chrono::steady_clock::now() >= deadline) { return error; }
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
    }

    // Runs the peer-side operation on a helper thread and guarantees the thread
    // is joined even when the main-side assertions throw.
    template <typename PeerBody, typename MainBody>
    void runWithPeer(PeerBody&& peerBody, MainBody&& mainBody) {
        std::exception_ptr peerFailure;
        std::thread peer([&peerFailure, &peerBody] {
            try { peerBody(); } catch (...) { peerFailure = std::current_exception(); }
        });
        try {
            mainBody();
        } catch (...) {
            peer.join();
            throw;
        }
        peer.join();
        if (peerFailure) { std::rethrow_exception(peerFailure); }
    }

    void testPeerCloseYieldsNormalEof() {
        TestListener listener;
        runWithPeer(
                [&listener] {
                    const auto connection = listener.acceptOne();
                    closeNative(connection); // orderly shutdown -> FIN
                },
                [&listener] {
                    akkaradb::platform::Socket client = akkaradb::platform::Socket::connect("127.0.0.1", listener.port());
                    require(client.valid(), "client connect failed");
                    std::array<char, 64> buffer{};
                    std::size_t received = 0;
                    const auto error = untilSettled([&] { return client.recvSome(buffer.data(), buffer.size(), received); });
                    require(!error, "peer close must be reported as normal EOF, not an error");
                    require(received == 0, "normal EOF must be reported with zero bytes received");
                });
    }

    void testPeerResetStillYieldsConnectionReset() {
        TestListener listener;
        runWithPeer(
                [&listener] {
                    auto connection = listener.acceptOne();
                    const struct linger abortive{1, 0}; // SO_LINGER with a zero timeout forces an RST
                    require(::setsockopt(connection, SOL_SOCKET, SO_LINGER, reinterpret_cast<const char*>(&abortive), sizeof(abortive)) == 0,
                            "peer setsockopt(SO_LINGER) failed");
                    closeNative(connection); // abortive close -> RST
                },
                [&listener] {
                    akkaradb::platform::Socket client = akkaradb::platform::Socket::connect("127.0.0.1", listener.port());
                    require(client.valid(), "client connect failed");
                    std::array<char, 64> buffer{};
                    std::size_t received = 0;
                    const auto error = untilSettled([&] { return client.recvSome(buffer.data(), buffer.size(), received); });
                    require(error == std::errc::connection_reset, "connection reset must still map to connection_reset");
                });
    }

    void testEofFollowsPendingData() {
        TestListener listener;
        runWithPeer(
                [&listener] {
                    auto connection = listener.acceptOne();
                    const std::array<char, 5> payload{'h', 'e', 'l', 'l', 'o'};
                    const auto sent = ::send(connection, payload.data(), static_cast<int>(payload.size()), 0);
                    require(sent == static_cast<int>(payload.size()), "peer send() failed");
                    closeNative(connection); // orderly shutdown after the data
                },
                [&listener] {
                    akkaradb::platform::Socket client = akkaradb::platform::Socket::connect("127.0.0.1", listener.port());
                    require(client.valid(), "client connect failed");
                    std::string received;
                    while (received.size() < 5) {
                        std::array<char, 64> buffer{};
                        std::size_t got = 0;
                        const auto error = untilSettled([&] { return client.recvSome(buffer.data(), buffer.size(), got); });
                        require(!error, "unexpected error while draining pending data");
                        require(got != 0, "EOF arrived before the pending data");
                        received.append(buffer.data(), got);
                    }
                    require(received == "hello", "pending data must be delivered before EOF");
                    std::array<char, 64> buffer{};
                    std::size_t got = 1; // poison value
                    const auto error = untilSettled([&] { return client.recvSome(buffer.data(), buffer.size(), got); });
                    require(!error, "EOF after pending data must be reported as success");
                    require(got == 0, "EOF must be reported with zero bytes received");
                });
    }
} // namespace

int main() {
    try {
        testPeerCloseYieldsNormalEof();
        testPeerResetStillYieldsConnectionReset();
        testEofFollowsPendingData();
        return 0;
    }
    catch (const std::exception& ex) {
        std::fprintf(stderr, "socket EOF smoke failed: %s\n", ex.what());
        return 1;
    }
}