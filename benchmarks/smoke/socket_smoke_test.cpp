/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "akk/platform/socket/Socket.hpp"
#include "akk/platform/socket/detail/SocketPlatform.hpp"
#include "detail/TestPort.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <thread>

#ifdef _WIN32
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/time.h>
#include <unistd.h>
#endif

namespace {
    using namespace std::chrono_literals;
    using akkaradb::platform::Socket;
    namespace detail = akkaradb::platform::detail;

    void require(bool condition, const char* message) {
        if (!condition) { throw std::runtime_error(message); }
    }

#ifdef _WIN32
    using NativeSocket = SOCKET;
    constexpr NativeSocket invalidSocket = INVALID_SOCKET;
    void closeSocket(NativeSocket socket) { ::closesocket(socket); }
    struct SocketRuntime {
        SocketRuntime() {
            WSADATA data{};
            require(::WSAStartup(MAKEWORD(2, 2), &data) == 0, "WSAStartup failed");
        }
        ~SocketRuntime() { ::WSACleanup(); }
    };
    void nonblocking(NativeSocket socket) {
        u_long enabled = 1;
        require(::ioctlsocket(socket, FIONBIO, &enabled) == 0, "ioctlsocket failed");
    }
    bool wouldBlock() { return ::WSAGetLastError() == WSAEWOULDBLOCK; }
    constexpr int shutdownSend = SD_SEND;
#else
    using NativeSocket = int;
    constexpr NativeSocket invalidSocket = -1;
    void closeSocket(NativeSocket socket) { ::close(socket); }
    struct SocketRuntime {};
    void nonblocking(NativeSocket socket) {
        const int flags = ::fcntl(socket, F_GETFL, 0);
        require(flags >= 0 && ::fcntl(socket, F_SETFL, flags | O_NONBLOCK) == 0, "fcntl failed");
    }
    bool wouldBlock() { return errno == EAGAIN || errno == EWOULDBLOCK; }
    constexpr int shutdownSend = SHUT_WR;
#endif

    class NativeHandle {
    public:
        explicit NativeHandle(NativeSocket socket) : socket_{socket} { require(socket != invalidSocket, "socket failed"); }
        ~NativeHandle() { close(); }
        NativeHandle(const NativeHandle&) = delete;
        NativeHandle& operator=(const NativeHandle&) = delete;
        NativeSocket get() const { return socket_; }
        void close() {
            if (socket_ != invalidSocket) {
                closeSocket(socket_);
                socket_ = invalidSocket;
            }
        }
    private:
        NativeSocket socket_;
    };

    void setOption(NativeSocket socket, int option, const void* value, int size) {
        require(::setsockopt(socket, SOL_SOCKET, option, static_cast<const char*>(value), size) == 0, "setsockopt failed");
    }

    class Listener {
    public:
        Listener() : socket_{::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP)} {
            // A small receive window makes the timeout test independent of external hosts.
            const int buffer = 1024;
            setOption(socket_.get(), SO_RCVBUF, &buffer, sizeof(buffer));
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            const auto base = akk_test::testPortBase();
            static std::atomic<unsigned> nextPort{0};
            bool bound = false;
            for (unsigned attempt = 0; attempt < (base ? 128u : 1u) && !bound; ++attempt) {
                address.sin_port = htons(base ? static_cast<uint16_t>(base + nextPort.fetch_add(1) % 128) : 0);
                bound = ::bind(socket_.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0;
            }
            require(bound, "bind failed");
            require(::listen(socket_.get(), 4) == 0, "listen failed");
            nonblocking(socket_.get());
#ifdef _WIN32
            int length = sizeof(address);
#else
            socklen_t length = sizeof(address);
#endif
            require(::getsockname(socket_.get(), reinterpret_cast<sockaddr*>(&address), &length) == 0, "getsockname failed");
            port_ = ntohs(address.sin_port);
        }
        uint16_t port() const { return port_; }
        NativeSocket accept() const {
            const auto deadline = std::chrono::steady_clock::now() + 3s;
            for (;;) {
                const auto peer = ::accept(socket_.get(), nullptr, nullptr);
                if (peer != invalidSocket) { return peer; }
                require(wouldBlock(), "accept failed");
                require(std::chrono::steady_clock::now() < deadline, "accept timed out");
                std::this_thread::sleep_for(1ms);
            }
        }
        NativeSocket get() const { return socket_.get(); }
        void close() { socket_.close(); }
    private:
        NativeHandle socket_;
        uint16_t port_ = 0;
    };

    std::error_code receive(Socket& socket, char& byte, size_t& count) {
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        for (;;) {
            const auto error = socket.recvSome(&byte, 1, count);
            if (error != std::errc::operation_would_block) { return error; }
            require(std::chrono::steady_clock::now() < deadline, "receive timed out");
            std::this_thread::sleep_for(1ms);
        }
    }

    void testConnectAndEof() {
        Listener listener;
        auto client = Socket::connect("localhost", listener.port(), 1500);
        NativeHandle peer{listener.accept()};
        char byte = 0;
        size_t count = 42;
        require(client.recvSome(&byte, 1, count) == std::errc::operation_would_block && count == 0, "expected would-block");
        require(::send(peer.get(), "x", 1, 0) == 1, "send failed");
        require(::shutdown(peer.get(), shutdownSend) == 0, "shutdown failed");
        require(!receive(client, byte, count) && count == 1 && byte == 'x', "data was not received");
        require(!receive(client, byte, count) && count == 0, "orderly shutdown was not EOF");
        require(!client.recvSome(&byte, 1, count) && count == 0, "repeated EOF changed");
        require(!client.recvSome(nullptr, 0, count) && count == 0, "empty receive failed");
    }

    void testResetAndFailedConnect() {
        Listener listener;
        auto client = Socket::connect("127.0.0.1", listener.port());
        NativeHandle peer{listener.accept()};
        linger reset{1, 0};
        setOption(peer.get(), SO_LINGER, &reset, sizeof(reset));
        peer.close();
        char byte = 0;
        size_t count = 42;
        require(receive(client, byte, count) == std::errc::connection_reset && count == 0, "reset was not reported");

        const auto port = listener.port();
        listener.close();
        const auto start = std::chrono::steady_clock::now();
        try {
            (void)Socket::connect("127.0.0.1", port, 100);
            throw std::runtime_error("closed listener accepted a connection");
        } catch (const std::system_error& error) {
            // Some firewalls drop the SYN for a closed port instead of returning RST.
            require(error.code() == std::errc::connection_refused || error.code() == std::errc::timed_out,
                    "closed port returned an unexpected error");
            const auto elapsed = std::chrono::steady_clock::now() - start;
            require(elapsed < 2s, "connect exceeded its timeout");
            if (error.code() == std::errc::timed_out) { require(elapsed >= 50ms, "connect timed out too early"); }
        }
        try {
            (void)Socket::connect("127.0.0.1", port, 0);
            throw std::runtime_error("zero timeout was accepted");
        } catch (const std::invalid_argument&) {}
    }

#ifndef _WIN32
    volatile std::sig_atomic_t interrupted = 0;
    void onAlarm(int) { interrupted = 1; }
    class InterruptWait {
    public:
        InterruptWait() {
            struct sigaction action{};
            action.sa_handler = onAlarm;
            sigemptyset(&action.sa_mask);
            require(::sigaction(SIGALRM, &action, &previous_) == 0, "sigaction failed");
            itimerval timer{};
            timer.it_value.tv_usec = 5000;
            timer.it_interval.tv_usec = 5000;
            if (::setitimer(ITIMER_REAL, &timer, &previousTimer_) != 0) {
                ::sigaction(SIGALRM, &previous_, nullptr);
                throw std::runtime_error("setitimer failed");
            }
        }
        ~InterruptWait() {
            itimerval stopped{};
            ::setitimer(ITIMER_REAL, &stopped, nullptr);
            ::sigaction(SIGALRM, &previous_, nullptr);
            ::setitimer(ITIMER_REAL, &previousTimer_, nullptr);
        }
    private:
        struct sigaction previous_{};
        itimerval previousTimer_{};
    };
#endif

    void testWaitDeadline() {
        Listener listener;
        NativeHandle sender{::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP)};
        const int buffer = 1024;
        setOption(sender.get(), SO_SNDBUF, &buffer, sizeof(buffer));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(listener.port());
        nonblocking(sender.get());
        if (::connect(sender.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
#ifdef _WIN32
            require(::WSAGetLastError() == WSAEWOULDBLOCK, "loopback connect failed");
#else
            require(errno == EINPROGRESS, "loopback connect failed");
#endif
            require(!detail::waitConnectComplete(sender.get(), std::chrono::steady_clock::now() + 3s), "loopback connect timed out");
        }
        NativeHandle peer{listener.accept()};
        std::array<char, 8192> data{};
        const auto limit = std::chrono::steady_clock::now() + 5s;
        auto lastProgress = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() - lastProgress < 150ms) {
            require(std::chrono::steady_clock::now() < limit, "could not fill send buffer");
            const auto sent = ::send(sender.get(), data.data(), static_cast<int>(data.size()), 0);
            if (sent > 0) { lastProgress = std::chrono::steady_clock::now(); }
            else {
                require(sent < 0 && wouldBlock(), "send failed while filling buffer");
                std::this_thread::sleep_for(1ms);
            }
        }

#ifndef _WIN32
        InterruptWait signals;
#endif
        const auto start = std::chrono::steady_clock::now();
        const auto error = detail::waitConnectComplete(sender.get(), start + 80ms);
        const auto elapsed = std::chrono::steady_clock::now() - start;
        require(error == std::errc::timed_out, "wait did not time out");
        require(elapsed >= 50ms && elapsed < 2s, "wait exceeded its deadline");
#ifndef _WIN32
        require(interrupted != 0, "poll was not interrupted");
#endif
        require(detail::waitConnectComplete(sender.get(), start) == std::errc::timed_out, "expired deadline was ignored");
    }

    void testErrorMapping() {
#ifdef _WIN32
        require(detail::socketError(WSAEWOULDBLOCK) == std::errc::operation_would_block, "would-block mapping failed");
        require(detail::socketError(WSAECONNREFUSED) == std::errc::connection_refused, "refusal mapping failed");
        require(detail::socketError(WSAETIMEDOUT) == std::errc::timed_out, "timeout mapping failed");
        require(detail::socketError(WSAENETUNREACH) == std::errc::network_unreachable, "network mapping failed");
        require(detail::socketError(WSAECONNABORTED) == std::errc::connection_aborted, "abort mapping failed");
        require(detail::socketError(12345).category() == std::system_category(), "unknown error lost its category");
#else
        require(detail::socketError(ECONNREFUSED) == std::errc::connection_refused, "errno mapping failed");
#endif
    }
}

int main() {
    try {
        [[maybe_unused]] SocketRuntime runtime;
        testErrorMapping();
        testConnectAndEof();
        testResetAndFailedConnect();
        testWaitDeadline();
        return 0;
    } catch (const std::exception& error) {
        std::fprintf(stderr, "socket smoke test failed: %s\n", error.what());
        return 1;
    }
}
