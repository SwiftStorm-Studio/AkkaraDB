/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/platform/socket/SocketWindows.cpp
#include "akk/platform/socket/Socket.hpp"

#if defined(_WIN32)

#include "akk/platform/socket/detail/SocketPlatform.hpp"
#include <winsock2.h>
#include <ws2tcpip.h>

#include <algorithm>
#include <climits>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>

#pragma comment(lib, "Ws2_32.lib")

namespace akkaradb::platform {
    namespace {
        using NativeHandle = std::uintptr_t;

        /**
         * @brief Returns the invalid socket sentinel.
         *
         * @return Sentinel value representing an invalid socket.
         */
        [[nodiscard]] NativeHandle invalidHandle() noexcept { return INVALID_SOCKET; }

        /**
         * @brief Converts the native handle to a SOCKET.
         *
         * @param handle Native socket handle.
         * @return SOCKET value.
         */
        [[nodiscard]] SOCKET toSocket(NativeHandle handle) noexcept { return handle; }

        /**
         * @brief Converts a SOCKET to the native handle type.
         *
         * @param s SOCKET value.
         * @return Native socket handle.
         */
        [[nodiscard]] NativeHandle fromSocket(SOCKET s) noexcept { return s; }

        /**
         * @brief Ensures Winsock is initialized exactly once.
         *
         * @throws std::runtime_error if WSAStartup fails.
         */
        void ensureWsa() {
            static std::once_flag once;
            std::call_once(
                once,
                [] {
                    WSADATA wsa{};
                    const int rc = WSAStartup(MAKEWORD(2, 2), &wsa);
                    if (rc != 0) { throw std::runtime_error("WSAStartup failed: " + std::to_string(rc)); }
                }
            );
        }

        /**
         * @brief Sets or clears non-blocking mode.
         *
         * @param s Socket descriptor.
         * @param enabled true to enable non-blocking mode.
         * @return true on success.
         */
        [[nodiscard]] bool setNonblocking(SOCKET s, bool enabled) noexcept {
            u_long mode = enabled ? 1UL : 0UL;
            return ioctlsocket(s, FIONBIO, &mode) == 0;
        }

        /**
         * @brief Builds a detailed connect failure.
         *
         * @param host Host name or address.
         * @param port Port number.
         * @param err Socket error code.
         * @return Exception object.
         */
        [[nodiscard]] std::system_error makeConnectError(const char* host, uint16_t port, std::error_code err) {
            std::string message = "Socket::connect(";
            message += (host != nullptr) ? host : "(null)";
            message += ':';
            message += std::to_string(port);
            message += ") failed";
            return {err, message};
        }
    } // namespace

    Socket::Socket() noexcept : handle_(invalidHandle()) {}

    Socket::~Socket() { close(); }

    Socket::Socket(Socket&& other) noexcept : handle_(other.handle_) { other.handle_ = invalidHandle(); }

    Socket& Socket::operator=(Socket&& other) noexcept {
        if (this != &other) {
            close();
            handle_ = other.handle_;
            other.handle_ = invalidHandle();
        }
        return *this;
    }

    bool Socket::valid() const noexcept { return handle_ != invalidHandle(); }

    void Socket::close() noexcept {
        if (valid()) {
            closesocket(toSocket(handle_));
            handle_ = invalidHandle();
        }
    }

    /**
     * @brief Resolves a host and establishes a TCP connection.
     *
     * The socket is configured as non-blocking for connect and remains
     * non-blocking after this function returns.
     *
     * @param host Host name or numeric address.
     * @param port TCP port.
     * @return Connected socket.
     * @throws std::invalid_argument if host is null.
     * @throws std::runtime_error on resolver failure.
     * @throws std::system_error on socket or connect failure.
     */
    Socket Socket::connect(const char* host, uint16_t port) {
        return connect(host, port, detail::defaultConnectTimeoutMs);
    }

    Socket Socket::connect(const char* host, uint16_t port, uint32_t timeoutMs) {
        if (host == nullptr) { throw std::invalid_argument("Socket::connect: host is null"); }
        if (timeoutMs == 0) { throw std::invalid_argument("Socket::connect: timeout must be positive"); }
        ensureWsa();

        addrinfo hints{};
        addrinfo* result = nullptr;
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        hints.ai_protocol = IPPROTO_TCP;
#if defined(AI_ADDRCONFIG)
        hints.ai_flags = AI_ADDRCONFIG;
#endif

        const auto portStr = std::to_string(port);
        const int gai = ::getaddrinfo(host, portStr.c_str(), &hints, &result);
        if (gai != 0) {
            throw std::runtime_error("Socket::connect(" + std::string(host) + ":" + portStr +
                                     ") getaddrinfo failed: " + ::gai_strerrorA(gai));
        }
        const std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> addresses{result, ::freeaddrinfo};
        size_t addressesLeft = 0;
        for (auto* address = result; address; address = address->ai_next) { ++addressesLeft; }

        const auto deadline = detail::ConnectClock::now() + std::chrono::milliseconds{timeoutMs};
        std::error_code lastError;
        for (auto* address = result; address; address = address->ai_next, --addressesLeft) {
            if (detail::ConnectClock::now() >= deadline) {
                lastError = std::make_error_code(std::errc::timed_out);
                break;
            }
            const auto attempt = detail::attemptDeadline(deadline, addressesLeft);
            const SOCKET s = ::socket(address->ai_family, address->ai_socktype, address->ai_protocol);
            if (s == INVALID_SOCKET) {
                lastError = detail::socketError(::WSAGetLastError());
                continue;
            }
            if (!setNonblocking(s, true)) {
                lastError = detail::socketError(::WSAGetLastError());
                ::closesocket(s);
                continue;
            }

            const int rc = ::connect(s, address->ai_addr, static_cast<int>(address->ai_addrlen));
            std::error_code error;
            if (rc != 0) {
                const int err = ::WSAGetLastError();
                if (err == WSAEWOULDBLOCK || err == WSAEINPROGRESS || err == WSAEALREADY) {
                    error = detail::waitConnectComplete(s, attempt);
                } else {
                    error = detail::socketError(err);
                }
            }
            if (!error) {
                Socket socket;
                socket.handle_ = fromSocket(s);
                return socket;
            }
            lastError = error;
            ::closesocket(s);
        }

        if (lastError) { throw makeConnectError(host, port, lastError); }
        throw std::runtime_error("Socket::connect failed");
    }

    /**
             * @brief Sends up to @p size bytes.
             *
             * @param data Input buffer.
             * @param size Number of bytes to send.
             * @param outSent Number of bytes actually sent.
             * @return Empty error_code on success, or a portable error on failure.
             */
    std::error_code Socket::sendSome(const void* data, std::size_t size, std::size_t& outSent) noexcept {
        outSent = 0;

        if (!valid()) { return std::make_error_code(std::errc::bad_file_descriptor); }

        if (size == 0) { return {}; }

        if (data == nullptr) { return std::make_error_code(std::errc::invalid_argument); }

        const auto* ptr = static_cast<const char*>(data);
        const std::size_t chunkSize = std::min<std::size_t>(size, INT_MAX);

        for (;;) {
            const int n = send(toSocket(handle_), ptr, static_cast<int>(chunkSize), 0);

            if (n >= 0) {
                outSent = static_cast<std::size_t>(n);
                return {};
            }

            const int err = WSAGetLastError();
            if (err == WSAEINTR) { continue; }
            return detail::socketError(err);
        }
    }

    /**
             * @brief Receives up to @p size bytes.
             *
             * @param data Output buffer.
             * @param size Maximum number of bytes to receive.
             * @param outRecv Number of bytes actually received.
             * @return Empty error_code on success, or a portable error on failure.
             */
    std::error_code Socket::recvSome(void* data, std::size_t size, std::size_t& outRecv) noexcept {
        outRecv = 0;

        if (!valid()) { return std::make_error_code(std::errc::bad_file_descriptor); }

        if (size == 0) { return {}; }

        if (data == nullptr) { return std::make_error_code(std::errc::invalid_argument); }

        auto* ptr = static_cast<char*>(data);
        const std::size_t chunkSize = std::min<std::size_t>(size, INT_MAX);

        for (;;) {
            const int n = recv(toSocket(handle_), ptr, static_cast<int>(chunkSize), 0);

            if (n > 0) {
                outRecv = static_cast<std::size_t>(n);
                return {};
            }

            if (n == 0) { return {}; }

            const int err = WSAGetLastError();
            if (err == WSAEINTR) { continue; }
            return detail::socketError(err);
        }
    }
} // namespace akkaradb::platform

#endif
