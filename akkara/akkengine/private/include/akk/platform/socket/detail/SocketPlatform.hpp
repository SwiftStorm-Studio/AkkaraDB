/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <system_error>

#ifdef _WIN32
#include <winsock2.h>
#else
#include <poll.h>
#include <sys/socket.h>
#endif

namespace akkaradb::platform::detail {
    using ConnectClock = std::chrono::steady_clock;
    using ConnectDeadline = ConnectClock::time_point;
    inline constexpr uint32_t defaultConnectTimeoutMs = 5'000;

    // Reserve a share of the remaining budget for each unresolved address.
    inline ConnectDeadline attemptDeadline(ConnectDeadline deadline, size_t addressesLeft) noexcept {
        const auto now = ConnectClock::now();
        if (now >= deadline || addressesLeft <= 1) { return deadline; }
        return now + (deadline - now) / static_cast<int64_t>(addressesLeft);
    }

    inline int connectWaitMillis(ConnectDeadline deadline) noexcept {
        const auto remaining = deadline - ConnectClock::now();
        if (remaining <= ConnectClock::duration::zero()) { return 0; }
        const auto millis = std::chrono::ceil<std::chrono::milliseconds>(remaining).count();
        return static_cast<int>(std::min<int64_t>(millis, INT_MAX));
    }

    inline std::error_code socketError(int error) noexcept {
#ifdef _WIN32
        switch (error) {
            case 0: return {};
            case WSAEINTR: return std::make_error_code(std::errc::interrupted);
            case WSAEACCES: return std::make_error_code(std::errc::permission_denied);
            case WSAEFAULT: return std::make_error_code(std::errc::bad_address);
            case WSAEINVAL: return std::make_error_code(std::errc::invalid_argument);
            case WSAEMFILE: return std::make_error_code(std::errc::too_many_files_open);
            case WSAEWOULDBLOCK: return std::make_error_code(std::errc::operation_would_block);
            case WSAEINPROGRESS: return std::make_error_code(std::errc::operation_in_progress);
            case WSAEALREADY: return std::make_error_code(std::errc::connection_already_in_progress);
            case WSAENOTSOCK: return std::make_error_code(std::errc::not_a_socket);
            case WSAEDESTADDRREQ: return std::make_error_code(std::errc::destination_address_required);
            case WSAEMSGSIZE: return std::make_error_code(std::errc::message_size);
            case WSAEPROTOTYPE: return std::make_error_code(std::errc::wrong_protocol_type);
            case WSAENOPROTOOPT: return std::make_error_code(std::errc::no_protocol_option);
            case WSAEPFNOSUPPORT: return std::make_error_code(std::errc::protocol_not_supported);
            case WSAEPROTONOSUPPORT: return std::make_error_code(std::errc::protocol_not_supported);
            case WSAESOCKTNOSUPPORT: return std::make_error_code(std::errc::operation_not_supported);
            case WSAEOPNOTSUPP: return std::make_error_code(std::errc::operation_not_supported);
            case WSAEAFNOSUPPORT: return std::make_error_code(std::errc::address_family_not_supported);
            case WSAEADDRINUSE: return std::make_error_code(std::errc::address_in_use);
            case WSAEADDRNOTAVAIL: return std::make_error_code(std::errc::address_not_available);
            case WSAENETDOWN: return std::make_error_code(std::errc::network_down);
            case WSAENETUNREACH: return std::make_error_code(std::errc::network_unreachable);
            case WSAENETRESET: return std::make_error_code(std::errc::network_reset);
            case WSAECONNABORTED: return std::make_error_code(std::errc::connection_aborted);
            case WSAECONNRESET: return std::make_error_code(std::errc::connection_reset);
            case WSAENOBUFS: return std::make_error_code(std::errc::no_buffer_space);
            case WSAEISCONN: return std::make_error_code(std::errc::already_connected);
            case WSAENOTCONN: return std::make_error_code(std::errc::not_connected);
            case WSAESHUTDOWN: return std::make_error_code(std::errc::broken_pipe);
            case WSAETIMEDOUT: return std::make_error_code(std::errc::timed_out);
            case WSAECONNREFUSED: return std::make_error_code(std::errc::connection_refused);
            case WSAEHOSTDOWN: return std::make_error_code(std::errc::host_unreachable);
            case WSAEHOSTUNREACH: return std::make_error_code(std::errc::host_unreachable);
            case WSA_OPERATION_ABORTED: return std::make_error_code(std::errc::operation_canceled);
            default: return {error, std::system_category()};
        }
#else
        return error == 0 ? std::error_code{} : std::error_code{error, std::generic_category()};
#endif
    }

#ifdef _WIN32
    inline std::error_code waitConnectComplete(SOCKET socket, ConnectDeadline deadline) noexcept {
#else
    inline std::error_code waitConnectComplete(int socket, ConnectDeadline deadline) noexcept {
#endif
        for (;;) {
            const int millis = connectWaitMillis(deadline);
            if (millis == 0) { return std::make_error_code(std::errc::timed_out); }
#ifdef _WIN32
            fd_set writable, errors;
            FD_ZERO(&writable);
            FD_ZERO(&errors);
            FD_SET(socket, &writable);
            FD_SET(socket, &errors);
            timeval timeout{};
            timeout.tv_sec = millis / 1000;
            timeout.tv_usec = (millis % 1000) * 1000;
            const int ready = ::select(0, nullptr, &writable, &errors, &timeout);
            if (ready == SOCKET_ERROR) {
                const int error = ::WSAGetLastError();
                if (error == WSAEINTR) { continue; }
                return socketError(error);
            }
#else
            pollfd descriptor{socket, POLLOUT, 0};
            const int ready = ::poll(&descriptor, 1, millis);
            if (ready < 0) {
                if (errno == EINTR) { continue; }
                return socketError(errno);
            }
            if (descriptor.revents & POLLNVAL) { return std::make_error_code(std::errc::bad_file_descriptor); }
#endif
            if (ready == 0) { continue; }
            int error = 0;
#ifdef _WIN32
            int length = sizeof(error);
            if (::getsockopt(socket, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&error), &length) != 0) {
                const int lastError = ::WSAGetLastError();
                if (lastError == WSAEINTR) { continue; }
                return socketError(lastError);
            }
#else
            socklen_t length = sizeof(error);
            if (::getsockopt(socket, SOL_SOCKET, SO_ERROR, &error, &length) != 0) {
                if (errno == EINTR) { continue; }
                return socketError(errno);
            }
#endif
            return socketError(error);
        }
    }
} // namespace akkaradb::platform::detail
