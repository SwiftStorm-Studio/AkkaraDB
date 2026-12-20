/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/include/akk/platform/socket/Socket.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include <cstddef>
#include <cstdint>
#include <system_error>

namespace akkaradb::platform {
    /**
     * @brief Minimal TCP socket wrapper.
     *
     * The socket is configured for non-blocking I/O after connection establishment.
     * sendSome() and recvSome() never block; they report would-block via std::error_code.
     */
    class AKDB_API Socket {
        public:
            using NativeHandle = std::uintptr_t;

            /**
             * @brief Construct an invalid socket.
             */
            Socket() noexcept;

            /**
             * @brief Destroy the socket and close the underlying handle if needed.
             */
            ~Socket();

            Socket(Socket&& other) noexcept;
            Socket& operator=(Socket&& other) noexcept;

            Socket(const Socket&) = delete;
            Socket& operator=(const Socket&) = delete;

            /**
             * @brief Create a TCP connection with the default 5-second timeout.
             *
             * @param host Hostname or IP address.
             * @param port TCP port.
             * @return Connected socket.
             *
             * @throws std::runtime_error on failure.
             */
            static Socket connect(const char* host, uint16_t port);

            /**
             * @brief Connect with a total TCP connection timeout across all resolved addresses.
             *
             * Name resolution is synchronous and is outside the timeout. The connected
             * socket remains non-blocking.
             *
             * @param host Hostname or IP address.
             * @param port TCP port.
             * @param timeoutMs Positive connection timeout in milliseconds.
             * @throws std::invalid_argument if the host is null or the timeout is zero.
             * @throws std::system_error on socket or connection failure, including timed_out.
             */
            static Socket connect(const char* host, uint16_t port, uint32_t timeoutMs);

            /**
             * @brief Check whether the socket is valid.
             */
            [[nodiscard]] bool valid() const noexcept;

            /**
             * @brief Close the socket.
             */
            void close() noexcept;

            /**
             * @brief Send up to @p size bytes without blocking.
             *
             * @param data Input buffer.
             * @param size Maximum number of bytes to send.
             * @param outSent Number of bytes sent on success.
             * @return std::error_code{} on success, operationWouldBlock if the socket would block.
             */
            std::error_code sendSome(const void* data, std::size_t size, std::size_t& outSent) noexcept;

            /**
             * @brief Receive up to @p size bytes without blocking.
             *
             * @param data Output buffer.
             * @param size Maximum number of bytes to receive.
             * @param outRecv Number of bytes received on success.
             * @return An empty error code on success, or operation_would_block if the socket would block.
             *         With a nonzero size, success and outRecv == 0 indicate orderly peer EOF.
             */
            std::error_code recvSome(void* data, std::size_t size, std::size_t& outRecv) noexcept;

        private:
            NativeHandle handle_;
    };
} //akkaradb::socket
