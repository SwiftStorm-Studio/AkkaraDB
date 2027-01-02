/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "akk/crypto/Random.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <stdexcept>
#include <unistd.h>
#include <utility>

namespace {
    enum class GetrandomResult { System, Empty, Unavailable };

    GetrandomResult nextResult = GetrandomResult::System;
    bool fallbackIsCloseOnExec = false;
}

extern "C" ssize_t __real_getrandom(void* buffer, std::size_t count, unsigned int flags);
extern "C" ssize_t __real_read(int fd, void* buffer, std::size_t count);

extern "C" ssize_t __wrap_getrandom(void* buffer, std::size_t count, unsigned int flags) {
    const auto result = std::exchange(nextResult, GetrandomResult::System);
    if (result == GetrandomResult::Empty) { return 0; }
    if (result == GetrandomResult::Unavailable) {
        errno = ENOSYS;
        return -1;
    }
    return __real_getrandom(buffer, count, flags);
}

extern "C" ssize_t __wrap_read(int fd, void* buffer, std::size_t count) {
    const int flags = ::fcntl(fd, F_GETFD);
    fallbackIsCloseOnExec = flags >= 0 && (flags & FD_CLOEXEC) != 0;
    return __real_read(fd, buffer, count);
}

int main() {
    std::array<std::uint8_t, 32> bytes{};
    nextResult = GetrandomResult::Empty;
    bool rejected = false;
    try { akkaradb::crypto::secureRandom(bytes); }
    catch (const std::runtime_error&) { rejected = true; }
    if (!rejected) {
        std::fputs("secureRandom accepted a zero-byte getrandom result\n", stderr);
        return 1;
    }

    nextResult = GetrandomResult::Unavailable;
    akkaradb::crypto::secureRandom(bytes);
    if (!fallbackIsCloseOnExec) {
        std::fputs("secureRandom fallback did not read through a close-on-exec descriptor\n", stderr);
        return 1;
    }

    bytes.fill(0xa5);
    akkaradb::crypto::secureWipe(bytes);
    akkaradb::crypto::secureWipe({});
    if (!std::ranges::all_of(bytes, [](std::uint8_t byte) { return byte == 0; })) {
        std::fputs("secureWipe left nonzero bytes\n", stderr);
        return 1;
    }
}
