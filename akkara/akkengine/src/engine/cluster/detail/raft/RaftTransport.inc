/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */


// Included inside the anonymous namespace in RaftConsensusRuntime.cpp.
class SocketIoDeadline {
    static inline thread_local Clock::time_point current_ = Clock::time_point::max();
    Clock::time_point previous_;

    public:
        explicit SocketIoDeadline(Clock::time_point deadline) : previous_{current_} { current_ = cap(deadline); }
        ~SocketIoDeadline() { current_ = previous_; }
        static Clock::time_point cap(Clock::time_point deadline) { return std::min(current_, deadline); }
        static Clock::time_point frameDeadline() {
            return current_ == Clock::time_point::max() ? Clock::now() + std::chrono::milliseconds{1000} : current_;
        }

        static bool prepare(SocketHandle socket, int option) {
            if (current_ == Clock::time_point::max()) { return true; }
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(current_ - Clock::now()).count();
            if (remaining <= 0) { return false; }
            const auto milliseconds = std::min<int64_t>(remaining, std::numeric_limits<int>::max());
            #ifdef _WIN32
            const auto timeout = static_cast<DWORD>(milliseconds); return ::setsockopt(
                socket,
                SOL_SOCKET,
                option,
                reinterpret_cast<const char*>(&timeout),
                sizeof(timeout)
            ) == 0;
            #else
            const timeval timeout{static_cast<time_t>(milliseconds / 1000), static_cast<suseconds_t>((milliseconds % 1000) * 1000)};
            return ::setsockopt(socket, SOL_SOCKET, option, &timeout, sizeof(timeout)) == 0;
            #endif
        }
};

void configureNoSigPipe(SocketHandle s) noexcept {
    #if !defined(_WIN32) && defined(SO_NOSIGPIPE)
    int enabled = 1; (void)::setsockopt(s, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
    #else
    (void)s;
    #endif
}

bool sendAll(SocketHandle s, const uint8_t* data, size_t size) {
    size_t sent = 0;
    while (sent < size) {
        if (!SocketIoDeadline::prepare(s, SO_SNDTIMEO)) { return false; }
        #ifdef _WIN32
        const auto rc = ::send(s, reinterpret_cast<const char*>(data + sent), static_cast<int>(size - sent), 0);
        if (rc < 0 && ::WSAGetLastError() == WSAEINTR) { continue; }
        #else
        int flags = 0;
        #ifdef MSG_NOSIGNAL
        flags |= MSG_NOSIGNAL;
        #endif
        const ssize_t rc = ::send(s, data + sent, size - sent, flags); if (rc < 0 && errno == EINTR) { continue; }
        #endif
        if (rc <= 0) { return false; }
        sent += static_cast<size_t>(rc);
    }
    return true;
}

bool recvAll(SocketHandle s, uint8_t* data, size_t size) {
    size_t got = 0;
    while (got < size) {
        if (!SocketIoDeadline::prepare(s, SO_RCVTIMEO)) { return false; }
        #ifdef _WIN32
        const auto rc = ::recv(s, reinterpret_cast<char*>(data + got), static_cast<int>(size - got), 0);
        if (rc < 0 && ::WSAGetLastError() == WSAEINTR) { continue; }
        #else
        const ssize_t rc = ::recv(s, data + got, size - got, 0); if (rc < 0 && errno == EINTR) { continue; }
        #endif
        if (rc <= 0) { return false; }
        got += static_cast<size_t>(rc);
    }
    return true;
}

void setTimeouts(SocketHandle s, int timeoutMs) {
    #ifdef _WIN32
    const auto timeout = static_cast<DWORD>(timeoutMs);
    ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout));
    ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout));
    #else
    timeval tv{}; tv.tv_sec = timeoutMs / 1000; tv.tv_usec = (timeoutMs % 1000) * 1000; ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    #endif
}

SocketHandle listenOn(const std::string& host, uint16_t port) {
    netInit();
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    addrinfo* result = nullptr;
    const auto portText = std::to_string(port);
    if (::getaddrinfo(host.empty() ? nullptr : host.c_str(), portText.c_str(), &hints, &result) != 0) {
        throw std::runtime_error("RaftConsensusRuntime: getaddrinfo failed for listener");
    }

    SocketHandle out = BAD_SOCKET;
    for (addrinfo* it = result; it != nullptr; it = it->ai_next) {
        SocketHandle s = ::socket(it->ai_family, it->ai_socktype, it->ai_protocol);
        if (!socketOk(s)) { continue; }
        configureNoSigPipe(s);
        int reuse = 1;
        ::setsockopt(s, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&reuse), sizeof(reuse));
        if (::bind(s, it->ai_addr, static_cast<int>(it->ai_addrlen)) == 0 && ::listen(s, 32) == 0) {
            out = s;
            break;
        }
        closeSocket(s);
    }
    ::freeaddrinfo(result);
    if (!socketOk(out)) { throw std::runtime_error("RaftConsensusRuntime: bind/listen failed"); }
    return out;
}

bool recvFrame(
    SocketHandle s,
    crypto::SecureSession* secure,
    DecodedFrame& out,
    const std::shared_ptr<RaftReceiveBudget>& budget,
    uint32_t maxPayload = ReplFrameHeader::MAX_RAFT_PAYLOAD_SIZE
) {
    const auto deadline = SocketIoDeadline::frameDeadline();
    const auto read = [&](uint8_t* data, size_t size) {
        return secure ? secure->read({data, size}, deadline) : recvAll(s, data, size);
    };
    uint8_t header[ReplFrameHeader::SIZE];
    if (!read(header, sizeof(header))) { return false; }
    const auto payloadLen = static_cast<uint32_t>(header[6]) | (static_cast<uint32_t>(header[7]) << 8) | (static_cast<uint32_t>(header[8]) << 16) |
        (static_cast<uint32_t>(header[9]) << 24);
    if (payloadLen > maxPayload) { return false; }
    auto reservation = budget->reserve(ReplFrameHeader::SIZE + static_cast<uint64_t>(payloadLen) * 2);
    std::vector<uint8_t> wire(sizeof(header) + payloadLen);
    std::memcpy(wire.data(), header, sizeof(header));
    if (payloadLen > 0 && !read(wire.data() + sizeof(header), payloadLen)) { return false; }
    if (!decodeFrame(wire, out)) { return false; }
    out.memoryReservation = std::move(reservation);
    return true;
}

bool sendFrame(SocketHandle s, crypto::SecureSession* secure, const std::vector<uint8_t>& wire) {
    return secure ? secure->write(wire, SocketIoDeadline::frameDeadline()) :
        sendAll(s, wire.data(), wire.size());
}
