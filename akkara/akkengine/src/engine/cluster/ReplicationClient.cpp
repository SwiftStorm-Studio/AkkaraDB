/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/cluster/ReplicationClient.cpp
#include "akk/engine/cluster/ReplicationClient.hpp"
#include <unordered_map>
#include "akk/engine/cluster/detail/ForwardDeadline.hpp"
#include "akk/engine/cluster/detail/ClusterConnection.hpp"
#include "akk/engine/cluster/detail/CancellableSocketReader.hpp"
#include "akk/engine/cluster/detail/PeerLiveness.hpp"
#include "akk/engine/cluster/detail/ReplicationTransfer.hpp"
#include "akk/cpu/CRC32C.hpp"
#include "akk/engine/cluster/detail/ClusterTls.hpp"

#include <array>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <memory>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace akkaradb::engine::cluster {
    namespace {
        uint64_t contactNowUs() noexcept {
            return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count());
        }

        #ifdef _WIN32
        using SocketHandle = SOCKET;
        constexpr SocketHandle INVALID_SOCKET_HANDLE = INVALID_SOCKET;
        void shutdownSocket(SocketHandle s) noexcept { if (s != INVALID_SOCKET_HANDLE) { ::shutdown(s, SD_BOTH); } }
        #else
        using SocketHandle = int; constexpr SocketHandle INVALID_SOCKET_HANDLE = -1; void shutdownSocket(SocketHandle s) noexcept {
            if (s >= 0) { ::shutdown(s, SHUT_RDWR); }
        }
        #endif

        void closeSocket(SocketHandle s) noexcept {
            if (s == INVALID_SOCKET_HANDLE) { return; }
            #ifdef _WIN32
            ::closesocket(s);
            #else
            ::close(s);
            #endif
        }

        void setTimeouts(SocketHandle s, int timeoutMs) {
            #ifdef _WIN32
            const auto timeout = static_cast<DWORD>(timeoutMs);
            ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout));
            ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout));
            #else
            timeval tv{}; tv.tv_sec = timeoutMs / 1000; tv.tv_usec = (timeoutMs % 1000) * 1000; ::setsockopt(
                s,
                SOL_SOCKET,
                SO_RCVTIMEO,
                &tv,
                sizeof(tv)
            ); ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
            #endif
        }

        [[nodiscard]] bool clearReceiveTimeout(SocketHandle s) noexcept {
            #ifdef _WIN32
            constexpr DWORD timeout = 0;
            return ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout)) == 0;
            #else
            constexpr timeval timeout{};
            return ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0;
            #endif
        }

        bool sendAll(SocketHandle s, const uint8_t* data, size_t size) {
            size_t sent = 0;
            while (sent < size) {
                #ifdef _WIN32
                const int n = ::send(s, reinterpret_cast<const char*>(data + sent), static_cast<int>(size - sent), 0);
                if (n < 0 && ::WSAGetLastError() == WSAEINTR) { continue; }
                #else
                int flags = 0;
                #ifdef MSG_NOSIGNAL
                flags |= MSG_NOSIGNAL;
                #endif
                const ssize_t n = ::send(s, data + sent, size - sent, flags); if (n < 0 && errno == EINTR) { continue; }
                #endif
                if (n <= 0) { return false; }
                sent += static_cast<size_t>(n);
            }
            return true;
        }

        bool sendAllUntil(SocketHandle s, const uint8_t* data, size_t size,
            std::chrono::steady_clock::time_point deadline) {
            #ifdef _WIN32
            struct SendEvent {
                WSAEVENT handle = ::WSACreateEvent();
                ~SendEvent() { if (handle != WSA_INVALID_EVENT) { ::WSACloseEvent(handle); } }
            } event;
            if (event.handle == WSA_INVALID_EVENT) { return false; }
            #endif
            size_t sent = 0;
            while (sent < size) {
                const auto now = std::chrono::steady_clock::now();
                if (now >= deadline) { return false; }
                #ifdef _WIN32
                ::WSAResetEvent(event.handle);
                WSAOVERLAPPED operation{};
                operation.hEvent = event.handle;
                WSABUF buffer{};
                buffer.buf = reinterpret_cast<char*>(const_cast<uint8_t*>(data + sent));
                buffer.len = static_cast<ULONG>(std::min<size_t>(size - sent, std::numeric_limits<ULONG>::max()));
                const auto rc = ::WSASend(s, &buffer, 1, nullptr, 0, &operation, nullptr);
                if (rc != 0 && ::WSAGetLastError() != WSA_IO_PENDING) { return false; }
                if (rc != 0) {
                    const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
                    const auto timeout = static_cast<DWORD>(std::clamp<int64_t>(remaining, 0, WSA_INFINITE - 1));
                    if (::WSAWaitForMultipleEvents(1, &event.handle, FALSE, timeout, FALSE) != WSA_WAIT_EVENT_0) {
                        // Cancellation is asynchronous: retain both the frame and
                        // OVERLAPPED until the transport has stopped accessing them.
                        (void)::CancelIoEx(reinterpret_cast<HANDLE>(s), &operation);
                        DWORD completed = 0, flags = 0;
                        (void)::WSAGetOverlappedResult(s, &operation, &completed, TRUE, &flags);
                        return false;
                    }
                }
                DWORD completed = 0, flags = 0;
                if (!::WSAGetOverlappedResult(s, &operation, &completed, FALSE, &flags) || completed == 0) { return false; }
                sent += completed;
                #else
                int flags = MSG_DONTWAIT;
                #ifdef MSG_NOSIGNAL
                flags |= MSG_NOSIGNAL;
                #endif
                const ssize_t n = ::send(s, data + sent, size - sent, flags);
                if (n > 0) { sent += static_cast<size_t>(n); continue; }
                if (n == 0) { return false; }
                if (errno == EINTR) { continue; }
                if (errno != EAGAIN && errno != EWOULDBLOCK) { return false; }
                const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
                const auto timeout = static_cast<int>(std::clamp<int64_t>(remaining, 0, std::numeric_limits<int>::max()));
                pollfd writable{s, POLLOUT, 0};
                const auto rc = ::poll(&writable, 1, timeout);
                if (rc < 0 && errno == EINTR) { continue; }
                if (rc <= 0 || (writable.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) { return false; }
                #endif
            }
            return true;
        }

        struct ReceiveContext {
            const std::atomic<bool>& running;
            std::chrono::steady_clock::time_point deadline;
            detail::CancellableSocketReader& cancellation;
            bool expired() const { return !running || cancellation.cancelled() || std::chrono::steady_clock::now() >= deadline; }
        };

        bool recvAll(SocketHandle s, uint8_t* data, size_t size, const ReceiveContext& context) {
            return !context.expired() && context.cancellation.readAll(s, data, size, context.deadline);
        }

        bool recvFrame(SocketHandle s, crypto::SecureSession* secure, DecodedFrame& out,
                       const std::shared_ptr<detail::TransferBudget>& budget, const ReceiveContext& context) {
            const auto read = [&](uint8_t* data, size_t size) {
                return secure ? !context.expired() && secure->read({data, size}, context.deadline) :
                    recvAll(s, data, size, context);
            };
            uint8_t header[ReplFrameHeader::SIZE];
            if (!read(header, sizeof(header))) { return false; }

            const auto payloadLen = static_cast<uint32_t>(header[6]) | (static_cast<uint32_t>(header[7]) << 8) | (static_cast<uint32_t>(
                header[8]) << 16) | (static_cast<uint32_t>(header[9]) << 24);
            if (payloadLen > detail::TRANSFER_FRAME_LIMIT) { return false; }
            auto wireMemory = budget->reserve(detail::TransferBudget::Resource::MEMORY, ReplFrameHeader::SIZE + payloadLen);
            out.memoryReservation = budget->reserve(detail::TransferBudget::Resource::MEMORY, payloadLen);

            std::vector<uint8_t> wire(sizeof(header) + payloadLen);
            std::memcpy(wire.data(), header, sizeof(header));
            if (payloadLen > 0 && !read(wire.data() + sizeof(header), payloadLen)) { return false; }
            return decodeFrame(wire, out);
        }

        uint64_t readU64Le(const uint8_t* in) noexcept {
            uint64_t out = 0;
            for (size_t i = 0; i < 8; ++i) { out |= static_cast<uint64_t>(in[i]) << (i * 8); }
            return out;
        }

        struct MembershipState {
            uint64_t groupId = 0;
            uint64_t primaryNodeId = 0;
            uint64_t groupEpoch = 0;
        };

        void writeLe32(std::vector<uint8_t>& out, uint32_t value) {
            for (size_t i = 0; i < 4; ++i) { out.push_back(static_cast<uint8_t>(value >> (i * 8))); }
        }

        void writeLe64(std::vector<uint8_t>& out, uint64_t value) {
            for (size_t i = 0; i < 8; ++i) { out.push_back(static_cast<uint8_t>(value >> (i * 8))); }
        }

        void writeLe32At(std::vector<uint8_t>& out, size_t off, uint32_t value) {
            for (size_t i = 0; i < 4; ++i) { out[off + i] = static_cast<uint8_t>(value >> (i * 8)); }
        }

        uint32_t readLe32(std::span<const uint8_t> in, size_t off) {
            return static_cast<uint32_t>(in[off]) | (static_cast<uint32_t>(in[off + 1]) << 8) | (static_cast<uint32_t>(in[off + 2]) << 16) |
                (static_cast<uint32_t>(in[off + 3]) << 24);
        }

        uint64_t readLe64(std::span<const uint8_t> in, size_t off) {
            uint64_t out = 0;
            for (size_t i = 0; i < 8; ++i) { out |= static_cast<uint64_t>(in[off + i]) << (i * 8); }
            return out;
        }

        uint32_t crcWithZeroedField(std::vector<uint8_t> bytes, size_t crcOffset) {
            if (crcOffset + 4 > bytes.size()) { throw std::runtime_error("ReplicationClient: invalid CRC field"); }
            writeLe32At(bytes, crcOffset, 0);
            return cpu::CRC32C(reinterpret_cast<const std::byte*>(bytes.data()), bytes.size());
        }

        std::filesystem::path corruptBackupPath(const std::filesystem::path& path) {
            for (uint32_t i = 0; i < 10000; ++i) {
                auto candidate = path;
                candidate += i == 0 ? ".corrupt" : ".corrupt." + std::to_string(i);
                if (!std::filesystem::exists(candidate)) { return candidate; }
            }
            throw std::runtime_error("ReplicationClient: cannot allocate corrupt state backup path");
        }

        bool handleCorruptMembershipFile(const std::filesystem::path& path, CorruptClusterStateAction action, const std::exception& cause) {
            if (action == CorruptClusterStateAction::FAIL_STARTUP) {
                throw std::runtime_error(std::string{"ReplicationClient: "} + cause.what());
            }
            std::error_code ec;
            if (action == CorruptClusterStateAction::BACKUP_AND_RECREATE) {
                std::filesystem::rename(path, corruptBackupPath(path), ec);
                if (ec) { throw std::runtime_error("ReplicationClient: cannot back up corrupt membership state: " + ec.message()); }
                return true;
            }
            if (action == CorruptClusterStateAction::DELETE_AND_RECREATE) {
                std::filesystem::remove(path, ec);
                if (ec) { throw std::runtime_error("ReplicationClient: cannot delete corrupt membership state: " + ec.message()); }
                return true;
            }
            throw std::runtime_error("ReplicationClient: invalid corrupt state action");
        }

        void syncFile(const std::filesystem::path& path) {
            #ifdef _WIN32
            const auto fd = _wopen(path.c_str(), _O_RDWR | _O_BINARY);
            if (fd < 0) { throw std::runtime_error("ReplicationClient: cannot reopen temp membership state for sync"); }
            const auto rc = _commit(fd);
            const auto closeRc = _close(fd);
            if (rc != 0 || closeRc != 0) { throw std::runtime_error("ReplicationClient: temp membership state sync failed"); }
            #else
            const auto fd = ::open(path.c_str(), O_RDONLY); if (fd < 0) {
                throw std::runtime_error("ReplicationClient: cannot reopen temp membership state for sync");
            } const auto rc = ::fsync(fd); const auto closeRc = ::close(fd); if (rc != 0 || closeRc != 0) {
                throw std::runtime_error("ReplicationClient: temp membership state sync failed");
            }
            #endif
        }

        std::filesystem::path makeTempPath(const std::filesystem::path& path) {
            static std::atomic<uint64_t> sequence{0};
            const auto parent = path.parent_path();
            const auto stem = path.filename().string();
            #ifdef _WIN32
            const auto pid = static_cast<uint64_t>(::GetCurrentProcessId());
            #else
            const auto pid = static_cast<uint64_t>(::getpid());
            #endif
            for (uint32_t attempt = 0; attempt < 1024; ++attempt) {
                const auto suffix = ".tmp." + std::to_string(pid) + "." + std::to_string(sequence.fetch_add(1)) + "." + std::to_string(
                    attempt
                );
                auto candidate = parent / (stem + suffix);
                if (!std::filesystem::exists(candidate)) { return candidate; }
            }
            throw std::runtime_error("ReplicationClient: cannot allocate temp membership state name");
        }

        #ifndef _WIN32
        void syncParentDirectory(const std::filesystem::path& path) {
            const auto parent = path.parent_path().empty() ? std::filesystem::path{"."} : path.parent_path();
            int flags = O_RDONLY;
        #ifdef O_DIRECTORY
        flags|= O_DIRECTORY;
        #endif
        const auto fd = ::open(parent.c_str(), flags);if (fd<0) {
            throw std::runtime_error("ReplicationClient: cannot open membership parent directory for sync");
        } const auto rc = ::fsync(fd); const auto closeRc = ::close(fd);if (rc!= 0 || closeRc
!= 0) { throw std::runtime_error("ReplicationClient: membership parent directory sync failed"); }
        }
        #endif

        void replaceFileAtomically(const std::filesystem::path& tmp, const std::filesystem::path& path) {
            #ifdef _WIN32
            if (!::MoveFileExW(tmp.wstring().c_str(), path.wstring().c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
                throw std::runtime_error("ReplicationClient: atomic membership state replace failed");
            }
            #else
            std::filesystem::rename(tmp, path); syncParentDirectory(path);
            #endif
        }

        std::optional<MembershipState> loadMembership(const std::filesystem::path& path, CorruptClusterStateAction corruptAction) {
            if (path.empty() || !std::filesystem::exists(path)) { return std::nullopt; }
            try {
                std::ifstream in(path, std::ios::binary);
                if (!in) { throw std::runtime_error("cannot open cluster membership state"); }
                std::vector<uint8_t> bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
                constexpr size_t expectedSize = 5 + 8 + 8 + 8 + 4;
                constexpr size_t crcOffset = expectedSize - 4;
                if (bytes.size() != expectedSize) { throw std::runtime_error("invalid cluster membership state size"); }
                if (std::string_view{reinterpret_cast<const char*>(bytes.data()), 5} != "AKCG1") {
                    throw std::runtime_error("bad cluster membership state magic");
                }
                if (readLe32(bytes, crcOffset) != crcWithZeroedField(bytes, crcOffset)) {
                    throw std::runtime_error("cluster membership state CRC mismatch");
                }
                return MembershipState{
                    .groupId = readLe64(bytes, 5),
                    .primaryNodeId = readLe64(bytes, 13),
                    .groupEpoch = readLe64(bytes, 21),
                };
            }
            catch (const std::exception& ex) {
                (void)handleCorruptMembershipFile(path, corruptAction, ex);
                return std::nullopt;
            }
        }

        void saveMembership(const std::filesystem::path& path, MembershipState state) {
            if (path.empty()) { return; }
            if (path.has_parent_path()) { std::filesystem::create_directories(path.parent_path()); }
            std::vector<uint8_t> bytes;
            bytes.insert(bytes.end(), {'A', 'K', 'C', 'G', '1'});
            writeLe64(bytes, state.groupId);
            writeLe64(bytes, state.primaryNodeId);
            writeLe64(bytes, state.groupEpoch);
            const auto crcOffset = bytes.size();
            writeLe32(bytes, 0);
            writeLe32At(bytes, crcOffset, crcWithZeroedField(bytes, crcOffset));

            const auto tmpPath = makeTempPath(path);
            {
                std::ofstream out(tmpPath, std::ios::binary | std::ios::trunc);
                if (!out) { throw std::runtime_error("ReplicationClient: cannot create cluster membership state"); }
                out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
                out.flush();
                if (!out) { throw std::runtime_error("ReplicationClient: cluster membership state write failed"); }
            }
            syncFile(tmpPath);
            replaceFileAtomically(tmpPath, path);
        }
    } // namespace

    class ReplicationClient::Impl {
        public:
            Impl(
                std::string primaryHost,
                uint16_t primaryReplPort,
                uint64_t selfNodeId,
                std::function<uint64_t()> getLastSeq,
                AckPolicy ackPolicy,
                ClusterRuntimeOptions runtimeOptions,
                bool targetedEntries,
                std::shared_ptr<detail::TransferBudget> transferBudget,
                bool allowSequenceGaps
            )
                : primaryHost_{std::move(primaryHost)},
                  primaryReplPort_{primaryReplPort},
                  selfNodeId_{selfNodeId},
                  getLastSeq_{std::move(getLastSeq)},
                  ackPolicy_{ackPolicy},
                  runtimeOptions_{std::move(runtimeOptions)},
                  targetedEntries_{targetedEntries}, allowSequenceGaps_{allowSequenceGaps},
                  transferBudget_{std::move(transferBudget)} {
                if (runtimeOptions_.transportMode == TransportMode::SECURE) {
                    tls_ = std::make_unique<crypto::ClusterTlsContext>(runtimeOptions_.secure);
                }
                transferSession_->setScope(runtimeOptions_.clusterGroupId, selfNodeId_, runtimeOptions_.secure.expectedPrimaryNodeId);
            }

            ~Impl() { close(); }

            void setApplyCallback(ApplyCallback callback) {
                std::lock_guard lock{callbackMutex_};
                applyCallback_ = std::move(callback);
            }

            void setBlobCallbacks(BlobBeginCallback begin, BlobChunkCallback chunk, BlobEndCallback end) {
                std::lock_guard lock{callbackMutex_};
                blobBeginCallback_ = std::move(begin);
                blobChunkCallback_ = std::move(chunk);
                blobEndCallback_ = std::move(end);
            }

            void setForceDurableCallback(std::function<void()> callback) {
                std::lock_guard lock{callbackMutex_};
                forceDurableCallback_ = std::move(callback);
            }

            void setSnapshotCallbacks(
                SnapshotBeginCallback begin,
                SnapshotEntryBeginCallback beginEntry,
                SnapshotEntryChunkCallback chunk,
                SnapshotEntryEndCallback endEntry,
                SnapshotEndCallback end
            ) {
                std::lock_guard lock{callbackMutex_};
                snapshotBeginCallback_ = std::move(begin);
                snapshotEntryBeginCallback_ = std::move(beginEntry);
                snapshotEntryChunkCallback_ = std::move(chunk);
                snapshotEntryEndCallback_ = std::move(endEntry);
                snapshotEndCallback_ = std::move(end);
            }

            void start() {
                std::lock_guard lock{retryMutex_};
                if (running_.exchange(true)) { return; }
                receiveCancellation_.reset();
                worker_ = std::thread([this] { run(); });
            }

            void close() {
                {
                    std::lock_guard lock{retryMutex_};
                    running_ = false;
                    receiveCancellation_.cancel();
                    if (tls_) { tls_->cancel(); }
                }
                retryCv_.notify_all();
                transferSession_->cancel();
                {
                    std::lock_guard lock{socketMutex_};
                    // The worker owns the descriptor until it exits. Only
                    // interrupt it here, so reuse cannot race a second close.
                    shutdownSocket(socket_);
                }
                if (worker_.joinable()) { worker_.join(); }
                connected_ = false;
                failPendingRead();
                failPendingStripeControl();
            }

            bool connected() const noexcept { return connected_.load(std::memory_order_acquire) && !liveness_.expired(); }
            uint64_t lastSuccessfulContactAtUs() const noexcept { return lastSuccessfulContactAtUs_.load(std::memory_order_relaxed); }

            ReadResponse readKey(std::span<const uint8_t> key, uint64_t snapshotSeq, uint32_t timeoutMs, ReadKeySpace keySpace) {
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
                auto pending = std::make_shared<PendingRead>();
                uint64_t requestId;
                {
                    std::unique_lock lock{readMutex_};
                    if (!readCv_.wait_until(lock, deadline, [&] { return pendingReads_.size() < 64; }) ||
                        std::chrono::steady_clock::now() >= deadline) {
                        throw std::runtime_error("ReplicationClient: owner read admission timeout");
                    }
                    if (nextReadRequestId_ == UINT64_MAX) { throw std::runtime_error("ReplicationClient: read ids exhausted"); }
                    requestId = nextReadRequestId_++;
                    pendingReads_.emplace(requestId, pending);
                }
                const auto erase = [&] {
                    std::lock_guard lock{readMutex_}; pendingReads_.erase(requestId); readCv_.notify_all();
                };
                try {
                    const auto message = detail::readRequestMessage(requestId, snapshotSeq, key, transferBudget_, keySpace);
                    std::unique_lock socketLock{socketMutex_, std::defer_lock};
                    if (!socketLock.try_lock_until(deadline) || !connected() || socket_ == INVALID_SOCKET_HANDLE ||
                        !sendToUntil(socket_, activeSecure_, *message, deadline)) {
                        throw std::runtime_error("ReplicationClient: owner read send failed or timed out");
                    }
                } catch (...) { erase(); throw; }
                std::unique_lock lock{readMutex_};
                pending->cv.wait_until(lock, deadline, [&] { return pending->response.has_value() || pending->failed; });
                pendingReads_.erase(requestId); readCv_.notify_all();
                if (!pending->response) {
                    throw std::runtime_error(pending->failed ? "ReplicationClient: owner read connection closed" :
                        "ReplicationClient: owner read request timeout");
                }
                return std::move(*pending->response);
            }

            ForwardResponse forward(ForwardRequest request) {
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(request.timeoutMs);
                auto pending = std::make_shared<PendingForward>();
                {
                    std::lock_guard lock{forwardMutex_};
                    if (pendingForwards_.size() >= 64) { throw ClusterRoutingError(ClusterRoutingCode::FORWARD_UNAVAILABLE, {}, "Forward queue is full"); }
                    request.requestId = nextForwardId_++;
                    pendingForwards_.emplace(request.requestId, pending);
                }
                const auto erase = [&] { std::lock_guard lock{forwardMutex_}; pendingForwards_.erase(request.requestId); };
                try {
                    std::unique_lock socketLock{socketMutex_, std::defer_lock};
                    if (!socketLock.try_lock_until(deadline)) {
                        throw ClusterRoutingError(ClusterRoutingCode::FORWARD_UNAVAILABLE, {}, "Forward admission timed out before send");
                    }
                    if (!connected() || socket_ == INVALID_SOCKET_HANDLE) {
                        throw ClusterRoutingError(ClusterRoutingCode::FORWARD_UNAVAILABLE, {}, "Forward destination is disconnected");
                    }
                    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
                    if (remaining <= 0) { throw ClusterRoutingError(ClusterRoutingCode::FORWARD_UNAVAILABLE, {}, "Forward deadline expired before send"); }
                    request.timeoutMs = static_cast<uint32_t>(remaining);
                    auto wire = encodeForwardRequest(request);
                    if (wire.empty()) { throw ClusterRoutingError(ClusterRoutingCode::PAYLOAD_TOO_LARGE); }
                    const auto message = detail::messageFromWire(std::move(wire), transferBudget_);
                    if (!sendToUntil(socket_, activeSecure_, *message, deadline)) {
                        throw ClusterRoutingError(forwardMayMutate(request.operation) ? ClusterRoutingCode::OUTCOME_UNKNOWN : ClusterRoutingCode::FORWARD_UNAVAILABLE, {}, "Forward send failed; do not replay the mutation blindly");
                    }
                }
                catch (...) { erase(); throw; }
                std::unique_lock lock{forwardMutex_};
                pending->cv.wait_until(lock, deadline, [&] { return pending->response.has_value() || pending->failed; });
                pendingForwards_.erase(request.requestId);
                if (!pending->response) {
                    throw ClusterRoutingError(forwardMayMutate(request.operation) ? ClusterRoutingCode::OUTCOME_UNKNOWN : ClusterRoutingCode::FORWARD_UNAVAILABLE, {}, "Forward response lost or timed out; do not replay the mutation blindly");
                }
                return std::move(*pending->response);
            }

            StripeControlResponse stripeControl(StripeControlRequest request, uint32_t timeoutMs) {
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
                // Rollback controls share the server's single rollback worker.
                std::unique_lock rollbackAdmission{stripeRollbackAdmissionMutex_, std::defer_lock};
                if (request.action == StripeControlAction::ROLLBACK_WATERMARK || request.action == StripeControlAction::ROLLBACK_KEY ||
                    request.action == StripeControlAction::ROLLBACK_STREAM || request.action == StripeControlAction::ROLLBACK_APPLY) {
                    if (!rollbackAdmission.try_lock_until(deadline)) {
                        throw std::runtime_error("ReplicationClient: rollback control admission timeout");
                    }
                }
                auto pending = std::make_shared<PendingStripeControl>();
                {
                    std::unique_lock lock{stripeControlMutex_, std::defer_lock};
                    if (!lock.try_lock_until(deadline) || !stripeControlCv_.wait_until(lock, deadline,
                        [&] { return pendingStripeControls_.size() < 64; })) {
                        throw std::runtime_error("ReplicationClient: STRIPE control admission timeout");
                    }
                    if (nextStripeControlRequestId_ == 0) { throw std::runtime_error("ReplicationClient: STRIPE request ids exhausted"); }
                    request.requestId = nextStripeControlRequestId_++;
                    pendingStripeControls_.emplace(request.requestId, pending);
                }
                const auto erase = [&] {
                    std::lock_guard lock{stripeControlMutex_};
                    pendingStripeControls_.erase(request.requestId); stripeControlCv_.notify_all();
                };
                try {
                    const auto message = detail::messageFromWire(encodeStripeControlRequest(request), transferBudget_);
                    std::unique_lock socketLock{socketMutex_, std::defer_lock};
                    if (!socketLock.try_lock_until(deadline) || !connected() ||
                        socket_ == INVALID_SOCKET_HANDLE || !sendToUntil(socket_, activeSecure_, *message, deadline)) {
                        throw std::runtime_error("ReplicationClient: STRIPE control send timeout or disconnected");
                    }
                }
                catch (...) { erase(); throw; }
                std::unique_lock lock{stripeControlMutex_};
                pending->cv.wait_until(lock, deadline, [&] { return pending->response.has_value() || pending->failed; });
                pendingStripeControls_.erase(request.requestId); stripeControlCv_.notify_all();
                if (!pending->response) {
                    throw std::runtime_error(pending->failed ? "ReplicationClient: STRIPE control connection closed"
                        : "ReplicationClient: STRIPE control request timeout");
                }
                return std::move(*pending->response);
            }

        private:
            void completePendingRead(ReadResponse response) {
                std::lock_guard lock{readMutex_};
                const auto it = pendingReads_.find(response.requestId);
                if (it != pendingReads_.end()) {
                    it->second->response = std::move(response); it->second->cv.notify_one();
                }
            }

            void failPendingRead() {
                {
                    std::lock_guard lock{forwardMutex_};
                    for (auto& [id, pending] : pendingForwards_) { pending->failed = true; pending->cv.notify_all(); }
                }
                std::lock_guard lock{readMutex_};
                for (auto& [id, pending] : pendingReads_) { pending->failed = true; pending->cv.notify_one(); }
                pendingReads_.clear(); readCv_.notify_all();
            }

            void completePendingStripeControl(StripeControlResponse response) {
                std::lock_guard lock{stripeControlMutex_};
                const auto it = pendingStripeControls_.find(response.requestId);
                if (it != pendingStripeControls_.end()) {
                    it->second->response = std::move(response); it->second->cv.notify_all();
                }
            }

            void failPendingStripeControl() {
                std::lock_guard lock{stripeControlMutex_};
                for (const auto& [id, pending] : pendingStripeControls_) {
                    (void)id; pending->failed = true; pending->cv.notify_all();
                }
                pendingStripeControls_.clear(); stripeControlCv_.notify_all();
            }

            void waitRetry() {
                std::unique_lock lock{retryMutex_};
                retryCv_.wait_for(lock, std::chrono::milliseconds{200}, [this] { return !running_; });
            }

            void run() {
                while (running_) {
                    {
                        std::lock_guard lock{retryMutex_};
                        if (!running_) { break; }
                        receiveCancellation_.reset();
                        if (tls_) { tls_->resetCancellation(); }
                    }
                    SocketHandle socket = INVALID_SOCKET_HANDLE;
                    std::unique_ptr<crypto::SecureSession> secure;

                    socket = detail::connectWithDeadline(primaryHost_, primaryReplPort_,
                        std::chrono::steady_clock::now() + std::chrono::milliseconds{1000}, [this] { return !running_; });
                    if (socket == INVALID_SOCKET_HANDLE) {
                        waitRetry();
                        continue;
                    }

                    {
                        std::lock_guard lock{socketMutex_};
                        if (!running_) { closeSocket(socket); break; }
                        socket_ = socket;
                    }
                    setTimeouts(socket, 1000);
                    receiveDeadline_ = std::chrono::steady_clock::now() + std::chrono::milliseconds{1000};
                    transferSession_->reset();
                    liveness_.reset();

                    if (tls_) {
                        try {
                            secure = tls_->open(socket, receiveDeadline_, runtimeOptions_.secure.expectedPrimaryNodeId);
                            if (!secure) { throw std::runtime_error("ReplicationClient: Cluster TLS handshake failed"); }
                        }
                        catch (...) {
                            {
                                std::lock_guard lock{socketMutex_};
                                if (socket_ == socket) { socket_ = INVALID_SOCKET_HANDLE; }
                            }
                            closeSocket(socket);
                            waitRetry();
                            continue;
                        }
                    }

                    try {
                        if (handshake(socket, secure.get())) {
                            if (!secure && !clearReceiveTimeout(socket)) {
                                throw std::runtime_error("ReplicationClient: failed to clear handshake receive timeout");
                            }
                            {
                                std::lock_guard lock{socketMutex_};
                                if (socket_ == socket) { activeSecure_ = secure.get(); }
                            }
                            connected_ = true;
                            receiveDeadline_ = std::chrono::steady_clock::time_point::max();
                            lastSuccessfulContactAtUs_.store(contactNowUs(), std::memory_order_relaxed);
                            receiveLoop(socket, secure.get());
                        }
                    }
                    catch (...) {
                        // Framing/resource/apply failures abort this connection.
                        // No completion ACK is sent; reconnect uses durable progress.
                    }

                    connected_ = false;
                    transferSession_->cancel();
                    failPendingRead();
                    failPendingStripeControl();
                    {
                        std::lock_guard lock{socketMutex_};
                        if (socket_ == socket) {
                            activeSecure_ = nullptr;
                            socket_ = INVALID_SOCKET_HANDLE;
                        }
                    }
                    closeSocket(socket);

                    waitRetry();
                }
            }

            std::filesystem::path mirrorResyncPath() const {
                if (runtimeOptions_.clusterMembershipPath.empty()) { return {}; }
                auto path = runtimeOptions_.clusterMembershipPath;
                path += ".mirror-resync";
                return path;
            }

            void clearMirrorResync() {
                const auto path = mirrorResyncPath();
                if (path.empty()) { return; }
                if (std::filesystem::remove(path)) {
                    #ifndef _WIN32
                    syncParentDirectory(path);
                    #endif
                }
            }

            bool handshake(SocketHandle socket, crypto::SecureSession* secure) {
                const auto resyncPath = mirrorResyncPath();
                const auto resyncPending = !resyncPath.empty() && std::filesystem::exists(resyncPath);
                const ClientHello hello{
                    .nodeId = selfNodeId_,
                    .lastSeq = getLastSeq_ ? getLastSeq_() : 0,
                    .role = NodeRole::REPLICA,
                    .groupId = runtimeOptions_.clusterGroupId,
                    .groupEpoch = runtimeOptions_.clusterGroupEpoch,
                    .mirrorFencingMode = runtimeOptions_.mirrorFencing.mode,
                    .forceSnapshot = runtimeOptions_.mirrorFencing.mode != MirrorFencingMode::STATIC &&
                        ((runtimeOptions_.mirrorPromotion.enabled && !fencedSnapshotCompleted_.load()) || resyncPending),
                    .clusterId = runtimeOptions_.replicationClusterId,
                    .configFingerprint = runtimeOptions_.replicationConfigFingerprint,
                    .liveness = runtimeOptions_.replicationLiveness,
                };
                const auto wire = encodeClientHello(hello);
                if (!sendTo(socket, secure, wire.data(), wire.size())) { return false; }

                DecodedFrame frame;
                if (!recvFrameFrom(socket, secure, frame) || frame.type != ReplMsgType::SERVER_HELLO) { return false; }
                ServerHello serverHello;
                if (!decodeServerHello(frame.payload, serverHello) || serverHello.role != NodeRole::PRIMARY) { return false; }
                if (serverHello.liveness != runtimeOptions_.replicationLiveness) { return false; }
                if (serverHello.clusterId != runtimeOptions_.replicationClusterId ||
                    serverHello.configFingerprint != runtimeOptions_.replicationConfigFingerprint) { return false; }
                if (serverHello.mirrorFencingMode != runtimeOptions_.mirrorFencing.mode) { return false; }
                if (runtimeOptions_.clusterGroupId != 0 && serverHello.groupId != runtimeOptions_.clusterGroupId) { return false; }
                if (runtimeOptions_.clusterGroupEpoch != 0 && serverHello.groupEpoch != runtimeOptions_.clusterGroupEpoch) { return false; }
                if (runtimeOptions_.secure.expectedPrimaryNodeId != 0 && serverHello.nodeId != runtimeOptions_.secure.
                    expectedPrimaryNodeId) { return false; }
                if (secure != nullptr) {
                    const auto* expected = crypto::pinnedPeerKey(runtimeOptions_.secure, serverHello.nodeId);
                    if (!expected || secure->remotePublicKey() != *expected) { return false; }
                }
                const MembershipState incoming{
                    .groupId = serverHello.groupId,
                    .primaryNodeId = serverHello.nodeId,
                    .groupEpoch = serverHello.groupEpoch,
                };
                try {
                    if (const auto existing = loadMembership(runtimeOptions_.clusterMembershipPath, runtimeOptions_.corruptStateAction);
                        existing && !runtimeOptions_.resetClusterMembership && (existing->groupId != incoming.groupId || existing->
                            primaryNodeId != incoming.primaryNodeId || existing->groupEpoch != incoming.groupEpoch)) {
                        const auto authorizedMirrorSuccessor = existing->groupId == incoming.groupId &&
                            existing->primaryNodeId != incoming.primaryNodeId &&
                            existing->groupEpoch != UINT64_MAX &&
                            incoming.groupEpoch == existing->groupEpoch + 1 &&
                            runtimeOptions_.mirrorPromotion.enabled &&
                            runtimeOptions_.mirrorPromotion.previousPrimaryNodeId == existing->primaryNodeId &&
                            runtimeOptions_.mirrorPromotion.previousGroupEpoch == existing->groupEpoch &&
                            runtimeOptions_.secure.expectedPrimaryNodeId == incoming.primaryNodeId;
                        if (!authorizedMirrorSuccessor) { return false; }
                    }
                    if (resyncPending) {
                        const auto pending = loadMembership(resyncPath, CorruptClusterStateAction::FAIL_STARTUP);
                        if (!pending || pending->groupId != incoming.groupId ||
                            ((pending->primaryNodeId != incoming.primaryNodeId || pending->groupEpoch != incoming.groupEpoch) &&
                             (!runtimeOptions_.mirrorPromotion.enabled ||
                              pending->primaryNodeId != runtimeOptions_.mirrorPromotion.previousPrimaryNodeId ||
                              pending->groupEpoch != runtimeOptions_.mirrorPromotion.previousGroupEpoch))) { return false; }
                    }
                    // Publish intent before membership: a crash after the hello must
                    // not turn an equal-sequence divergent replica into a live one.
                    if (hello.forceSnapshot && (hello.lastSeq != 0 || serverHello.currentSeq != 0)) {
                        saveMembership(resyncPath, incoming);
                    }
                    saveMembership(runtimeOptions_.clusterMembershipPath, incoming);
                    if (hello.forceSnapshot && hello.lastSeq == 0 && serverHello.currentSeq == 0) {
                        clearMirrorResync(); fencedSnapshotCompleted_.store(true);
                    }
                }
                catch (...) { return false; }
                transferSession_->setScope(serverHello.groupId, selfNodeId_, serverHello.nodeId);
                if (hello.lastSeq != 0 && !hello.forceSnapshot && requiresDurableAck()) {
                    forceDurableForAck();
                    if (!sendAck(socket, secure, hello.lastSeq, AckStage::DURABLE)) { return false; }
                }
                return true;
            }

            bool sendTo(SocketHandle socket, crypto::SecureSession* secure, const detail::TransferMessage& message) {
                std::lock_guard messageLock{messageMutex_};
                try {
                    return detail::sendMessage(message, transferBudget_, transferSession_, [&](std::span<const uint8_t> wire) {
                        return sendFrame(socket, secure, wire);
                    });
                }
                catch (...) { return false; }
            }

            bool sendToUntil(SocketHandle socket, crypto::SecureSession* secure, const detail::TransferMessage& message,
                std::chrono::steady_clock::time_point deadline) {
                // The caller owns socketMutex_: shutdown cannot race descriptor
                // reuse or destruction of activeSecure_. A stalled frame/READY
                // wait closes the connection, since partial sends cannot be retried.
                bool attempted = false;
                bool success = false;
                try {
                    std::unique_lock messageLock{messageMutex_, std::defer_lock};
                    if (!messageLock.try_lock_until(deadline) || std::chrono::steady_clock::now() >= deadline) { return false; }
                    detail::ForwardDeadline sendDeadline{deadline, [this, socket, secure, session = transferSession_] {
                        connected_.store(false);
                        receiveCancellation_.cancel();
                        if (secure) { tls_->cancel(); }
                        shutdownSocket(socket);
                        session->cancel();
                    }};
                    success = detail::sendMessage(message, transferBudget_, transferSession_, [&](std::span<const uint8_t> wire) {
                        std::unique_lock sendLock{sendMutex_, std::defer_lock};
                        if (!sendLock.try_lock_until(deadline) || std::chrono::steady_clock::now() >= deadline) { return false; }
                        attempted = true;
                        if (!flushHeartbeatControls(socket, secure, deadline)) { return false; }
                        return secure ? secure->write(wire, deadline) :
                            sendAllUntil(socket, wire.data(), wire.size(), deadline);
                    });
                }
                catch (...) { success = false; }
                if (!success && attempted) {
                    connected_.store(false);
                    receiveCancellation_.cancel();
                    if (secure) { tls_->cancel(); }
                    shutdownSocket(socket);
                    transferSession_->cancel();
                }
                return success;
            }

            // Caller owns sendMutex_; controls can interleave with chunked
            // messages without disturbing frame ordering.
            bool flushHeartbeatControls(SocketHandle socket, crypto::SecureSession* secure,
                std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt) {
                if (!connected_.load(std::memory_order_acquire)) { return true; }
                const auto send = [&](ReplMsgType type, uint64_t nonce) {
                    const auto wire = encodeHeartbeat(type, nonce);
                    const auto memory = transferBudget_->reserve(detail::TransferBudget::Resource::MEMORY, wire.size());
                    return secure ? secure->write(wire, deadline ? *deadline : sendDeadline()) :
                        deadline ? sendAllUntil(socket, wire.data(), wire.size(), *deadline) : sendAll(socket, wire.data(), wire.size());
                };
                if (const auto nonce = liveness_.takePong(); nonce != 0 && !send(ReplMsgType::HEARTBEAT_PONG, nonce)) { return false; }
                if (const auto nonce = liveness_.beginProbe(); nonce != 0 && !send(ReplMsgType::HEARTBEAT_PING, nonce)) { return false; }
                return true;
            }

            detail::ConnectionDeadline sendDeadline() const {
                return receiveDeadline_ == detail::ConnectionDeadline::max()
                    ? std::chrono::steady_clock::now() + std::chrono::milliseconds{runtimeOptions_.replicationLiveness.peerTimeoutMs}
                    : receiveDeadline_;
            }

            bool sendFrame(SocketHandle socket, crypto::SecureSession* secure, std::span<const uint8_t> wire) {
                std::lock_guard lock{sendMutex_};
                try {
                    if (!flushHeartbeatControls(socket, secure)) { return false; }
                    return secure ? secure->write(wire, sendDeadline()) :
                           sendAll(socket, wire.data(), wire.size());
                }
                catch (...) { return false; }
            }

            bool sendTo(SocketHandle socket, crypto::SecureSession* secure, const uint8_t* data, size_t size) {
                try {
                    const auto message = detail::messageFromWire(std::vector<uint8_t>{data, data + size}, transferBudget_);
                    return sendTo(socket, secure, *message);
                }
                catch (...) { return false; }
            }

            bool recvFrameFrom(SocketHandle socket, crypto::SecureSession* secure, DecodedFrame& frame) {
                for (;;) {
                    const auto established = receiveDeadline_ == std::chrono::steady_clock::time_point::max();
                    const ReceiveContext context{running_, established ? liveness_.readDeadline() : receiveDeadline_, receiveCancellation_};
                    const auto ok = recvFrame(socket, secure, frame, transferBudget_, context);
                    if (!ok) { return false; }
                    if (frame.type == ReplMsgType::HEARTBEAT_PONG) {
                        uint64_t nonce;
                        if (!established || frame.flags != 0 || !decodeHeartbeat(frame.payload, nonce) || !liveness_.acknowledge(nonce)) { return false; }
                    }
                    if (frame.type == ReplMsgType::HEARTBEAT_PING) {
                        uint64_t nonce;
                        if (!established || frame.flags != 0 || !decodeHeartbeat(frame.payload, nonce) || !liveness_.receiveProbe(nonce)) { return false; }
                    }
                    liveness_.observeInbound();
                    if (established) { lastSuccessfulContactAtUs_.store(contactNowUs(), std::memory_order_relaxed); }
                    if (established) {
                        // Keep reverse-path activity visible during a long
                        // incoming transfer, even when Pongs queue behind it.
                        std::unique_lock sendLock{sendMutex_, std::try_to_lock};
                        if (sendLock.owns_lock() && !flushHeartbeatControls(socket, secure)) { return false; }
                    }
                    if (frame.type != ReplMsgType::HEARTBEAT_PING && frame.type != ReplMsgType::HEARTBEAT_PONG) { return true; }
                    frame = {};
                }
            }

            bool sendAck(SocketHandle socket, crypto::SecureSession* secure, uint64_t seq, AckStage stage) {
                if (ackPolicy_.mode == AckPolicyMode::NONE || ackPolicy_.stage != stage) { return true; }
                const auto ack = encodeAck(ReplAck{.seq = seq, .stage = stage});
                auto memory = transferBudget_->reserve(detail::TransferBudget::Resource::MEMORY, ack.size());
                return sendFrame(socket, secure, ack);
            }

            bool requiresDurableAck() const noexcept {
                return ackPolicy_.mode != AckPolicyMode::NONE && ackPolicy_.stage == AckStage::DURABLE;
            }

            void forceDurableForAck() {
                std::function<void()> callback;
                {
                    std::lock_guard lock{callbackMutex_};
                    callback = forceDurableCallback_;
                }
                if (!callback) { throw std::runtime_error("ReplicationClient: DURABLE acknowledgement requires a durability callback"); }
                callback();
            }

            void receiveLoop(SocketHandle socket, crypto::SecureSession* secure) {
                uint64_t expectedSeq = getLastSeq_ ? getLastSeq_() + 1 : 1;
                bool receivingSnapshot = false;
                uint64_t snapshotSeq = 0;
                uint64_t snapshotEntryCount = 0;
                while (running_) {
                    const auto message = detail::receiveMessage(transferBudget_, transferSession_,
                        [&](DecodedFrame& part) { return recvFrameFrom(socket, secure, part); },
                        [&](std::span<const uint8_t> wire) { return sendFrame(socket, secure, wire); });
                    if (!message) { return; }
                    const auto& frame = *message;
                    lastSuccessfulContactAtUs_.store(contactNowUs(), std::memory_order_relaxed);

                    if (frame.type == ReplMsgType::ENTRY) {
                        detail::EntryView entry;
                        if (!detail::entryView(frame.payload, entry)) { return; }
                        if (receivingSnapshot) { return; }
                        if (!targetedEntries_ && entry.seq < expectedSeq) {
                            if (requiresDurableAck()) { forceDurableForAck(); }
                            if (!sendAck(socket, secure, entry.seq, ackPolicy_.stage)) { return; }
                            continue;
                        }
                        if (!targetedEntries_ && !allowSequenceGaps_ && entry.seq != expectedSeq) { return; }
                        ApplyCallback applyCallback;
                        {
                            std::lock_guard lock{callbackMutex_};
                            applyCallback = applyCallback_;
                        }
                        if (!sendAck(socket, secure, entry.seq, AckStage::RECEIVED)) { return; }
                        if (applyCallback) {
                            applyCallback(entry.seq, entry.op, entry.key, entry.value, entry.recordFlags, entry.sourceNodeId);
                        }
                        if (!targetedEntries_) {
                            if (entry.seq == UINT64_MAX) { return; }
                            expectedSeq = entry.seq + 1;
                        }
                        if (!sendAck(socket, secure, entry.seq, AckStage::APPLIED)) { return; }
                        if (requiresDurableAck()) {
                            forceDurableForAck();
                            if (!sendAck(socket, secure, entry.seq, AckStage::DURABLE)) { return; }
                        }
                    }
                    else if (frame.type == ReplMsgType::BLOB_PUT) {
                        if (frame.payload.size() < 24) { return; }
                        const auto blobSeq = readU64Le(frame.payload.data());
                        const auto blobId = readU64Le(frame.payload.data() + 8);
                        const auto size = readU64Le(frame.payload.data() + 16);
                        if (size != frame.payload.size() - 24) { return; }
                        const auto content = frame.payload.subspan(24);
                        BlobBeginCallback beginCallback;
                        BlobChunkCallback chunkCallback;
                        BlobEndCallback endCallback;
                        {
                            std::lock_guard lock{callbackMutex_};
                            beginCallback = blobBeginCallback_;
                            chunkCallback = blobChunkCallback_;
                            endCallback = blobEndCallback_;
                        }
                        if (beginCallback && chunkCallback && endCallback) {
                            const auto contentCrc32c = cpu::CRC32C(
                                reinterpret_cast<const std::byte*>(content.data()),
                                content.size()
                            );
                            beginCallback(blobSeq, blobId, content.size(), contentCrc32c);
                            for (size_t offset = 0; offset < content.size();) {
                                const auto count = std::min<size_t>(runtimeOptions_.transfer.chunkBytes, content.size() - offset);
                                chunkCallback(blobSeq, blobId, offset, content.subspan(offset, count));
                                offset += count;
                            }
                            endCallback(blobSeq, blobId);
                        }
                    }
                    else if (frame.type == ReplMsgType::SNAPSHOT_BEGIN) {
                        ReplSnapshotBegin begin;
                        if (receivingSnapshot || !decodeSnapshotBegin(frame.payload, begin)) { return; }
                        SnapshotBeginCallback callback;
                        {
                            std::lock_guard lock{callbackMutex_};
                            callback = snapshotBeginCallback_;
                        }
                        if (!callback) { return; }
                        callback(begin.snapshotSeq, begin.entryCount);
                        receivingSnapshot = true;
                        snapshotSeq = begin.snapshotSeq;
                        snapshotEntryCount = 0;
                    }
                    else if (frame.type == ReplMsgType::SNAPSHOT_ENTRY) {
                        detail::EntryView entry;
                        if (!receivingSnapshot || !detail::snapshotView(frame.payload, entry.key, entry.value)) { return; }
                        SnapshotEntryBeginCallback beginCallback;
                        SnapshotEntryChunkCallback chunkCallback;
                        SnapshotEntryEndCallback endCallback;
                        {
                            std::lock_guard lock{callbackMutex_};
                            beginCallback = snapshotEntryBeginCallback_;
                            chunkCallback = snapshotEntryChunkCallback_;
                            endCallback = snapshotEntryEndCallback_;
                        }
                        if (!beginCallback || !chunkCallback || !endCallback) { return; }
                        const auto valueCrc32c = cpu::CRC32C(
                            reinterpret_cast<const std::byte*>(entry.value.data()),
                            entry.value.size()
                        );
                        beginCallback(entry.key, entry.value.size(), valueCrc32c);
                        for (size_t offset = 0; offset < entry.value.size();) {
                            const auto count = std::min<size_t>(runtimeOptions_.transfer.chunkBytes, entry.value.size() - offset);
                            chunkCallback(offset, entry.value.subspan(offset, count));
                            offset += count;
                        }
                        endCallback();
                        if (snapshotEntryCount == UINT64_MAX) { return; }
                        ++snapshotEntryCount;
                    }
                    else if (frame.type == ReplMsgType::SNAPSHOT_END) {
                        uint64_t endSeq = 0;
                        if (!receivingSnapshot || !decodeSnapshotEnd(frame.payload, endSeq) || endSeq != snapshotSeq) { return; }
                        SnapshotEndCallback callback;
                        std::function<void()> forceDurable;
                        {
                            std::lock_guard lock{callbackMutex_};
                            callback = snapshotEndCallback_;
                            forceDurable = forceDurableCallback_;
                        }
                        if (!callback) { return; }
                        callback(endSeq, snapshotEntryCount);
                        if (runtimeOptions_.mirrorFencing.mode != MirrorFencingMode::STATIC) {
                            if (!forceDurable) { throw std::runtime_error("ReplicationClient: fenced snapshot requires durability confirmation"); }
                            forceDurable();
                            clearMirrorResync();
                        }
                        fencedSnapshotCompleted_.store(true);
                        if (requiresDurableAck()) {
                            forceDurableForAck();
                        }
                        if (!sendAck(socket, secure, endSeq, ackPolicy_.stage)) { return; }
                        receivingSnapshot = false;
                        expectedSeq = endSeq + 1;
                    }
                    else if (frame.type == ReplMsgType::RESYNC_REQUIRED) { return; }
                    else if (frame.type == ReplMsgType::READ_RESPONSE) {
                        ReadResponse response;
                        if (!decodeReadResponse(frame.payload, response)) { return; }
                        completePendingRead(std::move(response));
                    }
                    else if (frame.type == ReplMsgType::FORWARD_RESPONSE) {
                        ForwardResponse response;
                        auto reservation = transferBudget_->reserve(detail::TransferBudget::Resource::MEMORY, frame.payload.size());
                        if (!decodeForwardResponse(frame.payload, response)) { return; }
                        response.memoryReservation = std::move(reservation);
                        std::lock_guard lock{forwardMutex_};
                        const auto it = pendingForwards_.find(response.requestId);
                        if (it != pendingForwards_.end()) {
                            it->second->response = std::move(response);
                            it->second->cv.notify_all();
                        }
                    }
                    else if (frame.type == ReplMsgType::STRIPE_CONTROL_RESPONSE) {
                        StripeControlResponse response;
                        if (!decodeStripeControlResponse(frame.payload, response)) { return; }
                        completePendingStripeControl(response);
                    }
                    else { return; }
                }
            }

            std::string primaryHost_;
            struct PendingForward {
                std::condition_variable cv;
                std::optional<ForwardResponse> response;
                bool failed = false;
            };
            std::mutex forwardMutex_;
            uint64_t nextForwardId_ = 1;
            std::unordered_map<uint64_t, std::shared_ptr<PendingForward>> pendingForwards_;
            uint16_t primaryReplPort_;
            uint64_t selfNodeId_;
            std::function<uint64_t()> getLastSeq_;
            AckPolicy ackPolicy_;
            ClusterRuntimeOptions runtimeOptions_;
            std::unique_ptr<crypto::ClusterTlsContext> tls_;

            std::atomic<bool> running_{false};
            std::atomic<bool> connected_{false};
            std::atomic<bool> fencedSnapshotCompleted_{false};
            std::atomic<uint64_t> lastSuccessfulContactAtUs_{0};
            std::thread worker_;
            std::mutex retryMutex_;
            std::condition_variable retryCv_;
            std::chrono::steady_clock::time_point receiveDeadline_ = std::chrono::steady_clock::time_point::max();
            detail::CancellableSocketReader receiveCancellation_;
            detail::PeerLiveness liveness_{runtimeOptions_.replicationLiveness};

            mutable std::timed_mutex socketMutex_;
            const bool targetedEntries_;
            const bool allowSequenceGaps_;
            std::shared_ptr<detail::TransferBudget> transferBudget_;
            SocketHandle socket_ = INVALID_SOCKET_HANDLE;
            crypto::SecureSession* activeSecure_ = nullptr;
            std::timed_mutex messageMutex_;
            std::timed_mutex sendMutex_;
            std::shared_ptr<detail::TransferSession> transferSession_ = std::make_shared<detail::TransferSession>();

            struct PendingRead {
                std::condition_variable cv;
                std::optional<ReadResponse> response;
                bool failed = false;
            };
            std::mutex readMutex_;
            std::condition_variable readCv_;
            uint64_t nextReadRequestId_ = 1;
            std::unordered_map<uint64_t, std::shared_ptr<PendingRead>> pendingReads_;

            struct PendingStripeControl {
                std::condition_variable_any cv;
                std::optional<StripeControlResponse> response;
                bool failed = false;
            };
            mutable std::timed_mutex stripeControlMutex_;
            std::timed_mutex stripeRollbackAdmissionMutex_;
            std::condition_variable_any stripeControlCv_;
            uint64_t nextStripeControlRequestId_ = 1;
            std::unordered_map<uint64_t, std::shared_ptr<PendingStripeControl>> pendingStripeControls_;

            mutable std::mutex callbackMutex_;
            ApplyCallback applyCallback_;
            BlobBeginCallback blobBeginCallback_;
            BlobChunkCallback blobChunkCallback_;
            BlobEndCallback blobEndCallback_;
            std::function<void()> forceDurableCallback_;
            SnapshotBeginCallback snapshotBeginCallback_;
            SnapshotEntryBeginCallback snapshotEntryBeginCallback_;
            SnapshotEntryChunkCallback snapshotEntryChunkCallback_;
            SnapshotEntryEndCallback snapshotEntryEndCallback_;
            SnapshotEndCallback snapshotEndCallback_;
    };

    std::unique_ptr<ReplicationClient> ReplicationClient::create(
        std::string primaryHost,
        uint16_t primaryReplPort,
        uint64_t selfNodeId,
        std::function<uint64_t()> getLastSeq,
        AckPolicy ackPolicy,
        ClusterRuntimeOptions runtimeOptions,
        bool targetedEntries,
        std::shared_ptr<detail::TransferBudget> transferBudget
    ) {
        return create(
            std::move(primaryHost), primaryReplPort, selfNodeId, std::move(getLastSeq), ackPolicy,
            std::move(runtimeOptions), targetedEntries, std::move(transferBudget), false
        );
    }

    std::unique_ptr<ReplicationClient> ReplicationClient::create(
        std::string primaryHost,
        uint16_t primaryReplPort,
        uint64_t selfNodeId,
        std::function<uint64_t()> getLastSeq,
        AckPolicy ackPolicy,
        ClusterRuntimeOptions runtimeOptions,
        bool targetedEntries,
        std::shared_ptr<detail::TransferBudget> transferBudget,
        bool allowSequenceGaps
    ) {
        if (primaryHost.empty() || primaryReplPort == 0 || selfNodeId == 0) {
            throw std::invalid_argument("ReplicationClient: host, nonzero port and node id are required");
        }
        if (!transferBudget) { transferBudget = std::make_shared<detail::TransferBudget>(runtimeOptions.transfer); }
        runtimeOptions.replicationLiveness.validate();
        runtimeOptions.secure.validatePins();
        if (runtimeOptions.transportMode == TransportMode::SECURE) {
            const auto primaryId = runtimeOptions.secure.expectedPrimaryNodeId != 0
                ? runtimeOptions.secure.expectedPrimaryNodeId : runtimeOptions.primaryNodeId;
            if (primaryId == 0) { throw std::invalid_argument("ReplicationClient: SECURE requires an expected primary node id"); }
            runtimeOptions.secure.validatePins(std::span<const uint64_t>{&primaryId, 1});
            runtimeOptions.secure.expectedPrimaryNodeId = primaryId;
        }
        return std::unique_ptr<ReplicationClient>(
            new ReplicationClient(
                std::make_unique<Impl>(
                    std::move(primaryHost),
                    primaryReplPort,
                    selfNodeId,
                    std::move(getLastSeq),
                    ackPolicy,
                    std::move(runtimeOptions),
                    targetedEntries,
                    std::move(transferBudget),
                    allowSequenceGaps
                )
            )
        );
    }

    ReplicationClient::ReplicationClient(std::unique_ptr<Impl> impl) : impl_{std::move(impl)} {}

    ReplicationClient::~ReplicationClient() = default;

    void ReplicationClient::setApplyCallback(ApplyCallback callback) { impl_->setApplyCallback(std::move(callback)); }

    void ReplicationClient::setBlobCallbacks(BlobBeginCallback begin, BlobChunkCallback chunk, BlobEndCallback end) {
        impl_->setBlobCallbacks(std::move(begin), std::move(chunk), std::move(end));
    }

    void ReplicationClient::setForceDurableCallback(std::function<void()> callback) { impl_->setForceDurableCallback(std::move(callback)); }

    void ReplicationClient::setSnapshotCallbacks(
        SnapshotBeginCallback begin,
        SnapshotEntryBeginCallback beginEntry,
        SnapshotEntryChunkCallback chunk,
        SnapshotEntryEndCallback endEntry,
        SnapshotEndCallback end
    ) { impl_->setSnapshotCallbacks(std::move(begin), std::move(beginEntry), std::move(chunk), std::move(endEntry), std::move(end)); }

    void ReplicationClient::start() { impl_->start(); }

    void ReplicationClient::close() { impl_->close(); }

    bool ReplicationClient::connected() const noexcept { return impl_->connected(); }

    uint64_t ReplicationClient::lastSuccessfulContactAtUs() const noexcept { return impl_->lastSuccessfulContactAtUs(); }

    ReadResponse ReplicationClient::readKey(std::span<const uint8_t> key, uint64_t snapshotSeq, uint32_t timeoutMs, ReadKeySpace keySpace) {
        return impl_->readKey(key, snapshotSeq, timeoutMs, keySpace);
    }

    StripeControlResponse ReplicationClient::stripeControl(StripeControlRequest request, uint32_t timeoutMs) {
        return impl_->stripeControl(std::move(request), timeoutMs);
    }
    ForwardResponse ReplicationClient::forward(ForwardRequest request) { return impl_->forward(std::move(request)); }
} // namespace akkaradb::engine::cluster
