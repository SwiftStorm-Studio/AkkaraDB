/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the License.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 *
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

// akkserver/src/tcp/TcpApiConnection.cpp
#include "akk/engine/detail/ProtocolBulkWriter.hpp"
#include "akk/engine/server/tcp/detail/TcpApiConnection.hpp"

#include "akk/engine/server/tcp/detail/TcpApiFrameReader.hpp"
#include "akk/engine/server/tcp/detail/TcpApiPayloadCodec.hpp"
#include "akk/engine/server/ApiFraming.hpp"
#include "akk/engine/server/detail/ApiRollback.hpp"
#include "akk/engine/detail/ApiTransactions.hpp"
#include "akk/engine/server/detail/StandaloneStats.hpp"
#include "akk/engine/server/detail/ScanResponse.hpp"

#include <algorithm>
#include <cstring>
#include <span>
#include <vector>

namespace akkaradb::engine::server::tcp {
    namespace {
        constexpr uint32_t kDefaultMaxBatchItems = 4096u;
    }

    ConnectionHandler::ConnectionHandler(AkkEngine& engine, const AkkEngineOptions::ApiOptions& options, ConnectionCounters counters)
        : engine_{engine}, options_{options}, counters_{counters} {}

    uint32_t ConnectionHandler::maxBatchItems() const noexcept {
        return options_.tcpMaxBatchItems == 0 ? kDefaultMaxBatchItems : options_.tcpMaxBatchItems;
    }

    void ConnectionHandler::handle(detail::Connection& connection, const std::atomic<bool>& running) {
        BufferedInput reader;
        std::vector<uint8_t> outputBuffer;
        std::vector<uint8_t> responseBuffer;
        std::vector<uint8_t> writeBuffer;
        std::vector<ApiBatchPutItem> batchPutItems;
        std::vector<akkaradb::engine::detail::BulkPutEntry> enginePutItems;
        std::vector<std::span<const uint8_t>> batchGetKeys;
        std::vector<AkkEngine::BatchGetResult> engineGetResults;
        std::vector<ApiBatchGetResult> wireGetResults;

        const auto flushPending = [&]() -> bool {
            if (writeBuffer.empty()) { return true; }
            const size_t bytes = writeBuffer.size();
            if (!connection.sendAll(writeBuffer.data(), writeBuffer.size())) {
                counters_.backpressureDisconnectsTotal.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            counters_.bytesSentTotal.fetch_add(bytes, std::memory_order_relaxed);
            writeBuffer.clear();
            return true;
        };

        const auto appendResponse = [&](const std::vector<uint8_t>& response) -> bool {
            if (response.empty()) { return true; }

            const uint64_t maxPending = options_.tcpMaxPendingResponseBytes;
            if (maxPending > 0 && !writeBuffer.empty() && writeBuffer.size() + response.size() > maxPending) {
                counters_.backpressureFlushesTotal.fetch_add(1, std::memory_order_relaxed);
                if (!flushPending()) { return false; }
            }

            counters_.responsesTotal.fetch_add(1, std::memory_order_relaxed);
            if (maxPending > 0 && response.size() > maxPending) {
                if (!connection.sendAll(response.data(), response.size())) {
                    counters_.backpressureDisconnectsTotal.fetch_add(1, std::memory_order_relaxed);
                    return false;
                }
                counters_.bytesSentTotal.fetch_add(response.size(), std::memory_order_relaxed);
                return true;
            }

            writeBuffer.insert(writeBuffer.end(), response.begin(), response.end());
            if (maxPending > 0 && writeBuffer.size() >= maxPending) {
                counters_.backpressureFlushesTotal.fetch_add(1, std::memory_order_relaxed);
                return flushPending();
            }
            return true;
        };

        const auto sendResponsePayload = [&](ApiStatus status, uint32_t requestId, std::span<const uint8_t> payload) -> bool {
            encodeResponse(status, requestId, payload, responseBuffer);
            return appendResponse(responseBuffer);
        };

        const auto processFrame = [&](RequestFrame frame, bool& containsScan) -> bool {
            counters_.requestsTotal.fetch_add(1, std::memory_order_relaxed);
            counters_.bytesReceivedTotal.fetch_add(frame.wireSize, std::memory_order_relaxed);
            responseBuffer.clear();

            if (frame.receivedCrc != crc32c(frame.key, frame.value)) {
                counters_.crcErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                encodeError(frame.header.requestId, responseBuffer);
                return false;
            }

            try {
                using server::detail::ApiEngineAccess;
                using server::detail::ApiTransactions;
                const auto invalid = [&]() {
                    counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                    encodeError(frame.header.requestId, responseBuffer);
                    return false;
                };
                auto op = frame.header.opcode;
                ApiTransactions::Lease transaction = [&]() -> ApiTransactions::Lease {
                    if (op != ApiOp::TX_EXEC) { return {}; }
                    constexpr auto idSize = ApiTransactions::Id{}.size();
                    if (frame.value.size() <= idSize) { throw std::invalid_argument("missing transaction ID or operation"); }
                    const auto id = frame.value.first(idSize);
                    op = static_cast<ApiOp>(frame.value[idSize]);
                    switch (op) {
                        case ApiOp::GET: case ApiOp::PUT: case ApiOp::REMOVE: case ApiOp::EXISTS:
                        case ApiOp::BATCH_GET: case ApiOp::COUNT: case ApiOp::SCAN: case ApiOp::SCAN_STREAM:
                            break;
                        default: throw std::invalid_argument("unsupported transaction operation");
                    }
                    frame.value = frame.value.subspan(idSize + 1);
                    return ApiEngineAccess::transactions(engine_).acquire(id);
                }();
                switch (op) {
                    case ApiOp::TX_BEGIN: {
                        if (!frame.key.empty() || frame.value.size() > 1 ||
                            (!frame.value.empty() && frame.value.front() > 1)) { return invalid(); }
                        const auto isolation = frame.value.empty() ? TransactionIsolation::SERIALIZABLE :
                            static_cast<TransactionIsolation>(frame.value.front());
                        const auto id = ApiEngineAccess::begin(engine_, {isolation});
                        encodeResponse(ApiStatus::OK, frame.header.requestId, id, responseBuffer);
                        break;
                    }
                    case ApiOp::TX_COMMIT: case ApiOp::TX_ROLLBACK: case ApiOp::TX_ACTIVE: {
                        if (!frame.key.empty()) { return invalid(); }
                        auto session = ApiEngineAccess::transactions(engine_).acquire(frame.value);
                        if (op == ApiOp::TX_COMMIT) { session->end(); }
                        if (op == ApiOp::TX_ROLLBACK) { session->rollback(); }
                        if (op == ApiOp::TX_ACTIVE) {
                            encodeBoolPayload(true, outputBuffer);
                            encodeResponse(ApiStatus::OK, frame.header.requestId, outputBuffer, responseBuffer);
                        }
                        else { encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer); }
                        break;
                    }
                    case ApiOp::PUT_HINTED: case ApiOp::REMOVE_HINTED: {
                        uint64_t fp64 = 0, miniKey = 0;
                        const size_t prefixSize = sizeof(fp64) + sizeof(miniKey);
                        if (frame.value.size() < prefixSize || (op == ApiOp::REMOVE_HINTED && frame.value.size() != prefixSize)) {
                            return invalid();
                        }
                        std::memcpy(&fp64, frame.value.data(), sizeof(fp64));
                        std::memcpy(&miniKey, frame.value.data() + sizeof(fp64), sizeof(miniKey));
                        if (op == ApiOp::PUT_HINTED) { engine_.putHinted(frame.key, frame.value.subspan(prefixSize), fp64, miniKey); }
                        else { engine_.removeHinted(frame.key, fp64, miniKey); }
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    }
                    case ApiOp::PUT:
                        if (transaction) { transaction->put(frame.key, frame.value); }
                        else { engine_.put(frame.key, frame.value); }
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    case ApiOp::GET: {
                        outputBuffer.clear();
                        bool found = false;
                        if (transaction) {
                            if (auto value = transaction->get(frame.key)) { outputBuffer = std::move(*value); found = true; }
                        }
                        else { found = engine_.getInto(frame.key, outputBuffer); }
                        if (found) {
                            encodeResponse(
                                ApiStatus::OK,
                                frame.header.requestId,
                                std::span<const uint8_t>{outputBuffer.data(), outputBuffer.size()},
                                responseBuffer
                            );
                        }
                        else { encodeResponse(ApiStatus::NOT_FOUND, frame.header.requestId, {}, responseBuffer); }
                        break;
                    }
                    case ApiOp::REMOVE:
                        if (transaction) { transaction->remove(frame.key); }
                        else { engine_.remove(frame.key); }
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    case ApiOp::GET_AT: {
                        uint64_t seq = 0;
                        if (!readU64(frame.value, seq)) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }
                        auto historicalValue = engine_.getAt(frame.key, seq);
                        if (historicalValue) {
                            encodeResponse(
                                ApiStatus::OK,
                                frame.header.requestId,
                                std::span<const uint8_t>{historicalValue->data(), historicalValue->size()},
                                responseBuffer
                            );
                        }
                        else { encodeResponse(ApiStatus::NOT_FOUND, frame.header.requestId, {}, responseBuffer); }
                        break;
                    }
                    case ApiOp::BATCH_PUT: {
                        uint32_t count = 0;
                        const uint32_t maxBatch = maxBatchItems();
                        if (frame.header.keyLen != 0 || !readBatchCount(frame.value, count) || count > maxBatch || !decodeBatchPut(
                            frame.value,
                            maxBatch,
                            batchPutItems
                        )) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }

                        enginePutItems.clear();
                        enginePutItems.reserve(batchPutItems.size());
                        for (const ApiBatchPutItem& item : batchPutItems) { enginePutItems.push_back({item.key, item.value}); }
                        akkaradb::engine::detail::ProtocolBulkWriter::put(engine_, std::span<const akkaradb::engine::detail::BulkPutEntry>{enginePutItems.data(), enginePutItems.size()});
                        counters_.batchPutItemsTotal.fetch_add(batchPutItems.size(), std::memory_order_relaxed);
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    }
                    case ApiOp::BATCH_GET: {
                        uint32_t count = 0;
                        const uint32_t maxBatch = maxBatchItems();
                        if (frame.header.keyLen != 0 || !readBatchCount(frame.value, count) || count > maxBatch || !decodeBatchGet(
                            frame.value,
                            maxBatch,
                            batchGetKeys
                        )) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }

                        engineGetResults = transaction ? transaction->getBatch(batchGetKeys) : engine_.getBatch(batchGetKeys);
                        wireGetResults.clear();
                        wireGetResults.reserve(engineGetResults.size());
                        for (const auto& result : engineGetResults) {
                            wireGetResults.push_back(
                                ApiBatchGetResult{
                                    result.found ? ApiStatus::OK : ApiStatus::NOT_FOUND,
                                    {result.value.data(), result.value.size()}
                                }
                            );
                        }
                        counters_.batchGetItemsTotal.fetch_add(batchGetKeys.size(), std::memory_order_relaxed);
                        encodeBatchGetResponse(frame.header.requestId, {wireGetResults.data(), wireGetResults.size()}, responseBuffer);
                        break;
                    }
                    case ApiOp::PING: {
                        static constexpr std::string_view pong = "pong";
                        encodeResponse(
                            ApiStatus::OK,
                            frame.header.requestId,
                            {reinterpret_cast<const uint8_t*>(pong.data()), pong.size()},
                            responseBuffer
                        );
                        break;
                    }
                    case ApiOp::EXISTS: encodeBoolPayload(transaction ? transaction->exists(frame.key) : engine_.exists(frame.key), outputBuffer);
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()}, responseBuffer);
                        break;
                    case ApiOp::COUNT: encodeU64Payload(static_cast<uint64_t>(
                            transaction ? transaction->count(frame.key, frame.value) : engine_.count(frame.key, frame.value)), outputBuffer);
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()}, responseBuffer);
                        break;
                    case ApiOp::SCAN: {
                        uint32_t limit = 0;
                        std::span<const uint8_t> endKey;
                        if (!readScanPayload(frame.value, limit, endKey)) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }

                        core::BufferArena arena;
                        auto records = transaction ? transaction->scan(arena, frame.key, endKey) : engine_.scan(arena, frame.key, endKey);
                        containsScan = true;
                        std::vector<uint8_t> scanResponse;
                        server::detail::encodeScanResponse(records, limit, scanResponse);
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {scanResponse.data(), scanResponse.size()}, responseBuffer);
                        break;
                    }
                    case ApiOp::HISTORY: {
                        encodeHistoryPayload(engine_.history(frame.key), outputBuffer, options_.tcpMaxPendingResponseBytes);
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()}, responseBuffer);
                        break;
                    }
                    case ApiOp::SCAN_STREAM: {
                        uint32_t limit = 0;
                        std::span<const uint8_t> endKey;
                        if (!readScanPayload(frame.value, limit, endKey)) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }

                        core::BufferArena arena;
                        uint32_t emitted = 0;
                        bool truncated = false;
                        auto records = transaction ? transaction->scan(arena, frame.key, endKey) : engine_.scan(arena, frame.key, endKey);
                        for (const auto& record : records) {
                            if (limit != 0 && emitted >= limit) {
                                truncated = true;
                                break;
                            }
                            encodeScanStreamPayload(record, outputBuffer);
                            if (!sendResponsePayload(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()})) {
                                responseBuffer.clear();
                                return false;
                            }
                            ++emitted;
                        }

                        encodeStreamEndPayload(emitted, truncated, outputBuffer);
                        if (!sendResponsePayload(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()})) {
                            responseBuffer.clear();
                            return false;
                        }
                        responseBuffer.clear();
                        break;
                    }
                    case ApiOp::HISTORY_STREAM: {
                        uint32_t limit = 0;
                        if (!readOptionalLimit(frame.value, limit)) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }

                        uint32_t emitted = 0;
                        bool truncated = false;
                        for (const auto& entry : engine_.history(frame.key)) {
                            if (limit != 0 && emitted >= limit) {
                                truncated = true;
                                break;
                            }
                            encodeHistoryStreamPayload(entry, outputBuffer);
                            if (!sendResponsePayload(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()})) {
                                responseBuffer.clear();
                                return false;
                            }
                            ++emitted;
                        }

                        encodeStreamEndPayload(emitted, truncated, outputBuffer);
                        if (!sendResponsePayload(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()})) {
                            responseBuffer.clear();
                            return false;
                        }
                        responseBuffer.clear();
                        break;
                    }
                    case ApiOp::ROLLBACK_TO: case ApiOp::ROLLBACK_KEY: {
                        uint64_t targetSeq = 0;
                        const bool detailed = frame.value.size() == sizeof(targetSeq) + 2;
                        if (!detailed && frame.value.size() != sizeof(targetSeq)) { return invalid(); }
                        std::memcpy(&targetSeq, frame.value.data(), sizeof(targetSeq));
                        const auto options = detailed ? server::detail::parseRollbackOptions(frame.value[8], frame.value[9]) : RollbackOptions{};
                        const auto result = op == ApiOp::ROLLBACK_TO ? engine_.rollbackTo(targetSeq, options) :
                            engine_.rollbackKey(frame.key, targetSeq, options);
                        if (detailed) {
                            server::detail::encodeRollbackResult(result, outputBuffer);
                            encodeResponse(ApiStatus::OK, frame.header.requestId, outputBuffer, responseBuffer);
                        }
                        else {
                            if (!result.complete()) { throw std::runtime_error("rollback did not complete"); }
                            encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        }
                        break;
                    }
                    case ApiOp::FORCE_SYNC: engine_.forceSync();
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    case ApiOp::FORCE_FLUSH: engine_.forceFlush();
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    case ApiOp::RUN_BLOB_GC: if (frame.header.keyLen != 0 || frame.header.valLen != 0) {
                            counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                            encodeError(frame.header.requestId, responseBuffer);
                            return false;
                        }
                        engine_.runBlobGc();
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {}, responseBuffer);
                        break;
                    case ApiOp::STATS: encodeStatsPayload(engine_.stats(), outputBuffer);
                        encodeResponse(ApiStatus::OK, frame.header.requestId, {outputBuffer.data(), outputBuffer.size()}, responseBuffer);
                        break;
                    case ApiOp::STATS_JSON: {
                        if (!frame.key.empty() || !frame.value.empty()) { return invalid(); }
                        const auto json = server::detail::standaloneStatsJson(engine_.stats());
                        encodeResponse(ApiStatus::OK, frame.header.requestId,
                            {reinterpret_cast<const uint8_t*>(json.data()), json.size()}, responseBuffer);
                        break;
                    }
                    default: counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                        encodeError(frame.header.requestId, responseBuffer);
                        return false;
                }
            }
            catch (const server::detail::TransactionError& error) {
                using Code = server::detail::TransactionErrorCode;
                if (frame.header.opcode == ApiOp::TX_ACTIVE && error.code == Code::NOT_FOUND) {
                    encodeBoolPayload(false, outputBuffer);
                    encodeResponse(ApiStatus::OK, frame.header.requestId, outputBuffer, responseBuffer);
                }
                else {
                    const auto status = error.code == Code::NOT_FOUND ? ApiStatus::TX_NOT_FOUND :
                        error.code == Code::BUSY ? ApiStatus::TX_BUSY : error.code == Code::UNAVAILABLE ?
                        ApiStatus::TX_UNAVAILABLE : ApiStatus::ERROR_STATUS;
                    encodeResponse(status, frame.header.requestId, {}, responseBuffer);
                }
                return true;
            }
            catch (const TransactionConflict&) {
                encodeResponse(ApiStatus::TX_CONFLICT, frame.header.requestId, {}, responseBuffer);
                return true;
            }
            catch (const TransactionSnapshotUnavailable&) {
                encodeResponse(ApiStatus::TX_UNAVAILABLE, frame.header.requestId, {}, responseBuffer);
                return true;
            }
            catch (const TransactionOutcomeUnknown&) {
                encodeResponse(ApiStatus::TX_OUTCOME_UNKNOWN, frame.header.requestId, {}, responseBuffer);
                return true;
            }
            catch (const cluster::ClusterRoutingError& error) {
                const auto json = cluster::routingErrorJson(error);
                encodeResponse(ApiStatus::ROUTING_ERROR, frame.header.requestId,
                    {reinterpret_cast<const uint8_t*>(json.data()), json.size()}, responseBuffer);
                return true;
            }
            catch (...) {
                counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                encodeError(frame.header.requestId, responseBuffer);
                return false;
            }

            return true;
        };

        const uint32_t pipelineLimit = std::max<uint32_t>(1, options_.tcpPipelineBatchLimit);
        while (running.load(std::memory_order_relaxed)) {
            RequestFrame frame;
            FrameReadStatus status = reader.readFrame(connection, frame, true);
            if (status == FrameReadStatus::CLOSED || status == FrameReadStatus::NEED_MORE) { break; }
            if (status == FrameReadStatus::INVALID) {
                counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                counters_.bytesReceivedTotal.fetch_add(frame.wireSize, std::memory_order_relaxed);
                if (frame.requestIdUsable) {
                    encodeError(frame.header.requestId, responseBuffer);
                    (void)appendResponse(responseBuffer);
                    (void)flushPending();
                }
                break;
            }

            bool containsScan = false;
            bool keepConnection = processFrame(frame, containsScan);
            reader.consume(frame.wireSize);
            if (!appendResponse(responseBuffer)) { break; }

            uint32_t framesInBatch = 1;
            while (keepConnection && framesInBatch < pipelineLimit) {
                RequestFrame pipelined;
                status = reader.readFrame(connection, pipelined, false);
                if (status == FrameReadStatus::NEED_MORE || status == FrameReadStatus::CLOSED) { break; }
                if (status == FrameReadStatus::INVALID) {
                    counters_.protocolErrorsTotal.fetch_add(1, std::memory_order_relaxed);
                    counters_.bytesReceivedTotal.fetch_add(pipelined.wireSize, std::memory_order_relaxed);
                    keepConnection = false;
                    if (pipelined.requestIdUsable) {
                        encodeError(pipelined.header.requestId, responseBuffer);
                        (void)appendResponse(responseBuffer);
                    }
                    break;
                }

                keepConnection = processFrame(pipelined, containsScan);
                reader.consume(pipelined.wireSize);
                if (!appendResponse(responseBuffer)) { return; }
                ++framesInBatch;
            }

            if (framesInBatch > 1) { counters_.pipelineBatchesTotal.fetch_add(1, std::memory_order_relaxed); }
            const bool flushed = flushPending();
            if (containsScan) {
                std::vector<uint8_t>{}.swap(responseBuffer);
                std::vector<uint8_t>{}.swap(writeBuffer);
            }
            if (!flushed || !keepConnection) { break; }
        }
    }
}
