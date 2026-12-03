/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#pragma once

#include "akkaradb/Stats.hpp"

#include <string>
#include <string_view>
#include <type_traits>

namespace akkaradb::engine::server::detail {
    inline std::string standaloneStatsJson(const EngineStats& stats) {
        std::string out{"{"};
        const auto field = [&out](std::string_view name, std::string_view suffix) {
            if (out.back() != '{') { out += ','; }
            out += '"';
            out += name;
            out += suffix;
        };
        const auto number = [&field, &out](std::string_view name, auto value) {
            field(name, "\":");
            if constexpr (std::is_same_v<decltype(value), bool>) { out += value ? "true" : "false"; }
            else { out += std::to_string(value); }
        };
        const auto object = [&field](std::string_view name) { field(name, "\":{"); };

        number("currentSeq", stats.currentSeq);
        number("nodeId", stats.nodeId);
        number("putsTotal", stats.putsTotal);
        number("removesTotal", stats.removesTotal);
        number("getsTotal", stats.getsTotal);
        number("getsMemtableHit", stats.getsMemtableHit);
        number("getsSstHit", stats.getsSstHit);
        number("getsMiss", stats.getsMiss);
        number("existsTotal", stats.existsTotal);
        number("scansTotal", stats.scansTotal);
        number("blobPutsTotal", stats.blobPutsTotal);

        object("config");
        number("writeDurability", stats.config.writeDurability);
        number("writeVisibility", stats.config.writeVisibility);
        number("readVisibility", stats.config.readVisibility);
        number("sequenceAllocation", stats.config.sequenceAllocation);
        number("sequenceThreadLocalRangeSize", stats.config.sequenceThreadLocalRangeSize);
        number("commitWindowSize", stats.config.commitWindowSize);
        number("memtableBackpressureMode", stats.config.memtableBackpressureMode);
        number("maxMemtableImmutableTables", stats.config.maxMemtableImmutableTables);
        number("sstBackpressureMode", stats.config.sstBackpressureMode);
        number("maxSstL0Files", stats.config.maxSstL0Files);
        number("backpressureWaitMicros", stats.config.backpressureWaitMicros);
        number("backpressureTimeoutMs", stats.config.backpressureTimeoutMs);
        number("memtableFlushMode", stats.config.memtableFlushMode);
        number("walExecution", stats.config.walExecution);
        number("walSyncPolicy", stats.config.walSyncPolicy);
        number("walBackpressure", stats.config.walBackpressure);
        number("sstCompactionMode", stats.config.sstCompactionMode);
        out += '}';

        object("backpressure");
        number("blockedWrites", stats.backpressure.blockedWrites);
        number("rejectedWrites", stats.backpressure.rejectedWrites);
        number("timedOutWrites", stats.backpressure.timedOutWrites);
        number("memtableStalls", stats.backpressure.memtableStalls);
        number("sstStalls", stats.backpressure.sstStalls);
        number("waitMicrosTotal", stats.backpressure.waitMicrosTotal);
        number("waitMicrosMax", stats.backpressure.waitMicrosMax);
        out += '}';

        object("api");
        number("enabled", stats.api.enabled);
        number("httpEnabled", stats.api.httpEnabled);
        number("httpTlsEnabled", stats.api.httpTlsEnabled);
        number("httpPort", stats.api.httpPort);
        number("httpMaxBatchItems", stats.api.httpMaxBatchItems);
        number("httpMaxScanItems", stats.api.httpMaxScanItems);
        number("httpMaxHistoryEntries", stats.api.httpMaxHistoryEntries);
        number("httpMaxContentLength", stats.api.httpMaxContentLength);
        number("httpConnectionsAcceptedTotal", stats.api.httpConnectionsAcceptedTotal);
        number("httpConnectionsClosedTotal", stats.api.httpConnectionsClosedTotal);
        number("httpConnectionsActive", stats.api.httpConnectionsActive);
        number("httpRequestsTotal", stats.api.httpRequestsTotal);
        number("httpResponsesTotal", stats.api.httpResponsesTotal);
        number("httpBytesReceivedTotal", stats.api.httpBytesReceivedTotal);
        number("httpBytesSentTotal", stats.api.httpBytesSentTotal);
        number("httpProtocolErrorsTotal", stats.api.httpProtocolErrorsTotal);
        number("httpErrorsTotal", stats.api.httpErrorsTotal);
        number("httpBatchPutItemsTotal", stats.api.httpBatchPutItemsTotal);
        number("httpBatchGetItemsTotal", stats.api.httpBatchGetItemsTotal);
        number("tcpEnabled", stats.api.tcpEnabled);
        number("tcpTlsEnabled", stats.api.tcpTlsEnabled);
        number("tcpIoBackend", stats.api.tcpIoBackend);
        number("tcpWorkerThreads", stats.api.tcpWorkerThreads);
        number("tcpAcceptQueueLimit", stats.api.tcpAcceptQueueLimit);
        number("tcpAcceptQueueTimeoutMs", stats.api.tcpAcceptQueueTimeoutMs);
        number("tcpListenBacklog", stats.api.tcpListenBacklog);
        number("tcpReadTimeoutMs", stats.api.tcpReadTimeoutMs);
        number("tcpWriteTimeoutMs", stats.api.tcpWriteTimeoutMs);
        number("tcpConnectionsAcceptedTotal", stats.api.tcpConnectionsAcceptedTotal);
        number("tcpConnectionsClosedTotal", stats.api.tcpConnectionsClosedTotal);
        number("tcpConnectionsActive", stats.api.tcpConnectionsActive);
        number("tcpAcceptQueueDepth", stats.api.tcpAcceptQueueDepth);
        number("tcpAcceptQueuePeakDepth", stats.api.tcpAcceptQueuePeakDepth);
        number("tcpAcceptQueueRejectedTotal", stats.api.tcpAcceptQueueRejectedTotal);
        number("tcpAcceptQueueExpiredTotal", stats.api.tcpAcceptQueueExpiredTotal);
        number("tcpRequestsTotal", stats.api.tcpRequestsTotal);
        number("tcpResponsesTotal", stats.api.tcpResponsesTotal);
        number("tcpBytesReceivedTotal", stats.api.tcpBytesReceivedTotal);
        number("tcpBytesSentTotal", stats.api.tcpBytesSentTotal);
        number("tcpProtocolErrorsTotal", stats.api.tcpProtocolErrorsTotal);
        number("tcpCrcErrorsTotal", stats.api.tcpCrcErrorsTotal);
        number("tcpPipelineBatchesTotal", stats.api.tcpPipelineBatchesTotal);
        number("tcpBackpressureFlushesTotal", stats.api.tcpBackpressureFlushesTotal);
        number("tcpBackpressureDisconnectsTotal", stats.api.tcpBackpressureDisconnectsTotal);
        number("tcpBatchPutItemsTotal", stats.api.tcpBatchPutItemsTotal);
        number("tcpBatchGetItemsTotal", stats.api.tcpBatchGetItemsTotal);
        number("grpcEnabled", stats.api.grpcEnabled);
        number("grpcTlsEnabled", stats.api.grpcTlsEnabled);
        number("grpcPort", stats.api.grpcPort);
        number("grpcWorkerThreads", stats.api.grpcWorkerThreads);
        number("grpcCompletionQueues", stats.api.grpcCompletionQueues);
        number("grpcMinPollers", stats.api.grpcMinPollers);
        number("grpcMaxPollers", stats.api.grpcMaxPollers);
        number("grpcMaxConcurrentStreams", stats.api.grpcMaxConcurrentStreams);
        number("grpcResourceQuotaBytes", stats.api.grpcResourceQuotaBytes);
        number("grpcMaxBatchItems", stats.api.grpcMaxBatchItems);
        number("grpcMaxScanItems", stats.api.grpcMaxScanItems);
        number("grpcMaxHistoryEntries", stats.api.grpcMaxHistoryEntries);
        number("grpcRequestsTotal", stats.api.grpcRequestsTotal);
        number("grpcResponsesTotal", stats.api.grpcResponsesTotal);
        number("grpcActiveRequests", stats.api.grpcActiveRequests);
        number("grpcErrorsTotal", stats.api.grpcErrorsTotal);
        number("grpcBatchPutItemsTotal", stats.api.grpcBatchPutItemsTotal);
        number("grpcBatchGetItemsTotal", stats.api.grpcBatchGetItemsTotal);
        out += '}';

        object("memtable");
        number("shardCount", stats.memtable.shardCount);
        number("thresholdBytesPerShard", stats.memtable.thresholdBytesPerShard);
        number("approxBytes", stats.memtable.approxBytes);
        number("putsApplied", stats.memtable.putsApplied);
        number("removesApplied", stats.memtable.removesApplied);
        number("flushesCompleted", stats.memtable.flushesCompleted);
        number("immutableTables", stats.memtable.immutableTables);
        number("bytesFlushed", stats.memtable.bytesFlushed);
        number("memorySnapshotCompactionsCompleted", stats.memtable.memorySnapshotCompactionsCompleted);
        number("memorySnapshotCompactionFailures", stats.memtable.memorySnapshotCompactionFailures);
        number("memorySnapshotCompactionLastFailureAtUs", stats.memtable.memorySnapshotCompactionLastFailureAtUs);
        number("memorySnapshotCompactionPending", stats.memtable.memorySnapshotCompactionPending);
        out += '}';

        object("wal");
        number("enabled", stats.wal.enabled);
        number("shardCount", stats.wal.shardCount);
        number("entriesWritten", stats.wal.entriesWritten);
        number("bytesWritten", stats.wal.bytesWritten);
        number("batchesFlushed", stats.wal.batchesFlushed);
        number("syncsExecuted", stats.wal.syncsExecuted);
        number("segmentRotations", stats.wal.segmentRotations);
        number("asyncFailures", stats.wal.asyncFailures);
        number("pendingEntries", stats.wal.pendingEntries);
        number("pendingBytes", stats.wal.pendingBytes);
        number("inFlightBytes", stats.wal.inFlightBytes);
        number("healthy", stats.wal.healthy);
        out += '}';

        object("blob");
        number("enabled", stats.blob.enabled);
        number("thresholdBytes", stats.blob.thresholdBytes);
        number("blobsWritten", stats.blob.blobsWritten);
        number("bytesUncompressed", stats.blob.bytesUncompressed);
        number("bytesOnDisk", stats.blob.bytesOnDisk);
        number("blobsDeleted", stats.blob.blobsDeleted);
        number("gcCycles", stats.blob.gcCycles);
        out += '}';

        object("sst");
        number("enabled", stats.sst.enabled);
        number("fileCount", stats.sst.fileCount);
        number("bytes", stats.sst.bytes);
        number("l0FileCount", stats.sst.l0FileCount);
        number("compactionPending", stats.sst.compactionPending);
        number("compactionsCompleted", stats.sst.compactionsCompleted);
        number("filesCompacted", stats.sst.filesCompacted);
        number("bytesCompactedIn", stats.sst.bytesCompactedIn);
        number("bytesCompactedOut", stats.sst.bytesCompactedOut);
        number("compactionFailures", stats.sst.compactionFailures);
        number("l0Stalls", stats.sst.l0Stalls);
        field("levels", "\":[");
        for (const auto& level : stats.sst.levels) {
            if (out.back() != '[') { out += ','; }
            out += '{';
            number("level", level.level);
            number("fileCount", level.fileCount);
            number("bytes", level.bytes);
            number("budgetBytes", level.budgetBytes);
            out += '}';
        }
        out += ']';
        out += '}';

        object("manifest");
        number("enabled", stats.manifest.enabled);
        number("hasCheckpoint", stats.manifest.hasCheckpoint);
        number("sstBlobRefsComplete", stats.manifest.sstBlobRefsComplete);
        number("lastCheckpointSeq", stats.manifest.lastCheckpointSeq);
        number("lastCheckpointStripe", stats.manifest.lastCheckpointStripe);
        number("liveSstCount", stats.manifest.liveSstCount);
        number("deletedSstCount", stats.manifest.deletedSstCount);
        number("sstSealCount", stats.manifest.sstSealCount);
        number("sstReferencedBlobCount", stats.manifest.sstReferencedBlobCount);
        number("liveBlobCount", stats.manifest.liveBlobCount);
        number("deletedBlobCount", stats.manifest.deletedBlobCount);
        number("blobPutCount", stats.manifest.blobPutCount);
        number("blobDeleteCount", stats.manifest.blobDeleteCount);
        number("lastPrimaryLeaseNodeId", stats.manifest.lastPrimaryLeaseNodeId);
        number("lastPrimaryLeaseUntilUs", stats.manifest.lastPrimaryLeaseUntilUs);
        out += '}';

        object("vlog");
        number("enabled", stats.vlog.enabled);
        number("syncMode", stats.vlog.syncMode);
        number("groupN", stats.vlog.groupN);
        number("groupMicros", stats.vlog.groupMicros);
        number("groupBytes", stats.vlog.groupBytes);
        number("asyncMaxPendingBytes", stats.vlog.asyncMaxPendingBytes);
        number("indexedKeys", stats.vlog.indexedKeys);
        number("indexedEntries", stats.vlog.indexedEntries);
        number("rollbackEntries", stats.vlog.rollbackEntries);
        number("pendingWrites", stats.vlog.pendingWrites);
        number("pendingBytes", stats.vlog.pendingBytes);
        number("durableBytes", stats.vlog.durableBytes);
        number("segmentCount", stats.vlog.segmentCount);
        number("activeSegmentBytes", stats.vlog.activeSegmentBytes);
        number("recoveryDurationMicros", stats.vlog.recoveryDurationMicros);
        number("recoveredSegmentCount", stats.vlog.recoveredSegmentCount);
        number("recoveredEntryCount", stats.vlog.recoveredEntryCount);
        number("sidecarFallbackCount", stats.vlog.sidecarFallbackCount);
        number("sidecarRebuildFailures", stats.vlog.sidecarRebuildFailures);
        number("retentionPrunedSegments", stats.vlog.retentionPrunedSegments);
        number("retentionBaseEntriesWritten", stats.vlog.retentionBaseEntriesWritten);
        number("parallelQueueRejects", stats.vlog.parallelQueueRejects);
        number("parallelLaneCount", stats.vlog.parallelLaneCount);
        number("parallelPendingWrites", stats.vlog.parallelPendingWrites);
        number("parallelPendingBytes", stats.vlog.parallelPendingBytes);
        number("flushThreadRunning", stats.vlog.flushThreadRunning);
        out += '}';
        out += '}';
        return out;
    }
}
