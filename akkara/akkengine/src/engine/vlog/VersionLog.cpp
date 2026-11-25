/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/vlog/VersionLog.cpp
#include "akk/engine/vlog/VersionLog.hpp"

#include "akk/cpu/CRC32C.hpp"
#include "akk/core/record/KeyFingerprint.hpp"

#include <zstd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <deque>
#include <exception>
#include <iterator>
#include <chrono>
#include <limits>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <io.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace akkaradb::engine::vlog {
    namespace fs = std::filesystem;

    #include "detail/VersionLogFormat.inc"

    class VersionLog::Impl {
        public:
            #include "detail/VersionLogImplState.inc"
            #include "detail/VersionLogAppend.inc"
            #include "detail/VersionLogFiles.inc"
            #include "detail/VersionLogSegments.inc"
            #include "detail/VersionLogParallel.inc"
            #include "detail/VersionLogScan.inc"
            #include "detail/VersionLogRetention.inc"
            #include "detail/VersionLogReadIndex.inc"
            #include "detail/VersionLogRecovery.inc"
    };

    VersionLog::VersionLog() = default;

    std::unique_ptr<VersionLog> VersionLog::create(std::filesystem::path logPath, VersionLogOptions opts) {
        return createImpl(std::move(logPath), std::move(opts), false);
    }

    std::unique_ptr<VersionLog> VersionLog::createImpl(std::filesystem::path logPath, VersionLogOptions opts, bool engineOwned) {
        if (logPath.empty()) { throw std::invalid_argument("VersionLog: logPath is required"); }
        auto impl = std::make_unique<Impl>();
        impl->logPath_ = std::move(logPath);
        impl->opts_ = std::move(opts);
        impl->engineOwned_ = engineOwned;
        impl->validateOptions();

        auto log = std::unique_ptr < VersionLog > (new VersionLog{});
        log->impl_ = std::move(impl);
        try { log->impl_->openOrCreate(); }
        catch (...) {
            log->impl_.reset();
            throw;
        }
        return log;
    }

    VersionLog::~VersionLog() {
        try { close(); }
        catch (...) {}
    }

    void VersionLog::append(
        std::span<const uint8_t> key,
        uint64_t seq,
        uint64_t sourceNodeId,
        uint64_t timestampNs,
        uint8_t flags,
        std::span<const uint8_t> value
    ) {
        appendDeferred(key, seq, sourceNodeId, timestampNs, flags, value);
        markCommitted(seq);
    }

    void VersionLog::appendDeferred(
        std::span<const uint8_t> key,
        uint64_t seq,
        uint64_t sourceNodeId,
        uint64_t timestampNs,
        uint8_t flags,
        std::span<const uint8_t> value
    ) {
        if (!impl_) { throw std::runtime_error("VersionLog: append rejected after close"); }
        std::shared_lock appendLifecycleLock{impl_->appendLifecycleMu_};
        impl_->waitForRecovery();

        const std::string keyStr(reinterpret_cast<const char*>(key.data()), key.size());
        const auto makeEntry = [&] {
            VersionEntry ve;
            ve.seq = seq;
            ve.sourceNodeId = sourceNodeId;
            ve.timestampNs = timestampNs;
            ve.flags = flags;
            ve.value.assign(value.begin(), value.end());
            return ve;
        };
        const auto persistAndPublish = [&](
            std::vector<uint8_t> bytes,
            VersionEntry entry,
            std::shared_ptr<Impl::AppendCompletion> completion = {}
        ) {
            std::unique_lock lock{impl_->writeMu_};
            if (!impl_->file_) { throw std::runtime_error("VersionLog: append rejected after close"); }
            const bool remainsResident = impl_->persistSerialized(
                lock,
                Impl::PendingWrite{std::move(bytes), keyStr, seq, flags, 0, std::move(completion)}
            );
            impl_->trackEntryStats(flags);
            if (remainsResident) { impl_->publishResident(keyStr, std::move(entry)); }
        };

        if (impl_->usesTrueParallelWrites()) {
            auto bytes = impl_->serializeEntry(key.data(), key.size(), seq, sourceNodeId, timestampNs, flags, value.data(), value.size());
            impl_->publishResident(keyStr, makeEntry());
            try { impl_->appendParallel(Impl::PendingWrite{std::move(bytes), keyStr, seq, flags, 0, {}}); }
            catch (...) {
                impl_->removeResidents(std::deque<Impl::PendingWrite>{Impl::PendingWrite{{}, keyStr, seq, flags, 0, {}}});
                throw;
            }
            return;
        }

        if (impl_->opts_.writeAdmission == VLogWriteAdmissionMode::SERIAL) {
            std::lock_guard admissionLock{impl_->serialAdmissionMu_};
            if (impl_->opts_.serialAppendMode == VLogSerialAppendMode::WAIT_PREVIOUS_APPEND) {
                impl_->waitForAppend(impl_->lastSerialAppendCompletion_);
            }
            auto bytes = impl_->serializeEntry(key.data(), key.size(), seq, sourceNodeId, timestampNs, flags, value.data(), value.size());
            std::shared_ptr<Impl::AppendCompletion> completion;
            if (impl_->opts_.serialAppendMode == VLogSerialAppendMode::WAIT_PREVIOUS_APPEND) {
                completion = std::make_shared<Impl::AppendCompletion>();
            }
            persistAndPublish(std::move(bytes), makeEntry(), completion);
            if (completion) { impl_->lastSerialAppendCompletion_ = std::move(completion); }
        }
        else {
            auto bytes = impl_->serializeEntry(key.data(), key.size(), seq, sourceNodeId, timestampNs, flags, value.data(), value.size());
            persistAndPublish(std::move(bytes), makeEntry());
        }
        impl_->runRequestedRetentionPrune();
    }

    VersionLog::RecordSnapshot VersionLog::captureRecords() {
        forceSync();
        std::lock_guard retentionLock{impl_->retentionMu_};
        const auto segments = impl_->segmentSnapshot();
        auto visibility = impl_->captureVisibility();
        auto pins = impl_->snapshotPins_;
        pins->fetch_add(1, std::memory_order_acq_rel);
        const std::shared_ptr<void> pin{pins.get(), [pins](void*) { pins->fetch_sub(1, std::memory_order_acq_rel); }};
        return [impl = impl_, segments, visibility = std::move(visibility), pin](const RecordVisitor& visitor) {
            struct Cancelled {};
            try {
                for (const auto& segment : segments) {
                    FILE* file = impl->openReadFile(segment.path);
                    if (!file) { throw std::runtime_error("VersionLog: missing pinned snapshot segment"); }
                    const std::unique_ptr<FILE, decltype(&std::fclose)> reader{file, &std::fclose};
                    (void)impl->scanFile(file, segment.path, false, false, false,
                        [&](std::string_view key, const AkvlogV1EntryHeader& header, std::span<const uint8_t> value) {
                            if (!visibility.contains(header.seq)) { return; }
                            VersionEntry entry;
                            entry.seq = header.seq; entry.sourceNodeId = header.sourceNodeId;
                            entry.timestampNs = header.timestampNs; entry.flags = header.flags;
                            entry.value.assign(value.begin(), value.end());
                            if (!visitor({reinterpret_cast<const uint8_t*>(key.data()), key.size()}, entry)) { throw Cancelled{}; }
                        }, segment.bytes);
                }
                return true;
            }
            catch (const Cancelled&) { return false; }
        };
    }

    uint64_t VersionLog::highestStoredSequence() const {
        impl_->waitForRecovery();
        uint64_t highest = 0;
        for (const auto& segment : impl_->segmentSnapshot()) { highest = std::max(highest, segment.lastSeq); }
        return highest;
    }

    bool VersionLog::containsStoredRecord(std::span<const uint8_t> key, uint64_t seq, uint64_t source,
        uint64_t timestamp, uint8_t flags) const {
        impl_->waitForRecovery();
        const std::string_view keyView{reinterpret_cast<const char*>(key.data()), key.size()};
        const auto matches = [&](const VersionEntry& entry) {
            return entry.seq == seq && entry.sourceNodeId == source && entry.timestampNs == timestamp &&
                (entry.flags & ~uint8_t{2}) == (flags & ~uint8_t{2});
        };
        for (const auto& entry : impl_->residentForKey(keyView)) { if (matches(entry)) { return true; } }
        std::shared_lock scanLock{impl_->scanMu_};
        for (const auto& segment : impl_->segmentSnapshot()) {
            if (!segment.hasEntries || seq < segment.firstSeq || seq > segment.lastSeq) { continue; }
            std::vector<Impl::IndexVersion> versions;
            if (impl_->indexVersionsForSegment(segment, keyView, versions)) {
                try {
                    const auto first = std::lower_bound(versions.begin(), versions.end(), seq,
                        [](const Impl::IndexVersion& version, uint64_t sequence) { return version.seq < sequence; });
                    const auto last = std::upper_bound(first, versions.end(), seq,
                        [](uint64_t sequence, const Impl::IndexVersion& version) { return sequence < version.seq; });
                    if (first != last) {
                        for (const auto& entry : impl_->readIndexedEntries(segment, keyView,
                            std::span<const Impl::IndexVersion>{&*first, static_cast<size_t>(last - first)}, UINT64_MAX)) {
                            if (matches(entry)) { return true; }
                        }
                    }
                    continue;
                }
                catch (const Impl::IndexUnavailable&) {}
            }
            bool found = false;
            (void)impl_->scanPublishedSegment(segment, [&](std::string_view entryKey, const AkvlogV1EntryHeader& header, auto) {
                if (entryKey == keyView && header.seq == seq && header.sourceNodeId == source && header.timestampNs == timestamp &&
                    (header.flags & ~uint8_t{2}) == (flags & ~uint8_t{2})) { found = true; }
            });
            if (found) { return true; }
        }
        return false;
    }

    void VersionLog::markCommitted(uint64_t seq) {
        markCommitted(seq, nullptr, nullptr);
    }

    void VersionLog::markCommitted(uint64_t seq, void (*publishEngine)(void*), void* context) {
        if (impl_) {
            impl_->waitForRecovery();
            impl_->markResolvedRange(seq, seq, publishEngine, context);
        }
    }

    void VersionLog::markAbortedRange(uint64_t first, uint64_t last) {
        if (first > last) { throw std::invalid_argument("VersionLog: invalid aborted sequence range"); }
        if (impl_) {
            impl_->waitForRecovery();
            impl_->markResolvedRange(first, last);
        }
    }

    void VersionLog::waitUntilReady() const { if (impl_) { impl_->waitForRecovery(); } }

    std::optional<VersionEntry> VersionLog::getAt(std::span<const uint8_t> key, uint64_t atSeq) const {
        if (!impl_) { return std::nullopt; }

        impl_->waitForRecovery();
        impl_->checkAsyncError();
        const auto visibility = impl_->captureVisibility();
        const uint64_t visibleSeq = std::min(atSeq, visibility.upperBound());
        const std::string_view keySv(reinterpret_cast<const char*>(key.data()), key.size());
        auto resident = impl_->residentForKey(keySv);
        std::optional<VersionEntry> result;
        const auto consider = [&](VersionEntry entry) {
            if (entry.seq <= visibleSeq && visibility.contains(entry.seq) && (!result || result->seq < entry.seq)) {
                result = std::move(entry);
            }
        };
        std::shared_lock scanLock{impl_->scanMu_};
        const auto segments = impl_->segmentSnapshot();
        for (const auto& segment : segments) {
            if (segment.hasEntries && segment.firstSeq > visibleSeq) { continue; }
            std::vector<Impl::IndexVersion> versions;
            bool usedIndex = impl_->indexVersionsForSegment(segment, keySv, versions);
            if (usedIndex) {
                try {
                    const auto after = std::upper_bound(
                        versions.begin(),
                        versions.end(),
                        visibleSeq,
                        [](uint64_t sequence, const Impl::IndexVersion& version) { return sequence < version.seq; }
                    );
                    auto selected = after;
                    while (selected != versions.begin()) {
                        --selected;
                        if (!visibility.contains(selected->seq)) { continue; }
                        while (selected != versions.begin() && std::prev(selected)->seq == selected->seq) { --selected; }
                        for (auto& entry : impl_->readIndexedEntries(
                                 segment,
                                 keySv,
                                 std::span<const Impl::IndexVersion>{&*selected, 1},
                                 visibleSeq
                             )) { consider(std::move(entry)); }
                        break;
                    }
                }
                catch (const Impl::IndexUnavailable&) { usedIndex = false; }
            }
            if (usedIndex) { continue; }
            (void)impl_->scanPublishedSegment(
                segment,
                [&](std::string_view entryKey, const AkvlogV1EntryHeader& header, std::span<const uint8_t> entryValue) {
                    if (entryKey != keySv || header.seq > visibleSeq || !visibility.contains(header.seq)) { return; }
                    VersionEntry entry;
                    entry.seq = header.seq;
                    entry.sourceNodeId = header.sourceNodeId;
                    entry.timestampNs = header.timestampNs;
                    entry.flags = header.flags;
                    entry.value.assign(entryValue.begin(), entryValue.end());
                    consider(std::move(entry));
                }
            );
        }
        for (auto& entry : resident) { consider(std::move(entry)); }
        return result;
    }

    core::ArenaGenerator<VersionEntry> VersionLog::history(std::span<const uint8_t> key) const {
        if (!impl_) { return {}; }
        impl_->waitForRecovery();
        impl_->checkAsyncError();
        std::lock_guard retentionLock{impl_->retentionMu_};
        const auto visibility = impl_->captureVisibility();
        const uint64_t visible = visibility.upperBound();
        const std::string ownedKey{reinterpret_cast<const char*>(key.data()), key.size()};
        auto resident = impl_->residentForKey(ownedKey);
        std::shared_lock scanLock{impl_->scanMu_};
        auto segments = impl_->segmentSnapshot();
        auto pins = impl_->snapshotPins_;
        pins->fetch_add(1, std::memory_order_acq_rel);
        std::shared_ptr<void> pin{pins.get(), [pins](void*) { pins->fetch_sub(1, std::memory_order_acq_rel); }};
        std::vector<Impl::HistoryLocation> locations;
        for (size_t index = 0; index < segments.size(); ++index) {
            const auto& segment = segments[index];
            if (segment.hasEntries && segment.firstSeq > visible) { continue; }
            std::vector<Impl::IndexVersion> versions;
            const bool indexed = impl_->indexVersionsForSegment(segment, ownedKey, versions);
            std::erase_if(versions, [visible](const auto& version) { return version.seq > visible; });
            if (!indexed || !impl_->historyIndexMatches(segment, ownedKey, versions)) {
                versions.clear();
                (void)impl_->scanPublishedSegment(segment,
                    [&](std::string_view entryKey, const AkvlogV1EntryHeader& header, auto, uint64_t offset) {
                        if (entryKey == ownedKey && header.seq <= visible) { versions.push_back({header.seq, offset}); }
                    });
            }
            for (const auto& version : versions) {
                if (visibility.contains(version.seq)) { locations.push_back({version.seq, version.offset, index}); }
            }
        }
        std::stable_sort(locations.begin(), locations.end(), [](const auto& left, const auto& right) { return left.seq < right.seq; });
        std::erase_if(resident, [&](const auto& entry) { return !visibility.contains(entry.seq); });
        std::stable_sort(resident.begin(), resident.end(), [](const auto& left, const auto& right) { return left.seq < right.seq; });
        return core::ArenaGenerator<VersionEntry>::withOwnedArena(4096, 65536, [&] {
            return Impl::historyGenerator(impl_, ownedKey, std::move(segments), std::move(locations), std::move(resident), std::move(pin));
        });
    }

    std::vector<VersionRecord> VersionLog::collectSince(uint64_t afterSeq) const {
        return collectSinceImpl(afterSeq, false);
    }

    std::vector<VersionRecord> VersionLog::collectRecoverySince(uint64_t afterSeq) const {
        return collectSinceImpl(afterSeq, true);
    }

    std::vector<VersionRecord> VersionLog::collectSinceImpl(uint64_t afterSeq, bool includeRollback) const {
        if (!impl_) { return {}; }

        impl_->waitForRecovery();
        impl_->checkAsyncError();
        const auto visibility = impl_->captureVisibility();
        const uint64_t visibleSeq = visibility.upperBound();
        std::vector<VersionRecord> records;
        (void)impl_->scanLog(
            visibleSeq,
            [&](std::string_view entryKey, const AkvlogV1EntryHeader& header, std::span<const uint8_t> entryValue) {
                if (header.seq <= afterSeq || !visibility.contains(header.seq)) { return; }
                if ((header.flags & VLOG_FLAG_RETENTION_BASE) != 0 ||
                    (!includeRollback && (header.flags & VLOG_FLAG_ROLLBACK) != 0)) { return; }

                VersionRecord record;
                record.key.assign(entryKey.begin(), entryKey.end());
                record.entry.seq = header.seq;
                record.entry.sourceNodeId = header.sourceNodeId;
                record.entry.timestampNs = header.timestampNs;
                record.entry.flags = header.flags;
                record.entry.value.assign(entryValue.begin(), entryValue.end());
                records.push_back(std::move(record));
            }
        );
        auto resident = impl_->residentSnapshot();
        for (auto& [key, entries] : resident) {
            for (auto& entry : entries) {
                if (entry.seq <= afterSeq || !visibility.contains(entry.seq)) { continue; }
                if ((entry.flags & VLOG_FLAG_RETENTION_BASE) != 0 ||
                    (!includeRollback && (entry.flags & VLOG_FLAG_ROLLBACK) != 0)) { continue; }

                VersionRecord record;
                record.key.assign(key.begin(), key.end());
                record.entry = std::move(entry);
                records.push_back(std::move(record));
            }
        }
        std::sort(
            records.begin(),
            records.end(),
            [](const VersionRecord& left, const VersionRecord& right) {
                if (left.entry.seq != right.entry.seq) { return left.entry.seq < right.entry.seq; }
                return left.key < right.key;
            }
        );
        records.erase(
            std::unique(
                records.begin(),
                records.end(),
                [](const VersionRecord& left, const VersionRecord& right) {
                    return left.entry.seq == right.entry.seq && left.entry.sourceNodeId == right.entry.sourceNodeId && left.entry.timestampNs ==
                        right.entry.timestampNs && left.entry.flags == right.entry.flags && left.key == right.key && left.entry.value == right.
                        entry.value;
                }
            ),
            records.end()
        );
        return records;
    }

    std::vector<std::pair<std::vector<uint8_t>, std::optional<VersionEntry>>> VersionLog::collectRollbackTargets(uint64_t targetSeq) const {
        if (!impl_) { return {}; }

        impl_->waitForRecovery();
        impl_->checkAsyncError();
        const auto visibility = impl_->captureVisibility();
        const uint64_t visibleSeq = visibility.upperBound();
        const uint64_t effectiveTargetSeq = std::min(targetSeq, visibleSeq);
        std::unordered_map<std::string, std::vector<VersionEntry>> entriesByKey;
        auto resident = impl_->residentSnapshot();
        (void)impl_->scanLog(
            visibleSeq,
            [&](std::string_view entryKey, const AkvlogV1EntryHeader& header, std::span<const uint8_t> entryValue) {
                if (!visibility.contains(header.seq)) { return; }
                VersionEntry entry;
                entry.seq = header.seq;
                entry.sourceNodeId = header.sourceNodeId;
                entry.timestampNs = header.timestampNs;
                entry.flags = header.flags;
                entry.value.assign(entryValue.begin(), entryValue.end());
                entriesByKey[std::string{entryKey}].push_back(std::move(entry));
            }
        );
        for (auto& [key, entries] : resident) {
            auto& destination = entriesByKey[key];
            for (auto& entry : entries) { if (visibility.contains(entry.seq)) { destination.push_back(std::move(entry)); } }
        }
        std::vector<std::pair<std::vector<uint8_t>, std::optional<VersionEntry>>> result;
        for (auto& [key, versions] : entriesByKey) {
            std::sort(
                versions.begin(),
                versions.end(),
                [](const VersionEntry& left, const VersionEntry& right) { return left.seq < right.seq; }
            );
            versions.erase(
                std::unique(
                    versions.begin(),
                    versions.end(),
                    [](const VersionEntry& left, const VersionEntry& right) {
                        return left.seq == right.seq && left.sourceNodeId == right.sourceNodeId && left.timestampNs == right.timestampNs && left
                           .flags == right.flags && left.value == right.value;
                    }
                ),
                versions.end()
            );
            if (versions.empty() || versions.back().seq <= effectiveTargetSeq) { continue; }

            const auto pos = std::upper_bound(
                versions.begin(),
                versions.end(),
                effectiveTargetSeq,
                [](uint64_t seq, const VersionEntry& e) { return seq < e.seq; }
            );

            std::optional<VersionEntry> prev;
            if (pos != versions.begin()) { prev = *std::prev(pos); }

            result.emplace_back(std::vector<uint8_t>(key.begin(), key.end()), std::move(prev));
        }

        return result;
    }

    void VersionLog::seedCommittedSeq(uint64_t seq) {
        if (impl_) {
            impl_->waitForRecovery();
            impl_->resetCommittedSeq(seq);
        }
    }

    VersionLogSnapshot VersionLog::snapshot() const noexcept {
        VersionLogSnapshot out;
        if (!impl_) { return out; }

        std::array<VersionLog::Impl::ParallelLane*, 64> lanes{};
        size_t laneCount = 0;
        {
            std::lock_guard writeLock{impl_->writeMu_};
            std::shared_lock residentLock{impl_->residentMu_};
            std::shared_lock segmentLock{impl_->segmentMu_};
            out.syncMode = static_cast<uint8_t>(impl_->opts_.syncMode);
            out.codec = static_cast<uint8_t>(impl_->opts_.codec);
            out.zstdCompressionLevel = impl_->opts_.zstdCompressionLevel;
            out.groupN = impl_->opts_.groupN;
            out.groupMicros = impl_->opts_.groupMicros;
            out.groupBytes = impl_->opts_.groupBytes;
            out.asyncMaxPendingBytes = impl_->opts_.asyncMaxPendingBytes;
            out.indexedKeys = impl_->residentIndex_.size();
            out.indexedEntries = impl_->indexedEntries_.load(std::memory_order_relaxed);
            out.rollbackEntries = impl_->rollbackEntries_.load(std::memory_order_relaxed);
            out.pendingWrites = impl_->pendingWrites_.size();
            out.pendingBytes = impl_->pendingBytes_;
            out.durableBytes = impl_->knownWrittenBytes_;
            out.segmentCount = impl_->segments_.size();
            out.activeSegmentBytes = impl_->activeSegmentBytes_;
            out.retentionDays = impl_->opts_.retentionDays;
            out.retentionMinCommitSeq = impl_->opts_.retentionMinCommitSeq;
            out.flushThreadRunning = impl_->flushThread_.joinable();
            out.recoveryDurationMicros = impl_->recoveryDurationMicros_.load(std::memory_order_relaxed);
            out.recoveredSegmentCount = impl_->recoveredSegmentCount_.load(std::memory_order_relaxed);
            out.recoveredEntryCount = impl_->recoveredEntryCount_.load(std::memory_order_relaxed);
            out.sidecarFallbackCount = impl_->sidecarFallbackCount_.load(std::memory_order_relaxed);
            out.sidecarRebuildFailures = impl_->sidecarRebuildFailures_.load(std::memory_order_relaxed);
            out.retentionPrunedSegments = impl_->retentionPrunedSegments_.load(std::memory_order_relaxed);
            out.retentionBaseEntriesWritten = impl_->retentionBaseEntriesWritten_.load(std::memory_order_relaxed);
            out.parallelQueueRejects = impl_->parallelQueueRejects_.load(std::memory_order_relaxed);
            out.parallelLaneCount = impl_->parallelLanes_.size();
            for (const auto& lane : impl_->parallelLanes_) {
                if (laneCount >= lanes.size()) { break; }
                lanes[laneCount++] = lane.get();
            }
        }
        for (size_t i = 0; i < laneCount; ++i) {
            auto* lane = lanes[i];
            std::lock_guard laneLock{lane->mutex};
            out.parallelPendingWrites += lane->pendingWrites.size();
            if (impl_->opts_.parallelPendingLimitScope != VLogParallelPendingLimitScope::GLOBAL) {
                out.parallelPendingBytes += lane->pendingBytes;
            }
        }
        if (impl_->opts_.parallelPendingLimitScope == VLogParallelPendingLimitScope::GLOBAL) {
            std::lock_guard pendingLock{impl_->parallelQueueMu_};
            out.parallelPendingBytes = impl_->parallelPendingBytes_;
        }
        return out;
    }

    void VersionLog::forceSync() {
        if (!impl_) { return; }
        std::unique_lock appendLifecycleLock{impl_->appendLifecycleMu_};
        impl_->waitForRecovery();
        impl_->joinRecoveryWorker();

        if (impl_->usesTrueParallelWrites()) {
            impl_->checkAsyncError();
            impl_->stopParallelWorkers();
            impl_->forceSyncParallelLanes();
            impl_->startParallelWorkers();
            return;
        }

        if (impl_->opts_.syncMode == VLogSyncMode::SYNC) {
            std::lock_guard lock{impl_->writeMu_};
            impl_->checkAsyncError();
            if (!impl_->file_) { return; }
            flushChecked(impl_->file_);
            fdatasyncChecked(impl_->file_);
            impl_->writeTailFile(impl_->segmentPath(impl_->activeSegmentId_), impl_->activeSegmentBytes_, true);
            return;
        }

        impl_->stopAsyncWorker();

        {
            std::lock_guard lock{impl_->writeMu_};
            impl_->checkAsyncError();
            if (!impl_->file_) { return; }
            flushChecked(impl_->file_);
            fdatasyncChecked(impl_->file_);
            impl_->writeTailFile(impl_->segmentPath(impl_->activeSegmentId_), impl_->activeSegmentBytes_, true);
            impl_->closing_ = false;
        }

        impl_->startAsyncWorkerIfNeeded();
    }

    void VersionLog::close() {
        if (!impl_) { return; }
        std::unique_lock appendLifecycleLock{impl_->appendLifecycleMu_};
        std::exception_ptr recoveryError;
        try { impl_->waitForRecovery(); }
        catch (...) { recoveryError = std::current_exception(); }
        impl_->joinRecoveryWorker();
        impl_->stopAsyncWorker();

        if (impl_->usesTrueParallelWrites()) {
            impl_->stopParallelWorkers();
            const auto asyncError = impl_->asyncError_;
            impl_->closeParallelLanes();
            impl_->pruneClosedSegments();
            if (recoveryError) { std::rethrow_exception(recoveryError); }
            if (asyncError) { std::rethrow_exception(asyncError); }
            return;
        }
        impl_->pruneClosedSegments();

        std::exception_ptr asyncError;
        {
            std::lock_guard lock{impl_->writeMu_};
            asyncError = impl_->asyncError_;
            if (!impl_->file_) {
                if (recoveryError) { std::rethrow_exception(recoveryError); }
                if (asyncError) { std::rethrow_exception(asyncError); }
                return;
            }
            flushChecked(impl_->file_);
            fdatasyncChecked(impl_->file_);
            impl_->writeTailFile(impl_->segmentPath(impl_->activeSegmentId_), impl_->activeSegmentBytes_, true);
            impl_->writeActiveSegmentIndexLocked();
            FILE* file = impl_->file_;
            impl_->file_ = nullptr;
            closeChecked(file);
        }
        if (recoveryError) { std::rethrow_exception(recoveryError); }
        if (asyncError) { std::rethrow_exception(asyncError); }
    }
} // namespace akkaradb::engine::vlog
