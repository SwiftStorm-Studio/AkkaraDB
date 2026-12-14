/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// Included inside AkkEngine::Impl: cluster read authority, snapshots and cursors.
enum class QueryAction : uint8_t { SCAN, COUNT, HISTORY, GET_AT, NEXT, CLOSE, PIN, KEEP_ALIVE,
    SNAPSHOT_SCAN, SNAPSHOT_COUNT, VALIDATE, ACTIVATE, STRIPE_REVISIONS, SNAPSHOT_MODULE };
static constexpr size_t QUERY_PAGE_BYTES = 1024 * 1024;
// The previously unused sequence word in range-scan requests carries an
// optional key-only bit and an owner row cap. Older owners return full rows.
static constexpr uint64_t QUERY_KEYS_ONLY = uint64_t{1} << 63;
using OffsetProjection = detail::QueryIndexReader::OffsetProjection;
static constexpr size_t QUERY_PROJECTION_BYTES = 2 * sizeof(uint32_t) + sizeof(uint64_t);
static constexpr size_t QUERY_REDUCTION_BYTES = sizeof(uint32_t);
#include "ClusterQuerySources.inc"
struct RemoteQueryPins {
    Impl* engine;
    std::vector<std::pair<uint64_t, std::array<uint8_t, 16>>> peers;
    ~RemoteQueryPins() {
        for (const auto& [node, token] : peers) {
            try {
                cluster::ForwardRequest request; request.timeoutMs = 100;
                request.deduplicationId.nonce = token;
                request.entries.push_back({{}, {static_cast<uint8_t>(QueryAction::CLOSE)}});
                (void)engine->sendReadQuery(node, std::move(request));
            } catch (...) {} // Remote TTL reclaims unreachable pins.
        }
    }
    void renew() {
        for (const auto& [node, token] : peers) {
            cluster::ForwardRequest request; request.deduplicationId.nonce = token;
            request.entries.push_back({{}, {static_cast<uint8_t>(QueryAction::KEEP_ALIVE)}});
            (void)engine->sendReadQuery(node, std::move(request));
        }
    }
};
#include "ClusterQueryModules.inc"
struct QuerySession {
    std::mutex mutex;
    std::chrono::steady_clock::time_point expires;
    std::chrono::steady_clock::time_point maxLifetime;
    uint64_t epoch = 0;
    bool awaitingAcceptance = false, validated = false, countOnly = false, prepared = false;
    std::vector<QuerySnapshotStamp> stamps;
    std::atomic<bool> cancelled{false};
    std::optional<ModuleInvocation> module;
    bool streaming = false, pinOnly = false, started = false, finished = false, failed = false;
    uint64_t nextOffset = 0, replayOffset = UINT64_MAX;
    size_t recordOffset = 0;
    core::ArenaGenerator<std::vector<uint8_t>> producer;
    core::ArenaGenerator<std::vector<uint8_t>>::iterator position;
    std::vector<uint8_t> replay;
    std::shared_ptr<void> gcPin;
    std::shared_ptr<RemoteQueryPins> remotePins;
    std::unique_ptr<detail::ClusterQuerySpool> spool;
};
std::atomic<uint64_t> querySpoolBytes{0};
std::mutex querySessionsMu;
std::map<std::array<uint8_t, 16>, std::shared_ptr<QuerySession>> querySessions;
std::jthread queryReaper;

void reapQuerySessions() {
    std::vector<std::shared_ptr<QuerySession>> retired;
    {
        std::lock_guard lock{querySessionsMu};
        const auto now = std::chrono::steady_clock::now();
        for (auto it = querySessions.begin(); it != querySessions.end();) {
            std::unique_lock sessionLock{it->second->mutex, std::try_to_lock};
            if (sessionLock.owns_lock() && (it->second->expires <= now || it->second->maxLifetime <= now)) {
                retired.push_back(std::move(it->second)); it = querySessions.erase(it);
            } else { ++it; }
        }
    }
}
void clearQuerySessions() {
    decltype(querySessions) retired;
    { std::lock_guard lock{querySessionsMu}; retired.swap(querySessions); }
}
void startQueryReaper() {
    queryReaper = std::jthread([this](std::stop_token stop) {
        while (!stop.stop_requested()) {
            reapQuerySessions();
            std::unique_lock lock{lifecycleMu};
            lifecycleCv.wait_for(lock, std::chrono::seconds{1}, [&] { return stop.stop_requested(); });
        }
    });
}

static std::vector<uint8_t> materializeQueryValue(uint8_t flags, std::span<const uint8_t> value, blob::BlobManager* blobs) {
    if ((flags & MemHdr16::FLAG_BLOB) == 0) { return {value.begin(), value.end()}; }
    if (!blobs || value.size() < blob::BLOB_REF_SIZE) { throw std::runtime_error("Cluster query: historical Blob is unavailable"); }
    const auto [id, size, crc] = blob::decodeBlobRef(value.data());
    auto result = blobs->read(id, crc);
    if (result.size() != size) { throw std::runtime_error("Cluster query: Blob is unavailable"); }
    return result;
}
static core::ArenaGenerator<VersionEntry> materializedHistory(core::ArenaGenerator<VersionEntry> entries,
    std::shared_ptr<StorageState> storage, blob::BlobManager::ReadPin blobPin) {
    (void)blobPin;
    for (const auto& original : entries) {
        auto entry = original;
        if ((entry.flags & MemHdr16::FLAG_TOMBSTONE) != 0) { entry.value.clear(); }
        else { entry.value = materializeQueryValue(entry.flags, entry.value, storage->blobManager.get()); }
        entry.flags &= static_cast<uint8_t>(~MemHdr16::FLAG_BLOB);
        co_yield std::move(entry);
    }
}
core::ArenaGenerator<VersionEntry> stripeHistory(std::vector<uint8_t> key,
    std::map<uint64_t, std::pair<VersionEntry, StripeMetadata>> revisions,
    std::shared_ptr<void> gcPin, std::shared_ptr<StorageState> storage) {
    (void)gcPin; (void)storage;
    for (auto& [seq, item] : revisions) {
        auto& [entry, metadata] = item;
        entry.seq = seq;
        entry.sourceNodeId = metadata.rollback ? vlog::ROLLBACK_NODE : metadata.originNodeId;
        entry.timestampNs = metadata.timestampNs;
        entry.flags = static_cast<uint8_t>((metadata.tombstone ? MemHdr16::FLAG_TOMBSTONE : 0) |
            (metadata.rollback ? vlog::VLOG_FLAG_ROLLBACK : 0) | (entry.flags & vlog::VLOG_FLAG_RETENTION_BASE));
        if (!metadata.tombstone) {
            auto value = readStripeValueFromMetadata(key, metadata, false);
            if (!value) { throw std::runtime_error("Cluster query: historical STRIPE value is unavailable"); }
            entry.value = std::move(*value);
        }
        co_yield std::move(entry);
    }
}
core::ArenaGenerator<VersionEntry> publicHistoryLocal(std::span<const uint8_t> key) {
    if (usesPartitionRaft()) {
        auto& child = requireLocalPartition(key);
        child.impl_->clusterRuntime->queryReadBarrier();
        return child.impl_->publicHistoryLocal(key);
    }
    auto transactionRead = distributedReadAdmission(key, {}, true);
    std::shared_lock storageLock{storageMu};
    if (!versionLog) { return {}; }
    if (clusterReplicationMode != cluster::ReplicationMode::STRIPE) {
        auto blobPin = blobManager ? blobManager->pinReads() : blob::BlobManager::ReadPin{};
        return materializedHistory(versionLog->history(key), storage, std::move(blobPin));
    }
    auto gcPin = pinStripeQuery();
    auto keyLock = stripeKeys.lock(key);
    checkStripeHealthy();
    std::map<uint64_t, std::pair<VersionEntry, StripeMetadata>> revisions;
    for (const auto& entry : versionLog->history(stripeMetaKey(key))) {
        auto metadata = decodeStripeMetadata(entry.value);
        if (metadata) { *metadata = effectiveStripeMetadata(key, *metadata); }
        if (!metadata || metadata->logicalSeq == 0) { throw std::runtime_error("Cluster query: invalid STRIPE history"); }
        auto saved = entry; saved.value.clear();
        auto [it, inserted] = revisions.try_emplace(metadata->logicalSeq, std::move(saved), *metadata);
        if (!inserted) { it->second.second = std::move(*metadata); }
    }
    return stripeHistory({key.begin(), key.end()}, std::move(revisions), std::move(gcPin), storage);
}

std::optional<VersionEntry> publicVersionAtLocal(std::span<const uint8_t> key, uint64_t seq) {
    if (usesPartitionRaft()) {
        auto& child = requireLocalPartition(key);
        child.impl_->clusterRuntime->queryReadBarrier();
        return child.impl_->publicVersionAtLocal(key, seq);
    }
    auto transactionRead = distributedReadAdmission(key, {}, true);
    std::optional<cluster::detail::KeyedMutex::Guard> keyLock;
    if (clusterReplicationMode == cluster::ReplicationMode::STRIPE) { keyLock.emplace(stripeKeys.lock(key)); }
    std::shared_lock storageLock{storageMu};
    if (!versionLog) { return {}; }
    if (clusterReplicationMode == cluster::ReplicationMode::STRIPE) {
        auto gcPin = pinStripeQuery();
        checkStripeHealthy();
        const auto metadata = stripeMetadataAt(key, seq);
        if (!metadata || metadata->tombstone) { return {}; }
        auto value = readStripeValueFromMetadata(key, *metadata, false);
        if (!value) { throw std::runtime_error("Cluster query: historical STRIPE value is unavailable"); }
        return VersionEntry{.seq = metadata->logicalSeq, .value = std::move(*value)};
    }
    auto entry = versionLog->getAt(key, seq);
    if (!entry || (entry->flags & MemHdr16::FLAG_TOMBSTONE) != 0) { return {}; }
    auto value = resolveValue(entry->flags, entry->value);
    if (!value) { throw std::runtime_error("Cluster query: historical Blob is unavailable"); }
    entry->flags &= static_cast<uint8_t>(~MemHdr16::FLAG_BLOB);
    entry->value = std::move(*value);
    return entry;
}

static core::ArenaGenerator<VersionEntry> singleQueryVersion(VersionEntry entry) { co_yield std::move(entry); }
static core::ArenaGenerator<std::vector<uint8_t>> encodeQueryHistory(core::ArenaGenerator<VersionEntry> history) {
    for (const auto& entry : history) {
        std::vector<uint8_t> bytes;
        pushU64(bytes, entry.seq); pushU64(bytes, entry.sourceNodeId); pushU64(bytes, entry.timestampNs);
        bytes.push_back(entry.flags); pushU64(bytes, entry.value.size()); bytes.insert(bytes.end(), entry.value.begin(), entry.value.end());
        co_yield std::move(bytes);
    }
}
static std::optional<uint64_t> projectQueryRecord(std::vector<uint8_t>& value, OffsetProjection projection) {
    const auto fieldCount = projection.fieldCount;
    const size_t header = (2 + static_cast<size_t>(fieldCount)) * sizeof(uint32_t);
    uint32_t magic, size;
    size_t cursor = 0;
    if (value.size() < header || !pullU32(value, cursor, magic) || magic != projection.magic ||
        !pullU32(value, cursor, size) || value.size() - header != size) { return std::nullopt; }

    std::array<uint32_t, 65> offsets;
    for (size_t i = 0; i < fieldCount; ++i) {
        if (!pullU32(value, cursor, offsets[i])) { return std::nullopt; }
    }
    offsets[fieldCount] = size;
    uint64_t order = 0;
    if (projection.reduction != OffsetProjection::Reduction::none) {
        const auto field = static_cast<size_t>(std::countr_zero(projection.mask));
        const auto start = offsets[field], end = offsets[field + 1];
        if (start > end || end > size || end - start != projection.width) { return std::nullopt; }
        for (unsigned i = 0; i < projection.width; ++i) {
            order |= static_cast<uint64_t>(value[header + start + i]) << (8 * i);
        }
        if (projection.signedOrder) { order ^= uint64_t{1} << (8 * projection.width - 1); }
    }
    std::array<uint32_t, 64> projectedOffsets;
    uint32_t retained = 0;
    for (size_t i = 0; i < fieldCount; ++i) {
        if (offsets[i] > offsets[i + 1]) { return order; }
        projectedOffsets[i] = retained;
        if (projection.mask & (uint64_t{1} << i)) { retained += offsets[i + 1] - offsets[i]; }
    }
    if (retained == size) { return order; }
    std::vector<uint8_t> projected;
    projected.reserve(header + retained);
    pushU32(projected, magic);
    pushU32(projected, retained);
    for (size_t i = 0; i < fieldCount; ++i) { pushU32(projected, projectedOffsets[i]); }
    for (size_t i = 0; i < fieldCount; ++i) {
        if (projection.mask & (uint64_t{1} << i)) {
            projected.insert(projected.end(), value.begin() + header + offsets[i], value.begin() + header + offsets[i + 1]);
        }
    }
    value = std::move(projected);
    return order;
}

core::ArenaGenerator<std::vector<uint8_t>> encodeQueryRecords(core::ArenaGenerator<OwnedQueryRecord> records,
    bool countOnly, bool stripe, bool filterOwner, std::shared_ptr<void> gcPin, uint64_t epoch, uint64_t scanOptions = 0,
    OffsetProjection projection = {}) {
    (void)gcPin;
    const bool includeValues = !countOnly && !(scanOptions & QUERY_KEYS_ONLY);
    const bool reduce = projection.reduction != OffsetProjection::Reduction::none;
    const bool minimum = projection.reduction == OffsetProjection::Reduction::minimum;
    std::optional<uint64_t> bestOrder;
    std::vector<uint8_t> best;
    auto rowsLeft = scanOptions & ~QUERY_KEYS_ONLY;
    for (const auto& record : records) {
        if (reduce) { cluster::detail::ReconfigurationDeadline::check(); }
        if (epoch != clusterRuntime->configurationEpoch()) { throw std::runtime_error("Cluster query: configuration changed while reading fixed sources"); }
        if (filterOwner && clusterRuntime->ownerNodeId(record.key) != nodeId) { continue; }
        std::vector<uint8_t> key, value;
        if (stripe) {
            auto publicKey = publicKeyFromStripeMetaKey(record.key);
            auto metadata = decodeStripeMetadata(record.value);
            if (!publicKey || !metadata) { throw std::runtime_error("Cluster query: invalid STRIPE metadata"); }
            if (metadata->tombstone) { continue; }
            key = std::move(*publicKey);
            if (includeValues) {
                *metadata = effectiveStripeMetadata(key, *metadata);
                auto decoded = readStripeValueFromMetadata(key, *metadata, false);
                if (!decoded) { throw std::runtime_error("Cluster query: STRIPE value unavailable"); }
                value = std::move(*decoded);
            }
        } else { key = record.key; if (includeValues) { value = materializeQueryValue(record.flags, record.value, record.blobs); } }
        const auto order = projection.mask ? projectQueryRecord(value, projection) : std::nullopt;
        if (reduce && order && bestOrder && (minimum ? *order >= *bestOrder : *order <= *bestOrder)) { continue; }
        std::vector<uint8_t> bytes;
        if (!countOnly) { pushU64(bytes, key.size()); pushU64(bytes, value.size()); bytes.insert(bytes.end(), key.begin(), key.end()); bytes.insert(bytes.end(), value.begin(), value.end()); }
        if (reduce && order) {
            bestOrder = order;
            best = std::move(bytes);
            continue;
        }
        co_yield std::move(bytes);
        // Let the coordinator apply the ordinary field decoder to a malformed
        // candidate. A partial extremum must never hide a decode failure.
        if (reduce) { co_return; }
        if (rowsLeft != 0 && --rowsLeft == 0) { co_return; }
    }
    if (bestOrder) { co_yield std::move(best); }
}

cluster::ForwardResponse receiveReadQuery(const cluster::ForwardRequest& request) {
    const auto& input = request.entries.at(0);
    if (input.value.empty() || input.value[0] > static_cast<uint8_t>(QueryAction::SNAPSHOT_MODULE)) {
        throw std::invalid_argument("Cluster query: malformed action");
    }
    const auto action = static_cast<QueryAction>(input.value[0]);
    cluster::ForwardResponse response;
    response.success = true;
    const auto now = std::chrono::steady_clock::now();
    cluster::detail::ReconfigurationDeadline budget{request.timeoutMs};
    if (action == QueryAction::STRIPE_REVISIONS) {
        size_t position = 1;
        uint64_t generation, epoch, cut;
        if (clusterReplicationMode != cluster::ReplicationMode::STRIPE || !input.key.empty() ||
            !pullU64(input.value, position, generation) || !pullU64(input.value, position, epoch) ||
            !pullU64(input.value, position, cut) || position != input.value.size() || !generation || !epoch || !cut) {
            throw std::invalid_argument("Cluster placement: malformed retained-revision request");
        }
        for (;;) {
            cluster::detail::ReconfigurationDeadline::check();
            if (clusterRuntime->stripeMetadataRaftStats().appliedStateMachineSeq >= cut) {
                const auto placement = clusterRuntime->placementState(false);
                if (placement.pendingGeneration != generation || placement.generation != epoch) {
                    throw std::runtime_error("Cluster placement: retained-revision migration changed");
                }
                break;
            }
            if (placementClosing()) { throw std::runtime_error("Cluster placement: closing while catching up history source"); }
            std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
        auto session = std::make_shared<QuerySession>();
        session->epoch = epoch; session->streaming = true; session->gcPin = pinStripeQuery();
        const std::vector<uint8_t> start{0, 'A', 'K', 'S', 'M', '1'}, end{0, 'A', 'K', 'S', 'M', '2'};
        auto source = captureQuerySource(start, end);
        vlog::VersionLog::RecordSnapshot retention;
        { std::lock_guard writeLock{writeMu}; if (source.storage->versionLog) { retention = source.storage->versionLog->captureRecords(); } }
        session->producer = encodeQueryRecords(stripeMigrationRevisionStream(std::move(source), std::move(retention)),
            false, false, false, {}, epoch);
        session->expires = std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
        session->maxLifetime = std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.queryCursorMaxLifetimeMs};
        std::array<uint8_t, 16> token{};
        {
            std::lock_guard lock{querySessionsMu};
            if (querySessions.size() >= opts.cluster.runtime.queryMaxOpenCursors) { throw std::runtime_error("Cluster query: cursor limit exceeded"); }
            do { crypto::secureRandom(token); } while (querySessions.contains(token));
            querySessions.emplace(token, std::move(session));
        }
        response.value.assign(token.begin(), token.end()); pushU64(response.value, UINT64_MAX); pushU64(response.value, UINT64_MAX);
        return response;
    }
    if (action == QueryAction::PIN) {
        if (!input.key.empty() || input.value.size() != 1 || clusterReplicationMode != cluster::ReplicationMode::STRIPE) { throw std::invalid_argument("Cluster query: invalid retention pin request"); }
        auto session = std::make_shared<QuerySession>(); session->pinOnly = true; session->gcPin = pinStripeQuery();
        session->expires = now + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
        session->maxLifetime = now + std::chrono::milliseconds{opts.cluster.runtime.queryCursorMaxLifetimeMs};
        std::array<uint8_t, 16> token{};
        { std::lock_guard lock{querySessionsMu};
          if (querySessions.size() >= opts.cluster.runtime.queryMaxOpenCursors) { throw std::runtime_error("Cluster query: cursor limit exceeded"); }
          do { crypto::secureRandom(token); } while (querySessions.contains(token)); querySessions.emplace(token, std::move(session)); }
        response.value.assign(token.begin(), token.end()); return response;
    }
    if (action == QueryAction::NEXT || action == QueryAction::CLOSE || action == QueryAction::KEEP_ALIVE ||
        action == QueryAction::VALIDATE || action == QueryAction::ACTIVATE) {
        uint64_t offset = 0;
        size_t position = 1;
        const bool malformed = action == QueryAction::NEXT
            ? !pullU64(input.value, position, offset) || position != input.value.size()
            : action == QueryAction::VALIDATE ? input.value.size() != 2 && input.value.size() != 18
            : action == QueryAction::ACTIVATE ? false
            : input.value.size() != 1;
        if (!input.key.empty() || malformed) {
            throw std::invalid_argument("Cluster query: malformed cursor request");
        }
        std::shared_ptr<QuerySession> session;
        {
            std::lock_guard lock{querySessionsMu};
            const auto it = querySessions.find(request.deduplicationId.nonce);
            if (it == querySessions.end()) {
                if (action == QueryAction::CLOSE) { return response; }
                throw std::runtime_error("Cluster query: cursor is expired or unknown");
            }
            session = it->second;
            if (action == QueryAction::CLOSE) {
                session->cancelled.store(true, std::memory_order_relaxed);
                querySessions.erase(it);
            }
        }
        if (action == QueryAction::CLOSE) { return response; }
        std::lock_guard lock{session->mutex};
        if (session->expires <= std::chrono::steady_clock::now() || session->maxLifetime <= std::chrono::steady_clock::now()) { throw std::runtime_error("Cluster query: cursor expired"); }
        if (action == QueryAction::KEEP_ALIVE) {
            if (!session->pinOnly) { throw std::invalid_argument("Cluster query: cursor is not a retention pin"); }
            session->expires = now + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs}; return response;
        }
        if (session->pinOnly) { throw std::invalid_argument("Cluster query: retention pin has no result pages"); }
        if (action == QueryAction::VALIDATE) {
            if (!session->awaitingAcceptance) { throw std::invalid_argument("Cluster query: snapshot is already activated"); }
            if (input.value.size() < 2 || input.value[1] > 2 || input.value.size() != (input.value[1] == 2 ? 18 : 2)) {
                throw std::invalid_argument("Cluster query: invalid snapshot validation policy");
            }
            std::optional<cluster::ClusterTransactionId> barrier;
            if (input.value[1] == 2) { barrier.emplace(); std::copy_n(input.value.begin() + 2, 16, barrier->begin()); }
            session->validated = session->epoch == clusterRuntime->configurationEpoch() &&
                validateQuerySnapshot(session->stamps, input.value[1] == 1, barrier);
            response.value.push_back(session->validated ? 1 : 0);
            session->expires = std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
            return response;
        }
        if (action == QueryAction::ACTIVATE) {
            if (!session->awaitingAcceptance || !session->validated) { throw std::invalid_argument("Cluster query: snapshot is not validated"); }
            if (session->module) {
                auto& call = *session->module;
                const auto right = ModuleView{input.value}.subspan(1);
                if (!(call.module.descriptor.capabilities & Module::join) && !right.empty()) {
                    throw std::invalid_argument("Cluster query: unexpected join input");
                }
                chargeModuleBytes(call.budget, right.size());
                for (auto check = right; !check.empty();) { (void)nextModuleValue(check); }
                call.right.assign_range(right);
                session->producer = runModule(std::move(session->producer), std::move(call), session->cancelled);
                session->module.reset();
            }
            else if (input.value.size() != 1) { throw std::invalid_argument("Cluster query: unexpected activation data"); }
            session->awaitingAcceptance = false;
            if (session->epoch != clusterRuntime->configurationEpoch()) { throw std::runtime_error("Cluster query: configuration changed before activation"); }
            if (session->countOnly || session->prepared) {
                uint64_t records = 0;
                try {
                    for (const auto& record : session->producer) {
                        cluster::detail::ReconfigurationDeadline::check();
                        if (!session->countOnly) { session->spool->append(record); }
                        if (records == UINT64_MAX) { throw std::overflow_error("Cluster query: count overflow"); }
                        ++records;
                    }
                    cluster::detail::ReconfigurationDeadline::check();
                    session->producer = {}; session->stamps.clear();
                    session->remotePins.reset(); session->gcPin.reset(); session->streaming = false;
                    if (session->countOnly) { pushU64(response.value, records); }
                    else {
                        response.value.assign(request.deduplicationId.nonce.begin(), request.deduplicationId.nonce.end());
                        pushU64(response.value, session->spool->size()); pushU64(response.value, records);
                    }
                } catch (...) {
                    session->failed = true; session->producer = {}; session->stamps.clear();
                    session->remotePins.reset(); session->gcPin.reset(); throw;
                }
            } else {
                session->stamps.clear();
                response.value.assign(request.deduplicationId.nonce.begin(), request.deduplicationId.nonce.end());
                pushU64(response.value, UINT64_MAX); pushU64(response.value, UINT64_MAX);
            }
            session->expires = std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
            return response;
        }
        if (session->awaitingAcceptance || session->countOnly || session->failed) {
            throw std::runtime_error("Cluster query: snapshot has no readable result pages");
        }
        if (session->streaming) {
            if (session->failed) { throw std::runtime_error("Cluster query: streaming cursor failed; start a new query"); }
            try {
                if (session->epoch != clusterRuntime->configurationEpoch()) { throw std::runtime_error("Cluster query: configuration changed during streaming"); }
                if (session->remotePins) { session->remotePins->renew(); }
                if (offset == session->replayOffset) { response.value = session->replay; return response; }
                if (offset != session->nextOffset) { throw std::invalid_argument("Cluster query: non-sequential streaming offset"); }
                response.value.push_back(0);
                while (response.value.size() <= QUERY_PAGE_BYTES && !session->finished) {
                    cluster::detail::ReconfigurationDeadline::check();
                    if (!session->started) { session->position = session->producer.begin(); session->started = true; }
                    if (session->position == std::default_sentinel) { session->finished = true; break; }
                    const auto& record = *session->position;
                    const auto count = std::min(record.size() - session->recordOffset, QUERY_PAGE_BYTES + 1 - response.value.size());
                    response.value.insert(response.value.end(), record.begin() + static_cast<std::ptrdiff_t>(session->recordOffset),
                        record.begin() + static_cast<std::ptrdiff_t>(session->recordOffset + count));
                    session->recordOffset += count;
                    if (session->recordOffset == record.size()) { session->recordOffset = 0; ++session->position; }
                    if (response.value.size() == QUERY_PAGE_BYTES + 1) { break; }
                }
                if (session->finished) { response.value[0] = 1; session->producer = {}; session->remotePins.reset(); session->gcPin.reset(); }
                session->replayOffset = offset;
                session->nextOffset += response.value.size() - 1;
                session->replay = response.value;
                session->expires = now + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
                return response;
            } catch (...) { session->failed = true; session->producer = {}; session->remotePins.reset(); session->gcPin.reset(); throw; }
        }
        if (offset > session->spool->size()) { throw std::invalid_argument("Cluster query: offset exceeds snapshot"); }
        response.value = session->spool->read(offset, static_cast<size_t>(std::min<uint64_t>(
            QUERY_PAGE_BYTES, session->spool->size() - offset)));
        session->expires = now + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
        return response;
    }
    if (input.value.size() < 31 || input.value[2] > static_cast<uint8_t>(cluster::QueryResultMode::STREAMING) || input.value[1] > static_cast<uint8_t>(cluster::ClusterReadMode::OWNER_LINEARIZABLE)) {
        throw std::invalid_argument("Cluster query: malformed open request");
    }
    const auto readMode = static_cast<cluster::ClusterReadMode>(input.value[1]);
    const bool snapshot = action == QueryAction::SNAPSHOT_SCAN || action == QueryAction::SNAPSHOT_COUNT ||
        action == QueryAction::SNAPSHOT_MODULE;
    const bool countOnly = action == QueryAction::COUNT || action == QueryAction::SNAPSHOT_COUNT;
    if (snapshot && readMode != cluster::ClusterReadMode::OWNER_LINEARIZABLE) {
        throw std::invalid_argument("Cluster query: global snapshot requires authoritative reads");
    }
    size_t position = 3;
    uint64_t epoch, term, seq;
    uint32_t endSize;
    std::vector<uint8_t> end;
    if (!pullU64(input.value, position, epoch) || !pullU64(input.value, position, term) ||
        !pullU64(input.value, position, seq) || !pullU32(input.value, position, endSize) ||
        !pullBytes(input.value, position, endSize, end)) {
        throw std::invalid_argument("Cluster query: malformed bounds");
    }
    std::vector<uint16_t> expectedPartitions;
    if (usesPartitionRaft() && (action == QueryAction::SCAN || action == QueryAction::COUNT || snapshot)) {
        uint32_t count = 0;
        if (!pullU32(input.value, position, count) || count == 0 || count > clusterConfig.partition().partitionCount) {
            throw std::invalid_argument("Cluster query: missing partition coverage");
        }
        for (uint32_t i = 0; i < count; ++i) {
            uint32_t index = 0;
            if (!pullU32(input.value, position, index) || index >= clusterConfig.partition().partitionCount ||
                std::ranges::find(expectedPartitions, index) != expectedPartitions.end()) {
                throw std::invalid_argument("Cluster query: invalid partition coverage");
            }
            expectedPartitions.push_back(static_cast<uint16_t>(index));
        }
    }
    OffsetProjection projection;
    std::optional<ModuleInvocation> invocation;
    if (action == QueryAction::SNAPSHOT_MODULE) {
        if (seq || input.key.size() != Module::Prefix{}.size() || end != moduleRangeEnd(input.key)) {
            throw std::invalid_argument("Cluster query: invalid module scan bounds");
        }
        Module::Prefix table;
        std::ranges::copy(input.key, table.begin());
        invocation = prepareModule(table, ModuleView{input.value}.subspan(position));
    }
    else if (position != input.value.size()) {
        if ((action != QueryAction::SCAN && action != QueryAction::SNAPSHOT_SCAN) || (seq & QUERY_KEYS_ONLY) ||
            !pullU32(input.value, position, projection.magic) || !pullU32(input.value, position, projection.fieldCount) ||
            !pullU64(input.value, position, projection.mask)) {
            throw std::invalid_argument("Cluster query: invalid scan projection");
        }
        if (position != input.value.size()) {
            uint32_t reduction = 0;
            if (seq != 0 || !pullU32(input.value, position, reduction) || position != input.value.size() ||
                (reduction & 0xFFFE0000U) != 0 || (reduction & 0xFF) == 0) {
                throw std::invalid_argument("Cluster query: invalid scan reduction");
            }
            projection.reduction = static_cast<OffsetProjection::Reduction>(reduction & 0xFF);
            projection.width = static_cast<uint8_t>(reduction >> 8);
            projection.signedOrder = (reduction & (1U << 16)) != 0;
        }
        if (!projection.valid()) { throw std::invalid_argument("Cluster query: invalid scan projection"); }
    }
    const bool stripe = clusterReplicationMode == cluster::ReplicationMode::STRIPE;
    const bool partition = clusterReplicationMode == cluster::ReplicationMode::PARTITIONED;
    if (epoch != clusterRuntime->configurationEpoch()) { throw std::runtime_error("Cluster query: configuration changed"); }
    if (partition && (action == QueryAction::HISTORY || action == QueryAction::GET_AT) &&
        clusterRuntime->ownerNodeId(input.key) != nodeId) { throw std::runtime_error("Cluster query: non-owner history request"); }
    if (stripe) {
        if (clusterRuntime->stripeMetadataLeaderNodeId() != nodeId) { throw std::runtime_error("Cluster query: STRIPE metadata leader changed"); }
        clusterRuntime->queryReadBarrier();
    }
    else if (readMode != cluster::ClusterReadMode::LOCAL_STALE_OK) {
        if (!partition && clusterRuntime->routeTarget(input.key).nodeId != nodeId) {
            throw cluster::ClusterRoutingError(cluster::ClusterRoutingCode::NOT_OWNER, clusterRuntime->routeTarget(input.key));
        }
        if (term != 0 && term != clusterRuntime->raftStats().currentTerm) { throw std::runtime_error("Cluster query: Raft term changed"); }
        // OWNER_ONLY skips Raft ReadIndex, but MIRROR fencing remains mandatory.
        if (readMode == cluster::ClusterReadMode::OWNER_LINEARIZABLE || clusterConfig.consistency().mode != cluster::ConsistencyMode::RAFT_QUORUM) {
            clusterRuntime->queryReadBarrier();
        }
    }
    const auto deadline = now + std::chrono::milliseconds{request.timeoutMs};
    const auto checkDeadline = [&] {
        if (std::chrono::steady_clock::now() >= deadline) { throw std::runtime_error("Cluster query: snapshot preparation timed out"); }
    };
    std::shared_ptr<QuerySession> session;
    std::array<uint8_t, 16> token{};
    if (action != QueryAction::COUNT) {
        session = std::make_shared<QuerySession>();
        session->expires = std::chrono::steady_clock::time_point::max();
        session->maxLifetime = now + std::chrono::milliseconds{opts.cluster.runtime.queryCursorMaxLifetimeMs};
        session->epoch = epoch;
        session->spool = std::make_unique<detail::ClusterQuerySpool>(
            opts.cluster.runtime.transfer.spoolDirectory.empty() ? fs::temp_directory_path() : opts.cluster.runtime.transfer.spoolDirectory,
            querySpoolBytes, opts.cluster.runtime.queryMaxSpoolBytes);
        std::lock_guard lock{querySessionsMu};
        if (querySessions.size() >= opts.cluster.runtime.queryMaxOpenCursors) { throw std::runtime_error("Cluster query: cursor limit exceeded"); }
        do { crypto::secureRandom(token); } while (querySessions.contains(token));
        querySessions.emplace(token, session);
    }
    uint64_t records = 0;
    try {
        core::ArenaGenerator<std::vector<uint8_t>> producer;
        std::shared_ptr<void> gcPin;
        if (stripe) { gcPin = pinStripeQuery(); }
        const bool streaming = snapshot || (action != QueryAction::COUNT && action != QueryAction::GET_AT &&
            static_cast<cluster::QueryResultMode>(input.value[2]) == cluster::QueryResultMode::STREAMING);
        std::shared_ptr<RemoteQueryPins> remotePins;
        if (streaming && stripe) {
            remotePins = std::make_shared<RemoteQueryPins>(); remotePins->engine = this;
            for (const auto& peer : currentPlacement().dataNodes()) {
                if (peer.nodeId == nodeId) { continue; }
                cluster::ForwardRequest pin; pin.entries.push_back({{}, {static_cast<uint8_t>(QueryAction::PIN)}});
                const auto ack = sendReadQuery(peer.nodeId, std::move(pin));
                if (ack.value.size() != 16) { throw std::runtime_error("Cluster query: invalid retention pin reply"); }
                std::array<uint8_t, 16> peerToken{}; std::copy_n(ack.value.begin(), 16, peerToken.begin());
                remotePins->peers.emplace_back(peer.nodeId, peerToken);
            }
        }
        if (action == QueryAction::GET_AT) {
            auto entry = publicVersionAtLocal(input.key, seq);
            if (entry) { producer = encodeQueryHistory(singleQueryVersion(std::move(*entry))); }
        } else if (action == QueryAction::HISTORY) { producer = encodeQueryHistory(publicHistoryLocal(input.key)); }
        else {
            auto begin = stripe ? stripeMetaKey(input.key) : input.key;
            auto finish = stripe ? (end.empty() ? std::vector<uint8_t>{0, 'A', 'K', 'S', 'M', '2'} : stripeMetaKey(end)) : end;
            const auto scanOptions = action == QueryAction::SCAN || action == QueryAction::SNAPSHOT_SCAN ? seq : 0;
            producer = encodeQueryRecords(captureQueryRecords(begin, finish, expectedPartitions, snapshot ? &session->stamps : nullptr), countOnly,
                stripe, partition && !usesPartitionRaft(), std::move(gcPin), epoch, scanOptions, projection);
        }
        if (streaming) {
            session->module = std::move(invocation);
            session->awaitingAcceptance = snapshot;
            session->countOnly = countOnly;
            session->prepared = snapshot && static_cast<cluster::QueryResultMode>(input.value[2]) == cluster::QueryResultMode::PREPARED;
            session->streaming = true; session->producer = std::move(producer);
            session->remotePins = std::move(remotePins); session->gcPin = std::move(gcPin);
            if (!session->prepared) { session->spool.reset(); }
            session->expires = std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
            response.value.assign(token.begin(), token.end()); pushU64(response.value, UINT64_MAX); pushU64(response.value, UINT64_MAX);
            return response;
        }
        for (const auto& record : producer) {
            checkDeadline();
            if (action != QueryAction::COUNT) { session->spool->append(record); }
            if (records == UINT64_MAX) { throw std::overflow_error("Cluster query: count overflow"); }
            ++records;
        }
        checkDeadline();
        if (action == QueryAction::COUNT) { pushU64(response.value, records); }
        else {
            std::lock_guard lock{session->mutex};
            session->expires = std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.queryCursorIdleTimeoutMs};
            response.value.assign(token.begin(), token.end());
            pushU64(response.value, session->spool->size()); pushU64(response.value, records);
        }
        return response;
    }
    catch (...) {
        if (session) { std::lock_guard lock{querySessionsMu}; querySessions.erase(token); }
        throw;
    }
}

cluster::ForwardResponse sendReadQuery(uint64_t target, cluster::ForwardRequest request) {
    request.operation = cluster::ForwardOperation::READ_QUERY;
    request.timeoutMs = request.timeoutMs == 0 ? opts.cluster.runtime.forwardingTimeoutMs :
        std::min(request.timeoutMs, opts.cluster.runtime.forwardingTimeoutMs);
    if (request.entries.size() != 1 || request.entries[0].key.size() > cluster::MAX_FORWARD_PAYLOAD - 64 ||
        request.entries[0].value.size() > cluster::MAX_FORWARD_PAYLOAD - 64 - request.entries[0].key.size()) {
        throw std::length_error("Cluster query: request too large");
    }
    request.timeoutMs = cluster::detail::ReconfigurationDeadline::remaining(request.timeoutMs);
    cluster::ForwardResponse response;
    // The public caller already holds admission through cursor destruction.
    // Local prepared snapshots remain consumable while close waits for them.
    if (target == nodeId) { response = receiveReadQuery(request); }
    else {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds{request.timeoutMs};
        while (true) {
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
            if (remaining <= 0) { throw std::runtime_error("Cluster query: destination unavailable before timeout"); }
            request.timeoutMs = static_cast<uint32_t>(remaining);
            try { response = clusterRuntime->forwardTo(target, request); break; }
            catch (const cluster::ClusterRoutingError& error) {
                // Only wait/retry when the transport guarantees nothing was sent.
                // A lost OPEN response can leave one orphan cursor until its TTL.
                if (error.code != cluster::ClusterRoutingCode::FORWARD_UNAVAILABLE) { throw; }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
    }
    if (!response.success) { throw std::runtime_error("Cluster query failed: " + response.message); }
    return response;
}

std::vector<uint64_t> queryTargets(std::span<const uint8_t> key, bool range) {
    const auto readMode = range && opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT
        ? cluster::ClusterReadMode::OWNER_LINEARIZABLE : opts.cluster.runtime.readMode;
    std::vector<uint64_t> targets;
    if (usesPartitionRaft() && !range) {
        const auto index = partitionIndex(key);
        const auto placement = livePlacement.load();
        const auto response = partitionRpcLeader(index, partitionAdminHeader(PartitionAdmin::STATUS, index, 0), *placement,
            std::chrono::steady_clock::now() + std::chrono::milliseconds{opts.cluster.runtime.forwardingTimeoutMs});
        targets.push_back(response.target.nodeId);
        partitionLeaderHints[index].store(response.target.nodeId, std::memory_order_release);
    }
    else if (clusterReplicationMode == cluster::ReplicationMode::STRIPE) {
        targets.push_back(clusterRuntime->stripeMetadataLeaderNodeId());
    }
    else if (clusterReplicationMode == cluster::ReplicationMode::PARTITIONED && range) {
        for (const auto& node : clusterConfig.dataNodes()) { targets.push_back(node.nodeId); }
    }
    // Replica physical apply sequences are not owner stream revisions.
    else if (clusterReplicationMode == cluster::ReplicationMode::PARTITIONED) {
        targets.push_back(clusterRuntime->ownerNodeId(key));
    }
    else if (readMode == cluster::ClusterReadMode::LOCAL_STALE_OK) { targets.push_back(nodeId); }
    else { targets.push_back(clusterRuntime->routeTarget(key).nodeId); }
    for (const auto target : targets) {
        if (target == 0) { throw std::runtime_error("Cluster query: read authority unavailable"); }
        if (readMode == cluster::ClusterReadMode::OWNER_ONLY && target != nodeId) {
            throw cluster::ClusterRoutingError(cluster::ClusterRoutingCode::NOT_OWNER, clusterRuntime->routeTarget(key),
                "Cluster query requires a remote authority but readMode is OWNER_ONLY");
        }
    }
    return targets;
}

cluster::ForwardRequest openQueryRequest(QueryAction action, std::span<const uint8_t> key,
    std::span<const uint8_t> end, uint64_t seq, std::span<const uint16_t> partitions = {}, OffsetProjection projection = {},
    ModuleView module = {}) {
    cluster::ForwardRequest request;
    auto& entry = request.entries.emplace_back();
    entry.key.assign(key.begin(), key.end());
    entry.value.push_back(static_cast<uint8_t>(action));
    const bool snapshot = action == QueryAction::SNAPSHOT_SCAN || action == QueryAction::SNAPSHOT_COUNT ||
        action == QueryAction::SNAPSHOT_MODULE;
    entry.value.push_back(static_cast<uint8_t>(snapshot ? cluster::ClusterReadMode::OWNER_LINEARIZABLE : opts.cluster.runtime.readMode));
    entry.value.push_back(static_cast<uint8_t>(opts.cluster.runtime.queryResultMode));
    pushU64(entry.value, clusterRuntime->configurationEpoch());
    pushU64(entry.value, !snapshot && clusterConfig.consistency().mode == cluster::ConsistencyMode::RAFT_QUORUM ? clusterRuntime->raftStats().currentTerm : 0);
    pushU64(entry.value, seq);
    if (end.size() > UINT32_MAX) { throw std::length_error("Cluster query: oversized end bound"); }
    pushU32(entry.value, static_cast<uint32_t>(end.size()));
    entry.value.insert(entry.value.end(), end.begin(), end.end());
    if (usesPartitionRaft() && (action == QueryAction::SCAN || action == QueryAction::COUNT || snapshot)) {
        pushU32(entry.value, static_cast<uint32_t>(partitions.size()));
        for (const auto index : partitions) { pushU32(entry.value, index); }
    }
    if (projection.mask) {
        pushU32(entry.value, projection.magic);
        pushU32(entry.value, projection.fieldCount);
        pushU64(entry.value, projection.mask);
        if (projection.reduction != OffsetProjection::Reduction::none) {
            pushU32(entry.value, static_cast<uint32_t>(projection.reduction) |
                (static_cast<uint32_t>(projection.width) << 8) | (projection.signedOrder ? 1U << 16 : 0));
        }
    }
    entry.value.insert(entry.value.end(), module.begin(), module.end());
    return request;
}

struct QueryReader {
    std::shared_ptr<OperationGuard> operationLifetime;
    Impl* engine;
    uint64_t target;
    std::array<uint8_t, 16> token{};
    uint64_t total = 0, records = 0, offset = 0;
    std::vector<uint8_t> page;
    size_t position = 0;
    bool opened = false, streaming = false, eof = false;
    bool prefetchEnabled = false;
    std::future<cluster::ForwardResponse> prefetched;
    std::shared_ptr<void> prefetchLease;
    QueryReader(Impl& impl, uint64_t node, cluster::ForwardRequest request, OffsetProjection projection = {}) : engine{&impl}, target{node} {
        const auto response = [&] {
            if (!projection.mask) { return engine->sendReadQuery(target, std::move(request)); }
            try { return engine->sendReadQuery(target, request); }
            catch (const std::runtime_error& error) {
                // Older owners reject the extension before capturing a cut or allocating a cursor.
                if (std::string_view{error.what()} != "Cluster query failed: Cluster query: trailing query payload") { throw; }
                auto& payload = request.entries.front().value;
                const auto extension = QUERY_PROJECTION_BYTES +
                    (projection.reduction == OffsetProjection::Reduction::none ? 0 : QUERY_REDUCTION_BYTES);
                payload.resize(payload.size() - extension);
                return engine->sendReadQuery(target, std::move(request));
            }
        }();
        if (response.value.size() != 32) { throw std::runtime_error("Cluster query: invalid cursor response"); }
        std::copy_n(response.value.begin(), token.size(), token.begin());
        size_t cursor = token.size();
        (void)pullU64(response.value, cursor, total); (void)pullU64(response.value, cursor, records);
        opened = true;
        streaming = total == UINT64_MAX && records == UINT64_MAX;
        if ((records == 0) != (total == 0)) { throw std::runtime_error("Cluster query: invalid snapshot length/count"); }
    }
    ~QueryReader() {
        // NEXT must finish before CLOSE; queued work owns no reader references.
        if (prefetched.valid()) { prefetched.wait(); }
        prefetchLease.reset();
        if (!opened) { return; }
        if (target == engine->nodeId) {
            std::shared_ptr<QuerySession> retired;
            {
                std::lock_guard lock{engine->querySessionsMu};
                const auto it = engine->querySessions.find(token);
                if (it != engine->querySessions.end()) { retired = std::move(it->second); engine->querySessions.erase(it); }
            }
            return;
        }
        try {
            cluster::ForwardRequest request;
            request.timeoutMs = 100;
            request.deduplicationId.nonce = token;
            request.entries.push_back({{}, {static_cast<uint8_t>(QueryAction::CLOSE)}});
            (void)engine->sendReadQuery(target, std::move(request));
        }
        catch (...) {} // Server TTL also reclaims cursors after disconnect/abandonment.
    }
    QueryReader(const QueryReader&) = delete;
    cluster::ForwardRequest nextPageRequest(uint64_t at) const {
        cluster::ForwardRequest request; request.deduplicationId.nonce = token;
        auto& entry = request.entries.emplace_back();
        entry.value.push_back(static_cast<uint8_t>(QueryAction::NEXT)); pushU64(entry.value, at);
        return request;
    }
    void prefetchNext() {
        const auto next = offset + page.size() - position;
        if (!prefetchEnabled || target == engine->nodeId || prefetched.valid() ||
            (streaming ? eof : next == total)) { return; }
        const auto budget = engine->opts.cluster.runtime.nodeResourceBudget;
        auto lease = budget->queryPrefetch->tryReserve(1);
        if (!lease) { return; }
        const auto context = cluster::detail::ReconfigurationDeadline::current();
        auto work = std::make_shared<std::packaged_task<cluster::ForwardResponse()>>(
            [owner = engine, node = target, request = nextPageRequest(next), lifetime = operationLifetime, context]() mutable {
                (void)lifetime;
                cluster::detail::ReconfigurationDeadline scope{context};
                auto response = owner->sendReadQuery(node, std::move(request));
                if (response.value.size() > QUERY_PAGE_BYTES + 1) { throw std::runtime_error("Cluster query: oversized prefetched page"); }
                return response;
            });
        auto future = work->get_future();
        if (budget->queryExecutor()->trySubmit([work] { (*work)(); })) {
            prefetchLease = std::move(lease); prefetched = std::move(future);
        }
    }
    bool validate(bool singleSource, const std::optional<cluster::ClusterTransactionId>& barrier = {}) {
        cluster::ForwardRequest request; request.deduplicationId.nonce = token;
        auto& value = request.entries.emplace_back().value;
        value = {static_cast<uint8_t>(QueryAction::VALIDATE), static_cast<uint8_t>(barrier ? 2 : singleSource ? 1 : 0)};
        if (barrier) { value.insert(value.end(), barrier->begin(), barrier->end()); }
        const auto response = engine->sendReadQuery(target, std::move(request));
        if (response.value.size() != 1 || response.value[0] > 1) { throw std::runtime_error("Cluster query: invalid validation response"); }
        return response.value[0] != 0;
    }
    uint64_t activate(bool countOnly, std::span<const uint8_t> module = {}) {
        cluster::ForwardRequest request;
        request.deduplicationId.nonce = token;
        auto& value = request.entries.emplace_back().value;
        value.push_back(static_cast<uint8_t>(QueryAction::ACTIVATE));
        value.insert(value.end(), module.begin(), module.end());
        const auto response = engine->sendReadQuery(target, std::move(request));
        size_t cursor = countOnly ? 0 : token.size();
        uint64_t count = 0;
        if (countOnly) {
            if (!pullU64(response.value, cursor, count) || cursor != response.value.size()) {
                throw std::runtime_error("Cluster query: invalid snapshot count");
            }
        } else {
            if (response.value.size() != 32 || !std::equal(token.begin(), token.end(), response.value.begin()) ||
                !pullU64(response.value, cursor, total) || !pullU64(response.value, cursor, records) ||
                ((records == 0) != (total == 0))) { throw std::runtime_error("Cluster query: invalid activated cursor"); }
            streaming = total == UINT64_MAX && records == UINT64_MAX;
        }
        return count;
    }
    bool available() {
        if (position < page.size()) { return true; }
        if (streaming && eof) { return false; }
        if (!streaming && offset == total) { return false; }
        auto response = prefetched.valid() ? prefetched.get() : engine->sendReadQuery(target, nextPageRequest(offset));
        prefetchLease.reset();
        page = std::move(response.value); position = 0;
        if (streaming) {
            if (page.empty() || page.front() > 1 || page.size() > QUERY_PAGE_BYTES + 1) { throw std::runtime_error("Cluster query: malformed streaming page"); }
            eof = page.front() != 0; page.erase(page.begin());
            if (page.empty() && !eof) { throw std::runtime_error("Cluster query: empty unfinished page"); }
        } else if (page.empty() || page.size() > QUERY_PAGE_BYTES || page.size() > total - offset) { throw std::runtime_error("Cluster query: malformed page"); }
        prefetchNext();
        return !page.empty();
    }
    void read(std::span<uint8_t> output) {
        if (!streaming && (offset > total || output.size() > total - offset)) { throw std::runtime_error("Cluster query: truncated snapshot"); }
        size_t done = 0;
        while (done < output.size()) {
            if (!available()) { throw std::runtime_error("Cluster query: truncated streaming record"); }
            const size_t count = std::min(output.size() - done, page.size() - position);
            std::copy_n(page.begin() + static_cast<std::ptrdiff_t>(position), count, output.begin() + static_cast<std::ptrdiff_t>(done));
            position += count; done += count; offset += count;
        }
    }
    uint64_t integer() {
        std::array<uint8_t, 8> bytes{}; read(bytes);
        size_t cursor = 0; uint64_t value = 0; (void)pullU64(bytes, cursor, value); return value;
    }
    std::vector<uint8_t> bytes(uint64_t count) {
        if (count > SIZE_MAX || (!streaming && (offset > total || count > total - offset))) { throw std::runtime_error("Cluster query: invalid record length"); }
        std::vector<uint8_t> value(static_cast<size_t>(count)); read(value); return value;
    }
    std::optional<std::pair<std::vector<uint8_t>, std::vector<uint8_t>>> nextRecord() {
        if ((streaming && !available()) || (!streaming && records == 0)) {
            if (!streaming && offset != total) { throw std::runtime_error("Cluster query: trailing snapshot data"); }
            return {};
        }
        const auto keySize = integer(), valueSize = integer();
        auto key = bytes(keySize), value = bytes(valueSize); if (!streaming) { --records; }
        return std::pair{std::move(key), std::move(value)};
    }
    std::optional<VersionEntry> nextVersion() {
        if ((streaming && !available()) || (!streaming && records == 0)) {
            if (!streaming && offset != total) { throw std::runtime_error("Cluster query: trailing history data"); }
            return {};
        }
        VersionEntry entry;
        entry.seq = integer(); entry.sourceNodeId = integer(); entry.timestampNs = integer();
        read(std::span<uint8_t>{&entry.flags, 1}); entry.value = bytes(integer()); if (!streaming) { --records; }
        if (!streaming && records == 0 && offset != total) { throw std::runtime_error("Cluster query: trailing history data"); }
        return entry;
    }
};

struct GlobalQueryRange {
    std::span<const uint8_t> start, end;
    std::optional<uint16_t> partition = {};
    bool countOnly = false;
    uint64_t scanOptions = 0;
    OffsetProjection projection = {};
    ModuleView module = {};

    [[nodiscard]] bool empty() const { return !end.empty() && compareKey(start, end) == 0; }
};

using GlobalQueryReaders = std::vector<std::unique_ptr<QueryReader>>;

[[nodiscard]] std::optional<uint16_t> queryReadPartition(std::span<const uint8_t> start,
    std::span<const uint8_t> end) const {
    // [key, key followed by zero) contains only the exact byte key.
    if (usesPartitionRaft() && !end.empty() && end.size() - 1 == start.size() && end.back() == 0 &&
        std::ranges::equal(start, end.first(start.size()))) { return partitionIndex(start); }
    return std::nullopt;
}

std::vector<GlobalQueryReaders> prepareGlobalQueryRanges(std::span<const GlobalQueryRange> ranges,
    std::stop_token cancellation = {}) {
    cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.forwardingTimeoutMs,
        [this] { return placementClosing(); }};
    if (std::ranges::all_of(ranges, &GlobalQueryRange::empty)) { return std::vector<GlobalQueryReaders>(ranges.size()); }
    const auto context = cluster::detail::ReconfigurationDeadline::current();
    const auto executor = opts.cluster.runtime.nodeResourceBudget->queryExecutor();
    std::optional<cluster::ClusterTransactionId> barrier;
    std::shared_ptr<void> reservation;
    if (opts.cluster.runtime.globalSnapshotConflictPolicy == cluster::GlobalSnapshotConflictPolicy::BLOCK_WRITES) {
        auto acquired = reserveGlobalQueryRanges(ranges);
        barrier = acquired.first; reservation = std::move(acquired.second);
    }
    for (;;) {
        cluster::detail::ReconfigurationDeadline::check();
        if (cancellation.stop_requested()) { throw std::runtime_error("Cluster query: cancelled"); }
        const auto epoch = clusterRuntime->configurationEpoch();
        struct Source { size_t range; PartitionRangeTarget target; };
        std::vector<Source> sources;
        for (size_t i = 0; i < ranges.size(); ++i) {
            const auto& range = ranges[i];
            if (range.empty()) { continue; }
            for (auto& target : rangeQueryPlan(range.start, range.partition)) {
                sources.push_back({i, std::move(target)});
            }
        }
        GlobalQueryReaders readers(sources.size());
        executor->forEach(sources.size(), [&](size_t slot) {
            cluster::detail::ReconfigurationDeadline scope{context};
            const auto& [index, target] = sources[slot];
            const auto& range = ranges[index];
            readers[slot] = std::make_unique<QueryReader>(*this, target.node, openQueryRequest(
                !range.module.empty() ? QueryAction::SNAPSHOT_MODULE :
                    (range.countOnly ? QueryAction::SNAPSHOT_COUNT : QueryAction::SNAPSHOT_SCAN),
                range.start, range.end, range.scanOptions, target.partitions, range.projection, range.module), range.projection);
        }, context.deadline);
        // Validate after every range is pinned. Two cursors on one owner can
        // still have different cuts, so only a single cursor can use the shortcut.
        std::vector<uint8_t> valid(sources.size());
        executor->forEach(sources.size(), [&](size_t slot) {
            cluster::detail::ReconfigurationDeadline scope{context};
            valid[slot] = readers[slot]->validate(sources.size() == 1, barrier) ? 1 : 0;
        }, context.deadline);
        cluster::detail::ReconfigurationDeadline::check();
        if (epoch == clusterRuntime->configurationEpoch() &&
            std::ranges::all_of(valid, [](uint8_t value) { return value != 0; })) {
            std::vector<GlobalQueryReaders> grouped(ranges.size());
            for (size_t i = 0; i < sources.size(); ++i) { grouped[sources[i].range].push_back(std::move(readers[i])); }
            return grouped;
        }
        readers.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
}

GlobalQueryReaders prepareGlobalQuery(std::span<const uint8_t> start, std::span<const uint8_t> end,
    bool countOnly, uint64_t scanOptions = 0, std::optional<uint16_t> partition = {}, OffsetProjection projection = {}) {
    const GlobalQueryRange range{start, end, partition, countOnly, scanOptions, projection};
    return std::move(prepareGlobalQueryRanges(std::span{&range, 1}).front());
}

std::optional<std::vector<uint8_t>> getAtValue(std::span<const uint8_t> key, uint64_t atSeq) {
    throwIfBackgroundFailed();
    waitForVersionLogRecovery();
    if (clusterRuntime) {
        const auto target = queryTargets(key, false).front();
        QueryReader reader{*this, target, openQueryRequest(QueryAction::GET_AT, key, {}, atSeq)};
        if (reader.records == 0) { return {}; }
        if (reader.records != 1) { throw std::runtime_error("AkkEngine: invalid historical result count"); }
        return reader.nextVersion()->value;
    }
    auto entry = publicVersionAtLocal(key, atSeq);
    return entry ? std::optional{std::move(entry->value)} : std::nullopt;
}

core::ArenaGenerator<AkkEngine::ScanRecordView> clusterScanGenerator(core::BufferArena& arena,
    std::vector<std::unique_ptr<QueryReader>> pendingReaders, std::shared_ptr<OperationGuard> pendingOperation,
    size_t maxRows) {
    // Locals release cursors on completion or exception even if the consumer
    // retains the completed coroutine frame.
    auto operation = std::move(pendingOperation);
    auto readers = std::move(pendingReaders);
    (void)operation;
    using Record = std::pair<std::vector<uint8_t>, std::vector<uint8_t>>;
    std::vector<std::optional<Record>> heads;
    for (auto& reader : readers) { reader->prefetchEnabled = true; reader->prefetchNext(); }
    for (auto& reader : readers) { heads.push_back(reader->nextRecord()); }
    const auto later = [&](size_t left, size_t right) {
        const auto order = compareKey(heads[left]->first, heads[right]->first);
        return order != 0 ? order > 0 : left > right;
    };
    std::priority_queue<size_t, std::vector<size_t>, decltype(later)> ready{later};
    for (size_t i = 0; i < heads.size(); ++i) { if (heads[i]) { ready.push(i); } }
    std::optional<std::vector<uint8_t>> previous;
    while (!ready.empty()) {
        const auto selected = ready.top(); ready.pop();
        auto& record = *heads[selected];
        if (previous && compareKey(*previous, record.first) >= 0) { throw std::runtime_error("Cluster query: duplicate or unordered public key"); }
        previous = record.first;
        co_yield AkkEngine::ScanRecordView{copySpanToArena(record.first, arena), copySpanToArena(record.second, arena)};
        if (--maxRows == 0) { break; }
        heads[selected] = readers[selected]->nextRecord();
        if (heads[selected]) { ready.push(selected); }
    }
}

static core::ArenaGenerator<VersionEntry> publicHistoryGenerator(core::ArenaGenerator<VersionEntry> pendingLocal,
    std::unique_ptr<QueryReader> pendingReader, std::shared_ptr<OperationGuard> pendingOperation) {
    auto operation = std::move(pendingOperation);
    auto reader = std::move(pendingReader);
    auto local = std::move(pendingLocal);
    (void)operation;
    if (reader) { while (auto entry = reader->nextVersion()) { co_yield std::move(*entry); } }
    else { for (const auto& entry : local) { co_yield entry; } }
}
