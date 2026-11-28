/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEngineRuntime.inc
// Included inside AkkEngine::Impl by AkkEngineImpl.hpp.
[[nodiscard]] uint64_t snapshotSeq() const noexcept {
    if (opts.runtime.writeVisibility == AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER) {
        return committedSeq.load(std::memory_order_acquire);
    }
    const uint64_t nextSeq = memtable ? memtable->lastSeq() : 0;
    return nextSeq > 0 ? nextSeq - 1 : 0;
}

[[nodiscard]] uint64_t clusterReplicationSeq() const noexcept {
    return clusterReplicationMode == cluster::ReplicationMode::PARTITIONED && !clusterConfig.usesDataConsensus()
               ? replicationStorageSeq.load(std::memory_order_acquire) : snapshotSeq();
}

void notifyFlushResolution() noexcept {
    if (sstManager) {
        flushResolutionEvent.fetch_add(1, std::memory_order_release);
        flushResolutionEvent.notify_all();
    }
}

[[nodiscard]] std::atomic<uint64_t>* ensureStandaloneCompletionRing() {
    auto* ring = standaloneCompletionRing.load(std::memory_order_seq_cst);
    if (!ring) {
        std::lock_guard lock{commitMu};
        ring = standaloneCompletionRing.load(std::memory_order_relaxed);
        if (!ring) {
            standaloneCompletionRingStorage = std::make_unique<std::atomic<uint64_t>[]>(commitWindowSize);
            ring = standaloneCompletionRingStorage.get();
            standaloneCompletionRing.store(ring, std::memory_order_seq_cst);
        }
    }
    return ring;
}

void recordStandaloneCompletion(std::atomic<uint64_t>* ring, uint64_t seq) {
    auto frontier = committedSeq.load(std::memory_order_seq_cst);
    if (seq <= frontier) { return; }
    if (seq - frontier > commitWindowSize) {
        std::lock_guard lock{commitMu};
        frontier = committedSeq.load(std::memory_order_seq_cst);
        if (seq <= frontier) { return; }
        if (seq - frontier > commitWindowSize) {
            completedSeqOverflow.insert(seq);
            standaloneCompletionOverflow.store(true, std::memory_order_seq_cst);
            return;
        }
    }
    // The previous occupant is already below the frontier. The frontier
    // cannot pass this unresolved sequence before its owner installs the tag.
    ring[seq & (commitWindowSize - 1u)].store(seq, std::memory_order_seq_cst);
}

[[nodiscard]] bool moveStandaloneOverflowCompletion(std::atomic<uint64_t>* ring, uint64_t seq) {
    if (!standaloneCompletionOverflow.load(std::memory_order_seq_cst)) { return false; }
    std::lock_guard lock{commitMu};
    const auto entry = completedSeqOverflow.find(seq);
    if (entry == completedSeqOverflow.end()) { return false; }
    ring[seq & (commitWindowSize - 1u)].store(seq, std::memory_order_seq_cst);
    completedSeqOverflow.erase(entry);
    if (completedSeqOverflow.empty()) { standaloneCompletionOverflow.store(false, std::memory_order_seq_cst); }
    return true;
}

void notifyStandaloneSequenceWaiters() {
    // The frontier CAS precedes this check in the SC order. A waiter either
    // sees the new frontier after registering or is included in the notify.
    if (sequenceWaiters.load(std::memory_order_seq_cst) != 0) {
        { std::lock_guard lock{commitMu}; }
        commitCv.notify_all();
    }
}

void markStandaloneWriteResolved(uint64_t first, uint64_t last) {
    auto frontier = committedSeq.load(std::memory_order_seq_cst);
    if (last <= frontier) { return; }
    bool advanced = first <= frontier + 1u &&
        committedSeq.compare_exchange_strong(frontier, last, std::memory_order_seq_cst);
    auto* ring = standaloneCompletionRing.load(std::memory_order_seq_cst);
    if (advanced) {
        frontier = last;
    } else {
        if (!ring) { ring = ensureStandaloneCompletionRing(); }
        // Mark the end first so the head cannot be observed before the
        // remaining entries have been recorded.
        for (auto seq = last;; --seq) {
            recordStandaloneCompletion(ring, seq);
            if (seq == first) { break; }
        }
        frontier = committedSeq.load(std::memory_order_seq_cst);
        if (frontier < first && first - frontier > 1u) {
            notifyFlushResolution();
            return;
        }
    }

    if (ring) {
        const auto mask = commitWindowSize - 1u;
        while (frontier != UINT64_MAX) {
            auto through = frontier;
            while (through != UINT64_MAX && ring[(through + 1u) & mask].load(std::memory_order_seq_cst) == through + 1u) { ++through; }
            if (through == frontier) {
                if (moveStandaloneOverflowCompletion(ring, frontier + 1u)) { continue; }
                break;
            }
            if (committedSeq.compare_exchange_strong(frontier, through, std::memory_order_seq_cst)) {
                advanced = true;
                frontier = through;
            }
            // Recheck after publishing. A registrar that still saw the old
            // frontier could have installed the next tag during the CAS.
        }
    }
    if (advanced) { notifyStandaloneSequenceWaiters(); }
    notifyFlushResolution();
}

void markWriteResolved(uint64_t first, uint64_t last, bool knownContiguous = false) {
    if (!opts.components.clusterEnabled) {
        markStandaloneWriteResolved(first, last);
        return;
    }
    // APPLIED reads can see out of order writes, but WAL retirement still
    // requires the contiguous publication frontier maintained here.
    if (knownContiguous && opts.runtime.parallelWriteOrder != AkkEngineOptions::ParallelWriteOrderMode::KEY_SEQUENCE &&
        first == committedSeq.load(std::memory_order_acquire) + 1u) {
        committedSeq.store(last, std::memory_order_release);
        notifyFlushResolution();
        return;
    }
    bool wakeWaiters = false;
    {
        std::lock_guard lock{commitMu};
        uint64_t current = committedSeq.load(std::memory_order_relaxed);
        if (last <= current) { return; }

        if (first <= current + 1u) {
            // A reservation owns its unresolved range, so no members have
            // previously been inserted into the ring or overflow.
            current = last;
            if (!completedSeqRing.empty()) {
                const size_t mask = completedSeqRing.size() - 1u;
                while (true) {
                    const uint64_t next = current + 1u;
                    const size_t slot = next & mask;
                    if (completedSeqRing[slot] == next) { completedSeqRing[slot] = 0; }
                    else if (completedSeqOverflow.erase(next) == 0) { break; }
                    current = next;
                }
            }
            committedSeq.store(current, std::memory_order_release);
            wakeWaiters = sequenceWaiters.load(std::memory_order_relaxed) != 0 ||
                opts.runtime.parallelWriteOrder == AkkEngineOptions::ParallelWriteOrderMode::KEY_SEQUENCE;
        }
        else {
            ensureCompletedSeqRing();
            const size_t mask = completedSeqRing.size() - 1u;
            for (auto seq = first;; ++seq) {
                if (seq - current <= completedSeqRing.size()) { completedSeqRing[seq & mask] = seq; }
                else { completedSeqOverflow.insert(seq); }
                if (seq == last) { break; }
            }
        }

    }
    if (wakeWaiters) { commitCv.notify_all(); }
    notifyFlushResolution();
}

[[nodiscard]] bool sequenceFailed() const noexcept {
    return (lifecycleState.load(std::memory_order_acquire) & LIFECYCLE_SEQUENCE_FAILED) != 0;
}

[[noreturn]] static void throwSequenceFailure() {
    throw std::runtime_error("AkkEngine: write outcome is uncertain; close and reopen for recovery");
}

void waitForSequenceVisibility(uint64_t target) const {
    std::unique_lock lock{commitMu};
    struct Waiter {
        std::atomic<size_t>& count;
        explicit Waiter(std::atomic<size_t>& counter) noexcept : count{counter} { count.fetch_add(1, std::memory_order_seq_cst); }
        ~Waiter() { count.fetch_sub(1, std::memory_order_seq_cst); }
    } waiter{sequenceWaiters};
    commitCv.wait(lock, [this, target] {
        return committedSeq.load(std::memory_order_seq_cst) >= target || sequenceFailed() || closed.load(std::memory_order_acquire);
    });
    if (sequenceFailed()) { throwSequenceFailure(); }
}

void waitForAtomicPutVisibility(uint64_t target) {
    if (committedSeq.load(std::memory_order_acquire) >= target) { return; }
    waitForSequenceVisibility(target);
    if (committedSeq.load(std::memory_order_relaxed) < target) {
        throw std::runtime_error("AkkEngine: engine closed before atomic put publication");
    }
}

void waitForKeySequenceReadVisibility() const {
    if (opts.runtime.parallelWriteOrder != AkkEngineOptions::ParallelWriteOrderMode::KEY_SEQUENCE || opts.runtime.writeVisibility !=
        AkkEngineOptions::WriteVisibilityMode::COMMIT_ORDER || !memtable) { return; }
    const uint64_t nextSeq = memtable->lastSeq();
    const uint64_t target = nextSeq > 0 ? nextSeq - 1 : 0;
    if (committedSeq.load(std::memory_order_acquire) >= target) { return; }

    waitForSequenceVisibility(target);
}

[[nodiscard]] fs::path sequenceRecoveryDirectory() const {
    if (!opts.paths.dataDir.empty()) { return opts.paths.dataDir / "sequence-recovery"; }
    if (opts.components.blobEnabled) { return opts.paths.blobDir / "sequence-recovery"; }
    if (opts.components.versionLogEnabled) {
        auto path = opts.paths.versionLogPath;
        path += ".sequence-recovery";
        return path;
    }
    return {};
}

void markSequenceFailed(uint64_t needsRecovery = 0) noexcept {
    {
        std::lock_guard lock{commitMu};
        lifecycleState.fetch_or(LIFECYCLE_SEQUENCE_FAILED, std::memory_order_release);
    }
    commitCv.notify_all();
    notifyFlushResolution();
    if (needsRecovery != 0) {
        try {
            // WAL recovery must prove a complete mutation before an uncertain
            // Blob id or VersionLog record can be published or reused.
            const std::array<uint8_t, 1> marker{'1'};
            writeFileAtomicallyDurable(sequenceRecoveryDirectory() / std::to_string(needsRecovery), marker);
        }
        catch (...) {
            std::lock_guard lock{commitMu};
            if (!sequenceFenceWriteFailure) { sequenceFenceWriteFailure = std::current_exception(); }
        }
    }
}

void resetCommittedSeq(uint64_t seq) {
    {
        std::lock_guard lock{commitMu};
        // Standalone resets run during recovery before writer admission.
        if (auto* ring = standaloneCompletionRing.load(std::memory_order_relaxed)) {
            for (size_t i = 0; i < commitWindowSize; ++i) { ring[i].store(0, std::memory_order_relaxed); }
        }
        standaloneCompletionOverflow.store(false, std::memory_order_relaxed);
        committedSeq.store(seq, std::memory_order_release);
        std::ranges::fill(completedSeqRing, 0);
        completedSeqOverflow.clear();
    }
    notifyFlushResolution();
}

void waitForFlushResolution(uint64_t seq) {
    while (true) {
        const uint64_t event = flushResolutionEvent.load(std::memory_order_acquire);
        if (sequenceFailed()) { throwSequenceFailure(); }
        if (seq <= committedSeq.load(std::memory_order_acquire)) { return; }
        // Observe writer drain before the final completion checks. An admitted
        // writer may have resolved this sequence immediately before leaving.
        const uint64_t state = lifecycleState.load(std::memory_order_acquire);
        const bool writersDrained = (state & LIFECYCLE_CLOSED) != 0 && (state & LIFECYCLE_OPERATION_MASK) == 0 &&
            (!pointWriteGate || pointWritesDrained.load(std::memory_order_acquire));
        // A later, individually resolved record may be flushed across a gap.
        // Reads, compaction and WAL retirement still use their existing bounds.
        if (!opts.components.clusterEnabled) {
            const auto* ring = standaloneCompletionRing.load(std::memory_order_acquire);
            const auto inRing = [this, ring, seq] {
                return ring && ring[seq & (commitWindowSize - 1u)].load(std::memory_order_acquire) == seq;
            };
            if (inRing()) { return; }
            if (standaloneCompletionOverflow.load(std::memory_order_acquire)) {
                std::lock_guard lock{commitMu};
                if (completedSeqOverflow.contains(seq) || inRing()) { return; }
            }
            if (seq <= committedSeq.load(std::memory_order_acquire)) { return; }
        } else {
            std::lock_guard lock{commitMu};
            if (seq <= committedSeq.load(std::memory_order_relaxed) || completedSeqOverflow.contains(seq) ||
                (!completedSeqRing.empty() && completedSeqRing[seq & (completedSeqRing.size() - 1u)] == seq)) { return; }
        }
        if (writersDrained) {
            if (sequenceFailed()) { throwSequenceFailure(); }
            throw std::runtime_error("AkkEngine: cannot flush an unresolved sequence during close");
        }
        flushResolutionEvent.wait(event, std::memory_order_acquire);
    }
}

void publishRaftAppliedSequence(uint64_t sequence) {
    if (!clusterConfig.usesDataConsensus()) { return; }
    // Raft applies the committed log in order. Rejected preparations
    // and discarded proposals can leave unused sequence numbers.
    memtable->advanceSeq(sequence);
    const auto visible = std::max(snapshotSeq(), sequence);
    resetCommittedSeq(visible);
    if (versionLog) { versionLog->seedCommittedSeq(visible); }
    commitCv.notify_all();
}

void ensureCompletedSeqRing() { if (completedSeqRing.empty()) { completedSeqRing.resize(commitWindowSize); } }

void throwIfBackgroundFailed() const {
    if (sequenceFailed()) { throwSequenceFailure(); }
    throwIfTransactionFailed();
    if (walWriter) { walWriter->throwIfFailed(); }
    if (sstManager) { sstManager->throwIfBackgroundFailed(); }
}

[[nodiscard]] wal::WalAppendAck walAckForWriteDurability() const noexcept {
    switch (opts.runtime.writeDurability) {
        case AkkEngineOptions::WriteDurabilityMode::MEMORY:
        case AkkEngineOptions::WriteDurabilityMode::ENQUEUED: return wal::WalAppendAck::ENQUEUED;
        case AkkEngineOptions::WriteDurabilityMode::WRITTEN: return wal::WalAppendAck::WRITTEN;
        case AkkEngineOptions::WriteDurabilityMode::SYNCED: return wal::WalAppendAck::SYNCED;
    }
    return wal::WalAppendAck::WRITTEN;
}

[[nodiscard]] uint64_t reserveWriteSeq(uint64_t count) {
    if (count != 1 || opts.runtime.sequence.allocation != AkkEngineOptions::SequenceAllocationMode::THREAD_LOCAL_RANGES) {
        return memtable->reserveSeq(count);
    }

    struct SeqRangeCache {
        std::weak_ptr<StorageState> owner;
        uint64_t next = 0;
        uint64_t end = 0;
    };
    thread_local SeqRangeCache cache;

    // A reopened engine can reuse an address but must allocate from its recovered sequence.
    if (cache.next >= cache.end || cache.owner.owner_before(storage) || storage.owner_before(cache.owner)) {
        const uint32_t rangeSize = std::max<uint32_t>(2, opts.runtime.sequence.threadLocalRangeSize);
        const uint64_t base = memtable->reserveSeq(rangeSize);
        cache.owner = storage;
        cache.next = base;
        cache.end = base + rangeSize;
    }
    return cache.next++;
}

// The cursor is the first unresolved member of the reservation. A batch
// advances it record by record; a transaction can start effects for the range.
class SequenceReservation {
    public:
        SequenceReservation(Impl& engine, uint64_t count, uint64_t suppliedSequence = 0)
            : engine_{engine}, next_{count == 0 ? suppliedSequence : engine.reserveWriteSeq(count)}, remaining_{count} {}

        SequenceReservation(const SequenceReservation&) = delete;
        SequenceReservation& operator=(const SequenceReservation&) = delete;

        ~SequenceReservation() noexcept {
            if (mayHaveEffects_) {
                engine_.markSequenceFailed(persistentEffects_ && ownsSequence() ? next_ : 0);
                if (wholeRange_ || remaining_ == 0) { return; }
                ++next_;
                --remaining_;
            }
            if (remaining_ != 0) {
                try {
                    const auto last = next_ + remaining_ - 1u;
                    if (engine_.versionLog) { engine_.versionLog->markAbortedRange(next_, last); }
                    engine_.markWriteResolved(next_, last);
                }
                catch (...) { engine_.markSequenceFailed(); }
            }
        }

        [[nodiscard]] uint64_t current() const noexcept { return next_; }
        [[nodiscard]] bool ownsSequence() const noexcept { return remaining_ != 0; }
        void beginEffects() noexcept { mayHaveEffects_ = true; }
        void beginPersistentEffects() noexcept { mayHaveEffects_ = persistentEffects_ = true; }
        void beginRangeEffects() noexcept { mayHaveEffects_ = wholeRange_ = true; }

        void commit(bool knownContiguous) {
            if (engine_.versionLog) {
                struct Context {
                    SequenceReservation& reservation;
                    bool knownContiguous;
                } context{*this, knownContiguous};
                engine_.versionLog->markCommitted(next_, [](void* opaque) {
                    const auto& state = *static_cast<Context*>(opaque);
                    auto& reservation = state.reservation;
                    reservation.engine_.markWriteResolved(reservation.next_, reservation.next_, state.knownContiguous);
                }, &context);
            }
            else { engine_.markWriteResolved(next_, next_, knownContiguous); }
            if (remaining_ != 0) {
                ++next_;
                --remaining_;
            }
            mayHaveEffects_ = persistentEffects_ = false;
        }

        void acknowledgePublished() noexcept {
            remaining_ = 0;
            mayHaveEffects_ = persistentEffects_ = false;
        }

    private:
        Impl& engine_;
        uint64_t next_;
        uint64_t remaining_;
        bool mayHaveEffects_ = false;
        bool wholeRange_ = false;
        bool persistentEffects_ = false;
};

[[nodiscard]] std::shared_ptr<StorageState> pinStorage() const {
    std::shared_lock lock{storageMu};
    return storage;
}

[[nodiscard]] bool tryBeginOperation(bool allowFailed) {
    uint64_t state = lifecycleState.load(std::memory_order_acquire);
    while ((state & LIFECYCLE_CLOSED) == 0) {
        if (!allowFailed && (state & LIFECYCLE_SEQUENCE_FAILED) != 0) { throwSequenceFailure(); }
        if ((state & LIFECYCLE_OPERATION_MASK) == LIFECYCLE_OPERATION_MASK) {
            throw std::runtime_error("AkkEngine: too many in-flight operations");
        }
        if (lifecycleState.compare_exchange_weak(state, state + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) { return true; }
    }
    return false;
}

void endOperation() noexcept {
    const uint64_t previous = lifecycleState.fetch_sub(1u, std::memory_order_acq_rel);
    if ((previous & LIFECYCLE_OPERATION_MASK) == 1u) {
        lifecycleState.notify_all();
        if ((previous & LIFECYCLE_CLOSED) != 0) { notifyFlushResolution(); }
    }
}

[[nodiscard]] bool beginClose() {
    std::unique_lock lock{lifecycleMu};
    if (closed.load(std::memory_order_acquire)) {
        lifecycleCv.wait(lock, [this]() { return !closing; });
        return false;
    }
    if (pointWriteGate) { pointWriteGate->stop(); }
    if (pointReadGate) { pointReadGate->stop(); }
    lifecycleState.fetch_or(LIFECYCLE_CLOSED, std::memory_order_acq_rel);
    closed.store(true, std::memory_order_release);
    closing = true;
    lock.unlock();
    notifyFlushResolution();
    // Synchronize with the transition from the predicate to sleeping.
    { std::lock_guard commitLock{commitMu}; }
    commitCv.notify_all();
    if (clusterRuntime) { clusterRuntime->cancelMirrorRecovery(); }
    if (walWriter) { walWriter->requestClose(); }
    // Idle remote sessions hold operation guards until rolled back.
    apiTransactions.stop();
    return true;
}

void waitForOperations() {
    auto state = lifecycleState.load(std::memory_order_acquire);
    while ((state & LIFECYCLE_OPERATION_MASK) != 0) {
        lifecycleState.wait(state, std::memory_order_acquire);
        state = lifecycleState.load(std::memory_order_acquire);
    }
}

void finishClose() noexcept {
    {
        std::lock_guard lock{lifecycleMu};
        closing = false;
    }
    lifecycleCv.notify_all();
}

void replaceStorage(std::shared_ptr<StorageState> replacement) {
    if (!replacement) { throw std::invalid_argument("AkkEngine: replacement storage is required"); }
    std::unique_lock lock{storageMu};
    storage = std::move(replacement);
    manifest.bind(&storage->manifest);
    sstManager.bind(&storage->sstManager);
    memtable.bind(&storage->memtable);
    walWriter.bind(&storage->walWriter);
    blobManager.bind(&storage->blobManager);
    versionLog.bind(&storage->versionLog);
}

[[nodiscard]] bool persistent() const noexcept {
    return opts.components.walEnabled || opts.components.sstEnabled || opts.components.manifestEnabled;
}
