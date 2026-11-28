/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEngineState.inc
// Included inside AkkEngine::Impl by AkkEngineImpl.hpp.
using BatchPutEntry = detail::BulkPutEntry;

template <typename T>
class StorageSlot {
    public:
        explicit StorageSlot(std::unique_ptr<T>* slot) : slot_{slot} {}
        void bind(std::unique_ptr<T>* slot) noexcept { slot_ = slot; }
        [[nodiscard]] T* get() const noexcept { return slot_ ? slot_->get() : nullptr; }
        [[nodiscard]] explicit operator bool() const noexcept { return get() != nullptr; }
        [[nodiscard]] T* operator->() const noexcept { return get(); }
        [[nodiscard]] T& operator*() const noexcept { return *get(); }
        [[nodiscard]] bool operator==(std::nullptr_t) const noexcept { return get() == nullptr; }
        [[nodiscard]] bool operator!=(std::nullptr_t) const noexcept { return get() != nullptr; }
        void reset() noexcept { slot_->reset(); }

        StorageSlot& operator=(std::unique_ptr<T> value) noexcept {
            *slot_ = std::move(value);
            return *this;
        }

    private:
        std::unique_ptr<T>* slot_;
};

struct StorageState {
    std::unique_ptr<manifest::Manifest> manifest;
    std::unique_ptr<sst::SSTManager> sstManager;
    std::unique_ptr<memtable::MemTable> memtable;
    std::unique_ptr<wal::WalWriter> walWriter;
    std::unique_ptr<blob::BlobManager> blobManager;
    std::unique_ptr<vlog::VersionLog> versionLog;
};

class OperationGuard {
    public:
        explicit OperationGuard(Impl& owner, bool rejectClosed = true, bool allowFailed = false)
            : owner_{&owner} {
            if (!owner_->tryBeginOperation(allowFailed)) {
                if (rejectClosed) { throw std::runtime_error("AkkEngine: engine is closed"); }
                return;
            }
            active_ = true;
        }

        ~OperationGuard() {
            if (!active_) { return; }
            owner_->endOperation();
        }

        OperationGuard(const OperationGuard&) = delete;
        OperationGuard& operator=(const OperationGuard&) = delete;

        [[nodiscard]] explicit operator bool() const noexcept { return active_; }

    private:
        Impl* owner_;
        bool active_{false};
};

class PointReadGate {
    private:
        enum class Phase : uint8_t { OPEN, COMMITTING, CLOSED };
        struct alignas(64) Stripe { std::atomic<uint32_t> readers{0}; };
        static constexpr size_t stripeCount = 64;

    public:
        [[nodiscard]] std::atomic<uint32_t>& enter() {
            static std::atomic<size_t> nextStripe{0};
            thread_local const auto stripe = nextStripe.fetch_add(1, std::memory_order_relaxed) % stripeCount;
            auto& readers = stripes_[stripe].readers;
            for (;;) {
                const auto phase = phase_.load(std::memory_order_seq_cst);
                if (phase == Phase::CLOSED) { throw std::runtime_error("AkkEngine: engine is closed"); }
                if (phase == Phase::COMMITTING) { phase_.wait(phase, std::memory_order_acquire); continue; }
                readers.fetch_add(1, std::memory_order_seq_cst);
                // The second check orders admission with a commit's transition
                // and its scan of the outstanding reader counts.
                if (phase_.load(std::memory_order_seq_cst) == Phase::OPEN) { return readers; }
                leave(readers);
            }
        }

        void leave(std::atomic<uint32_t>& readers) noexcept {
            if (readers.fetch_sub(1, std::memory_order_seq_cst) == 1 && phase_.load(std::memory_order_seq_cst) != Phase::OPEN) {
                readers.notify_all();
            }
        }

        void stop() noexcept {
            phase_.store(Phase::CLOSED, std::memory_order_seq_cst);
            phase_.notify_all();
        }

        void drain() noexcept {
            for (auto& stripe : stripes_) {
                auto count = stripe.readers.load(std::memory_order_seq_cst);
                while (count != 0) {
                    stripe.readers.wait(count, std::memory_order_acquire);
                    count = stripe.readers.load(std::memory_order_seq_cst);
                }
            }
        }

        class CommitGuard {
            public:
                // Local commits already hold exclusive transaction visibility.
                explicit CommitGuard(PointReadGate* gate) noexcept : gate_{gate} {
                    if (!gate_) { return; }
                    auto open = Phase::OPEN;
                    // An admitted transaction may finish while close is draining.
                    gate_->phase_.compare_exchange_strong(open, Phase::COMMITTING, std::memory_order_seq_cst);
                    gate_->drain();
                }
                ~CommitGuard() {
                    if (!gate_) { return; }
                    auto committing = Phase::COMMITTING;
                    if (gate_->phase_.compare_exchange_strong(committing, Phase::OPEN, std::memory_order_seq_cst)) {
                        gate_->phase_.notify_all();
                    }
                }
                CommitGuard(const CommitGuard&) = delete;
                CommitGuard& operator=(const CommitGuard&) = delete;
            private:
                PointReadGate* gate_;
        };

    private:
        std::atomic<Phase> phase_{Phase::OPEN};
        std::array<Stripe, stripeCount> stripes_;
};

static constexpr size_t mutationStripeCount = 64;

[[nodiscard]] static size_t mutationStripeIndex() noexcept {
    static std::atomic<size_t> nextStripe{0};
    thread_local const auto stripe = nextStripe.fetch_add(1, std::memory_order_relaxed) % mutationStripeCount;
    return stripe;
}

class MutationEpochMutex {
    private:
        struct alignas(64) Stripe { std::shared_mutex mutex; };
        using Stripes = std::array<Stripe, mutationStripeCount>;

    public:
        explicit MutationEpochMutex(bool striped) : stripes_{striped ? std::make_unique<Stripes>() : nullptr} {}

        void lock_shared() { sharedMutex().lock_shared(); }
        void unlock_shared() noexcept { sharedMutex().unlock_shared(); }

        void lock() {
            if (!stripes_) { single_.lock(); return; }
            size_t acquired = 0;
            try {
                // Every exclusive user acquires the stripes in index order.
                for (auto& stripe : *stripes_) {
                    stripe.mutex.lock();
                    ++acquired;
                }
            }
            catch (...) {
                unlockPrefix(acquired);
                throw;
            }
        }

        [[nodiscard]] bool try_lock() {
            if (!stripes_) { return single_.try_lock(); }
            size_t acquired = 0;
            for (auto& stripe : *stripes_) {
                if (!stripe.mutex.try_lock()) {
                    unlockPrefix(acquired);
                    return false;
                }
                ++acquired;
            }
            return true;
        }

        void unlock() noexcept {
            if (stripes_) { unlockPrefix(stripes_->size()); }
            else { single_.unlock(); }
        }

    private:
        [[nodiscard]] std::shared_mutex& sharedMutex() noexcept {
            return stripes_ ? (*stripes_)[mutationStripeIndex()].mutex : single_;
        }

        void unlockPrefix(size_t acquired) noexcept {
            while (acquired != 0) { (*stripes_)[--acquired].mutex.unlock(); }
        }

        std::shared_mutex single_;
        const std::unique_ptr<Stripes> stripes_;
};

class PointWriteGate {
    private:
        static constexpr uint32_t CLOSED = 1u << 31u;
        // Admit and close on the same atomic so a closed stripe cannot acquire
        // a new outstanding writer while shutdown is draining it.
        struct alignas(64) Stripe { std::atomic<uint32_t> state{0}; };
        std::array<Stripe, mutationStripeCount> stripes_;

    public:
        [[nodiscard]] std::atomic<uint32_t>& enter() {
            auto& state = stripes_[mutationStripeIndex()].state;
            auto active = state.load(std::memory_order_relaxed);
            do {
                if ((active & CLOSED) != 0) { throw std::runtime_error("AkkEngine: engine is closed"); }
                if (active == CLOSED - 1u) { throw std::runtime_error("AkkEngine: too many in-flight operations"); }
            } while (!state.compare_exchange_weak(active, active + 1u, std::memory_order_acq_rel, std::memory_order_relaxed));
            return state;
        }

        static void leave(std::atomic<uint32_t>& state) noexcept {
            if (state.fetch_sub(1u, std::memory_order_acq_rel) == CLOSED + 1u) { state.notify_all(); }
        }

        void stop() noexcept {
            for (auto& stripe : stripes_) { stripe.state.fetch_or(CLOSED, std::memory_order_acq_rel); }
        }

        void drain() noexcept {
            for (auto& stripe : stripes_) {
                auto state = stripe.state.load(std::memory_order_acquire);
                while (state != CLOSED) {
                    stripe.state.wait(state, std::memory_order_acquire);
                    state = stripe.state.load(std::memory_order_acquire);
                }
            }
        }
};

class PointReadAdmission {
    public:
        explicit PointReadAdmission(Impl& owner) : gate_{owner.pointReadGate.get()} {
            if (gate_) {
                readers_ = &gate_->enter();
            } else {
                operation_.emplace(owner);
            }
        }

        ~PointReadAdmission() { if (readers_) { gate_->leave(*readers_); } }

        void lockClusterVisibility(Impl& owner, bool mustRoute) {
            // The destination of a routed read acquires visibility after ReadIndex.
            if (operation_ && !mustRoute) { visibility_ = std::shared_lock{owner.transactionVisibilityMu}; }
        }

    private:
        PointReadGate* gate_;
        std::atomic<uint32_t>* readers_ = nullptr;
        std::optional<OperationGuard> operation_;
        std::shared_lock<std::shared_mutex> visibility_;
};

class PointWriteAdmission {
    public:
        explicit PointWriteAdmission(Impl& owner) {
            if (auto* gate = owner.pointWriteGate.get()) {
                writer_ = &gate->enter();
                if (owner.sequenceFailed()) {
                    PointWriteGate::leave(*writer_);
                    owner.throwSequenceFailure();
                }
            } else {
                operation_.emplace(owner);
            }
        }

        ~PointWriteAdmission() { if (writer_) { PointWriteGate::leave(*writer_); } }
        PointWriteAdmission(const PointWriteAdmission&) = delete;
        PointWriteAdmission& operator=(const PointWriteAdmission&) = delete;

    private:
        std::atomic<uint32_t>* writer_ = nullptr;
        std::optional<OperationGuard> operation_;
};

explicit Impl(AkkEngineOptions optionsIn)
    : opts{std::move(optionsIn)},
      writeBackpressureEnabled{opts.runtime.backpressure.maxMemtableImmutableTables != 0 || opts.runtime.backpressure.maxSstL0Files != 0},
      commitWindowSize{resolveCommitWindowSize(opts.runtime.sequence.commitWindowSize)},
      storage{std::make_shared<StorageState>()},
      manifest{&storage->manifest},
      sstManager{&storage->sstManager},
      memtable{&storage->memtable},
      walWriter{&storage->walWriter},
      blobManager{&storage->blobManager},
      versionLog{&storage->versionLog},
      keyWriteStripes{
          !opts.components.clusterEnabled &&
          (opts.components.blobEnabled || opts.runtime.parallelWriteOrder == AkkEngineOptions::ParallelWriteOrderMode::KEY_SEQUENCE)
              ? std::make_unique<std::array<std::mutex, KEY_WRITE_STRIPES>>()
              : nullptr
      },
      pointReadGate{opts.components.clusterEnabled ? nullptr : std::make_unique<PointReadGate>()},
      pointWriteGate{opts.components.clusterEnabled ? nullptr : std::make_unique<PointWriteGate>()} {
    if (opts.components.clusterEnabled) { cluster::detail::ensureNodeResourceBudget(opts.cluster.runtime); }
}

static constexpr size_t KEY_WRITE_STRIPES = 256;

AkkEngineOptions opts;
const bool writeBackpressureEnabled;
const uint32_t commitWindowSize;
std::atomic<bool> closed{false};
uint64_t nodeId = 0;

std::shared_ptr<StorageState> storage;
StorageSlot<manifest::Manifest> manifest;
StorageSlot<sst::SSTManager> sstManager;
StorageSlot<memtable::MemTable> memtable;
StorageSlot<wal::WalWriter> walWriter;
StorageSlot<blob::BlobManager> blobManager;
StorageSlot<vlog::VersionLog> versionLog;
std::unique_ptr<cluster::IClusterRuntime> clusterRuntime;
std::unique_ptr<server::IAkkApiServer> apiServer;
cluster::ClusterConfig clusterConfig;
cluster::ReplicationMode clusterReplicationMode = cluster::ReplicationMode::STANDALONE;
uint64_t clusterConfiguredNodeCount = 0;
cluster::AckTimeoutAction primaryAckTimeoutAction = cluster::AckTimeoutAction::ACCEPT_LOCAL;
cluster::detail::KeyedMutex stripeKeys;
mutable std::mutex stripeStateMu;
std::shared_mutex stripeGcEpochMu;
std::shared_ptr<std::atomic<uint64_t>> stripeQueryPins = std::make_shared<std::atomic<uint64_t>>(0);
mutable std::mutex stripeRepairStatsMu;
EngineStats::StripeReadRepairStats stripeRepairStats;
mutable std::mutex stripeRebuildStatsMu;
EngineStats::StripeRebuildStats stripeRebuildStats;
std::exception_ptr stripeFailure;
std::jthread stripeGcThread;
std::map<std::vector<uint8_t>, std::vector<uint8_t>> stripePending;
bool stripeGcLoaded = false;
std::vector<uint8_t> stripeRebuildCursor;
std::unique_ptr<cluster::detail::BoundedExecutor> stripeExecutor;

struct DeferredRollbackTask {
    std::array<uint8_t, 16> taskId{};
    std::array<uint8_t, 16> operationId{};
    std::array<uint8_t, 16> createdStartupId{};
    std::array<uint8_t, 16> clusterId{};
    uint64_t configEpoch = 0;
    cluster::StripeControlAction action = cluster::StripeControlAction::ROLLBACK_KEY;
    bool clusterTask = false;
    uint64_t targetNodeId = 0;
    uint64_t targetSeq = 0;
    uint64_t plannedWatermark = 0;
    RollbackConflictPolicy conflict = RollbackConflictPolicy::FAIL_IF_CHANGED;
    std::vector<uint8_t> key;
};

std::array<uint8_t, 16> rollbackStartupId{};
mutable std::mutex rollbackJournalMu;
std::vector<DeferredRollbackTask> deferredRollbacks;
std::jthread rollbackRecoveryThread;

mutable std::mutex blobGcPlanMu;
mutable std::mutex writeMu;
std::mutex sstCheckpointMu;
uint64_t sstCheckpointSeq = 0;
std::mutex partitionSnapshotMu;
mutable MutationEpochMutex mutationEpochMu{!opts.components.clusterEnabled};
std::unique_ptr<std::array<std::mutex, KEY_WRITE_STRIPES>> keyWriteStripes;
const std::unique_ptr<PointReadGate> pointReadGate;
mutable std::shared_mutex storageMu;
mutable std::mutex lifecycleMu;
std::condition_variable lifecycleCv;
static constexpr uint64_t LIFECYCLE_CLOSED = 1ULL << 63u;
static constexpr uint64_t LIFECYCLE_SEQUENCE_FAILED = 1ULL << 62u;
static constexpr uint64_t LIFECYCLE_OPERATION_MASK = ~(LIFECYCLE_CLOSED | LIFECYCLE_SEQUENCE_FAILED);
std::atomic<uint64_t> lifecycleState{0};
bool closing{false};
std::atomic<uint64_t> putsTotal{0};
std::atomic<uint64_t> removesTotal{0};
memtable::MemTable::PointReadCounters clusterPointReads;
std::atomic<uint64_t> existsTotal{0};
std::atomic<uint64_t> scansTotal{0};
std::atomic<uint64_t> blobPutsTotal{0};
mutable std::atomic<uint64_t> backpressureBlockedWrites{0};
mutable std::atomic<uint64_t> backpressureRejectedWrites{0};
mutable std::atomic<uint64_t> backpressureTimedOutWrites{0};
mutable std::atomic<uint64_t> backpressureMemtableStalls{0};
mutable std::atomic<uint64_t> backpressureSstStalls{0};
mutable std::atomic<uint64_t> backpressureWaitMicrosTotal{0};
mutable std::atomic<uint64_t> backpressureWaitMicrosMax{0};
std::atomic<uint64_t> committedSeq{0};
const uint64_t abortWriteTestSeq = testAbortWriteSequence();
// Static PARTITIONED replication excludes allocator gaps and read visibility.
// Writers hold writeMu; peer handshakes sample the stored cut atomically.
std::atomic<uint64_t> replicationStorageSeq{0};
mutable std::mutex commitMu;
mutable std::atomic<size_t> sequenceWaiters{0};
std::exception_ptr sequenceFenceWriteFailure;
mutable std::condition_variable commitCv;
// Standalone sequences have unique owners. The ring is allocated on the first
// out-of-order completion and the pointer remains stable for the engine lifetime.
std::unique_ptr<std::atomic<uint64_t>[]> standaloneCompletionRingStorage;
std::atomic<std::atomic<uint64_t>*> standaloneCompletionRing{nullptr};
std::atomic<bool> standaloneCompletionOverflow{false};
std::vector<uint64_t> completedSeqRing;
std::unordered_set<uint64_t> completedSeqOverflow;
std::atomic<uint64_t> flushResolutionEvent{0};

bool snapshotInProgress = false;
uint64_t pendingSnapshotSeq = 0;
uint64_t pendingSnapshotEntryCount = 0;
uint64_t pendingSnapshotAppliedEntries = 0;
std::unordered_set<std::string> pendingSnapshotKeys;
std::ofstream pendingSnapshotOut;
bool pendingSnapshotEntryInProgress = false;
uint64_t pendingSnapshotEntryValueSize = 0;
uint64_t pendingSnapshotEntryValueOffset = 0;
uint32_t pendingSnapshotEntryValueCrc32c = 0;
Crc32cStream pendingSnapshotEntryRecordCrc;
Crc32cStream pendingSnapshotEntryValueCrc;
uint64_t durableReplicaSnapshotSeq = 0;
std::weak_ptr<ClusterSnapshotExportFile> clusterSnapshotExportCache;

struct AppliedWrite {
    uint64_t seq = 0;
    std::span<const uint8_t> key;
    std::vector<uint8_t> stored;
    uint8_t flags = MemHdr16::FLAG_NORMAL;
    cluster::ReplOpType op = cluster::ReplOpType::PUT;
    uint64_t sourceNodeId = 0;
};

const std::unique_ptr<PointWriteGate> pointWriteGate;
std::atomic<bool> pointWritesDrained{false};
