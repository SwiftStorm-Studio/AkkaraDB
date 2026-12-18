/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/AkkEngineTransactions.cpp
#include "akk/engine/detail/AkkEngineImpl.hpp"
#include "akk/engine/detail/QueryIndexReader.hpp"

namespace akkaradb::engine {
    server::detail::ApiTransactions& server::detail::ApiEngineAccess::transactions(AkkEngine& engine) noexcept {
        return engine.impl_->apiTransactions;
    }

    server::detail::ApiTransactions::Id server::detail::ApiEngineAccess::begin(AkkEngine& engine, TransactionOptions options) {
        if (engine.impl_->opts.components.clusterEnabled) {
            throw TransactionError{TransactionErrorCode::UNAVAILABLE, "API transactions require a standalone engine"};
        }
        auto transaction = engine.begin(options);
        return engine.impl_->apiTransactions.insert(std::move(transaction), engine.impl_->opts.transactions.maxLifetimeMs);
    }

    #include "detail/AkkTransaction.inc"

    bool detail::QueryIndexReader::supported(const AkkEngine& engine) noexcept {
        if (!engine.impl_) { return false; }
        const auto& impl = *engine.impl_;
        return !impl.opts.components.clusterEnabled &&
            impl.opts.runtime.sequence.allocation == AkkEngineOptions::SequenceAllocationMode::GLOBAL_ATOMIC;
    }

    bool detail::QueryIndexReader::clustered(const AkkEngine& engine) noexcept {
        return engine.impl_ && static_cast<bool>(engine.impl_->clusterRuntime);
    }

    bool detail::QueryIndexReader::supportsClusterTransactions(const AkkEngine& engine) noexcept {
        return engine.impl_ && engine.impl_->distributedTransactionsEnabled() &&
            !engine.impl_->opts.cluster.runtime.transactions.participantOnly;
    }

    bool detail::QueryIndexReader::supportsDistributedIndexes(const AkkEngine& engine) noexcept {
        return supportsClusterTransactions(engine) && engine.impl_->usesPartitionRaft() &&
            engine.impl_->opts.cluster.runtime.queryConsistencyMode == cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT;
    }

    core::ArenaGenerator<AkkEngine::ScanRecordView> detail::QueryIndexReader::scanRange(AkkEngine& engine,
        core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end,
        bool keysOnly, size_t maxRows) {
        return engine.impl_->scan(arena, start, end, keysOnly, maxRows);
    }

    core::ArenaGenerator<AkkEngine::ScanRecordView> detail::QueryIndexReader::scanProjected(AkkEngine& engine,
        core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end,
        size_t maxRows, OffsetProjection projection) {
        if (!projection.valid() || (projection.reduction != OffsetProjection::Reduction::none && maxRows != SIZE_MAX)) {
            throw std::invalid_argument("Cluster query: incompatible projected scan options");
        }
        return engine.impl_->scan(arena, start, end, false, maxRows, projection);
    }

    class detail::QueryIndexReader::State {
        public:
            explicit State(std::shared_ptr<AkkEngine::Impl::TransactionReadSnapshot> snapshot)
                : snapshot{std::move(snapshot)} {}
            std::shared_ptr<AkkEngine::Impl::TransactionReadSnapshot> snapshot;
    };

    std::optional<detail::QueryIndexReader> detail::QueryIndexReader::begin(AkkEngine& engine) {
        if (!supported(engine)) { return std::nullopt; }
        auto& impl = *engine.impl_;
        auto operation = std::make_shared<AkkEngine::Impl::OperationGuard>(impl);
        impl.waitForVersionLogRecovery();
        std::unique_lock admission{impl.mutationEpochMu};
        impl.throwIfBackgroundFailed();
        try {
            auto snapshot = impl.captureTransactionReadSnapshot(std::move(operation));
            return QueryIndexReader{std::make_shared<State>(std::move(snapshot))};
        }
        catch (const TransactionSnapshotUnavailable&) { return std::nullopt; }
    }

    std::optional<std::vector<uint8_t>> detail::QueryIndexReader::get(std::span<const uint8_t> key) const {
        return AkkEngine::Transaction::Impl::snapshotGet(*state_->snapshot, key);
    }

    bool detail::QueryIndexReader::getInto(std::span<const uint8_t> key, std::vector<uint8_t>& value) const {
        return AkkEngine::Transaction::Impl::snapshotGetInto(*state_->snapshot, key, value);
    }

    std::vector<AkkEngine::BatchGetResult> detail::QueryIndexReader::getBatch(
        std::span<const std::span<const uint8_t>> keys) const {
        std::vector<AkkEngine::BatchGetResult> results(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            results[i].found = getInto(keys[i], results[i].value);
        }
        return results;
    }

    core::ArenaGenerator<AkkEngine::ScanRecordView> detail::QueryIndexReader::scan(
        core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end) const {
        return AkkEngine::Transaction::Impl::scanRows(state_->snapshot, {}, {start.begin(), start.end()}, {end.begin(), end.end()}, arena);
    }

    AkkEngine::Transaction AkkEngine::Impl::begin(TransactionOptions options) {
    auto operation = std::make_shared<OperationGuard>(*this);
    if (opts.components.clusterEnabled) {
        if (!distributedTransactionsEnabled() || opts.cluster.runtime.transactions.participantOnly) { throw std::logic_error("AkkEngine: enable TWO_PHASE_COMMIT on the Cluster root to begin transactions"); }
        if (options.isolation != TransactionIsolation::SERIALIZABLE && options.isolation != TransactionIsolation::SNAPSHOT_ISOLATION) { throw std::invalid_argument("AkkEngine: invalid transaction isolation"); }
        cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.transactions.timeoutMs};
        DistributedId token{}; crypto::secureRandom(token);
        for (unsigned i = 0; i < 8; ++i) { token[i] = static_cast<uint8_t>(nodeId >> (8 * i)); }
        DistributedMessage create{.action = DistributedAction::CREATE, .id = token,
            .argument = opts.transactions.maxLifetimeMs};
        try {
            (void)distributedRpc(create);
            return Transaction{std::make_shared<Transaction::Impl>(*this, options.isolation, std::move(operation), token)};
        } catch (...) {
            const auto failure = std::current_exception();
            try { abortDistributed(token); } catch (...) {}
            std::rethrow_exception(failure);
        }
    }
    if (opts.runtime.sequence.allocation != AkkEngineOptions::SequenceAllocationMode::GLOBAL_ATOMIC) {
        throw std::invalid_argument("AkkEngine: transactions require GLOBAL_ATOMIC sequence allocation");
    }
    if (options.isolation != TransactionIsolation::SERIALIZABLE && options.isolation != TransactionIsolation::SNAPSHOT_ISOLATION) {
        throw std::invalid_argument("AkkEngine: invalid transaction isolation");
    }
    waitForVersionLogRecovery();
    std::unique_lock admission{mutationEpochMu};
    throwIfBackgroundFailed();
    if (transactionHasPersistence() && opts.paths.transactionDir.empty()) { throw std::invalid_argument("AkkEngine: transaction directory is required for persistent transactions"); }
    if ((walWriter && !opts.runtime.recoverWal) || (sstManager && !opts.runtime.recoverSst)) {
        throw std::invalid_argument("AkkEngine: persistent transactions require storage recovery to remain enabled");
    }
    auto snapshot = captureTransactionReadSnapshot(std::move(operation));
    return Transaction{std::make_shared<Transaction::Impl>(*this, options.isolation, std::move(snapshot))};
}

    cluster::ClusterTransactionResult AkkEngine::Impl::transactionOutcome(const cluster::ClusterTransactionId& id) {
    OperationGuard operation{*this};
    if (!distributedTransactionsEnabled() || opts.cluster.runtime.transactions.participantOnly) { throw std::logic_error("AkkEngine: Cluster transactions are disabled"); }
    cluster::detail::ReconfigurationDeadline budget{opts.cluster.runtime.transactions.timeoutMs};
    const auto record = distributedRecord(id); return {record.status, record.finished};
}
}
