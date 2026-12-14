/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// Included in AkkEngineRead.cpp inside namespace akkaradb::engine.
void detail::QueryIndexReader::installModule(AkkEngine& engine, QueryModule module) {
    auto& impl = *engine.impl_;
    AkkEngine::Impl::OperationGuard operation{impl};
    const auto& d = module.descriptor;
    if (!d.id || !d.version || !d.schema || !d.architecture || !d.compiler || !d.captureCodec || d.abi != 1 ||
        !module.bind || (module.before && module.merge) ||
        (d.capabilities & QueryModule::project) == 0 || (d.capabilities & ~uint64_t{15}) ||
        bool(d.capabilities & QueryModule::ordered) != bool(module.before) ||
        bool(d.capabilities & QueryModule::aggregate) != bool(module.merge)) {
        throw std::invalid_argument("Cluster query: invalid module registration");
    }
    std::lock_guard lock{impl.moduleMutex};
    const auto [it, inserted] = impl.queryModules.emplace(std::pair{module.table, d.id}, module);
    if (!inserted && (it->second.descriptor != d || it->second.bind != module.bind ||
        it->second.merge != module.merge || it->second.before != module.before)) {
        throw std::invalid_argument("Cluster query: conflicting module registration");
    }
}

bool detail::QueryIndexReader::visitModule(AkkEngine& engine, const QueryModule& module,
    std::optional<QueryModule::Prefix> right, ModuleView capture, query::DistributedOptions options,
    size_t goal, const std::function<bool(ModuleView)>& yield) {
    using Impl = AkkEngine::Impl;
    using Deadline = cluster::detail::ReconfigurationDeadline;
    auto& impl = *engine.impl_;
    auto operation = std::make_shared<Impl::OperationGuard>(impl);
    if (!impl.clusterRuntime || impl.opts.cluster.runtime.queryConsistencyMode != cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT) {
        throw TransactionSnapshotUnavailable("Cluster query modules require GLOBAL_SNAPSHOT");
    }
    if (bool(module.before) != bool(options.topK) ||
        right.has_value() != bool(module.descriptor.capabilities & QueryModule::join)) {
        throw std::invalid_argument("Cluster query: incompatible module options");
    }
    if (!goal) { return true; }
    const auto check = [&] {
        if (options.cancellation.stop_requested()) { throw std::runtime_error("Cluster query: cancelled"); }
        if (impl.placementClosing()) { throw std::runtime_error("Cluster query: engine closing"); }
    };
    check();
    impl.throwIfBackgroundFailed();
    impl.waitForVersionLogRecovery();
    const size_t limit = module.before ? std::min(goal, options.topK) : goal;
    ModuleBytes payload;
    Impl::appendModuleDescriptor(payload, module.descriptor);
    Impl::pushU64(payload, limit);
    Impl::pushU64(payload, options.bufferBytes);
    size_t available = std::min<size_t>(options.bufferBytes, cluster::MAX_FORWARD_PAYLOAD - 64);
    Impl::chargeModuleBytes(available, payload.size() + 1);
    const auto append = [&](ModuleView bytes) {
        Impl::chargeModuleBytes(available, sizeof(uint64_t));
        Impl::chargeModuleBytes(available, bytes.size());
        Impl::pushU64(payload, bytes.size());
        payload.insert(payload.end(), bytes.begin(), bytes.end());
    };
    append(capture);

    const auto end = Impl::moduleRangeEnd(module.table);
    const auto rightEnd = right ? Impl::moduleRangeEnd(*right) : ModuleBytes{};
    std::vector<Impl::GlobalQueryRange> requests{{module.table, end, {}, false, 0, {}, payload}};
    if (right) { requests.push_back({*right, rightEnd}); }
    auto readers = impl.prepareGlobalQueryRanges(requests, options.cancellation);
    requests.clear();
    payload.clear();
    // CLOSE is idempotent and can interrupt a running owner between callbacks.
    // The pinned left owners remain in this group until the callback is detached.
    auto& owners = readers.front();
    std::stop_callback cancel{options.cancellation, [&]() noexcept {
        for (const auto& owner : owners) {
            try {
                cluster::ForwardRequest request;
                request.timeoutMs = 100;
                request.deduplicationId.nonce = owner->token;
                request.entries.push_back({{}, {static_cast<uint8_t>(Impl::QueryAction::CLOSE)}});
                (void)impl.sendReadQuery(owner->target, std::move(request));
            }
            catch (...) { /* Cursor destruction retries CLOSE. Unreachable cursors also expire. */ }
        }
    }};
    const auto activate = [&](Impl::GlobalQueryReaders& group, ModuleView plan) {
        check();
        Deadline deadline{impl.opts.cluster.runtime.forwardingTimeoutMs};
        const auto context = Deadline::current();
        impl.opts.cluster.runtime.nodeResourceBudget->queryExecutor()->forEach(group.size(), [&](size_t slot) {
            Deadline scope{context};
            check();
            group[slot]->operationLifetime = operation;
            (void)group[slot]->activate(false, plan);
        }, context.deadline);
    };
    // Both sides are pinned and validated before consuming the build side.
    if (right) {
        activate(readers.back(), {});
        core::BufferArena arena;
        auto rows = core::ArenaGenerator<AkkEngine::ScanRecordView>::withHeap([&] {
            return impl.clusterScanGenerator(arena, std::move(readers.back()), operation, SIZE_MAX);
        });
        for (const auto& row : rows) {
            check();
            append(row.value);
            arena.reset();
        }
    }
    activate(owners, payload);
    ModuleBytes{}.swap(payload);
    std::vector<std::optional<Impl::ModuleRecord>> heads(owners.size());
    size_t remaining = options.bufferBytes;
    const auto later = [&](size_t a, size_t b) {
        return Impl::moduleBefore(module, *heads[b], *heads[a]);
    };
    std::priority_queue<size_t, std::vector<size_t>, decltype(later)> ready{later};
    const auto advance = [&](size_t slot) {
        check();
        auto& row = heads[slot];
        if (row) { remaining += row->first.size() + row->second.size(); }
        row = owners[slot]->nextRecord();
        if (row) {
            Impl::chargeModuleBytes(remaining, row->first.size() + row->second.size());
            ready.push(slot);
        }
    };
    for (auto& owner : owners) {
        owner->prefetchEnabled = true;
        owner->prefetchNext();
    }
    for (size_t slot = 0; slot < owners.size(); ++slot) { advance(slot); }
    size_t emitted = 0;
    std::optional<ModuleBytes> result;
    while (!ready.empty()) {
        check();
        const auto slot = ready.top();
        ready.pop();
        auto& value = heads[slot]->second;
        if (module.merge) {
            if (result) { *result = module.merge(*result, value); }
            else { result = value; }
            if (result->size() > options.bufferBytes) { throw std::length_error("Cluster query: merged state too large"); }
        }
        else {
            if (!yield(value)) { return false; }
            if (++emitted == limit) { break; }
        }
        advance(slot);
    }
    check();
    return !result || yield(*result);
}
