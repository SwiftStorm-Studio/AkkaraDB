/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// Included inside AkkEngine::Impl alongside the cluster query sessions.
using Module = detail::QueryModule;
using ModuleBytes = detail::ModuleBytes;
using ModuleView = detail::ModuleView;
using ModuleRecord = std::pair<ModuleBytes, ModuleBytes>;

std::mutex moduleMutex;
std::map<std::pair<Module::Prefix, uint64_t>, Module> queryModules;

static ModuleBytes moduleRangeEnd(ModuleView prefix) {
    ModuleBytes end(prefix.begin(), prefix.end());
    for (auto it = end.rbegin(); it != end.rend(); ++it) {
        if (++*it) { return end; }
    }
    return {};
}

struct ModuleInvocation {
    Module module;
    Module::Mapper map;
    ModuleBytes right;
    size_t limit, budget;
    std::shared_ptr<void> reservation;
};

static void appendModuleDescriptor(ModuleBytes& bytes, const Module::Descriptor& d) {
    for (auto word : {d.id, d.version, d.abi, d.schema, d.architecture, d.compiler, d.captureCodec, d.capabilities}) {
        pushU64(bytes, word);
    }
}

static ModuleView nextModuleValue(ModuleView& bytes) {
    size_t cursor = 0;
    uint64_t size;
    if (!pullU64(bytes, cursor, size) || size > bytes.size() - cursor) {
        throw std::invalid_argument("Cluster query: truncated module input");
    }
    const auto value = bytes.subspan(cursor, size);
    bytes = bytes.subspan(cursor + size);
    return value;
}

static ModuleBytes moduleFrame(ModuleView key, ModuleView value) {
    ModuleBytes frame;
    frame.reserve(16 + key.size() + value.size());
    pushU64(frame, key.size());
    pushU64(frame, value.size());
    frame.insert(frame.end(), key.begin(), key.end());
    frame.insert(frame.end(), value.begin(), value.end());
    return frame;
}

static bool moduleBefore(const Module& module, const ModuleRecord& a, const ModuleRecord& b) {
    if (module.before) {
        if (module.before(a.second, b.second)) { return true; }
        if (module.before(b.second, a.second)) { return false; }
    }
    return compareKey(a.first, b.first) < 0;
}

static void chargeModuleBytes(size_t& remaining, size_t bytes) {
    if (bytes > remaining) { throw std::length_error("Cluster query: module buffer budget exceeded"); }
    remaining -= bytes;
}

// The source is a validated snapshot scan. Each frame contains exactly one
// materialized public row, including for Blob and STRIPE-backed values.
static core::ArenaGenerator<ModuleBytes> runModule(core::ArenaGenerator<ModuleBytes> source, ModuleInvocation call,
    const std::atomic<bool>& cancelled) {
    const auto& module = call.module;
    const bool join = (module.descriptor.capabilities & Module::join) != 0;
    struct Ranked { ModuleRecord row; uint64_t position; };
    // One left key can match multiple broadcast rows. Preserve their order on ties.
    const auto before = [&](const Ranked& a, const Ranked& b) {
        if (module.before(a.row.second, b.row.second)) { return true; }
        if (module.before(b.row.second, a.row.second)) { return false; }
        return a.position < b.position;
    };
    uint64_t position = 0;
    std::vector<Ranked> heap;
    std::optional<ModuleRecord> partial;
    size_t remaining = call.budget;
    if (module.before) {
        if (call.limit > remaining / sizeof(Ranked)) { throw std::length_error("Cluster query: top-K too large"); }
        chargeModuleBytes(remaining, call.limit * sizeof(Ranked));
        heap.reserve(call.limit);
    }
    if (join && call.right.empty()) { co_return; }
    for (const auto& frame : source) {
        size_t cursor = 0;
        uint64_t keySize, valueSize;
        if (!pullU64(frame, cursor, keySize) || !pullU64(frame, cursor, valueSize) ||
            keySize > frame.size() - cursor || valueSize != frame.size() - cursor - keySize) {
            throw std::runtime_error("Cluster query: malformed module source");
        }
        const auto key = ModuleView{frame}.subspan(cursor, keySize);
        const auto value = ModuleView{frame}.last(valueSize);
        ModuleView right = call.right;
        bool firstPair = true;
        do {
            if (cancelled.load(std::memory_order_relaxed)) { throw std::runtime_error("Cluster query: cancelled"); }
            cluster::detail::ReconfigurationDeadline::check();
            const auto other = join ? nextModuleValue(right) : ModuleView{};
            auto output = call.map(value, other, firstPair);
            firstPair = false;
            if (!output) { continue; }
            if (output->size() > call.budget) { throw std::length_error("Cluster query: module result too large"); }
            if (module.merge) {
                if (!partial) {
                    chargeModuleBytes(remaining, key.size());
                    partial.emplace(ModuleBytes(key.begin(), key.end()), std::move(*output));
                }
                else { partial->second = module.merge(partial->second, *output); }
                if (partial->second.size() > remaining) { throw std::length_error("Cluster query: partial state too large"); }
            }
            else if (module.before) {
                Ranked candidate{{{key.begin(), key.end()}, std::move(*output)}, position++};
                if (heap.size() == call.limit) {
                    if (!before(candidate, heap.front())) { continue; }
                    std::pop_heap(heap.begin(), heap.end(), before);
                    remaining += heap.back().row.first.size() + heap.back().row.second.size();
                    heap.pop_back();
                }
                chargeModuleBytes(remaining, candidate.row.first.size() + candidate.row.second.size());
                heap.push_back(std::move(candidate));
                std::push_heap(heap.begin(), heap.end(), before);
            }
            else {
                co_yield moduleFrame(key, *output);
                if (--call.limit == 0) { co_return; }
            }
        } while (!right.empty());
    }
    if (partial) { co_yield moduleFrame(partial->first, partial->second); }
    if (module.before) {
        std::sort_heap(heap.begin(), heap.end(), before);
        for (const auto& item : heap) { co_yield moduleFrame(item.row.first, item.row.second); }
    }
}

ModuleInvocation prepareModule(Module::Prefix table, ModuleView request) {
    size_t cursor = 0;
    uint64_t id;
    if (!pullU64(request, cursor, id)) {
        throw std::invalid_argument("Cluster query: invalid module identifier");
    }
    const auto module = [&] {
        std::lock_guard lock{moduleMutex};
        const auto found = queryModules.find({table, id});
        if (found == queryModules.end()) { throw std::runtime_error("Cluster query: module is not installed"); }
        return found->second;
    }();
    ModuleBytes descriptor;
    appendModuleDescriptor(descriptor, module.descriptor);
    if (!std::ranges::starts_with(request, descriptor)) {
        throw std::runtime_error("Cluster query: incompatible module descriptor");
    }
    cursor = descriptor.size();
    uint64_t limit, budget;
    if (!pullU64(request, cursor, limit) || !pullU64(request, cursor, budget) || !limit ||
        !budget || limit > SIZE_MAX || budget > SIZE_MAX || request.size() > budget) {
        throw std::invalid_argument("Cluster query: invalid module limits");
    }
    auto data = request.subspan(cursor);
    const auto capture = nextModuleValue(data);
    if (!data.empty()) { throw std::invalid_argument("Cluster query: trailing module payload"); }
    // Reserve before retaining the broadcast and any buffered operator state.
    auto used = querySpoolBytes.load();
    const auto cap = opts.cluster.runtime.queryMaxSpoolBytes;
    do {
        if (used > cap || budget > cap - used) { throw std::length_error("Cluster query: module reservation exceeded"); }
    } while (!querySpoolBytes.compare_exchange_weak(used, used + budget));
    std::shared_ptr<void> reservation{this, [this, budget](void*) { querySpoolBytes.fetch_sub(budget); }};
    return {module, module.bind(capture), {},
        static_cast<size_t>(limit), static_cast<size_t>(budget - request.size()), std::move(reservation)};
}
