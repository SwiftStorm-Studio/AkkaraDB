/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkengine/src/engine/detail/AkkEngineWriteAdmission.inc
// Included inside AkkEngine::Impl by AkkEngineImpl.hpp.
[[nodiscard]] static size_t keyWriteStripeIndex(uint64_t fp64, size_t keySize) noexcept {
    const uint64_t route = fp64 ^ (keySize * 0x9E3779B97F4A7C15ULL);
    return route & (KEY_WRITE_STRIPES - 1u);
}

[[nodiscard]] std::unique_lock<std::mutex> lockKeyWriteStripe(uint64_t fp64, size_t keySize) {
    if (!keyWriteStripes) { return {}; }
    return std::unique_lock{(*keyWriteStripes)[keyWriteStripeIndex(fp64, keySize)]};
}

[[nodiscard]] std::vector<std::unique_lock<std::mutex>> lockKeyWriteStripes(std::span<const BatchPutEntry> entries) {
    if (!keyWriteStripes) { return {}; }
    std::vector<size_t> stripes;
    stripes.reserve(entries.size());
    for (const auto& [key, value] : entries) {
        stripes.push_back(keyWriteStripeIndex(computeKeyFp64(key), key.size()));
    }
    std::ranges::sort(stripes);
    stripes.erase(std::ranges::unique(stripes).begin(), stripes.end());

    std::vector<std::unique_lock<std::mutex>> locks;
    locks.reserve(stripes.size());
    for (const size_t stripe : stripes) { locks.emplace_back((*keyWriteStripes)[stripe]); }
    return locks;
}

[[nodiscard]] bool memtableBackpressureActive() const noexcept {
    const uint32_t limit = opts.runtime.backpressure.maxMemtableImmutableTables;
    if (limit == 0 || !memtable) { return false; }
    return memtable->snapshot().immutableTables >= limit;
}

[[nodiscard]] bool sstBackpressureActive() const {
    const uint32_t limit = opts.runtime.backpressure.maxSstL0Files;
    if (limit == 0 || !sstManager) { return false; }
    const auto levels = sstManager->levelStats();
    for (const auto& level : levels) { if (level.level == 0) { return level.fileCount >= limit; } }
    return false;
}

void recordBackpressureWait(std::chrono::steady_clock::duration elapsed) const noexcept {
    const uint64_t micros = std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count());
    backpressureWaitMicrosTotal.fetch_add(micros, std::memory_order_relaxed);
    uint64_t observed = backpressureWaitMicrosMax.load(std::memory_order_relaxed);
    while (observed < micros && !backpressureWaitMicrosMax.compare_exchange_weak(
        observed,
        micros,
        std::memory_order_relaxed,
        std::memory_order_relaxed
    )) {}
}

[[noreturn]] void rejectBackpressuredWrite(const char* reason, bool timedOut) const {
    backpressureRejectedWrites.fetch_add(1, std::memory_order_relaxed);
    if (timedOut) { backpressureTimedOutWrites.fetch_add(1, std::memory_order_relaxed); }
    std::string message = "AkkEngine: write backpressure ";
    message += timedOut ? "timed out: " : "rejected write: ";
    message += reason;
    throw std::runtime_error(message);
}

void applyWriteBackpressure(bool finishingTransaction = false) const {
    if (!writeBackpressureEnabled) {
        if (closed.load(std::memory_order_acquire) && !finishingTransaction) { throw std::runtime_error("AkkEngine: engine is closed"); }
        throwIfBackgroundFailed();
        if (memtable) { memtable->throwIfFlushFailed(); }
        return;
    }
    const auto started = std::chrono::steady_clock::now();
    const auto timeout = std::chrono::milliseconds{opts.runtime.backpressure.timeoutMs};
    bool waited = false;
    bool countedMemtable = false;
    bool countedSst = false;
    while (true) {
        if (closed.load(std::memory_order_acquire)) {
            if (waited) { recordBackpressureWait(std::chrono::steady_clock::now() - started); }
            // An admitted transaction holds an operation lease while close
            // drains it. Waiting for backpressure here could block shutdown.
            if (finishingTransaction) {
                throwIfBackgroundFailed();
                if (memtable) { memtable->throwIfFlushFailed(); }
                return;
            }
            throw std::runtime_error("AkkEngine: engine is closed");
        }
        throwIfBackgroundFailed();
        if (memtable) { memtable->throwIfFlushFailed(); }

        AkkEngineOptions::BackpressureMode mode;
        const char* reason = nullptr;
        if (memtableBackpressureActive()) {
            mode = opts.runtime.backpressure.memtableFlushBacklog;
            reason = "memtable immutable-table backlog";
            if (!countedMemtable) {
                backpressureMemtableStalls.fetch_add(1, std::memory_order_relaxed);
                countedMemtable = true;
            }
        }
        else if (sstBackpressureActive()) {
            mode = opts.runtime.backpressure.sstCompactionBacklog;
            reason = "sst L0 compaction backlog";
            if (!countedSst) {
                backpressureSstStalls.fetch_add(1, std::memory_order_relaxed);
                countedSst = true;
            }
        }
        else {
            if (waited) { recordBackpressureWait(std::chrono::steady_clock::now() - started); }
            return;
        }

        if (mode == AkkEngineOptions::BackpressureMode::FAIL_FAST) { rejectBackpressuredWrite(reason, false); }
        if (!waited) {
            backpressureBlockedWrites.fetch_add(1, std::memory_order_relaxed);
            waited = true;
        }

        const auto elapsed = std::chrono::steady_clock::now() - started;
        if (opts.runtime.backpressure.timeoutMs != 0 && elapsed >= timeout) {
            recordBackpressureWait(elapsed);
            rejectBackpressuredWrite(reason, true);
        }

        auto wait = std::chrono::microseconds{std::max<uint32_t>(1, opts.runtime.backpressure.waitMicros)};
        if (opts.runtime.backpressure.timeoutMs != 0) {
            const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(timeout - elapsed);
            wait = std::min(wait, std::max(std::chrono::microseconds{1}, remaining));
        }
        std::this_thread::sleep_for(wait);
    }
}
