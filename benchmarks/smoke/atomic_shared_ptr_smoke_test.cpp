/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */
#include "akk/core/memory/AtomicSharedPtr.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <thread>

int main() {
    struct Snapshot { uint64_t value; uint64_t inverse; };
    using Pointer = akkaradb::core::AtomicSharedPtr<const Snapshot>;
    Pointer published;
    if (published.load()) { throw std::runtime_error("Expected empty pointer"); }
    auto first = std::make_shared<const Snapshot>(Snapshot{0, ~uint64_t{0}});
    published.store(first, std::memory_order_release);
    auto retained = published.load(std::memory_order_acquire);
    std::atomic<bool> invalid{false};
    std::jthread reader([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
            const auto view = published.load(std::memory_order_acquire);
            if (!view || view->inverse != ~view->value) { invalid.store(true); }
        }
    });
    for (uint64_t i = 1; i <= 10000; ++i) {
        auto next = std::make_shared<const Snapshot>(Snapshot{i, ~i});
        const auto previous = published.exchange(std::move(next), std::memory_order_acq_rel);
        if (!previous || previous->value != i - 1) { invalid.store(true); }
    }
    reader.request_stop();
    reader.join();
    if (invalid.load() || retained != first || retained->value != 0) {
        throw std::runtime_error("Atomic shared pointer publication failed");
    }
}
