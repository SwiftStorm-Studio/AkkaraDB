/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */
#pragma once

#include <atomic>
#include <memory>
#include <utility>

namespace akkaradb::core {
    // Some libc++ versions do not implement the C++20 atomic<shared_ptr>
    // specialization. The shared_ptr atomic operations provide the same
    // publication and lifetime guarantees on those standard libraries.
    template <typename T>
    class AtomicSharedPtr {
    public:
        AtomicSharedPtr() noexcept = default;
        explicit AtomicSharedPtr(std::shared_ptr<T> value) noexcept : value_{std::move(value)} {}
        AtomicSharedPtr(const AtomicSharedPtr&) = delete;
        AtomicSharedPtr& operator=(const AtomicSharedPtr&) = delete;

#if defined(__cpp_lib_atomic_shared_ptr) && __cpp_lib_atomic_shared_ptr >= 201711L
        [[nodiscard]] std::shared_ptr<T> load(std::memory_order order = std::memory_order_seq_cst) const noexcept {
            return value_.load(order);
        }
        void store(std::shared_ptr<T> value, std::memory_order order = std::memory_order_seq_cst) noexcept {
            value_.store(std::move(value), order);
        }
        [[nodiscard]] std::shared_ptr<T> exchange(std::shared_ptr<T> value,
            std::memory_order order = std::memory_order_seq_cst) noexcept {
            return value_.exchange(std::move(value), order);
        }

    private:
        std::atomic<std::shared_ptr<T>> value_;
#else
        // C++23 still provides these operations. They are deprecated in favor
        // of atomic<shared_ptr>, which is unavailable on this library.
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
#elif defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#elif defined(_MSC_VER)
#pragma warning(push)
#pragma warning(disable: 4996)
#endif
        [[nodiscard]] std::shared_ptr<T> load(std::memory_order order = std::memory_order_seq_cst) const noexcept {
            return std::atomic_load_explicit(&value_, order);
        }
        void store(std::shared_ptr<T> value, std::memory_order order = std::memory_order_seq_cst) noexcept {
            std::atomic_store_explicit(&value_, std::move(value), order);
        }
        [[nodiscard]] std::shared_ptr<T> exchange(std::shared_ptr<T> value,
            std::memory_order order = std::memory_order_seq_cst) noexcept {
            return std::atomic_exchange_explicit(&value_, std::move(value), order);
        }
#if defined(__clang__)
#pragma clang diagnostic pop
#elif defined(__GNUC__)
#pragma GCC diagnostic pop
#elif defined(_MSC_VER)
#pragma warning(pop)
#endif

    private:
        std::shared_ptr<T> value_;
#endif
    };
}
