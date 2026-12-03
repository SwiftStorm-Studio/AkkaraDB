/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "akk/crypto/Random.hpp"
#include "akk/engine/AkkEngine.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>

namespace akkaradb::engine::server::detail {
    enum class TransactionErrorCode { INVALID_ID, NOT_FOUND, BUSY, UNAVAILABLE };

    class TransactionError : public std::runtime_error {
        public:
            TransactionError(TransactionErrorCode code, const char* message) : std::runtime_error(message), code{code} {}
            TransactionErrorCode code;
    };

    class ApiTransactions {
        using Clock = std::chrono::steady_clock;
    public:
        using Id = std::array<uint8_t, 16>;

    private:
        struct Entry {
            std::mutex mutex;
            AkkEngine::Transaction transaction;
            Clock::time_point expires;

            Entry(AkkEngine::Transaction tx, Clock::time_point deadline) : transaction{std::move(tx)}, expires{deadline} {}
        };
        using Sessions = std::map<Id, std::shared_ptr<Entry>>;

    public:
        class Lease {
            friend class ApiTransactions;
        public:
            Lease() = default;
            Lease(Lease&&) noexcept = default;
            ~Lease() {
                if (entry_ && lock_.owns_lock() && !entry_->transaction.active()) { owner_->erase(id_, entry_); }
            }

            explicit operator bool() const noexcept { return static_cast<bool>(entry_); }
            AkkEngine::Transaction* get() const noexcept { return entry_ ? &entry_->transaction : nullptr; }
            AkkEngine::Transaction* operator->() const noexcept { return &entry_->transaction; }

        private:
            Lease(ApiTransactions& owner, Id id, std::shared_ptr<Entry> entry)
                : owner_{&owner}, id_{id}, entry_{std::move(entry)}, lock_{entry_->mutex, std::try_to_lock} {
                if (!lock_.owns_lock()) { throw TransactionError{TransactionErrorCode::BUSY, "transaction is in use"}; }
                if (Clock::now() >= entry_->expires || !entry_->transaction.active()) {
                    entry_->transaction.rollback();
                    owner_->erase(id_, entry_);
                    throw TransactionError{TransactionErrorCode::NOT_FOUND, "transaction is no longer active"};
                }
            }

            ApiTransactions* owner_ = nullptr;
            Id id_{};
            std::shared_ptr<Entry> entry_;
            std::unique_lock<std::mutex> lock_;
        };

        Id insert(AkkEngine::Transaction transaction, uint32_t lifetimeMs) {
            auto entry = std::make_shared<Entry>(std::move(transaction), Clock::now() + std::chrono::milliseconds{lifetimeMs});
            std::lock_guard lock{mutex_};
            if (stopped_) { throw TransactionError{TransactionErrorCode::UNAVAILABLE, "engine is closing"}; }
            if (!reaper_.joinable()) { reaper_ = std::jthread([this](std::stop_token stop) { reap(stop); }); }
            Id id{};
            do { crypto::secureRandom(id); } while (sessions_.contains(id));
            sessions_.emplace(id, std::move(entry));
            changed_.notify_one();
            return id;
        }

        Lease acquire(std::span<const uint8_t> token) {
            Id id{};
            if (token.size() != id.size()) { throw TransactionError{TransactionErrorCode::INVALID_ID, "invalid transaction ID"}; }
            std::ranges::copy(token, id.begin());
            std::shared_ptr<Entry> entry;
            {
                std::lock_guard lock{mutex_};
                const auto found = sessions_.find(id);
                if (found == sessions_.end()) { throw TransactionError{TransactionErrorCode::NOT_FOUND, "transaction is no longer active"}; }
                entry = found->second;
            }
            return Lease{*this, id, std::move(entry)};
        }

        void stop() {
            Sessions abandoned;
            {
                std::lock_guard lock{mutex_};
                stopped_ = true;
                abandoned.swap(sessions_);
            }
            if (reaper_.joinable()) {
                reaper_.request_stop();
                reaper_.join();
            }
        }

    private:
        void erase(const Id& id, const std::shared_ptr<Entry>& entry) {
            std::lock_guard lock{mutex_};
            const auto found = sessions_.find(id);
            if (found != sessions_.end() && found->second == entry) { sessions_.erase(found); }
        }

        void reap(std::stop_token stop) {
            std::unique_lock lock{mutex_};
            while (!stop.stop_requested()) {
                if (!changed_.wait(lock, stop, [this] { return !sessions_.empty(); })) { break; }
                changed_.wait_for(lock, stop, std::chrono::milliseconds{100}, [] { return false; });
                Sessions expired;
                const auto now = Clock::now();
                for (auto it = sessions_.begin(); it != sessions_.end();) {
                    if (it->second->expires <= now) { expired.insert(sessions_.extract(it++)); }
                    else { ++it; }
                }
                lock.unlock();
                expired.clear();
                lock.lock();
            }
        }

        std::mutex mutex_;
        std::condition_variable_any changed_;
        Sessions sessions_;
        bool stopped_ = false;
        std::jthread reaper_;
    };

    struct ApiEngineAccess {
        static AKDB_API ApiTransactions& transactions(AkkEngine& engine) noexcept;
        static AKDB_API ApiTransactions::Id begin(AkkEngine& engine, TransactionOptions options);
    };
}
