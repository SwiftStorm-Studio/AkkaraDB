/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */
#pragma once

#include "akk/engine/AkkEngine.hpp"
#include "akkaradb/Export.hpp"
#include <exception>
#include <functional>
#include <vector>
#include <stdexcept>
#include <thread>

namespace akkaradb {
    namespace detail {
        struct TableTransactionContext {
            static AKDB_API TableTransactionContext*& current() noexcept;
            engine::AkkEngine* engine;
            engine::AkkEngine::Transaction* transaction;
            bool failed = false;

            std::vector<std::pair<const void*, std::function<void()>>> finishes;

            template <typename Writers>
            void track(const std::shared_ptr<Writers>& writers) {
                for (const auto& entry : finishes) { if (entry.first == writers.get()) { return; } }
                finishes.emplace_back(writers.get(), [writers] {
                    for (auto* index = writers->firstQueryIndex.load(); index; index = index->next) {
                        index->invalidations.fetch_add(1);
                        index->exactInvalidations.fetch_add(1);
                    }
                    writers->writesFinished.fetch_add(1);
                });
                writers->writesStarted.fetch_add(1);
            }

            void finish() noexcept {
                for (auto& entry : finishes) { entry.second(); }
                finishes.clear();
            }

            static TableTransactionContext* active(const engine::AkkEngine* engine) {
                if (current() && current()->engine != engine) {
                    throw std::logic_error("AkkaraDB transaction: table belongs to another database");
                }
                return current();
            }

            static void requireNoTransaction() {
                if (current()) { throw std::logic_error("AkkaraDB: query execution is unavailable inside a table transaction"); }
            }

            struct MutationScope {
                TableTransactionContext* context;
                int exceptions = std::uncaught_exceptions();
                explicit MutationScope(const engine::AkkEngine* engine) : context(active(engine)) {
                    if (context && context->failed) { throw std::logic_error("AkkaraDB transaction is aborted"); }
                }
                ~MutationScope() {
                    if (context && std::uncaught_exceptions() > exceptions) { context->failed = true; }
                }
            };
        };
    }

    /** Thread-affine scope for table operations. Destroying it without commit() rolls back. */
    class TableTransaction final {
    public:
        TableTransaction(engine::AkkEngine& engine, engine::TransactionOptions options)
            : transaction_{begin(engine, options)}, context_{&engine, &transaction_, false, {}}, owner_{std::this_thread::get_id()} {
            detail::TableTransactionContext::current() = &context_;
        }
        TableTransaction(const TableTransaction&) = delete;
        TableTransaction& operator=(const TableTransaction&) = delete;
        TableTransaction(TableTransaction&&) = delete;
        TableTransaction& operator=(TableTransaction&&) = delete;

        ~TableTransaction() {
            if (std::this_thread::get_id() != owner_) { std::terminate(); }
            if (active_) { rollback(); }
        }

        void commit() {
            requireOwner();
            if (!active_) { throw std::logic_error("AkkaraDB transaction is closed"); }
            if (context_.failed) {
                rollback();
                throw std::logic_error("AkkaraDB transaction is aborted");
            }
            detach();
            try { transaction_.commit(); }
            catch (...) { transaction_.rollback(); context_.finish(); throw; }
            context_.finish();
        }

        void rollback() noexcept {
            if (std::this_thread::get_id() != owner_) { std::terminate(); }
            if (!active_) { return; }
            detach();
            transaction_.rollback();
            context_.finish();
        }

        [[nodiscard]] bool active() const noexcept { return active_; }

    private:
        static engine::AkkEngine::Transaction begin(engine::AkkEngine& engine, engine::TransactionOptions options) {
            if (detail::TableTransactionContext::current()) {
                throw std::logic_error("AkkaraDB: nested table transactions are unsupported");
            }
            return engine.begin(options);
        }
        void requireOwner() const {
            if (std::this_thread::get_id() != owner_) { throw std::logic_error("AkkaraDB transaction belongs to another thread"); }
        }
        void detach() noexcept {
            detail::TableTransactionContext::current() = nullptr;
            active_ = false;
        }

        engine::AkkEngine::Transaction transaction_;
        detail::TableTransactionContext context_;
        std::thread::id owner_;
        bool active_ = true;
    };
}
