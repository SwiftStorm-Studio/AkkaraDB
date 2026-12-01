/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */

#pragma once

#include "akk/engine/detail/QueryIndexReader.hpp"

#include <map>
#include <memory>
#include <stdexcept>
#include <utility>

namespace akkaradb::query::detail {
    class QueryReadContext {
        public:
            explicit QueryReadContext(engine::AkkEngine& engine) : engine_{&engine} {}

            void use(engine::detail::QueryIndexReader reader) { snapshot_.emplace(std::move(reader)); }
            void useTransaction() { transaction_.emplace(engine_->begin({engine::TransactionIsolation::SNAPSHOT_ISOLATION})); }

            [[nodiscard]] bool ready() const noexcept { return snapshot_.has_value() || transaction_.has_value(); }

            [[nodiscard]] auto scan(core::BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end) {
                requireSnapshot();
                return snapshot_ ? snapshot_->scan(arena, start, end) : transaction_->scan(arena, start, end);
            }

            [[nodiscard]] std::optional<std::vector<uint8_t>> get(std::span<const uint8_t> key) {
                requireSnapshot();
                return snapshot_ ? snapshot_->get(key) : transaction_->get(key);
            }

            [[nodiscard]] std::optional<std::vector<uint8_t>> getRef(std::vector<uint8_t> key) {
                if (auto found = refs_.find(key); found != refs_.end()) { return found->second; }
                auto value = get(key);
                const size_t available = maxRefBytes - refBytes_;
                if (refs_.size() < maxRefEntries && key.size() <= available &&
                    (!value || value->size() <= available - key.size())) {
                    refBytes_ += key.size() + (value ? value->size() : 0);
                    refs_.emplace(std::move(key), value);
                }
                return value;
            }

            class Scope {
                public:
                    struct Suspend {};

                    explicit Scope(const std::shared_ptr<QueryReadContext>& context) {
                        if (context) {
                            previous_ = std::exchange(current_, &context);
                            restore_ = true;
                        }
                    }

                    Scope(std::shared_ptr<QueryReadContext>&&) = delete;

                    explicit Scope(Suspend) {
                        if (current_) {
                            previous_ = std::exchange(current_, nullptr);
                            restore_ = true;
                        }
                    }
                    ~Scope() { if (restore_) { current_ = previous_; } }
                    Scope(const Scope&) = delete;
                    Scope& operator=(const Scope&) = delete;

                    // A buffering stage keeps the read cut until it has emitted its last row.
                    [[nodiscard]] static std::shared_ptr<QueryReadContext> retain() {
                        return current_ ? *current_ : nullptr;
                    }

                private:
                    const std::shared_ptr<QueryReadContext>* previous_ = nullptr;
                    bool restore_ = false;
            };

            [[nodiscard]] static QueryReadContext* active(const engine::AkkEngine& engine) {
                auto* context = current_ ? current_->get() : nullptr;
                if (context && context->engine_ != &engine) {
                    throw std::invalid_argument("AkkaraDB query: Ref target uses a different engine");
                }
                return context;
            }

        private:
            void requireSnapshot() const {
                if (!ready()) { throw engine::TransactionSnapshotUnavailable("AkkaraDB query: consistent Ref read is unavailable"); }
            }

            static constexpr size_t maxRefBytes = 1024 * 1024;
            static constexpr size_t maxRefEntries = 4096;
            static inline thread_local const std::shared_ptr<QueryReadContext>* current_ = nullptr;
            engine::AkkEngine* engine_;
            std::optional<engine::detail::QueryIndexReader> snapshot_;
            std::optional<engine::AkkEngine::Transaction> transaction_;
            std::map<std::vector<uint8_t>, std::optional<std::vector<uint8_t>>> refs_;
            size_t refBytes_ = 0;
    };
}
