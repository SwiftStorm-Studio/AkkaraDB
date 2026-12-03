/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "../../Ref.hpp"
#include "akk/engine/detail/QueryIndexReader.hpp"

#include <array>
#include <map>
#include <memory>
#include <stdexcept>
#include <utility>

namespace akkaradb::query::detail {
    class QueryReadContext {
        public:
            using RefBatch = std::map<std::vector<uint8_t>, RefBytes>;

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

            [[nodiscard]] RefBytes getRef(std::vector<uint8_t> key) {
                if (auto found = refs_.find(key); found != refs_.end()) { return found->second; }
                auto value = get(key);
                auto bytes = value ? std::make_shared<const std::vector<uint8_t>>(std::move(*value)) : RefBytes{};
                rememberRef(std::move(key), bytes);
                return bytes;
            }

            template <bool KeepResults = true>
            void getRefs(RefBatch& keys) {
                if (keys.empty()) { return; }
                requireSnapshot();
                std::array<std::span<const uint8_t>, refLookupBatchSize> misses;
                std::array<RefBatch::iterator, refLookupBatchSize> destinations;
                size_t pending = 0;
                const auto readMisses = [&] {
                    if (pending == 0) { return; }
                    const auto batch = std::span{misses}.first(pending);
                    auto values = snapshot_ ? snapshot_->getBatch(batch) : transaction_->getBatch(batch);
                    for (size_t i = 0; i < values.size(); ++i) {
                        auto& [key, result] = *destinations[i];
                        auto bytes = values[i].found ?
                            std::make_shared<const std::vector<uint8_t>>(std::move(values[i].value)) : RefBytes{};
                        rememberRef(key, bytes);
                        if constexpr (KeepResults) { result = std::move(bytes); }
                    }
                    pending = 0;
                };
                for (auto entry = keys.begin(); entry != keys.end(); ++entry) {
                    if (auto found = refs_.find(entry->first); found != refs_.end()) {
                        if constexpr (KeepResults) { entry->second = found->second; }
                    }
                    else {
                        destinations[pending] = entry;
                        misses[pending++] = entry->first;
                        if (pending == misses.size()) { readMisses(); }
                    }
                }
                readMisses();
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
            void rememberRef(std::vector<uint8_t> key, const RefBytes& bytes) {
                const size_t available = maxRefBytes - refBytes_;
                const size_t valueSize = bytes ? bytes->size() : 0;
                if (refs_.size() < maxRefEntries && key.size() <= available && valueSize <= available - key.size()) {
                    const size_t entrySize = key.size() + valueSize;
                    if (refs_.emplace(std::move(key), bytes).second) { refBytes_ += entrySize; }
                }
            }

            void requireSnapshot() const {
                if (!ready()) { throw engine::TransactionSnapshotUnavailable("AkkaraDB query: consistent Ref read is unavailable"); }
            }

            static constexpr size_t maxRefBytes = 1024 * 1024;
            static constexpr size_t maxRefEntries = 4096;
            static inline thread_local const std::shared_ptr<QueryReadContext>* current_ = nullptr;
            engine::AkkEngine* engine_;
            std::optional<engine::detail::QueryIndexReader> snapshot_;
            std::optional<engine::AkkEngine::Transaction> transaction_;
            RefBatch refs_;
            size_t refBytes_ = 0;
    };
}
