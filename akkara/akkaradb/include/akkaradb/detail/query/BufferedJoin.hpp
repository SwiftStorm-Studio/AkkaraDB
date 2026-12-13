/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "../../AkkQuery.hpp"

#include <initializer_list>
#include <memory_resource>
#include <unordered_map>

namespace akkaradb::query {
    /** Buffered execution algorithms available for eligible equijoins. */
    enum class JoinAlgorithm { hash, sortMerge };

    /**
     * Select a buffered equijoin algorithm and its memory budget.
     * Execution can fall back to the ordinary join path when buffering is unsuitable.
     */
    struct JoinOptions {
        JoinAlgorithm algorithm = JoinAlgorithm::hash;
        /** Maximum bytes charged to the buffered join. */
        size_t bufferBudget = 8 * 1024 * 1024;
    };
}

namespace akkaradb::query::detail {
    struct JoinBufferExhausted {};

    class JoinBufferResource final : public std::pmr::memory_resource {
        public:
            explicit JoinBufferResource(size_t bytes) : budget_{bytes} {}

            void check(std::initializer_list<size_t> requested = {}) const {
                if (used_ > budget_) { throw JoinBufferExhausted{}; }
                size_t available = budget_ - used_;
                for (const size_t bytes : requested) {
                    if (bytes > available) { throw JoinBufferExhausted{}; }
                    available -= bytes;
                }
            }

        private:
            // Some standard-library debug container constructors allocate from a noexcept path.
            // Check the budget around operations instead of throwing from the allocator.
            void* do_allocate(size_t bytes, size_t alignment) override {
                auto* allocation = std::pmr::new_delete_resource()->allocate(bytes, alignment);
                used_ += bytes;
                return allocation;
            }

            void do_deallocate(void* allocation, size_t bytes, size_t alignment) override {
                std::pmr::new_delete_resource()->deallocate(allocation, bytes, alignment);
                used_ -= bytes;
            }

            bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }

            size_t budget_;
            size_t used_ = 0;
    };

    template <typename Key>
    inline constexpr bool supportsBufferedJoinKey =
        (std::is_integral_v<Key> && sizeof(Key) <= 8 && queryWireWidth<Key> != 0 &&
            binpack::detail::supportsPartialFixedDecode<Key>) || std::is_same_v<Key, std::string>;

    template <typename Field>
    using BufferedJoinKey = std::conditional_t<std::is_same_v<Field, std::string>, std::string_view, Field>;

    template <typename Value>
    using JoinKeyReader = std::optional<Value> (*)(std::span<const uint8_t>);

    template <auto Member>
    [[nodiscard]] auto findJoinKeyReader() -> JoinKeyReader<BufferedJoinKey<binpack::detail::memberOf<Member>>> {
        using Entity = binpack::detail::classOf<Member>;
        using Field = binpack::detail::memberOf<Member>;
        if constexpr (constexpr auto index = queryFieldIndex<Member>(); supportsBufferedJoinKey<Field> && index) {
            constexpr size_t field = *index;
            return +[](std::span<const uint8_t> encoded) -> std::optional<BufferedJoinKey<Field>> {
                try {
                    const RawRecord<Entity> row{encoded};
                    if constexpr (std::is_same_v<Field, std::string>) {
                        auto bytes = row.template fieldBytes<field>();
                        const auto text = binpack::TypeAdapter<std::string>::readView(bytes);
                        if (!bytes.empty()) { return std::nullopt; }
                        return text;
                    }
                    else { return row.template field<field>(); }
                }
                catch (const std::runtime_error&) { return std::nullopt; }
            };
        }
        else { return nullptr; }
    }

    template <typename Key>
    class BufferedJoinRows {
            struct RightRow {
                std::pmr::vector<uint8_t> key;
                std::pmr::vector<uint8_t> value;
            };

            using OwnedKey = std::conditional_t<std::is_same_v<Key, std::string_view>, std::pmr::string, Key>;
            struct LeftKey { OwnedKey key; size_t position; };
            struct RightKey { Key key; size_t position; };
            struct Match { size_t first = 0; size_t last = 0; };

        public:
            explicit BufferedJoinRows(JoinOptions options) : algorithm_{options.algorithm}, memory_{options.bufferBudget} {
                memory_.check();
            }

            bool addRight(std::span<const uint8_t> key, std::span<const uint8_t> value, JoinKeyReader<Key> read) {
                memory_.check({key.size(), value.size(), sizeof(RightRow)});
                const size_t position = rows_.size();
                auto& row = rows_.emplace_back(RightRow{
                    {key.begin(), key.end(), &memory_}, {value.begin(), value.end(), &memory_}});
                const auto field = read(row.value);
                if (!field) { return false; }
                if (algorithm_ == JoinAlgorithm::hash) { hash_[*field].push_back(position); }
                else { right_.push_back({*field, position}); }
                memory_.check();
                return true;
            }

            [[nodiscard]] bool empty() const noexcept { return rows_.empty(); }

            template <typename ScanLeft>
            bool merge(ScanLeft scan) {
                if (algorithm_ != JoinAlgorithm::sortMerge || empty()) { return true; }
                std::pmr::vector<LeftKey> left{&memory_};
                const bool readAll = scan([&](Key key) {
                    if constexpr (std::is_same_v<Key, std::string_view>) {
                        memory_.check({key.size(), sizeof(LeftKey)});
                        left.push_back({OwnedKey{key, &memory_}, left.size()});
                    }
                    else {
                        memory_.check({sizeof(LeftKey)});
                        left.push_back({key, left.size()});
                    }
                    memory_.check();
                });
                if (!readAll) { return false; }
                std::ranges::sort(left, {}, &LeftKey::key);
                std::ranges::sort(right_, [](const auto& a, const auto& b) {
                    return a.key < b.key || (a.key == b.key && a.position < b.position);
                });
                memory_.check({left.size() * sizeof(Match)});
                matches_.resize(left.size());
                memory_.check();
                size_t first = 0, last = 0;
                for (const auto& entry : left) {
                    if (first != last && right_[first].key == entry.key) {
                        matches_[entry.position] = {first, last};
                        continue;
                    }
                    first = last;
                    while (first < right_.size() && right_[first].key < entry.key) { ++first; }
                    last = first;
                    while (last < right_.size() && right_[last].key == entry.key) { ++last; }
                    matches_[entry.position] = {first, last};
                }
                return true;
            }

            template <typename ReadKey, typename Yield>
            std::optional<bool> visit(ReadKey readKey, Yield yield) {
                if (empty()) { return true; }
                const auto visitRow = [&](size_t pos) { return yield(rows_[pos].key, rows_[pos].value); };
                if (algorithm_ == JoinAlgorithm::hash) {
                    const auto key = readKey();
                    if (!key) { return std::nullopt; }
                    const auto found = hash_.find(*key);
                    return found == hash_.end() || std::ranges::all_of(found->second, visitRow);
                }
                const auto match = matches_[leftPosition_++];
                for (size_t i = match.first; i < match.last; ++i) {
                    if (!visitRow(right_[i].position)) { return false; }
                }
                return true;
            }

        private:
            JoinAlgorithm algorithm_;
            JoinBufferResource memory_;
            std::pmr::vector<RightRow> rows_{&memory_};
            std::pmr::unordered_map<Key, std::pmr::vector<size_t>> hash_{&memory_};
            std::pmr::vector<RightKey> right_{&memory_};
            std::pmr::vector<Match> matches_{&memory_};
            size_t leftPosition_ = 0;
    };
}
