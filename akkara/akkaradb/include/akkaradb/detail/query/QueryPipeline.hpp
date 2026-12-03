/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "QueryReadContext.hpp"
#include "QueryValueOwnership.hpp"

#include <algorithm>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace akkaradb::query::detail {
    inline constexpr size_t unlimitedQueryRows = std::numeric_limits<size_t>::max();

    template <typename Value, typename Visit> class QueryPipeline;
    template <typename Source, typename Value, typename Terms, typename RowAccess = void> class OrderedQuery;

    template <typename Value, typename Visit>
    [[nodiscard]] auto makeQueryPipeline(Visit visit) { return QueryPipeline<Value, Visit>{std::move(visit)}; }

    template <typename Value, typename Key, typename Scan, typename Compare>
    [[nodiscard]] auto makeDistinctQuery(Scan scan, Compare compare, size_t maxKeys) {
        static_assert(ownsQueryValue<Key>, "Distinct keys must own their returned values");
        return makeQueryPipeline<Value>([scan = std::move(scan), compare = std::move(compare), maxKeys](auto&& yield) {
            std::set<Key, Compare> seen(compare);
            return scan([&](auto&& key, auto&& readValue) {
                if (!seen.emplace(std::forward<decltype(key)>(key)).second) { return true; }
                if (seen.size() > maxKeys) { throw std::length_error("AkkaraDB query: distinct key budget exceeded"); }
                return yield(std::invoke(readValue));
            });
        });
    }

    template <typename Key, typename State, typename Scan, typename Reducer, typename Compare>
    [[nodiscard]] auto makeGroupReduceQuery(Scan scan, State initial, Reducer reducer, Compare compare, size_t maxGroups) {
        static_assert(ownsQueryValue<State>, "Query aggregation state must own its values");
        static_assert(ownsQueryValue<Key>, "Group keys must own their returned values");
        return makeQueryPipeline<std::pair<Key, State>>([scan = std::move(scan), initial = std::move(initial),
            reducer = std::move(reducer), compare = std::move(compare), maxGroups](auto&& yield) {
            std::map<Key, size_t, Compare> positions(compare);
            std::vector<std::pair<Key, State>> groups;
            std::shared_ptr<QueryReadContext> readContext;
            scan([&](Key current, auto&& readValue) {
                if (!readContext) { readContext = QueryReadContext::Scope::retain(); }
                const auto [position, inserted] = positions.try_emplace(current, groups.size());
                if (inserted) {
                    if (groups.size() == maxGroups) { throw std::length_error("AkkaraDB query: group budget exceeded"); }
                    groups.emplace_back(std::move(current), initial);
                }
                std::invoke(reducer, groups[position->second].second, std::invoke(readValue));
                return true;
            });
            const QueryReadContext::Scope refs{readContext};
            for (auto& group : groups) {
                if (!yield(std::move(group))) { return false; }
            }
            return true;
        });
    }

    template <typename Source, typename Yield>
    bool visitQueryRows(const Source& source, Yield&& yield, size_t goal) {
        if constexpr (requires { source.visitWhile(std::forward<Yield>(yield), goal); }) {
            return source.visitWhile(std::forward<Yield>(yield), goal);
        }
        else { return source.visitWhile(std::forward<Yield>(yield)); }
    }

    // A sink returns false to stop its upstream immediately.
    template <typename Derived, typename Value>
    class QueryPipelineOperations {
        public:
            template <typename Function>
            [[nodiscard]] auto select(Function&& function) const {
                using F = std::decay_t<Function>;
                using Out = std::remove_cvref_t<std::invoke_result_t<const F&, const Value&>>;
                static_assert(ownsQueryValue<Out>, "Query projections must own their returned values");
                auto project = std::make_shared<const F>(std::forward<Function>(function));
                return makeQueryPipeline<Out>([input = self(), project = std::move(project)](
                    auto&& yield, size_t goal = unlimitedQueryRows) {
                    return visitQueryRows(input, [&](const Value& value) { return yield(Out(std::invoke(*project, value))); }, goal);
                });
            }

            template <typename Function>
            [[nodiscard]] auto where(Function&& function) const {
                auto filter = std::make_shared<const std::decay_t<Function>>(std::forward<Function>(function));
                return makeQueryPipeline<Value>([input = self(), filter = std::move(filter)](auto&& yield) {
                    return input.visitWhile([&](auto&& value) {
                        return !std::invoke(*filter, std::as_const(value)) || yield(std::forward<decltype(value)>(value));
                    });
                });
            }

            [[nodiscard]] auto limit(size_t count) const {
                return makeQueryPipeline<Value>([input = self(), count](auto&& yield, size_t goal = unlimitedQueryRows) {
                    if (count == 0) { return true; }
                    auto left = count;
                    bool stopped = false;
                    visitQueryRows(input, [&](auto&& value) {
                        stopped = !yield(std::forward<decltype(value)>(value));
                        return !stopped && --left != 0;
                    }, std::min(count, goal));
                    return !stopped;
                });
            }

            [[nodiscard]] auto offset(size_t count) const {
                return makeQueryPipeline<Value>([input = self(), count](auto&& yield) {
                    auto left = count;
                    return input.visitWhile([&](auto&& value) {
                        if (left != 0) { --left; return true; }
                        return yield(std::forward<decltype(value)>(value));
                    });
                });
            }

            [[nodiscard]] std::vector<Value> toVector() const {
                static_assert(ownsQueryValue<Value>, "Buffered query results must own their values");
                std::vector<Value> result;
                self().visitWhile([&](auto&& value) { result.emplace_back(std::forward<decltype(value)>(value)); return true; });
                return result;
            }

            [[nodiscard]] size_t count() const {
                size_t count = 0;
                self().visitWhile([&](const Value&) { ++count; return true; });
                return count;
            }

            [[nodiscard]] bool any() const { return !visitQueryRows(self(), [](const Value&) { return false; }, 1); }

            [[nodiscard]] std::optional<Value> first() const {
                static_assert(ownsQueryValue<Value>, "Query results must own their values");
                std::optional<Value> result;
                visitQueryRows(self(), [&](auto&& value) { result.emplace(std::forward<decltype(value)>(value)); return false; }, 1);
                return result;
            }

            template <typename State, typename Reducer>
            [[nodiscard]] State reduce(State state, Reducer&& reducer) const {
                static_assert(ownsQueryValue<State>, "Query aggregation state must own its values");
                self().visitWhile([&](const Value& value) {
                    state = std::invoke(reducer, std::move(state), value);
                    return true;
                });
                return state;
            }

            [[nodiscard]] Value sum() const requires (std::is_arithmetic_v<Value> && !std::is_same_v<Value, bool>) {
                return reduce(Value{}, [](Value total, Value value) {
                    if constexpr (std::is_integral_v<Value> && std::is_signed_v<Value>) {
                        if ((value > 0 && total > std::numeric_limits<Value>::max() - value) ||
                            (value < 0 && total < std::numeric_limits<Value>::min() - value)) {
                            throw std::overflow_error("AkkaraDB query: sum overflow");
                        }
                    }
                    else if constexpr (std::is_integral_v<Value>) {
                        if (total > std::numeric_limits<Value>::max() - value) {
                            throw std::overflow_error("AkkaraDB query: sum overflow");
                        }
                    }
                    return static_cast<Value>(total + value);
                });
            }

            [[nodiscard]] std::optional<long double> average() const requires std::is_arithmetic_v<Value> {
                size_t count = 0;
                long double total = 0;
                self().visitWhile([&](Value value) { total += static_cast<long double>(value); ++count; return true; });
                if (count == 0) { return std::nullopt; }
                return total / static_cast<long double>(count);
            }

            template <typename Compare = std::less<>>
            [[nodiscard]] std::optional<Value> min(Compare compare = {}) const {
                return extremum([&](const auto& candidate, const auto& current) { return std::invoke(compare, candidate, current); });
            }

            template <typename Compare = std::less<>>
            [[nodiscard]] std::optional<Value> max(Compare compare = {}) const {
                return extremum([&](const auto& candidate, const auto& current) { return std::invoke(compare, current, candidate); });
            }

            template <typename Key = std::identity, typename Compare = std::less<>>
            [[nodiscard]] auto distinct(Key key = {}, Compare compare = {}, size_t maxKeys = unlimitedQueryRows) const {
                using K = std::remove_cvref_t<std::invoke_result_t<const Key&, const Value&>>;
                return makeDistinctQuery<Value, K>([input = self(), key = std::move(key)](auto&& emit) {
                    return input.visitWhile([&](auto&& value) {
                        return emit(std::invoke(key, std::as_const(value)), [&]() -> decltype(auto) {
                            return std::forward<decltype(value)>(value);
                        });
                    });
                }, std::move(compare), maxKeys);
            }

            template <typename Key, typename State, typename Reducer, typename Compare = std::less<>>
            [[nodiscard]] auto groupReduce(Key key, State initial, Reducer reducer,
                Compare compare = {}, size_t maxGroups = unlimitedQueryRows) const {
                using K = std::remove_cvref_t<std::invoke_result_t<const Key&, const Value&>>;
                return makeGroupReduceQuery<K>([input = self(), key = std::move(key)](auto&& emit) {
                    input.visitWhile([&](const Value& value) {
                        return emit(K(std::invoke(key, value)), [&]() -> const Value& { return value; });
                    });
                }, std::move(initial), std::move(reducer), std::move(compare), maxGroups);
            }

            template <typename Key, typename Compare = std::less<>>
            [[nodiscard]] auto groupBy(Key key, Compare compare = {},
                size_t maxRows = unlimitedQueryRows, size_t maxGroups = unlimitedQueryRows) const {
                using K = std::remove_cvref_t<std::invoke_result_t<const Key&, const Value&>>;
                return makeQueryPipeline<std::pair<K, std::vector<Value>>>(
                    [input = self(), key = std::move(key), compare = std::move(compare), maxRows, maxGroups](auto&& yield) {
                        auto left = maxRows;
                        auto grouped = input.groupReduce(key, std::vector<Value>{},
                            [&](auto& group, const Value& value) {
                                if (left == 0) { throw std::length_error("AkkaraDB query: grouped row budget exceeded"); }
                                --left;
                                group.push_back(value);
                            }, compare, maxGroups);
                        return grouped.visitWhile(yield);
                    });
            }

            template <typename Key, typename Compare = std::less<>>
            [[nodiscard]] auto orderBy(Key key, Compare compare = {}) const {
                auto terms = std::make_tuple(std::pair{std::move(key), std::move(compare)});
                return OrderedQuery<Derived, Value, decltype(terms)>{self(), std::move(terms)};
            }

            template <typename Key, typename Compare = std::less<>>
            [[nodiscard]] auto topK(size_t count, Key key, Compare compare = {}) const {
                return orderBy(std::move(key), std::move(compare)).limit(count);
            }

        private:
            [[nodiscard]] const Derived& self() const { return static_cast<const Derived&>(*this); }

            template <typename Better>
            [[nodiscard]] std::optional<Value> extremum(const Better& better) const {
                static_assert(ownsQueryValue<Value>, "Query results must own their values");
                std::optional<Value> best;
                self().visitWhile([&](auto&& value) {
                    if (!best || better(value, *best)) { best.emplace(std::forward<decltype(value)>(value)); }
                    return true;
                });
                return best;
            }
    };

    template <typename Value, typename Visit>
    class QueryPipeline : public QueryPipelineOperations<QueryPipeline<Value, Visit>, Value> {
        public:
            explicit QueryPipeline(Visit visit) : visit_{std::move(visit)} {}

            template <typename Yield>
            bool visitWhile(Yield&& yield, size_t goal = unlimitedQueryRows) const {
                if constexpr (requires { visit_(std::forward<Yield>(yield), goal); }) {
                    return visit_(std::forward<Yield>(yield), goal);
                }
                else { return visit_(std::forward<Yield>(yield)); }
            }

        private:
            Visit visit_;
    };

    template <typename Value, typename Visit>
    class JoinQuery : public QueryPipelineOperations<JoinQuery<Value, Visit>, Value> {
        using Operations = QueryPipelineOperations<JoinQuery<Value, Visit>, Value>;
        public:
            explicit JoinQuery(Visit visit, size_t limit = unlimitedQueryRows) : visit_{std::move(visit)}, limit_{limit} {}

            template <typename Yield>
            bool visitWhile(Yield&& yield, size_t goal = unlimitedQueryRows) const {
                auto left = std::min(goal, limit_);
                if (left == 0) { return true; }
                bool stopped = false;
                visit_([&](auto&& row) {
                    stopped = !yield(std::forward<decltype(row)>(row));
                    return !stopped && --left != 0;
                });
                return !stopped;
            }

            [[nodiscard]] JoinQuery limit(size_t count) const { return JoinQuery{visit_, std::min(limit_, count)}; }

            template <typename Function>
            [[nodiscard]] auto where(Function&& function) const {
                auto test = std::make_shared<const std::decay_t<Function>>(std::forward<Function>(function));
                auto visit = [input = *this, test = std::move(test)](auto&& yield) {
                    return input.visitWhile([&](auto&& pair) {
                        return !std::apply(*test, std::as_const(pair)) || yield(std::forward<decltype(pair)>(pair));
                    });
                };
                return JoinQuery<Value, decltype(visit)>{std::move(visit)};
            }

            template <typename Function>
            [[nodiscard]] auto select(Function&& function) const {
                return Operations::select([project = std::forward<Function>(function)](const Value& row) -> decltype(auto) {
                    return std::apply(project, row);
                });
            }

        private:
            Visit visit_;
            size_t limit_;
    };

    template <typename Source, typename Value, typename Terms, typename RowAccess>
    class OrderedQuery : public QueryPipelineOperations<OrderedQuery<Source, Value, Terms, RowAccess>, Value> {
        struct DecodedRows {
            using Input = Value;
            using Stored = Value;
            static void visit(const Source& source, auto&& yield) { source.visitWhile(yield); }
            static decltype(auto) key(const auto& selector, const Value& value) { return std::invoke(selector, value); }
            static decltype(auto) store(auto&& value) { return std::forward<decltype(value)>(value); }
            static bool emit(const Source&, auto&& yield, Value& value) { return yield(std::move(value)); }
        };
        using Access = std::conditional_t<std::is_void_v<RowAccess>, DecodedRows, RowAccess>;

        public:
            OrderedQuery(Source source, Terms terms, size_t offset = 0, size_t limit = unlimitedQueryRows,
                size_t budget = unlimitedQueryRows)
                : source_{std::move(source)}, terms_{std::move(terms)}, offset_{offset}, limit_{limit}, budget_{budget} {}

            template <typename Key, typename Compare = std::less<>>
            [[nodiscard]] auto thenBy(Key key, Compare compare = {}) const {
                auto terms = std::tuple_cat(terms_, std::make_tuple(std::pair{std::move(key), std::move(compare)}));
                return OrderedQuery<Source, Value, decltype(terms), RowAccess>{source_, std::move(terms), offset_, limit_, budget_};
            }

            [[nodiscard]] OrderedQuery limit(size_t count) const {
                return {source_, terms_, offset_, std::min(limit_, count), budget_};
            }

            [[nodiscard]] OrderedQuery offset(size_t count) const {
                auto out = *this;
                const auto skip = std::min(count, limit_);
                out.offset_ += std::min(skip, unlimitedQueryRows - offset_);
                if (limit_ != unlimitedQueryRows) { out.limit_ -= skip; }
                return out;
            }

            [[nodiscard]] OrderedQuery rowBufferBudget(size_t rows) const {
                return {source_, terms_, offset_, limit_, rows};
            }

            template <typename Yield>
            bool visitWhile(Yield&& yield, size_t goal = unlimitedQueryRows) const {
                const auto limit = std::min(limit_, goal);
                if (limit == 0) { return true; }
                const auto keysOf = [&](auto& value) {
                    return std::apply([&](const auto&... term) {
                        static_assert((ownsQueryValue<std::remove_cvref_t<decltype(Access::key(term.first, value))>> && ...),
                            "Ordering keys must own their returned values");
                        return std::tuple<std::remove_cvref_t<decltype(Access::key(term.first, value))>...>{
                            Access::key(term.first, value)...};
                    }, terms_);
                };
                using Keys = decltype(keysOf(std::declval<typename Access::Input&>()));
                static_assert(ownsQueryValue<Value>, "Ordering rows must own their values");
                struct Row { typename Access::Stored value; Keys keys; size_t position; };
                // Reorder slot indices so sorting never assigns a persisted field.
                std::vector<std::optional<Row>> rows;
                std::vector<size_t> order;
                const auto before = [&](size_t left, size_t right) {
                    const auto& lhs = *rows[left];
                    const auto& rhs = *rows[right];
                    return compareKeys(lhs.keys, rhs.keys, lhs.position < rhs.position);
                };
                constexpr bool boundedSort = []<size_t... I>(std::index_sequence<I...>) {
                    return (canUseBoundedSort<std::tuple_element_t<I, Keys>,
                        typename std::tuple_element_t<I, Terms>::second_type>() && ...);
                }(std::make_index_sequence<std::tuple_size_v<Terms>>{});
                const size_t keep = boundedSort ?
                    offset_ + std::min(limit, unlimitedQueryRows - offset_) : unlimitedQueryRows;
                size_t position = 0;
                std::shared_ptr<QueryReadContext> readContext;
                Access::visit(source_, [&](auto&& value) {
                    if (!readContext) { readContext = QueryReadContext::Scope::retain(); }
                    auto keys = keysOf(value);
                    if (rows.size() < keep) {
                        if (rows.size() == budget_) { throw std::length_error("AkkaraDB query: ordering row budget exceeded"); }
                        order.push_back(rows.size());
                        rows.emplace_back(std::in_place, Access::store(std::forward<decltype(value)>(value)), std::move(keys), position);
                        if (keep != unlimitedQueryRows) { std::push_heap(order.begin(), order.end(), before); }
                    }
                    else if (compareKeys(keys, rows[order.front()]->keys, false)) {
                        std::pop_heap(order.begin(), order.end(), before);
                        rows[order.back()].emplace(Access::store(std::forward<decltype(value)>(value)), std::move(keys), position);
                        std::push_heap(order.begin(), order.end(), before);
                    }
                    ++position;
                    return true;
                });
                const QueryReadContext::Scope refs{readContext};
                if (keep == unlimitedQueryRows) { std::sort(order.begin(), order.end(), before); }
                else { std::sort_heap(order.begin(), order.end(), before); }
                const auto first = std::min(offset_, order.size());
                const auto end = first + std::min(limit, order.size() - first);
                for (size_t index = first; index < end; ++index) {
                    if (!Access::emit(source_, yield, rows[order[index]]->value)) { return false; }
                }
                return true;
            }

        private:
            template <typename Key, typename Compare>
            static consteval bool canUseBoundedSort() {
                // A heap compares a different set of pairs from a full sort.
                // Only standard comparisons of known value types can elide those calls.
                return (std::is_integral_v<Key> || std::is_same_v<Key, std::string>) &&
                    (std::is_same_v<Compare, std::less<>> || std::is_same_v<Compare, std::less<Key>> ||
                        std::is_same_v<Compare, std::greater<>> || std::is_same_v<Compare, std::greater<Key>>);
            }

            template <size_t I = 0, typename Keys>
            [[nodiscard]] bool compareKeys(const Keys& lhs, const Keys& rhs, bool ties) const {
                if constexpr (I == std::tuple_size_v<Terms>) { return ties; }
                else {
                    const auto& compare = std::get<I>(terms_).second;
                    if (std::invoke(compare, std::get<I>(lhs), std::get<I>(rhs))) { return true; }
                    if (std::invoke(compare, std::get<I>(rhs), std::get<I>(lhs))) { return false; }
                    return compareKeys<I + 1>(lhs, rhs, ties);
                }
            }

            Source source_;
            Terms terms_;
            size_t offset_;
            size_t limit_;
            size_t budget_;
    };
}
