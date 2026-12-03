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

#include <array>
#include <cstdlib>
#include <deque>
#include <forward_list>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>

#include <boost/pfr.hpp>

namespace akkaradb::query {
    // Specialize for a class whose stored values remain valid independently of
    // the source row, including any state hidden behind type erasure.
    template <typename T>
    struct QueryValueOwnership : std::false_type {};
}

namespace akkaradb::query::detail {
    template <typename T> struct QueryValueFields {};
    template <typename... T> struct QueryValueFields<std::tuple<T...>> { using Types = std::tuple<T...>; };
    template <typename... T> struct QueryValueFields<std::variant<T...>> { using Types = std::tuple<T...>; };
    template <typename A, typename B> struct QueryValueFields<std::pair<A, B>> { using Types = std::tuple<A, B>; };
    template <typename T> struct QueryValueFields<std::optional<T>> { using Types = std::tuple<T>; };
    template <typename T, size_t N> struct QueryValueFields<std::array<T, N>> { using Types = std::tuple<T>; };
    template <typename T, size_t N> struct QueryValueFields<T[N]> { using Types = std::tuple<T>; };
    template <typename T> struct QueryValueFields<akkaradb::Immutable<T>> { using Types = std::tuple<T>; };
    template <typename T> struct QueryValueFields<akkaradb::Ref<T>> { using Types = std::tuple<typename akkaradb::Ref<T>::Key, T>; };
    template <> struct QueryValueFields<std::monostate> { using Types = std::tuple<>; };

    template <typename T, typename Default>
    using QueryPolicy = std::conditional_t<std::is_same_v<T, Default> && std::is_empty_v<T>, std::monostate, T>;

    template <typename T, typename Alloc>
    struct QuerySequenceFields {
        using Types = std::tuple<T, QueryPolicy<Alloc, std::allocator<T>>>;
    };
    template <typename T, typename A> struct QueryValueFields<std::vector<T, A>> : QuerySequenceFields<T, A> {};
    template <typename T, typename A> struct QueryValueFields<std::deque<T, A>> : QuerySequenceFields<T, A> {};
    template <typename T, typename A> struct QueryValueFields<std::list<T, A>> : QuerySequenceFields<T, A> {};
    template <typename T, typename A> struct QueryValueFields<std::forward_list<T, A>> : QuerySequenceFields<T, A> {};
    template <typename T, typename Traits, typename A>
    struct QueryValueFields<std::basic_string<T, Traits, A>> : QuerySequenceFields<T, A> {};

    template <typename K, typename V, typename C, typename A>
    struct QueryValueFields<std::map<K, V, C, A>> {
        using Types = std::tuple<K, V, QueryPolicy<C, std::less<K>>, QueryPolicy<A, std::allocator<std::pair<const K, V>>>>;
    };
    template <typename K, typename V, typename C, typename A>
    struct QueryValueFields<std::multimap<K, V, C, A>> : QueryValueFields<std::map<K, V, C, A>> {};
    template <typename K, typename C, typename A>
    struct QueryValueFields<std::set<K, C, A>> {
        using Types = std::tuple<K, QueryPolicy<C, std::less<K>>, QueryPolicy<A, std::allocator<K>>>;
    };
    template <typename K, typename C, typename A>
    struct QueryValueFields<std::multiset<K, C, A>> : QueryValueFields<std::set<K, C, A>> {};
    template <typename K, typename V, typename H, typename E, typename A>
    struct QueryValueFields<std::unordered_map<K, V, H, E, A>> {
        using Types = std::tuple<K, V, QueryPolicy<H, std::hash<K>>, QueryPolicy<E, std::equal_to<K>>,
            QueryPolicy<A, std::allocator<std::pair<const K, V>>>>;
    };
    template <typename K, typename V, typename H, typename E, typename A>
    struct QueryValueFields<std::unordered_multimap<K, V, H, E, A>> : QueryValueFields<std::unordered_map<K, V, H, E, A>> {};
    template <typename K, typename H, typename E, typename A>
    struct QueryValueFields<std::unordered_set<K, H, E, A>> {
        using Types = std::tuple<K, QueryPolicy<H, std::hash<K>>, QueryPolicy<E, std::equal_to<K>>, QueryPolicy<A, std::allocator<K>>>;
    };
    template <typename K, typename H, typename E, typename A>
    struct QueryValueFields<std::unordered_multiset<K, H, E, A>> : QueryValueFields<std::unordered_set<K, H, E, A>> {};

    template <typename T> struct IsQueryBorrow : std::false_type {};
    template <typename T> struct IsQueryBorrow<std::reference_wrapper<T>> : std::true_type {};
    template <typename T> struct IsQueryBorrow<std::initializer_list<T>> : std::true_type {};

    template <typename T, typename... Visited>
    consteval bool checkQueryValueOwnership();

    // PFR counts aggregate fields but its field tuple strips declared references.
    // Inspect declared types with C++23 structured bindings after checking arity.
    template <typename Aggregate, bool BaseOnly = false>
    struct QueryFieldProbe {
        template <typename T>
            requires (!BaseOnly || (std::is_class_v<T> && std::is_base_of_v<T, Aggregate>))
        operator T&() const noexcept requires std::is_copy_constructible_v<Aggregate> { std::abort(); }

        template <typename T>
            requires (!BaseOnly || (std::is_class_v<T> && std::is_base_of_v<T, Aggregate>))
        operator T() const noexcept requires (!std::is_copy_constructible_v<Aggregate>) { std::abort(); }
    };

    template <typename T, size_t... I>
    consteval bool acceptsQueryInitializers(std::index_sequence<I...>) {
        return requires { T{(static_cast<void>(I), QueryFieldProbe<T>{})...}; };
    }

    template <typename T, size_t... I>
    consteval bool beginsWithQueryBase(std::index_sequence<I...>) {
        return requires { T{QueryFieldProbe<T, true>{}, (static_cast<void>(I), QueryFieldProbe<T>{})...}; };
    }

    template <typename T, size_t... I>
    consteval bool acceptsBracedQueryInitializers(std::index_sequence<I...>) {
        return requires { T{{(static_cast<void>(I), QueryFieldProbe<T>{})}...}; };
    }

    template <typename T, size_t N = 17>
    consteval size_t queryInitializerCount() {
        if constexpr (acceptsQueryInitializers<T>(std::make_index_sequence<N>{})) { return N; }
        else if constexpr (N != 0) { return queryInitializerCount<T, N - 1>(); }
        else { return 17; }
    }

#define AKK_QUERY_FIELDS_1(F) F(1)
#define AKK_QUERY_FIELDS_2(F) AKK_QUERY_FIELDS_1(F), F(2)
#define AKK_QUERY_FIELDS_3(F) AKK_QUERY_FIELDS_2(F), F(3)
#define AKK_QUERY_FIELDS_4(F) AKK_QUERY_FIELDS_3(F), F(4)
#define AKK_QUERY_FIELDS_5(F) AKK_QUERY_FIELDS_4(F), F(5)
#define AKK_QUERY_FIELDS_6(F) AKK_QUERY_FIELDS_5(F), F(6)
#define AKK_QUERY_FIELDS_7(F) AKK_QUERY_FIELDS_6(F), F(7)
#define AKK_QUERY_FIELDS_8(F) AKK_QUERY_FIELDS_7(F), F(8)
#define AKK_QUERY_FIELDS_9(F) AKK_QUERY_FIELDS_8(F), F(9)
#define AKK_QUERY_FIELDS_10(F) AKK_QUERY_FIELDS_9(F), F(10)
#define AKK_QUERY_FIELDS_11(F) AKK_QUERY_FIELDS_10(F), F(11)
#define AKK_QUERY_FIELDS_12(F) AKK_QUERY_FIELDS_11(F), F(12)
#define AKK_QUERY_FIELDS_13(F) AKK_QUERY_FIELDS_12(F), F(13)
#define AKK_QUERY_FIELDS_14(F) AKK_QUERY_FIELDS_13(F), F(14)
#define AKK_QUERY_FIELDS_15(F) AKK_QUERY_FIELDS_14(F), F(15)
#define AKK_QUERY_FIELDS_16(F) AKK_QUERY_FIELDS_15(F), F(16)
#define AKK_QUERY_FIELD(I) f##I
#define AKK_QUERY_TYPE(I) decltype(f##I)
#define AKK_QUERY_EMPTY(I) {}
#define AKK_QUERY_TEST_FIELDS(N) \
        else if constexpr (count == N) { \
            if constexpr (!requires { Value{AKK_QUERY_FIELDS_##N(AKK_QUERY_EMPTY)}; } && \
                !acceptsBracedQueryInitializers<Value>(std::make_index_sequence<N>{})) { return false; } \
            else { \
                static_assert(boost::pfr::tuple_size_v<Value> == N); \
                using Fields = decltype([](Value& object) { \
                    auto& [AKK_QUERY_FIELDS_##N(AKK_QUERY_FIELD)] = object; \
                    return std::type_identity<std::tuple<AKK_QUERY_FIELDS_##N(AKK_QUERY_TYPE)>>{}; \
                }(std::declval<Value&>()))::type; \
                return []<size_t... I>(std::index_sequence<I...>) { \
                    return (checkQueryValueOwnership<std::tuple_element_t<I, Fields>, Visited..., Value>() && ...); \
                }(std::make_index_sequence<N>{}); \
            } \
        }

    template <typename Value, typename... Visited>
    consteval bool checkQueryAggregate() {
        constexpr auto count = queryInitializerCount<Value>();
        if constexpr (count == 17) { return false; }
        else if constexpr (count == 0) { return std::is_empty_v<Value>; }
        else if constexpr (beginsWithQueryBase<Value>(std::make_index_sequence<count - 1>{})) { return false; }
            AKK_QUERY_TEST_FIELDS(1)
            AKK_QUERY_TEST_FIELDS(2)
            AKK_QUERY_TEST_FIELDS(3)
            AKK_QUERY_TEST_FIELDS(4)
            AKK_QUERY_TEST_FIELDS(5)
            AKK_QUERY_TEST_FIELDS(6)
            AKK_QUERY_TEST_FIELDS(7)
            AKK_QUERY_TEST_FIELDS(8)
            AKK_QUERY_TEST_FIELDS(9)
            AKK_QUERY_TEST_FIELDS(10)
            AKK_QUERY_TEST_FIELDS(11)
            AKK_QUERY_TEST_FIELDS(12)
            AKK_QUERY_TEST_FIELDS(13)
            AKK_QUERY_TEST_FIELDS(14)
            AKK_QUERY_TEST_FIELDS(15)
            AKK_QUERY_TEST_FIELDS(16)
    }

#undef AKK_QUERY_TEST_FIELDS
#undef AKK_QUERY_EMPTY
#undef AKK_QUERY_TYPE
#undef AKK_QUERY_FIELD
#undef AKK_QUERY_FIELDS_1
#undef AKK_QUERY_FIELDS_2
#undef AKK_QUERY_FIELDS_3
#undef AKK_QUERY_FIELDS_4
#undef AKK_QUERY_FIELDS_5
#undef AKK_QUERY_FIELDS_6
#undef AKK_QUERY_FIELDS_7
#undef AKK_QUERY_FIELDS_8
#undef AKK_QUERY_FIELDS_9
#undef AKK_QUERY_FIELDS_10
#undef AKK_QUERY_FIELDS_11
#undef AKK_QUERY_FIELDS_12
#undef AKK_QUERY_FIELDS_13
#undef AKK_QUERY_FIELDS_14
#undef AKK_QUERY_FIELDS_15
#undef AKK_QUERY_FIELDS_16

    template <typename T, typename... Visited>
    consteval bool checkQueryValueOwnership() {
        using Value = std::remove_cv_t<T>;
        if constexpr (std::is_pointer_v<Value> || std::is_reference_v<Value> || std::is_void_v<Value> ||
            std::input_or_output_iterator<Value> || std::ranges::view<Value> || std::ranges::borrowed_range<Value> ||
            IsQueryBorrow<Value>::value) {
            return false;
        }
        else if constexpr ((std::is_same_v<Value, Visited> || ...) || std::is_scalar_v<Value> ||
            QueryValueOwnership<Value>::value) {
            return true;
        }
        else if constexpr (requires { typename QueryValueFields<Value>::Types; }) {
            using Fields = typename QueryValueFields<Value>::Types;
            return []<size_t... I>(std::index_sequence<I...>) {
                return (checkQueryValueOwnership<std::tuple_element_t<I, Fields>, Visited..., Value>() && ...);
            }(std::make_index_sequence<std::tuple_size_v<Fields>>{});
        }
        else if constexpr (std::is_class_v<Value> && std::is_aggregate_v<Value> &&
            !requires { std::tuple_size<Value>::value; }) {
            // A user-defined tuple protocol can expose only a subset of stored members.
            return checkQueryAggregate<Value, Visited...>();
        }
        else { return false; }
    }

    template <typename Value>
    inline constexpr bool ownsQueryValue = checkQueryValueOwnership<Value>();
}
