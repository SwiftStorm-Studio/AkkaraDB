/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include <limits>
#include <optional>
#include <type_traits>
#include <utility>

namespace akkaradb::detail {
    template <typename T>
    inline constexpr bool isOptionalFieldType = false;

    template <typename T>
    inline constexpr bool isOptionalFieldType<std::optional<T>> = true;

    template <typename T>
    inline constexpr bool isOptionalField = isOptionalFieldType<std::remove_cvref_t<T>>;

    template <typename L, typename R>
    [[nodiscard]] bool fieldValueEqual(const L& lhs, const R& rhs) {
        if constexpr (std::is_integral_v<L> && std::is_integral_v<R>) { return std::cmp_equal(+lhs, +rhs); }
        else { return lhs == rhs; }
    }

    template <typename To, typename From>
    [[nodiscard]] bool integerFits(From value) {
        return !std::cmp_less(+value, +std::numeric_limits<To>::lowest())
            && !std::cmp_less(+std::numeric_limits<To>::max(), +value);
    }
}
