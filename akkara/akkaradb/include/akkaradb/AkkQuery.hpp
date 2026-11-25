/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/AkkQuery.hpp
#pragma once

#include <cstdint>

#include "detail/query/Expr.hpp"
#include "detail/query/Traits.hpp"
#include "detail/query/Eval.hpp"
#include "detail/query/Bytecode.hpp"

namespace akkaradb::query {
    enum class ScanMode : uint8_t {
        AUTO, FORCE_INDEX, FORCE_TABLE_SCAN
    };
}
