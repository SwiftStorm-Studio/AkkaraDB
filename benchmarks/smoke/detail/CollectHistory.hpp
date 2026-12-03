/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once
#include <akk/core/utils/ArenaGenerator.hpp>
#include <vector>
namespace akk_test {
    template<class T> std::vector<T> collectHistory(akkaradb::core::ArenaGenerator<T> history) {
        std::vector<T> result;
        for (const auto& entry : history) { result.push_back(entry); }
        return result;
    }
}
