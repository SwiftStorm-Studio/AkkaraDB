/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "../../akkara/jni/detail/BytesReader.inc"
#include "../../akkara/jni/detail/SchemaCodec.inc"
#include "../../akkara/jni/detail/RowValueCodec.inc"
#include "../../akkara/jni/detail/QueryProgram.inc"

int main() {
    RuntimeBytecodeQuery query;
    auto numberType = std::make_shared<TypeDesc>();
    numberType->kind = TypeDesc::INT64;
    query.schema.fields.push_back({"number", numberType});
    query.fields.push_back(resolveColumn(query.schema, "number"));
    query.constants.push_back(Value::integer(9007199254740993LL));
    query.code = {0x02, 0, 0, 0x01, 0, 0, 0x03, 0x10};

    const std::vector<uint8_t> different{0, 0, 0, 0, 0, 0, 0x20, 0};
    const std::vector<uint8_t> equal{1, 0, 0, 0, 0, 0, 0x20, 0};
    const bool matchedDifferent = matchesQuery(query, different);
    const bool matchedEqual = matchesQuery(query, equal);
    std::cout << "different=" << matchedDifferent << " equal=" << matchedEqual << '\n';
    return matchedDifferent || !matchedEqual ? 1 : 0;
}
