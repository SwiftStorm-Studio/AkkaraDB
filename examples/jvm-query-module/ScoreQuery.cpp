/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */
#include "ScoreRow.hpp"

struct ScoreQuery {
    static void run(akkaradb::AkkaraDB& db, std::string_view name, std::optional<std::string_view> right,
        std::span<const uint8_t> capture, akkaradb::query::DistributedOptions, size_t limit,
        const akkaradb::JvmQuerySink& emit) {
        if (right) { throw std::invalid_argument("ScoreQuery does not accept a right table"); }
        const auto minimum = akkaradb::binpack::TypeAdapter<int64_t>::read(capture);
        if (!capture.empty()) { throw std::invalid_argument("Trailing capture bytes"); }
        auto table = db.table<&ScoreRow::id>(std::string(name));
        const auto query = table.query([minimum](const ScoreRow& row) { return row.score >= minimum; })
            .orderBy(&ScoreRow::score, std::greater<>{}).thenBy(&ScoreRow::id).limit(limit)
            .select(&ScoreRow::id);
        for (const auto id : query.toVector()) {
            const auto bytes = akkaradb::binpack::BinPack::encode(id);
            if (!emit(bytes)) { break; }
        }
    }
};
AKKARADB_JVM_QUERY_MODULE(ScoreQuery)
