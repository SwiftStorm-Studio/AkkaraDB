#include "ScoreRow.hpp"

struct DistributedScoreQuery {
    using Input = ScoreRow;
    using Capture = int64_t;
    using Output = int64_t;
    static constexpr auto primaryKey = &ScoreRow::id;
    static constexpr uint64_t id = 0x53514301, version = 1, schemaFingerprint = 0x53524301;
    static std::optional<Output> map(const Input& row, Capture minimum) {
        if (row.score < minimum) { return std::nullopt; }
        return row.id;
    }
};
AKKARADB_JVM_QUERY_MODULE(DistributedScoreQuery)
