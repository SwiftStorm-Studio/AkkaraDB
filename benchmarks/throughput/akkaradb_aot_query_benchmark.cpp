/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#include "akkaradb/AkkaraDB.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <iostream>
#include <string_view>
#include <vector>

namespace {
    struct Row {
        uint64_t id;
        unsigned score;
        std::string name;
        std::vector<unsigned> values;
    };

    template <typename Run>
    void measure(std::string_view name, size_t rows, size_t samples, size_t expected, bool fullScan, const Run& run) {
        if (run() != expected) { throw std::runtime_error("query benchmark result differs across paths"); }
        using Ns = std::chrono::duration<double, std::nano>;
        std::vector<double> timings;
        timings.reserve(samples);
        for (size_t i = 0; i < samples; ++i) {
            const auto started = std::chrono::steady_clock::now();
            const auto result = run();
            timings.push_back(Ns(std::chrono::steady_clock::now() - started).count());
            if (result != expected) { throw std::runtime_error("query benchmark result changed"); }
        }
        std::ranges::sort(timings);
        const auto percentile = [&](size_t percent) { return timings[(samples * percent + 99) / 100 - 1]; };
        const auto p50 = percentile(50);
        std::cout << name << ',' << rows << ',' << expected << ',' << samples << ',' << p50 << ','
            << percentile(95) << ',' << percentile(99) << ',' << 1e9 / p50 << ',';
        if (fullScan) { std::cout << p50 / static_cast<double>(rows); }
        std::cout << ',' << p50 / static_cast<double>(expected) << '\n';
    }

    [[nodiscard]] auto scoreAtLeast(unsigned threshold) {
        return akkaradb::query::detail::makeAotPredicate<Row>([threshold](const auto& row) {
            const auto field = akkaradb::query::detail::makeAotField<1>(row,
                [](const Row& entity) -> const unsigned& { return entity.score; });
            return field.get() >= threshold;
        });
    }

    [[nodiscard]] size_t parse(std::string_view text, size_t minimum, size_t maximum) {
        size_t value = 0;
        const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
        if (error != std::errc{} || end != text.data() + text.size() || value < minimum || value > maximum) {
            throw std::invalid_argument("benchmark argument is outside its allowed range");
        }
        return value;
    }
}

int main(int argc, char** argv) {
    try {
        if (argc > 5) { throw std::invalid_argument("usage: benchmark [rows] [samples] [payload-size] [min-score]"); }
        const size_t rows = argc > 1 ? parse(argv[1], 100, 1'000'000) : 10'000;
        const size_t samples = argc > 2 ? parse(argv[2], 1, 10'000) : 21;
        const size_t payload = argc > 3 ? parse(argv[3], 4, 1024) : 32;
        const unsigned threshold = argc > 4 ? static_cast<unsigned>(parse(argv[4], 0, 99)) : 42;
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("aot_benchmark");
        table.indexed<&Row::score>();
        size_t expected = 0;
        size_t exactMatches = 0;
        size_t unionMatches = 0;
        const auto nextScore = (threshold + 1) % 100;
        const uint64_t repeatedId = threshold == 0 ? 100 : threshold;
        const std::string name(payload, 'x');
        const std::vector<unsigned> values(payload / 4, 17);
        for (uint64_t id = 1; id <= rows; ++id) {
            const auto score = static_cast<unsigned>(id % 100);
            table.put({id, score, name, values});
            if (score >= threshold) { ++expected; }
            if (score == threshold) { ++exactMatches; }
            if (score == threshold || score == nextScore) { ++unionMatches; }
        }

        const auto decoded = table.query([threshold](const Row& row) { return row.score >= threshold; })
            .where([](const Row& row) { return row.score < 100U; });
        const auto fused = table.query(scoreAtLeast(threshold)).where(
            akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
                const auto field = akkaradb::query::detail::makeAotField<1>(row,
                    [](const Row& entity) -> const unsigned& { return entity.score; });
                return field.get() < 100U;
            }));
        const auto erased = fused.erase();
        const auto uncached = table.query(akkaradb::query::detail::makeAotPredicate<Row>([threshold](const auto& row) {
            return row.template field<1>() >= threshold;
        })).where(akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
            return row.template field<1>() < 100U;
        }));
        const auto materializedString = table.query(akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
            return row.template field<2>().starts_with("xx");
        }));
        const auto borrowedString = table.query(akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
            return akkaradb::query::detail::LazyField<2, Row>{row}.stringView().starts_with("xx");
        }));
        const auto repeatedString = materializedString.where(akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
            return row.template field<2>().ends_with("xx");
        }));
        const auto cachedString = table.query(akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
            return akkaradb::query::detail::LazyField<2, Row>{row}.get().starts_with("xx");
        })).where(akkaradb::query::detail::makeAotPredicate<Row>([](const auto& row) {
            return akkaradb::query::detail::LazyField<2, Row>{row}.get().ends_with("xx");
        }));
        const auto secondary = table.query(akkaradb::query::detail::makeIndexedAotPredicate<Row>([threshold](const auto& row) {
            using namespace akkaradb::query::detail;
            if constexpr (isIndexProbe<decltype(row)>) { return std::tuple{makeIndexBound<&Row::score>(IndexOp::equal, threshold)}; }
            else { return row.template field<1>() == threshold; }
        }, true));
        const auto primary = table.query(akkaradb::query::detail::makeIndexedAotPredicate<Row>([](const auto& row) {
            using namespace akkaradb::query::detail;
            if constexpr (isIndexProbe<decltype(row)>) { return std::tuple{makeIndexBound<&Row::id>(IndexOp::equal, uint64_t{42})}; }
            else { return row.template field<0>() == 42; }
        }, true));
        const auto indexUnion = table.query(akkaradb::query::detail::makeIndexedAotPredicate<Row>(
            [threshold, nextScore, repeatedId](const auto& row) {
                using namespace akkaradb::query::detail;
                if constexpr (isIndexProbe<decltype(row)>) {
                    return std::tuple{makeIndexUnion(makeIndexBound<&Row::score>(IndexOp::equal, threshold),
                        makeIndexBound<&Row::score>(IndexOp::equal, nextScore),
                        makeIndexBound<&Row::id>(IndexOp::equal, repeatedId))};
                }
                else {
                    const auto score = row.template field<1>();
                    return score == threshold || score == nextScore || row.template field<0>() == repeatedId;
                }
            }, true));
        if (secondary.explain().find("secondary_index") == std::string::npos) {
            throw std::runtime_error("secondary index access is unavailable for the benchmark");
        }

        std::cout << "path,rows,matches,samples,p50_ns,p95_ns,p99_ns,queries_per_second,ns_per_candidate,ns_per_match\n";
        measure("decoded", rows, samples, expected, true, [&] { return decoded.count(); });
        measure("raw_uncached_fused", rows, samples, expected, true, [&] { return uncached.count(); });
        measure("raw_cached_fused", rows, samples, expected, true, [&] { return fused.count(); });
        measure("raw_cached_erased", rows, samples, expected, true, [&] { return erased.count(); });
        measure("string_materialized", rows, samples, rows, true, [&] { return materializedString.count(); });
        measure("string_zero_copy", rows, samples, rows, true, [&] { return borrowedString.count(); });
        measure("string_redecoded_fused", rows, samples, rows, true, [&] { return repeatedString.count(); });
        measure("string_cached_fused", rows, samples, rows, true, [&] { return cachedString.count(); });
        measure("primary", rows, samples, 1, false, [&] { return primary.count(); });
        measure("secondary", rows, samples, exactMatches, false, [&] { return secondary.count(); });
        measure("index_union", rows, samples, unionMatches, false, [&] { return indexUnion.count(); });
        table.analyzeQueryStatistics();
        measure("cost_based_secondary", rows, samples, exactMatches, false, [&] { return secondary.count(); });
    }
    catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
