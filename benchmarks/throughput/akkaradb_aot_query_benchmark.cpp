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
#include <array>
#include <charconv>
#include <chrono>
#include <iostream>
#include <ranges>
#include <span>
#include <string_view>
#include <vector>

struct BenchmarkRefTarget { uint64_t id; unsigned score; };
AKKARADB_REF_ENTITY(BenchmarkRefTarget, id);
struct BenchmarkRefRow { uint64_t id; akkaradb::Ref<BenchmarkRefTarget> target; };
AKKARADB_REF_ENTITY(BenchmarkRefRow, id);

namespace {
    struct Row {
        uint64_t id;
        unsigned score;
        std::string name;
        std::vector<unsigned> values;
    };
    struct NestedRow {
        struct Profile { std::string name; std::vector<unsigned> unused; };
        uint64_t id;
        Profile profile;
    };
    struct IndexedRow {
        uint64_t id;
        unsigned left;
        unsigned right;
        std::string payload;
    };
    struct JoinedRow { uint64_t id; uint64_t lookup; std::string payload; };
    struct CollectionRow {
        uint64_t id;
        std::vector<unsigned> values;
        std::vector<std::string> tags;
    };
    struct AggregateCollectionRow {
        struct Item { unsigned score; std::string payload; };
        uint64_t id;
        std::vector<Item> items;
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
        std::cout << ',';
        if (expected != 0) { std::cout << p50 / static_cast<double>(expected); }
        std::cout << '\n';
    }

    void requirePlan(std::string_view name, std::string_view plan,
        std::string_view access, std::string_view predicate, std::string_view execution) {
        const auto hasLine = [&](std::string_view key, std::string_view value) {
            const auto line = std::string{key} + '=' + std::string{value};
            return plan == line || plan.starts_with(line + '\n') || plan.ends_with('\n' + line) ||
                plan.find('\n' + line + '\n') != std::string_view::npos;
        };
        if (!hasLine("access", access) || !hasLine("predicate", predicate) || !hasLine("execution", execution)) {
            throw std::runtime_error(std::string{name} + " used an unexpected query plan:\n" + std::string{plan});
        }
    }

    void measureNested(size_t rows, size_t samples, const std::string& name, const std::vector<unsigned>& values) {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&NestedRow::id>("aot_benchmark_nested");
        for (uint64_t id = 1; id <= rows; ++id) { table.put({id, {name, values}}); }
        const auto predicate = [](const NestedRow& row) { return row.profile.name.starts_with("xx"); };
        const auto decoded = table.query(predicate);
        const auto raw = table.query(akkaradb::query::detail::makeAotPredicate<NestedRow>([](const auto& row) {
            return akkaradb::query::detail::makeAotField<1, 0>(row,
                [](const NestedRow& entity) -> const std::string& { return entity.profile.name; }).stringView().starts_with("xx");
        }));
        requirePlan("nested_decoded", decoded.explain(), "table_scan", "aot_decoded", "typed");
        requirePlan("nested_raw", raw.explain(), "table_scan", "aot_raw", "typed");
        measure("nested_decoded", rows, samples, rows, true, [&] { return decoded.count(); });
        measure("nested_raw", rows, samples, rows, true, [&] { return raw.count(); });
    }

    void measureIntersection(size_t rows, size_t samples, const std::string& payload) {
#ifdef AKKARADB_QUERY_BASELINE_BENCHMARK
        rows = std::min<size_t>(rows, 1000); // The baseline needs complete index samples.
#else
        rows = std::min<size_t>(rows, 4096);
#endif
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&IndexedRow::id>("aot_benchmark_intersection");
        auto composite = db->table<&IndexedRow::id>("aot_benchmark_composite_prefix");
        table.indexed<&IndexedRow::left>().indexed<&IndexedRow::right>();
        composite.indexed<&IndexedRow::left, &IndexedRow::right, &IndexedRow::payload>();
        for (uint64_t id = 1; id <= rows; ++id) {
            IndexedRow row{id, id % 4 == 0 ? 1U : 0U, id % 5 == 0 ? 1U : 0U, payload};
            table.put(row);
            composite.put(row);
        }
        const auto predicate = akkaradb::query::detail::makeIndexedAotPredicate<IndexedRow>([](const auto& row) {
            using namespace akkaradb::query::detail;
            if constexpr (isIndexProbe<decltype(row)>) {
                return std::tuple{makeIndexBound<&IndexedRow::left, IndexOp::equal>(1U),
                    makeIndexBound<&IndexedRow::right, IndexOp::equal>(1U)};
            }
            else { return row.template field<1>() == 1U && row.template field<2>() == 1U; }
        }, std::true_type{});
        const auto query = table.query(predicate);
        requirePlan("intersection_fixed", query.explain(), "secondary_index", "aot_raw", "typed");
        measure("intersection_fixed", rows, samples, rows / 20, false, [&] { return query.count(); });
        table.analyzeQueryStatistics();
        requirePlan("intersection_sampled", query.explain(), "index_intersection", "aot_raw", "typed");
        measure("intersection_sampled", rows, samples, rows / 20, false, [&] { return query.count(); });
        const auto rangeIntersection = table.query([](const IndexedRow& row) {
            return row.left >= 1U && row.right > 0U;
        });
        const auto rangeUnion = table.query([](const IndexedRow& row) {
            return row.left >= 1U || row.right > 0U;
        });
        measure("range_intersection", rows, samples, rows / 20, false, [&] { return rangeIntersection.count(); });
        measure("range_intersection_zero_budget", rows, samples, rows / 20, false,
            [&] { return rangeIntersection.keyBufferBudget(0).count(); });
        measure("range_union", rows, samples, rows / 4 + rows / 5 - rows / 20, false, [&] { return rangeUnion.count(); });
        const auto prefix = composite.query(predicate);
#ifdef AKKARADB_QUERY_BASELINE_BENCHMARK
        requirePlan("composite_prefix", prefix.explain(), "table_scan", "aot_raw", "typed");
#else
        requirePlan("composite_prefix", prefix.explain(), "composite_index", "aot_raw", "typed");
#endif
        std::cerr << prefix.explainAnalyze() << '\n';
        measure("composite_prefix", rows, samples, rows / 20, false, [&] { return prefix.count(); });
    }

    void measureJoin(size_t rows, size_t samples, const std::string& payload) {
        const auto size = std::min<size_t>(rows, 128);
        const auto matches = size / 2;
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto left = db->table<&JoinedRow::id>("aot_join_left");
        auto right = db->table<&JoinedRow::id>("aot_join_right");
        right.indexed<&JoinedRow::lookup>();
        for (uint64_t id = 1; id <= size; ++id) {
            left.put({id, id, payload});
            if (id <= matches) { right.put({id, id, payload}); }
        }
        const auto sameKey = [](const JoinedRow& lhs, const JoinedRow& rhs) { return lhs.lookup == rhs.id; };
        const auto nested = left.join(right, sameKey);
        const auto primary = left.joinOn<&JoinedRow::lookup, &JoinedRow::id>(right);
        const auto secondary = left.joinOn<&JoinedRow::lookup, &JoinedRow::lookup>(right);
        measure("join_nested", size, samples, matches, false, [&] { return nested.count(); });
        measure("join_primary", size, samples, matches, false, [&] { return primary.count(); });
        measure("join_secondary", size, samples, matches, false, [&] { return secondary.count(); });
#ifndef AKKARADB_QUERY_BASELINE_BENCHMARK
        using akkaradb::query::JoinAlgorithm;
        using akkaradb::query::JoinOptions;
        const auto hash = left.joinOn<&JoinedRow::lookup, &JoinedRow::lookup>(right, JoinOptions{JoinAlgorithm::hash});
        const auto merge = left.joinOn<&JoinedRow::lookup, &JoinedRow::lookup>(right, JoinOptions{JoinAlgorithm::sortMerge});
        measure("join_hash", size, samples, matches, false, [&] { return hash.count(); });
        measure("join_sort_merge", size, samples, matches, false, [&] { return merge.count(); });
#endif
        const auto decodedResidual = left.joinOn<&JoinedRow::lookup, &JoinedRow::lookup>(right,
            [](const JoinedRow&, const JoinedRow& rhs) { return rhs.id % 2 == 0; });
        const auto inlineResidual = left.join(right, [](const JoinedRow& lhs, const JoinedRow& rhs) {
            return lhs.lookup == rhs.lookup && rhs.id % 2 == 0;
        });
        measure("join_secondary_decoded_residual", size, samples, matches / 2, false, [&] { return decodedResidual.count(); });
        measure("join_secondary_inline_residual", size, samples, matches / 2, false, [&] { return inlineResidual.count(); });
    }

    void measureCollectionMatches(size_t rows, size_t samples, size_t elements) {
        const auto numberMatches = [](const auto& values) {
            return std::ranges::any_of(values, [](unsigned value) { return value == 42U; });
        };
        const auto tagMatches = [](const auto& tags) {
            return std::ranges::any_of(tags, [](std::string_view tag) { return tag.starts_with("admin:"); });
        };
        const auto valuesOf = [](const CollectionRow& row) -> const auto& { return row.values; };
        const auto tagsOf = [](const CollectionRow& row) -> const auto& { return row.tags; };
        const auto positions = std::array{
            std::pair{std::string_view{"early"}, size_t{0}},
            std::pair{std::string_view{"middle"}, elements / 2},
            std::pair{std::string_view{"late"}, elements - 1}};
        for (const auto& [position, index] : positions) {
            auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
            auto table = db->table<&CollectionRow::id>("aot_benchmark_collection");
            std::vector<unsigned> values(elements, 0);
            std::vector<std::string> tags(elements, "member");
            values[index] = 42U;
            tags[index] = "admin:example";
            for (uint64_t id = 1; id <= rows; ++id) { table.put({id, values, tags}); }

            using akkaradb::query::detail::makeAotField;
            using akkaradb::query::detail::makeAotPredicate;
            const auto fixed = table.query(makeAotPredicate<CollectionRow>([numberMatches, valuesOf](const auto& row) {
                return numberMatches(makeAotField<1>(row, valuesOf).range());
            }));
            const auto materialized = table.query(makeAotPredicate<CollectionRow>([tagMatches, tagsOf](const auto& row) {
                return tagMatches(makeAotField<2>(row, tagsOf).get());
            }));
            const auto variable = table.query(makeAotPredicate<CollectionRow>([tagMatches, tagsOf](const auto& row) {
                const auto field = makeAotField<2>(row, tagsOf);
                // The baseline evaluator can use the same harness with materialized elements.
                if constexpr (requires { field.stringRange(); }) { return tagMatches(field.stringRange()); }
                else { return tagMatches(field.get()); }
            }));
            const auto run = [&](std::string_view prefix, const auto& query) {
                const auto name = std::string{prefix} + '_' + std::string{position};
                requirePlan(name, query.explain(), "table_scan", "aot_raw", "typed");
                measure(name, rows, samples, rows, true, [&] { return query.count(); });
            };
            run("range_fixed", fixed);
            run("range_string_materialized", materialized);
            run("range_string", variable);
        }
    }

    void measureAutomaticCollection(size_t rows, size_t samples, size_t elements, const std::string& payload) {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto indexed = db->table<&CollectionRow::id>("aot_automatic_collection_index");
        auto scan = db->table<&CollectionRow::id>("aot_automatic_collection_scan");
        auto aggregates = db->table<&AggregateCollectionRow::id>("aot_recursive_collection");
        indexed.collectionIndexed<&CollectionRow::values>();
        for (uint64_t id = 1; id <= rows; ++id) {
            std::vector<unsigned> values(elements, 0U);
            std::vector<AggregateCollectionRow::Item> items(elements, {0U, payload});
            if (id % 20 == 0) {
                values.back() = 42U;
                items.back().score = 42U;
            }
            indexed.put({id, values, {}});
            scan.put({id, std::move(values), {}});
            aggregates.put({id, std::move(items)});
        }
        const auto indexedQuery = indexed.query([](const CollectionRow& row) {
            return std::ranges::any_of(row.values, [](unsigned value) { return value == 42U; });
        });
        const auto scanQuery = scan.query([](const CollectionRow& row) {
            return std::ranges::any_of(row.values, [](unsigned value) { return value == 42U; });
        });
        const auto aggregateQuery = aggregates.query([](const AggregateCollectionRow& row) {
            return std::ranges::any_of(row.items, [](const AggregateCollectionRow::Item& item) { return item.score == 42U; });
        });
#if defined(AKKARADB_EXPECT_AOT_REWRITE) && !defined(AKKARADB_QUERY_BASELINE_BENCHMARK)
        requirePlan("automatic_collection_index", indexedQuery.explain(), "collection_index", "aot_raw", "typed");
#elif defined(AKKARADB_EXPECT_AOT_REWRITE)
        requirePlan("automatic_collection_index", indexedQuery.explain(), "table_scan", "aot_raw", "typed");
#else
        requirePlan("automatic_collection_index", indexedQuery.explain(), "table_scan", "aot_decoded", "typed");
#endif
        std::cerr << indexedQuery.explainAnalyze() << '\n' << aggregateQuery.explainAnalyze() << '\n';
        measure("automatic_collection_index", rows, samples, rows / 20, false, [&] { return indexedQuery.count(); });
        measure("automatic_collection_scan", rows, samples, rows / 20, true, [&] { return scanQuery.count(); });
        measure("aggregate_collection_fields", rows, samples, rows / 20, true, [&] { return aggregateQuery.count(); });
    }

    template <typename Run, typename Validate>
    void measureStage(std::string_view name, size_t samples, const Run& run, const Validate& validate) {
        validate(run());
        std::vector<double> timings;
        timings.reserve(samples);
        for (size_t i = 0; i < samples; ++i) {
            const auto started = std::chrono::steady_clock::now();
            const auto result = run();
            timings.push_back(std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - started).count());
            validate(result);
        }
        std::ranges::sort(timings);
        const auto percentile = [&](size_t percent) { return timings[(samples * percent + 99) / 100 - 1]; };
        std::cerr << "stage," << name << ",samples," << samples << ",p50_ns," << percentile(50)
            << ",p95_ns," << percentile(95) << ",p99_ns," << percentile(99) << '\n';
    }

    void measureReferences(size_t rows, size_t samples) {
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto targets = db->table<&BenchmarkRefTarget::id>("aot_ref_targets");
        auto followers = db->table<&BenchmarkRefRow::id>("aot_ref_rows");
        followers.bindRef<&BenchmarkRefRow::target>(targets);
        targets.put({1, 23});
        for (uint64_t id = 1; id <= rows; ++id) { followers.put({id, akkaradb::ref<BenchmarkRefTarget>(1)}); }

        const auto readScore = [](const BenchmarkRefRow& row) { return row.target->score; };
        const auto validate = [&](const auto& results) {
            if (results.size() != rows || !std::ranges::all_of(results, [](unsigned score) { return score == 23; })) {
                throw std::runtime_error("reference projection changed");
            }
        };
        const auto unbuffered = followers.query().select(readScore);
        const auto buffered = followers.query().orderBy(&BenchmarkRefRow::id).select(readScore);
        measureStage("ref_projection_streaming", samples, [&] { return unbuffered.toVector(); }, validate);
        measureStage("ref_projection_after_ordering", samples, [&] { return buffered.toVector(); }, validate);
#ifndef AKKARADB_QUERY_BASELINE_BENCHMARK
        const auto field = followers.query().select([](const BenchmarkRefRow& row) {
            return akkaradb::query::refField<&BenchmarkRefTarget::score>(row.target);
        });
        measureStage("ref_projection_field", samples, [&] { return field.toVector(); }, validate);
#endif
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

static void measureIndexOrdering(size_t rows, size_t samples, const std::string& payload) {
    auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
    auto table = db->table<&Row::id>("aot_order_benchmark");
    table.indexed<&Row::score, &Row::name>();
    using Entry = std::pair<uint64_t, unsigned>;
    std::vector<Entry> expected;
    for (uint64_t id = 1; id <= rows; ++id) {
        const auto score = id % 20 == 0 ? static_cast<unsigned>(id % 13) : 13U;
        table.put({id, score, payload, {}});
        expected.emplace_back(id, score);
    }
    std::ranges::stable_sort(expected, std::less<>{}, &Entry::second);
    const auto read = [](const Row& row) { return Entry{row.id, row.score}; };
    const auto indexed = table.query().orderBy([](const Row& row) { return row.score; })
        .thenBy([](const Row& row) { return row.name; });
    const auto sort = table.query().orderBy(&Row::score).thenBy(&Row::name);
    const auto validateFull = [&](const auto& actual) {
        if (actual != expected) { throw std::runtime_error("full index ordering changed"); }
    };
    const auto validateTop = [&](const auto& actual) {
        if (!std::ranges::equal(actual, std::span{expected}.first(16))) { throw std::runtime_error("top-K index ordering changed"); }
    };
    measureStage("skew_sort_all", samples, [&] { return sort.select(read).toVector(); }, validateFull);
    measureStage("skew_order_all", samples, [&] { return indexed.select(read).toVector(); }, validateFull);
    measureStage("skew_heap_top_16", samples, [&] { return sort.limit(16).select(read).toVector(); }, validateTop);
    measureStage("skew_index_top_16", samples, [&] { return indexed.limit(16).select(read).toVector(); }, validateTop);
#ifdef AKKARADB_EXPECT_AOT_REWRITE
    const auto boundedOrder = indexed.rowBufferBudget(0);
    measureStage("skew_index_order_all_bounded", samples, [&] { return boundedOrder.select(read).toVector(); }, validateFull);
    if (indexed.explainAnalyze().find("ordering=full_sort") == std::string::npos) {
        throw std::runtime_error("unbounded ordering benchmark used secondary index lookups");
    }
    if (indexed.limit(16).explainAnalyze().find("ordering=index_order") == std::string::npos) {
        throw std::runtime_error("index ordering benchmark used the sort fallback");
    }
#endif
}

int main(int argc, char** argv) {
    try {
        if (argc > 5) { throw std::invalid_argument("usage: benchmark [rows] [samples] [payload-size] [min-score]"); }
        const size_t rows = argc > 1 ? parse(argv[1], 100, 1'000'000) : 10'000;
        const size_t samples = argc > 2 ? parse(argv[2], 1, 10'000) : 21;
        const size_t payload = argc > 3 ? parse(argv[3], 4, 1024) : 32;
        const unsigned threshold = argc > 4 ? static_cast<unsigned>(parse(argv[4], 0, 99)) : 42;
        const std::string name(payload, 'x');
        const std::vector<unsigned> values(payload / 4, 17);
        std::cout << "path,rows,matches,samples,p50_ns,p95_ns,p99_ns,queries_per_second,ns_per_candidate,ns_per_match\n";
        measureNested(rows, samples, name, values);
        measureIntersection(rows, samples, name);
        measureJoin(rows, samples, name);
        measureCollectionMatches(rows, samples, std::clamp(payload / 4, size_t{3}, size_t{32}));
        measureAutomaticCollection(std::min<size_t>(rows, 10'000), samples,
            std::clamp(payload / 4, size_t{3}, size_t{32}), name);
        auto db = akkaradb::AkkaraDB::open({}, akkaradb::StartupMode::ULTRA_FAST);
        auto table = db->table<&Row::id>("aot_benchmark");
        table.indexed<&Row::score>();
        size_t expected = 0;
        size_t exactMatches = 0;
        uint64_t totalScore = 0;
        size_t unionMatches = 0;
        std::vector<unsigned> scores;
        scores.reserve(rows);
        const auto nextScore = (threshold + 1) % 100;
        const uint64_t repeatedId = threshold == 0 ? 100 : threshold;
        for (uint64_t id = 1; id <= rows; ++id) {
            const auto score = static_cast<unsigned>(id % 100);
            totalScore += score;
            scores.push_back(score);
            table.put({id, score, name, values});
            if (score >= threshold) { ++expected; }
            if (score == threshold) { ++exactMatches; }
            if (score == threshold || score == nextScore) { ++unionMatches; }
        }

        // Named predicates keep the comparison path decoded in a rewrite build.
        const auto decodedLower = [threshold](const Row& row) { return row.score >= threshold; };
        const auto decodedUpper = [](const Row& row) { return row.score < 100U; };
        const auto makeDecoded = [&] { return table.query(decodedLower).where(decodedUpper); };
        const auto decoded = makeDecoded();
        const auto inlineQuery = table.query([threshold](const Row& row) { return row.score + 0U >= threshold; });
        const auto genericQuery = table.query([threshold](const auto& row) { return row.score + 0U >= threshold; });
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
        const auto materializedEquality = table.query(akkaradb::query::detail::makeAotPredicate<Row>([name](const auto& row) {
            return row.template field<2>() == name;
        }));
        const auto inlineEquality = table.query([name](const Row& row) { return row.name == name; });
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
        const auto check = [&](std::string_view name, const auto& query, std::string_view access,
            std::string_view execution, std::string_view predicate = "aot_raw") {
            requirePlan(name, query.explain(), access, predicate, execution);
        };
        check("decoded", decoded, "table_scan", "fused", "aot_decoded");
        const bool inlineRaw = inlineQuery.explain().find("predicate=aot_raw") != std::string::npos;
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        if (!inlineRaw) { throw std::runtime_error("inline lambda was not rewritten"); }
#endif
        check("inline_lambda", inlineQuery, "table_scan", "typed", inlineRaw ? "aot_raw" : "aot_decoded");
        const bool genericRaw = genericQuery.explain().find("predicate=aot_raw") != std::string::npos;
        check("generic_lambda", genericQuery, "table_scan", "typed", genericRaw ? "aot_raw" : "aot_decoded");
        check("raw_uncached_fused", uncached, "table_scan", "fused");
        check("raw_cached_fused", fused, "table_scan", "fused");
        check("raw_cached_erased", erased, "table_scan", "erased");
        check("string_materialized", materializedString, "table_scan", "typed");
        check("string_zero_copy", borrowedString, "table_scan", "typed");
        check("string_redecoded_fused", repeatedString, "table_scan", "fused");
        check("string_cached_fused", cachedString, "table_scan", "fused");
        check("primary", primary, "primary_key_lookup", "typed");
        check("secondary", secondary, "secondary_index", "typed");
        check("index_union", indexUnion, "index_union", "typed");

        measure("decoded", rows, samples, expected, true, [&] { return decoded.count(); });
        measure(inlineRaw ? "inline_raw" : "inline_decoded", rows, samples, expected, true, [&] { return inlineQuery.count(); });
        measure(genericRaw ? "generic_raw" : "generic_decoded", rows, samples, expected, true, [&] { return genericQuery.count(); });
        measure("raw_uncached_fused", rows, samples, expected, true, [&] { return uncached.count(); });
        measure("raw_cached_fused", rows, samples, expected, true, [&] { return fused.count(); });
        measure("raw_cached_erased", rows, samples, expected, true, [&] { return erased.count(); });
        measure("string_materialized", rows, samples, rows, true, [&] { return materializedString.count(); });
        measure("string_zero_copy", rows, samples, rows, true, [&] { return borrowedString.count(); });
        measure("string_equality_materialized", rows, samples, rows, true, [&] { return materializedEquality.count(); });
        measure("string_equality_inline", rows, samples, rows, true, [&] { return inlineEquality.count(); });
        measure("string_redecoded_fused", rows, samples, rows, true, [&] { return repeatedString.count(); });
        measure("string_cached_fused", rows, samples, rows, true, [&] { return cachedString.count(); });
        measure("primary", rows, samples, 1, false, [&] { return primary.count(); });
        measure("secondary", rows, samples, exactMatches, false, [&] { return secondary.count(); });
        measure("index_union", rows, samples, unionMatches, false, [&] { return indexUnion.count(); });
        table.analyzeQueryStatistics();
        check("cost_based_secondary", secondary, "secondary_index", "typed");
        const auto costPlan = secondary.explain();
        if (costPlan.find("\nreason=estimated_cost") == std::string::npos) {
            throw std::runtime_error("statistics-based planning is unavailable for the benchmark");
        }
        measure("cost_based_secondary", rows, samples, exactMatches, false, [&] { return secondary.count(); });
        const auto rangeCondition = [](const auto& scores) {
            return std::ranges::any_of(scores | std::views::filter([](unsigned value) { return value > 0; }) |
                std::views::transform([](unsigned value) { return value * 2; }) | std::views::take(3),
                [](unsigned value) { return value == 34; });
        };
        const auto rangeMaterialized = table.query(akkaradb::query::detail::makeAotPredicate<Row>([rangeCondition](const auto& row) {
            return rangeCondition(row.template field<3>());
        }));
        const auto rangeLazy = table.query(akkaradb::query::detail::makeAotPredicate<Row>([rangeCondition](const auto& row) {
            return rangeCondition(akkaradb::query::detail::LazyField<3, Row>{row}.range());
        }));
        const auto decodedRangeObserver = [](const Row& row) { return !row.values.empty(); };
        const auto uncachedRangeThenDecoded = rangeMaterialized.where(decodedRangeObserver);
        const auto cachedRangeThenDecoded = table.query(akkaradb::query::detail::makeAotPredicate<Row>([rangeCondition](const auto& row) {
            return rangeCondition(akkaradb::query::detail::LazyField<3, Row>{row}.get());
        })).where(decodedRangeObserver);
        const auto rangeInline = table.query([](const Row& row) {
            return std::ranges::any_of(row.values | std::views::filter([](unsigned value) { return value > 0; }) |
                std::views::transform([](unsigned value) { return value * 2; }) | std::views::take(3),
                [](unsigned value) { return value == 34; });
        });
        const bool inlineRangeRaw = rangeInline.explain().find("predicate=aot_raw") != std::string::npos;
#ifdef AKKARADB_EXPECT_AOT_REWRITE
        if (!inlineRangeRaw) { throw std::runtime_error("inline range was not rewritten"); }
#endif
        check("range_materialized", rangeMaterialized, "table_scan", "typed");
        check("range_lazy", rangeLazy, "table_scan", "typed");
        check("range_inline", rangeInline, "table_scan", "typed", inlineRangeRaw ? "aot_raw" : "aot_decoded");
        measure("range_materialized", rows, samples, rows, true, [&] { return rangeMaterialized.count(); });
        measure("range_lazy", rows, samples, rows, true, [&] { return rangeLazy.count(); });
        measure("range_uncached_then_decoded", rows, samples, rows, true, [&] { return uncachedRangeThenDecoded.count(); });
        measure("range_cached_then_decoded", rows, samples, rows, true, [&] { return cachedRangeThenDecoded.count(); });
        measure(inlineRangeRaw ? "range_inline_raw" : "range_inline_decoded", rows, samples, rows, true,
            [&] { return rangeInline.count(); });

        const auto decodedFields = [](const Row& row) { return std::pair{row.id, row.score}; };
        const auto decodedProjection = table.query().select(decodedFields);
        const auto projected = table.query().select([](const Row& row) { return std::pair{row.id, row.score}; });
        measure("projection_decoded", rows, samples, rows, true, [&] { return decodedProjection.count(); });
        measure("projection_inline", rows, samples, rows, true, [&] { return projected.count(); });
        measureStage("streaming_sum", samples,
            [&] { return table.query().sum([](const Row& row) { return static_cast<uint64_t>(row.score); }); },
            [&](uint64_t sum) { if (sum != totalScore) { throw std::runtime_error("query sum changed"); } });
        const auto key = [](const auto& item) { return item.second; };
        using Entry = std::pair<uint64_t, unsigned>;
        std::vector<Entry> expectedTop;
        expectedTop.reserve(rows);
        for (uint64_t id = 1; id <= rows; ++id) { expectedTop.emplace_back(id, scores[id - 1]); }
        std::ranges::stable_sort(expectedTop, std::greater<>{}, &Entry::second);
        expectedTop.resize(16);
        const auto collectPrefix = [](const auto& query) {
            std::vector<Entry> result;
            result.reserve(16);
            query.visitWhile([&](const Entry& value) {
                result.push_back(value);
                return result.size() < 16;
            });
            return result;
        };
        const auto validateTop = [&](const auto& entries) {
            if (entries != expectedTop) { throw std::runtime_error("query ordering changed"); }
        };
        const auto sorted = projected.orderBy(key, std::greater<>{});
        const auto top = projected.topK(16, key, std::greater<>{});
        measureStage("full_sort_prefix_16", samples, [&] { return collectPrefix(sorted); }, validateTop);
        measureStage("top_16", samples, [&] { return collectPrefix(top); }, validateTop);
        const auto scoreKey = [](const Row& row) { return row.score; };
        const auto decodedTableTop = table.query().topK(16, scoreKey, std::greater<>{}).select(decodedFields);
        const auto inlineTableTop = table.query().topK(16, [](const Row& row) { return row.score; },
            std::greater<>{}).select(decodedFields);
        measureStage("table_top_16_decoded_key", samples, [&] { return decodedTableTop.toVector(); }, validateTop);
        measureStage("table_top_16_inline_key", samples, [&] { return inlineTableTop.toVector(); }, validateTop);
        const auto groups = projected.groupReduce([](const auto& item) { return item.second / 10; }, size_t{0},
            [](size_t& count, const auto&) { ++count; });
        measureStage("streaming_group_count", samples, [&] { return groups.toVector(); }, [&](const auto& entries) {
            size_t total = 0;
            for (const auto& entry : entries) { total += entry.second; }
            if (entries.size() != 10 || total != rows) { throw std::runtime_error("query grouping changed"); }
        });

        measureStage("decoded_construction", samples, makeDecoded, [&](const auto& query) {
            check("construction", query, "table_scan", "fused", "aot_decoded");
        });
        measureStage("secondary_plan_and_explain", samples, [&] { return secondary.explain(); }, [&](const auto& plan) {
            if (plan != costPlan) { throw std::runtime_error("benchmark plan changed"); }
        });
        measureStage("direct_scalar_predicate", samples, [&] {
            return static_cast<size_t>(std::ranges::count_if(scores, [threshold](unsigned score) { return score >= threshold; }));
        }, [&](size_t count) {
            if (count != expected) { throw std::runtime_error("direct predicate result changed"); }
        });
        measureStage("raw_filter_and_collect", samples, [&] { return fused.toVector(); }, [&](const auto& entries) {
            if (entries.size() != expected) { throw std::runtime_error("collection result changed"); }
        });
        measureReferences(rows, samples);
        measureIndexOrdering(rows, samples, name);
    }
    catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
