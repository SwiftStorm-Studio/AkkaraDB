# AkkaraDB Native C++ query rewriter

The Clang plugin checks inline predicates passed to `PackedTable::query()`
and `QueryView::where()`. It rewrites supported predicates into C++
evaluators that read BinPack fields directly. Compile the rewritten source
with the application compiler.

```cpp
auto activeAdults = users.query([minAge](const User& user) {
    return user.active && user.age >= minAge;
});
auto count = activeAdults.count();
```

The rewriter keeps standard-library calls in the generated C++ and reads
supported fields in their original types. Raw predicates share the cache for
each candidate, including across chained `where()` calls. For example,
both iterators in `std::accumulate(row.scores.begin(), row.scores.end(), 0)`
refer to the same vector, and a short-circuit guard can skip a field read.

The plugin recognizes these read-only operations:

- String and string-view observers and searches such as `size`, `find`,
  `rfind`, `substr`, `compare`, `starts_with`, and `ends_with`.
- Container observers, lookups, indexing, iteration, `std::get`, Optional
  accessors, and Variant operations such as `std::holds_alternative` and
  `std::visit`.
- Numeric operations including `std::abs`, `std::min`, `std::max`,
  `std::clamp`, `std::sqrt`, `std::pow`, and floating-point classification.
- Read-only algorithms such as `std::accumulate`, `std::ranges::find`,
  `std::ranges::count`, and `std::ranges::any_of`, including pipelines with
  `std::views::filter`, `transform`, `take`, `drop`, and `reverse`.

Supported field types include numeric types, `std::string`, and BinPack
containers such as `std::vector`, `std::array`, `std::optional`, maps,
pairs, and tuples of supported values. A selected string or vector is
materialized using its BinPack adapter when the original value is needed.
Supported `std::string` observers and search overloads can use
checked BinPack byte views. An immediate call such as
`row.name.substr(1, 3).starts_with("ab")` can borrow the substring for the
duration of the operation. `compare()` borrows only for comparisons
against zero, where the sign of its result is sufficient. Comparisons written
with operators use the original field type to preserve overload resolution.

For a default BinPack `std::vector` or `std::array` of fixed-width arithmetic
or enum elements, a subscript can decode one element when its result remains
a value of the same type. This includes a scalar element read directly by a
built-in arithmetic comparison. Calls that could resolve differently with
a temporary use the original container. The rewriter
can give `any_of`, `all_of`, `none_of`, `count`, and `count_if` a lazy
range, including the supported standard view pipeline. It requires matching
scalar value callbacks and the default algorithm projection. Numeric
`ranges::find` also supports direct comparison with the end of the same
field. Callbacks taking references, escaping iterators, variable-width
elements, and custom container adapters use the normal field decode.

Nested aggregate members can use the offset table for each level of the
path. When an intermediate aggregate has a custom adapter, that subtree is
decoded through the adapter. Rewritten predicates reuse an already decoded
entity, including its reference bindings.
Standard-library support does not
add a storage codec. For example, `std::variant` can be a captured value,
and an entity with a custom Variant codec can use decoded evaluation.

A user-defined function, function template, operator, or non-virtual const
method can also be called if the plugin can verify its definition and
transitive calls. This includes verified const function objects in known
library callback positions. Helpers and inline lambdas can use multiple
returns, initialized const locals, const structured bindings, and
`if` or `if constexpr`. Multi-statement predicates can read raw fields.
Bounds are still extracted from a single leading-guard return expression.

```cpp
inline bool highScore(int score) {
    return std::clamp(score, 0, 100) >= 90;
}

auto matches = users.query([](const User& user) {
    return std::ranges::any_of(user.scores, highScore);
});
```

Passing individual supported fields to a helper permits lazy BinPack reads.
A helper that takes the whole entity uses decoded evaluation. Recursive
calls, virtual dispatch, and helpers whose definitions are unavailable
are rejected during rewrite validation.

The plugin rejects writes, mutable lambdas, volatile accesses,
atomic operations, I/O, `const_cast`, and unverified calls, conversions,
and destructors. Supported standard-library calls also require known
element operations, allocators, comparators, and callbacks. Standard
operations that can implicitly compare enum values or sum them via
`std::accumulate` or `std::reduce` are rejected. An explicit operation in a
checked callback lets the plugin verify the resolved operator. Standard-library algorithms and
views are available when the configured library supplies them. Generic lambda
validation examines instantiated bodies. Named predicates passed directly
to `query()` or `where()` execute as ordinary decoded C++ predicates.
Capture initialization for an inline query follows normal C++ rules when
the query is constructed. Captures with observable copy or move operations
keep the original callable on the decoded path.

Use `dump` to emit source-located optimization remarks with the Raw or
Decoded decision, its reason, potential C++ exceptions, and observation of
external state. A read-only operation can still throw or observe live
state. Supported standard math calls retain their C++ floating-point
environment and library error behavior. Accepted predicates that
need the original entity run against decoded rows, including predicates that
capture the row in a nested lambda. Eligible predicates with reference
captures can use raw reads and keep ordinary C++ borrowing semantics. The
rewriter omits index bounds for those predicates. Generic entry predicates
currently use the decoded path. The plugin
is optional, and typed predicate chains work with and without it.
The runtime also uses decoded evaluation when the entity adapter lacks
BinPack aggregate offsets. Use `explain()` to check the execution mode.

Inline selectors for `select()`, `sum()`, `average()`, `min()`, and `max()`
on a table query can use Raw field access. Projection outputs own their
values. For example, `query().select([](const Row& row) { return
std::pair{row.id, row.name}; }).limit(10).toVector()` materializes only the
requested pairs.

## Join predicates

An inline `left.join(right, [](const Left& lhs, const Right& rhs) { ... })`
predicate can use native C++ code. For a single return expression that starts
with a direct equality between same-type integral fields, the plugin selects
the `joinOn` entry point and preserves the original lambda for residual
evaluation. Without the plugin, `joinOn<&Left::field, &Right::field>(right)`
declares the same index opportunity explicitly. The join uses a shared read
cut for both tables and any references resolved during evaluation.

## Automatic indexes

Rewritten predicates can select the primary key, a registered secondary
index, or a prefix index. Leading integral comparisons, string equality,
and `std::string::starts_with` provide bounds. Bounds use owned values or
stable literal and integral constant expressions. Calls in a bound
expression stay in the predicate. Signedness-changing comparisons that
lose the field's ordering keep a scan. Later bounds can narrow candidates
only when all earlier conditions are proven guards. The planner combines bounds
on the same index and can union indexed equality alternatives from `||`.
When sampled costs favor it, it can intersect two ordered, covered secondary
equality streams from leading conjunctions.
The original predicate still evaluates each candidate, including the
remaining conditions. Use `explain()` to see the access path, predicate
mode, selected bounds, snapshot mode, and available cost estimates.
`analyzeQueryStatistics()` enables sample-based estimates on one local table
handle. Planning uses fixed priorities when the relevant statistics are
unavailable.

Secondary and prefix access uses a common local snapshot for index and row
reads. An incomplete index or an unavailable snapshot causes another safe
access path to be selected. Results remain in primary-key order. Equality
unions merge ordered candidate streams and remove duplicate primary keys.

## Build and rewrite

Build with matching Clang and LLVM development packages.

```sh
cmake -S akkara/akkquery-clang-plugin -B build-query-plugin
cmake --build build-query-plugin
ctest --test-dir build-query-plugin
```

Run the rewriter with the application's compiler include paths and defines.
Replace `<plugin>` with the built module.

```sh
clang++ -std=c++23 -fsyntax-only \
    -Xclang -load -Xclang <plugin> \
    -Xclang -add-plugin -Xclang akkara-query \
    -Xclang -plugin-arg-akkara-query -Xclang rewrite \
    -Xclang -plugin-arg-akkara-query -Xclang rewrite-output=app.rewritten.cpp \
    app.cpp
```

For the query smoke test or benchmark, rewrite its translation unit with
the same command and compile the resulting source with
`-DAKKARADB_EXPECT_AOT_REWRITE`. This enables the assertions for the actual
Raw path while the benchmark's named baseline stays decoded.

For project headers, use
`rewrite-in-place` in a copy of the source tree. The Windows preset
`cmake --build --preset windows-clang-cl-query-rewrite-build` runs the
copy, rewrite, and build pipeline.
