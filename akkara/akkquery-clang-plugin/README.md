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
Direct `std::string` observers and matching search overloads can use checked
BinPack byte views for the duration of the call. The rewriter also recognizes
size and emptiness for fixed-width vectors and presence for fixed-width
optionals. The shortcut requires the corresponding built-in BinPack
layout. Custom adapters and other overloads use the normal field decode.
Standard-library support does not
add a storage codec. For example, `std::variant` can be a captured value,
and an entity with a custom Variant codec can use decoded evaluation.

A user-defined function, operator, or non-virtual const method can also be
called if the plugin can verify its definition and transitive calls.
Helpers can use return statements, read-only
`if` branches, and initialized const locals. They can call other validated
helpers or serve as a named callback for an algorithm.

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

The plugin requires a single return expression for inline predicates and
inline callbacks. It rejects writes, mutable lambdas, volatile accesses,
atomic operations, I/O, `const_cast`, and unverified calls, conversions,
and destructors. Supported standard-library calls also require known
element operations, allocators, comparators, and callbacks. Generic lambda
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
and nested entity field access currently use the decoded path. The plugin
is optional, and typed predicate chains work with and without it.
The runtime also uses decoded evaluation when the entity adapter lacks
BinPack aggregate offsets. Use `explain()` to check the execution mode.

## Automatic indexes

Rewritten predicates can select the primary key, a registered secondary
index, or a prefix index. Leading integral comparisons, string equality,
and `std::string::starts_with` provide bounds. Bounds use owned values or
stable literal and integral constant expressions. Calls in a bound
expression stay in the predicate. Signedness-changing comparisons that
lose the field's ordering keep a scan. Later bounds can narrow candidates
only when all earlier conditions are proven guards. The planner combines bounds
on the same index and can union indexed equality alternatives from `||`.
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
