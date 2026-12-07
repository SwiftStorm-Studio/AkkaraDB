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
  `count`, `equal`, and `any_of`, including pipelines with `filter`,
  `transform`, `take`, `drop`, `take_while`, `drop_while`, `reverse`,
  `elements`, `keys`, `values`, `join`, and `split`. C++23 algorithms
  and adaptors such as `contains`, `fold_left`, `enumerate`, `zip`,
  `chunk`, and `slide` require the corresponding library support.

Supported field types include numeric types, `std::string`, and BinPack
containers such as `std::vector`, `std::array`, `std::optional`, maps,
pairs, and tuples of supported values. A selected string or vector is
materialized using its BinPack adapter when the original value is needed.
Supported `std::string` observers and search overloads can use
checked BinPack byte views. An immediate call such as
`row.name.substr(1, 3).starts_with("ab")` can borrow the substring for the
duration of the operation. The single-argument `compare()` can borrow when
its result is compared against zero. Positional overloads preserve the
original string call and its range errors. Standard string
operators can borrow when Clang resolves the standard comparison and its
operands are string fields, named standard strings, or narrow string literals.
Other overloads receive the original string values.

For a default BinPack `std::vector` or `std::array` of fixed-width arithmetic
or enum elements, a subscript can decode one element when its result remains
a value of the same type. This includes a scalar element read directly by a
built-in arithmetic comparison. Calls that could resolve differently with
a temporary use the original container. The rewriter
can give `any_of`, `all_of`, `none_of`, `count`, and `count_if` a lazy
range, including the supported standard view pipeline. It requires matching
scalar value callbacks and the default algorithm projection. Numeric
`ranges::find` and scalar-by-value `find_if` or `find_if_not` support direct
comparison with the end of the same field. Direct integral ranges can also
use `contains`, `min`, and `max` with default comparison and projection.
Reference-sensitive scalar callbacks, escaping iterators, and custom
container adapters without the required capabilities use the normal field decode.

`any_of`, `all_of`, `none_of`, and `count_if` on a string vector or array can
borrow each string in a forward range when an inline generic const-reference
callback performs one supported string observation. For example,
`std::ranges::any_of(row.tags, [](const auto& tag) { return tag.starts_with("admin:"); })`
reads each string up to the first match. Typed string callbacks and callbacks
depending on reference identity, overloads, or multiple observations use the
regular container field. `take` and `drop` can slice the borrowed range.

`any_of`, `all_of`, `none_of`, and `count_if` can read just the
accessed fields of each visited aggregate element. The plugin uses each
inline typed or eligible generic const-reference callback as a separate
scope, including quantifiers nested inside another callback. Element
slices require the adapter's aggregate-offset layout. Unsupported element
layouts, callbacks that use the original entity or container identity, and
custom projections retain materialized paths. Eligible aggregate ranges
can use `take` and `drop`. Arrays can also use aggregate element slices
when element initialization and assignment are trivial. Nested-vector observers can
still read one original inner vector at a time.

Nested aggregate members can use the offset table for each level of the
path. Built-in scalar comparisons can read an optional value, pair member,
or component selected by `std::get<I>` from a compatible wire layout.
When an intermediate aggregate has a custom adapter, that subtree is
decoded through the adapter. The default aggregate decoder reuses eligible
cached scalars and vectors during full materialization. Rewritten predicates
can reuse an already decoded entity, including its reference bindings.
Standard-library support does not
add a storage codec. For example, `std::variant` can be a captured value,
and an entity with a custom Variant codec can use decoded evaluation.

A user-defined function, function template, operator, or non-virtual const
method can also be called if the plugin can verify its definition and
transitive calls. This includes verified const function objects and
direct pointers to nonmutable fields in supported library callback
positions. Helpers and inline lambdas can use multiple returns, initialized
const locals, const structured bindings, and `if` or `if constexpr` with
verified initializers. A const local view or adaptor can be reused when
its standard-library construction and callbacks are verified in the same
scope. An initialized arithmetic local can be updated directly, including
inside a range-for over a verified const `std::vector` or `std::array`.
The loop variable's initialization and resolved iterator operations are
also checked. Multi-statement predicates can read raw fields.
Bounds can come from a leading guard in a return expression or from a
leading `if (condition) return false;` with a built-in integral comparison.
An integral `constexpr` declaration can precede the guard when the bound
itself does not depend on that local.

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
operations that can implicitly compare enum values, including enum results
of projections, or accumulate them via `std::accumulate`, `std::reduce`,
or `std::ranges::fold_left`, are rejected. Predicate callbacks with enum
results also need an explicit conversion to `bool` so the library cannot
call an unchecked logical operator. The comparison check includes `at()` and
element-taking constructors on associative containers when the key contains
an enum. Sequence positions use integer indices, and associative lookup
compares only keys. A verified comparator with a plain boolean result can
compare enums explicitly. The plugin also checks user-defined operators
resolved inside supported library implementations, including operators
found through an iterator's associated element type. Standard-library algorithms and
views are available when the configured library supplies them. Generic lambda
validation examines instantiated bodies. Named predicates passed directly
to `query()` or `where()` execute as ordinary decoded C++ predicates.
Capture initialization for an inline query follows normal C++ rules when
the query is constructed. Captures with observable copy or move operations
keep the original callable on the decoded path.

Use `dump` to emit source-located optimization remarks with the Raw or
Decoded decision, its reason, potential C++ exceptions, observation of
external state, decoded entity dependencies, possible row-storage borrows,
and eligibility for evaluation elision. Later filters may narrow an earlier
filter's candidate stream only if the earlier filter consists of elidable
guards. Supported standard math calls retain their C++ floating-point
environment and library error behavior. Accepted predicates that
need the original entity run against decoded rows, including predicates that
capture the row in a nested lambda. Eligible predicates with reference
captures can use raw reads and keep ordinary C++ borrowing semantics. The
rewriter omits index bounds for those predicates. Eligible generic
`const auto&` predicates on a named table use the instantiated entity to
check field reads and generate Raw evaluators without index bounds. Other
generic predicates use the decoded path. The plugin
is optional, and typed predicate chains work with and without it.
The runtime also uses decoded evaluation when the entity adapter lacks
BinPack aggregate offsets. Use `explain()` to check the execution mode.

Inline selectors for `select()`, `sum()`, `average()`, `min()`, `max()`, and `distinct()`
on a table query can use Raw field access. Projection outputs own their
values, including fields inside aggregate and standard-container results.
For a custom opaque owning type, see `akkaradb::query::QueryValueOwnership<T>`.
For example, `query().select([](const Row& row) { return
std::pair{row.id, row.name}; }).limit(10).toVector()` materializes only the
requested pairs.
An eligible table `distinct()` selector materializes a row only after its key
passes duplicate suppression.
Eligible table `orderBy()`, `thenBy()`, and `topK()` selectors can buffer
encoded rows and decode the final rows on output. `groupBy()` and
`groupReduce()` can read grouping keys directly. Reducers and custom
comparators remain ordinary C++ callables.

## Join predicates

An inline `left.join(right, [](const Left& lhs, const Right& rhs) { ... })`
predicate can use native C++ code. A leading equality on same-type integral
fields or standard strings can select the `joinOn` entry point. A leading
`if (lhs.key != rhs.key) return false;` can also supply an integral equality
lookup. Extraction preserves preceding conditions, comparison semantics,
and short-circuit order. Inherited and mutable members are ineligible as
extracted keys.

Eligible typed and const-reference generic ON predicates use independent
raw field scopes for both rows. These scopes work with index lookups and
ordinary nested-loop scans, including in outer, semi, and anti joins.
Entity-dependent predicates use decoded rows. JOIN `where()`, `select()`,
and named predicates execute as ordinary C++ callables.

`joinOn<&Left::field, &Right::field>(right)` declares an equality lookup
without requiring the plugin. Pass `query::JoinOptions{query::JoinAlgorithm::hash}`
or `query::JoinOptions{query::JoinAlgorithm::sortMerge}` as the second argument
to request a bounded buffered inner join. The join uses a shared read cut
for both inputs and any references resolved during evaluation.

Ordinary `row.author->name` reads use the query's reference snapshot and
preserve the reference's load state transitions. Use
`akkaradb::query::refField<&Author::name>(row.author)` to read an owned field
value without loading the original reference. A named callable can use
`akkaradb::query::prefetchRefs` on a span of references to warm the same
query's bounded cache before accessing the targets.

Fixed-width reads use the adapter's `fixedEncodedWidth` guarantee.
Lazy fixed-width collections and optional presence checks also require
`supportsPartialFixedDecode` and the applicable container layout capability.
This prevents skipping an adapter that can reject a width-correct value.
A custom adapter without these guarantees decodes the field as its original
C++ value. Borrowed string reads use the adapter's checked `readView()` when
available.

## Automatic indexes

Rewritten predicates can select the primary key or a registered secondary,
prefix, composite, or collection index. Leading integral comparisons, string equality,
and `std::string::starts_with` provide bounds. Bounds use owned values or
stable literal and integral constant expressions. Calls in a bound
expression stay in the predicate. Signedness-changing comparisons that
lose the field's ordering keep a scan. Later bounds can narrow candidates
only when all earlier conditions are proven guards. The planner combines bounds
on the same index and can union indexed equality or integral range alternatives from `||`.
When costs based on complete index samples favor it, the planner can
intersect multiple ordered, covered secondary equality streams. A range that
requires sorting can use a buffered intersection under the existing key
budget. The planner compares
primary-key overlap within these samples and uses individual indexes when
the required sample is incomplete.
The original predicate still evaluates each candidate, including the
remaining conditions. Use `explain()` to see the access path, predicate
mode, selected bounds, snapshot mode, and available cost estimates.
`analyzeQueryStatistics()` enables sample-based estimates on one local table
handle. Planning uses fixed priorities when the relevant statistics are
unavailable.

For a direct vector field, a leading `std::ranges::any_of` can contribute
string equality or integral comparison bounds. An inline callback may
compare against a literal, an integral constant expression, or a compatible
value capture that can be probed without invoking the callback. Same-type
`std::ranges::find` compared with `!=` to that field's end iterator and
same-type `std::ranges::contains` are also eligible when the library provides
them. Collection bounds narrow candidates only. The original quantifier
evaluates on each candidate, and subsequent guards cannot skip evaluation
of the quantifier. `all_of`, `none_of`, and reference captures on the query
do not provide collection bounds. Range candidates are sorted by primary
key and deduplicated within the key budget.

Register an aggregate element member with
`users.collectionIndexed<&User::orders, &Order::price>()`. A leading
`any_of(user.orders, [](const Order& order) { return order.price >= 100; })`
can then use that index. Later conditions inside the callback still run on
the same element during residual evaluation.

```cpp
users.collectionIndexed<&User::tags>();
auto matches = users.query([target](const User& user) {
    return std::ranges::any_of(user.tags, [&target](const auto& tag) {
        return tag == target;
    });
});
```

The outer lambda owns `target`. The callback borrows that owned value for
the algorithm invocation. A nested copy of an owning `std::string` can
allocate on each row and therefore keeps the ordinary evaluation path.

Composite scans can use a leading equality prefix and an integral range or
string prefix on the first remaining segment. Unconstrained trailing fields
can be skipped using the index key encoding.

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

The native CMake build can also generate, compile, and run rewritten query
smoke tests and benchmarks. Configure with `AKKARADB_BUILD_TESTS=ON`,
`AKKARADB_QUERY_TEST_PLUGIN` set to the module file, and
`AKKARADB_QUERY_TEST_CLANGXX` set to the matching Clang executable. Build
`akkaradb_aot_query_rewritten_smoke_test` and
`akkaradb_aot_query_rewritten_benchmark`, then use `ctest -R '^akkaradb_aot_query_rewritten_'`
with the native build directory.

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
