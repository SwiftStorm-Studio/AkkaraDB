# AkkaraDB

AkkaraDB is a low-latency embedded key-value database for C++ and Kotlin/JVM applications. It gives you a native storage engine with WAL-backed durability, LSM-based persistence, typed C++ tables, and optional server backends when you need HTTP, TCP, or gRPC access.

## Documentation(ドキュメントはこちら)

Current documentation is published at [docs.swiftstorm.dev/akkaradb-native](https://docs.swiftstorm.dev/akkaradb-native/). The repository keeps implementation code, benchmarks, and concise build instructions only.

## What You Can Use

Choose the entry point that matches your application:

| Use case                                        | Entry point                          |
|-------------------------------------------------|--------------------------------------|
| Raw embedded KV engine                          | `AkkEngine`                          |
| Typed C++ tables with indexes and query helpers | `AkkaraDB` and `PackedTable<&T::id>` |
| Kotlin/JVM integration                          | JNI wrapper with `ByteBufferL`       |
| Remote access over HTTP/TCP/gRPC                | `akkara/akkserver/` backends         |

## Why AkkaraDB

- Embedded-first: use it as a local native database without deploying a separate server.
- Durable by default: WAL, SST storage, manifest tracking, and optional version history are built into the engine.
- Typed C++ model: high-level tables support schema-like helpers such as secondary indexes, joins, `RowId`, immutable persisted fields, and foreign-key actions.
- JVM bridge: Kotlin/JVM code can call the same native engine through JNI.
- Optional server layer: add HTTP, TCP, or gRPC only when your deployment actually needs it.

## Quick Start

Native builds use OpenSSL 3.5 or newer (`libssl` and `libcrypto`).
When CMake cannot find a suitable installation, it downloads and builds OpenSSL 3.5.10 as static libraries during the first configure. Windows also downloads
portable Perl and the parallel build tool jom when unavailable. Downloads and build results are cached under the build directory. NASM enables assembly
optimizations on Windows when available.
To use an existing installation, pass `-DOPENSSL_ROOT_DIR=<install-prefix>`. Set `-DAKKARADB_FETCH_OPENSSL=OFF` to require an installed OpenSSL.
For an explicitly provided Windows static installation, use an MSVC-compatible OpenSSL build, such as the vcpkg `x64-windows-static-md` triplet, and set
`-DOPENSSL_USE_STATIC_LIBS=ON`.
When linking OpenSSL dynamically, make the matching runtime libraries available on each deployment host.

Build the native library:

```cmake
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
```

Official native builds use LLVM Clang: `clang-cl` on Windows and `clang++` on Linux/macOS. On Windows, run from a Visual Studio developer environment so the MSVC linker and Windows SDK are initialized:

```powershell
cmd /c "call ""C:\Program Files\Microsoft Visual Studio\18\Community\VC\Auxiliary\Build\vcvars64.bat"" >nul && cmake --preset windows-clang-cl-release && cmake --build --preset windows-clang-cl-release"
```

Native Windows x64 Release shared-library builds with Ninja or NMake use
`/O2`, ThinLTO, and profile-guided optimization for the database DLL. Install
`lld-link`, `llvm-profdata`, and the compiler-rt profiling runtime alongside
`clang-cl`. The first build trains with the in-memory key-value and typed-query
benchmarks. The build directory holds the profile and regenerates it when
training inputs change. Set `AKKARADB_ENABLE_WINDOWS_PGO=OFF` at configure time
to use the regular Release settings.

Experimental query-rewrite build on Windows:

```powershell
cmd /c "call ""C:\Program Files\Microsoft Visual Studio\18\Community\VC\Auxiliary\Build\vcvars64.bat"" >nul && cmake --preset windows-clang-cl-release && cmake --build --preset windows-clang-cl-query-rewrite-build"
```

This target copies the source tree under `builds/akkara-query-rewrite/`, runs the
Akkara query Clang plugin against copied `.cpp` translation units, replaces only
the copied files with rewritten versions, and then builds the copied tree. The
original source tree is not modified.

Build the JNI bridge when you need the JVM wrapper:

```cmake
cmake -B build-jni -DCMAKE_BUILD_TYPE=Release -DAKKARADB_BUILD_JNI=ON
cmake --build build-jni --config Release
```

Minimal typed C++ example:

```cpp
struct User {
    uint64_t id;
    std::string email;
    std::string name;
};

auto db = akkaradb::AkkaraDB::open("data", akkaradb::StartupMode::FAST);
auto users = db->table<&User::id>("users");

users.index<&User::email>();
users.put({1, "alice@example.test", "Alice"});

auto alice = users.get(1ULL);

auto query = users.query([](const User& user) { return user.email == "alice@example.test"; });
auto plan = query.explain();
auto firstMatch = query.first();
auto matches = query.count();
```

Native C++ queries evaluate ordinary C++ predicates. The [Clang rewriter](akkara/akkquery-clang-plugin/README.md)
generates lazy BinPack field reads and extracts supported index conditions.
A rewritten query can select a primary-key lookup or range, a registered
secondary or prefix index, or a union of indexed equality terms. The
original predicate still runs on the candidates. Use `query.explain()` to
inspect the selected access path or `findBy<&User::email>(...)` for an
explicit secondary-index lookup.

Minimal low-level engine example:

```cpp
#include <string_view>

std::span<const uint8_t> bytes(std::string_view s) {
    return {
        reinterpret_cast<const uint8_t*>(s.data()),
        s.size()
    };
}

akkaradb::engine::AkkEngineOptions opts;
opts.paths.dataDir = "data";

auto engine = akkaradb::engine::AkkEngine::open(std::move(opts));
engine->put(bytes("user:1"), bytes("Alice"));
```

## Repository Map

For interactive MemTable/SST/VersionLog get/put/scan, historical read, and
transaction measurements, build `akkaradb_akkengine_latency_benchmark` in Release
mode. It reports mean ns, ops/s, P50/P90/P99/P99.9 and accepts `t`/`f` switches
plus an integer iteration count. See the [benchmark guide](benchmarks/throughput/akkengine_latency_benchmark.md).

For reads through one engine shared by multiple threads, use the
[read scaling benchmark](benchmarks/throughput/akkengine_read_scaling_benchmark.md).

```text
akkara/              Native engine, typed API, JNI, and server backends
benchmarks/          Smoke tests and throughput benchmarks
```

## License

The native core of AkkaraDB is licensed under the Mozilla Public License 2.0. See [LICENSE](LICENSE).

`akkara/akkserver/` is licensed separately under the GNU Affero General Public License v3.0. See [LICENSE_SERVER](LICENSE_SERVER).
