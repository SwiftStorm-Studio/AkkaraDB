# Native query modules for JVM

The JVM can call trusted C++ query libraries through JNI. Each library exports
one `AKKARADB_JVM_QUERY_MODULE` factory. Build it with the same AkkaraDB SDK,
compiler, C++ runtime and build configuration as the JNI library. The bridge
checks its ABI and compiler fingerprint. Load only libraries you trust.

`ScoreQuery.cpp` demonstrates a local AOT query using filtering, ordering,
projection and a limit. Its capture is a BinPack Int64 and each output is a
BinPack Int64. The row layout must match the Kotlin data class constructor
property order and types. Specialize `TypeAdapter` with `JvmRowAdapter` for
each row type. This adapter reads Kotlin's sequential BinPack layout; native
aggregate offset optimizations are unavailable for these rows.

`DistributedScoreQuery.cpp` demonstrates a distributed module. Install the
same module for the table on every participating node with
`db.installQueryModule(path, table)`, then invoke it with
`db.queryModule<Long>(path, table, BinPack.encode(minimum))`. Join modules
accept a right table, ordered modules require a positive topK, and aggregate
modules provide `merge`. Native distributed execution requires GLOBAL_SNAPSHOT.
Modules remain loaded for the process lifetime.

Build the examples with CMake against the matching shared SDK:

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH=/path/to/akkaradb-sdk
cmake --build build --config Debug
```

For local queries, `Spec::run` may use the native query pipeline, joins,
grouping, reductions and explain APIs. Emit each encoded result through the
sink and stop when it returns false. Custom queries should enforce their own
memory budgets. The JVM receives materialized results with row and byte limits.
Native query modules cannot run inside a JVM transaction scope.

## Cluster nodes

JVM nodes can open an existing secure Native cluster with
`AkkaraDB.openQueryCluster(NativeQueryClusterOptions(...))`. Supply the Native
cluster config, existing data directory with `node.id`, local identity seed and
the peer ID to raw public-key pins. Supply the cluster runtime library path
when it is not discoverable. Partitioned clusters require the configured
cluster group ID. Global snapshots are enabled and blob storage is disabled
for this entry point. Enable two-phase transactions only for a compatible
Raft configuration. The bridge intentionally has no plaintext mode.

The cluster must already be provisioned. Install the query module on every
participating process before executing a distributed query.
