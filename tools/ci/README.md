# Native test scheduling and wait measurements

CTest runs native smoke tests in private temporary directories. Network tests also
receive a 256-port window. The runner holds a file lock on that window until the
child exits, so overlapping CTest invocations can choose another window. Logical
ports in the test fixtures are mapped by `TestPort.hpp`. Partition listeners use
contiguous ranges inside the window. Ports are below the usual ephemeral range.
Set `AKKARADB_TEST_KEEP_WORK=1` to retain a test's temporary directory for debugging.

Cluster tests use CTest processor slots to account for their multiple engines.
Fast fixtures usually consume two slots, long fixtures four, and larger fixtures
six. Timing-sensitive or particularly demanding suites run serially. Cluster tests share no CTest
resource lock.

`ci-long` selects cluster tests with a configured timeout of at least 180 seconds,
plus the aggregate storage suites and several slow storage and benchmark tests
identified in the Windows Debug run.
The standard job uses `-LE ci-long` and the long job uses `-L ci-long`. Both run
with `--parallel 8`. List the selections with `ctest --test-dir <build> -N -L ci-long`
and `ctest --test-dir <build> -N -LE ci-long`.

Set `AKKARADB_TEST_WAIT_METRICS=1` before running CTest to collect per-test TSV
files under `<build>/test-wait-metrics`. An alternative output root can be set
with `AKKARADB_TEST_WAIT_METRICS_DIR`. Generate a report with

```text
ctest --test-dir <build> --parallel 8 --output-junit <build>/ctest-results.xml
python tools/ci/summarize_wait_metrics.py <build>/test-wait-metrics <build>/ctest-results.xml <build>/wait-summary.md
```

The report records elapsed time, direct polling sleep time, poll counts, timeouts
and maximum duration by call site. Elapsed waits include predicate work. Nested and concurrent waits can
overlap, so their sum can exceed wall time. Processes killed by CTest cannot
flush their samples. Use a fresh metrics directory for each measurement.

## Local sample

On Windows, clang-cl 22.1.8 Debug, with 16 logical processors, the same eight
cluster tests passed in 265.91 s at `--parallel 1` and 173.44 s at `--parallel 8`.
Inclusive waits totaled 87.55 s and 88.18 s. Direct polling sleep totaled
84.90 s and 84.82 s respectively. The serial election test limits the speedup.

The longest parallel `waitUntil` call with a 30 s budget took 6.62 s.
The longest `ensureLeader` call with a 20 s budget took 6.24 s. Four
`waitUntil` false results came from the TLS rejection fixture. The sample covers
the observability, prevote, authority contract, query resource, stripe read
consistency, recovery fencing, TLS and runtime regression tests. Results vary
with the host and workload.
