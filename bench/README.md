# Benchmarks

Run these commands from `table/bench` on Windows, macOS or Linux.

| Command | What it measures |
| --- | --- |
| `go run .` | Quick comparison with the previous run in `bench.gob` |
| `go run . -bench sql/ -n` | Quick SQL cases without updating the baseline |
| `go run . scale` | Random reads, SQL at 1K, 100K and 1M rows, and 768/1536-dimensional vector search |
| `go run . load` | Mixed traffic, indexed reads after writes, replication, retries and backpressure |
| `go run . cost` | Heap, stored bytes, request counts, pin history, cleanup and migration |
| `go run . list` | Quick names, Go benchmarks by package, and SQLite suites with seeds and query counts |
| `go run . go` | All Go benchmarks with allocations and workload metrics |
| `go run . go PinnedPage -count=5` | One Go benchmark repeated five times |
| `go run . go . -benchtime=1x` | One iteration of each Go benchmark for a smoke test |
| `go run . sqlite basics/0/001` | One query against Table and SQLite |
| `go run . sqlite` | All timed [SQLite fixtures](../internal/sql/test/README.md) |
| `go run . all` | Quick, Go and SQLite suites in sequence |

## Quick comparisons

The default run takes 20 samples per case against local mock S3. Use
`go run . -n -samples 2` for a smoke test. Renamed cases start a new history.

- Point reads, scans and pinned SQL use 1,000 rows. Random reads, filters
  and live SQL use 10,000 events. Both filters match 10%. Vector search
  uses 1,000 64-dimensional vectors.
- `sql/page` reads 20 rows by keyset. `sql/batch` scans 150 BLOBs of 128 bytes.
  `sql/cached` varies both keyset parameters on each call through `db.Query`.
  `sql/update` changes the ordering key and reads the new maximum.
- `write/wait` includes the default 100 ms batching interval. `sync/flush`
  explicitly flushes one update. `sync/pull` includes publication and peer
  refresh. `crdt/merge` edits two fields on the same row from separate stores
  and checks both replicas.
- `write/recycle` times a delete and restore together. `write/batch` reports
  per update for 128 writes and a flush. Parallel writes report per write.
  `parallel/read` times eight reads together and `parallel/batch` reports per read.

## Workload profiles

The profiles select existing Go benchmarks and set iteration budgets.
Pass `-benchtime=1x` after a profile name to run each case once.
Set `TABLE_BENCH_ROWS` to a single row count to limit the scale sweep.
The larger vector cases use 1,000 vectors at each dimension.

`load` runs 1 or 8 workers. Each mixed round includes 800 point reads,
100 updates, 100 indexed queries and a final flush. Throughput includes
the flush. Latency percentiles cover individual calls over the last 32
rounds. Separate cases measure delete and restore, and compare 5 ms uploads
with and without a failure on the first of every five attempts.

`cost` compares cold and warm pin opens on 10,000 rows, upgrades a v0.6.2
fixture and measures the cost of retaining and releasing 1,000 pins.
A negative `cleanup-delta-B/pin` means cleanup freed storage.
The churn and row width heap measurements include the mock server.
Stored bytes count object contents. Request counts can be combined with
your provider's prices. Set `TABLE_BENCH_TABLES` to vary the tenant count
(default 100, 10% active).

## SQL and pin targets

Run `go run . go 'CachedPage|GroupedFilter|PinOpen|BatchScan' -count=5`
(use double quotes in Windows Command Prompt). The same benchmarks are
included in the profiles.

- `CachedPage` scans 20 integers from a pinned 10,000-row table using a
  changing composite cursor and an already built index. Target under 5 µs.
- `GroupedFilter` consumes both groups from 1,000 rows with COUNT, SUM
  and a filtered AVG. Target under 200 µs.
- `PinOpen` holds the warm view through the run. Expect zero GETs per warm
  open on an unchanged root. HEAD requests are sampled outside the timer
  to avoid including request logging in the benchmark.
- `BatchScan` compares BLOB-only and mixed projections through database/sql.

## Full suites

The Go runner accepts a benchmark regular expression followed by Go test
flags. It runs packages serially and keeps the native output for
`benchstat`. Benchmarks that need private helpers live with their packages.
For large datasets and repeatable storage measurements, see the
[workload baseline](BASELINE.md). Leave `TABLE_BENCH_S3` unset for local
runs. Setting it directs the replication benchmark to real storage.

SQLite prefixes use `suite/seed/query/iteration`. Earlier statements in the
same suite still run to establish the correct state. Pass options such as
`-sqlsamples 20 -sqltime 10ms` after the prefix. Relative `-sqlfile` paths
resolve from `internal/sql/test`.
