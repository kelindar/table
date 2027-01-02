# Benchmarks

Run these commands from `table/bench` on Windows, macOS or Linux.

| Command | What it measures |
| --- | --- |
| `go run .` | Quick comparison with the previous run in `bench.gob` |
| `go run . -bench sql/ -n` | Quick SQL cases without updating the baseline |
| `go run . scale` | Random reads, SQL at 1K, 100K and 1M rows, and 768/1536-dimensional vector search |
| `go run . load` | Mixed traffic, indexed reads after writes, replication, retries and backpressure |
| `go run . cost` | Heap, stored bytes, request counts, pin history, cleanup and migration |
| `go run . embeddings` | Random file-backed embedding reads against batched SQLite, followed by full Table scans |
| `go run . clickbench FILE...` | Compare 13 ClickBench queries on Table, SQLite and DuckDB |
| `go run . list` | Quick names, Go benchmarks by package, and SQLite suites with seeds and query counts |
| `go run . go` | All Go benchmarks with allocations and workload metrics |
| `go run . go PinnedPage -count=5` | One Go benchmark repeated five times |
| `go run . go . -benchtime=1x` | One iteration of each Go benchmark for a smoke test |
| `go run . sqlite basics/0/001` | One query against Table and SQLite |
| `go run . sqlite` | All timed [SQLite fixtures](../internal/sql/test/README.md) |
| `go run . all` | Quick, Go and SQLite suites in sequence |

## Random embeddings

`go run . embeddings` builds temporary databases with 32,768 SHA-256 keys
and 2 KiB BLOBs containing 512 random float32 values each. It samples 3,179
distinct keys, compares Table reads with prepared SQLite `IN` batches of 128,
and checks every result byte outside the timer. Both paths build a result map.
Each run reopens both databases and alternates which engine goes first.
The first pass starts with fresh application caches. The warm pass immediately
replays the same keys. Both timings report medians across runs, excluding
open and prepare time. Filesystem caches stay warm. The full scan reads
every BLOB and checks the total size.

Use `-rows`, `-reads`, `-runs`, `-batch` and `-memory` (Table page cache in MiB,
default 16) to adjust the workload. Setup uses a resident writer, so allow
additional memory and temporary disk space for both databases. For example,
`go run . embeddings -rows 131072 -memory 64 -runs 5` uses 256 MiB of payloads.

## ClickBench

This opt-in profile uses the first million hits in file order. It loads the
seven columns used by [13 queries](clickbench.py) from the
[ClickBench SQLite suite](https://github.com/ClickHouse/ClickBench/blob/main/sqlite/queries.sql).
Pass `--extended` for five more queries covering distinct counts, grouping,
text ordering and 90 sums. These runs measure local SQL execution.
They aren't comparable to official ClickBench scores.

Use Python 3.10+ as `python` with SQLite support. From `bench`, download the
first two [Parquet shards](https://github.com/ClickHouse/ClickBench#data-loading)
once and reuse them across revisions.

```sh
python -m pip install duckdb==1.4.4
curl -fLO https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet
curl -fLO https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_1.parquet
go run . clickbench hits_0.parquet hits_1.parquet
```

For a smoke test, run `go run . clickbench --rows 1000 --runs 1 hits_0.parquet`.
The runner rejects short inputs. It loads identical rows into Table with mock
S3, in-memory SQLite and in-memory DuckDB. IDs use signed 64-bit integers and
dates use ISO text. The loader decodes binary search phrases as UTF-8.
Query numbers start at Q0. Group keys break ordering ties.

The first three timings show each engine's first execution of the query.
Earlier queries can already have warmed shared columns and indexes. The next
three show medians of three repeats by default. A warm `MIN` or `MAX`, for
example, can read cached column bounds without scanning the rows again.
Every result must match DuckDB, allowing rounding error for floating-point
averages. Single-threaded timings include fetching all rows through Go's
`database/sql` or the Python drivers. Loading, process
communication, validation and the final checkpoint are excluded. The last two
columns report median bytes allocated and allocation count per Table query.
They include any concurrent work in the Go process. Allow several
GB of RAM for a million rows, especially during shutdown. The default suites need
neither Python nor the data files.

## Quick comparisons

The default run takes 20 samples per case against local mock S3. Use
`go run . -n -samples 2` for a smoke test. Renamed cases start a new history.

- Point reads and full scans use 1,000 rows. Random reads, filters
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

## Read regression checks

These quick cases share their measured operations with the native benchmarks
in the scale profile. The last column gives the allocation limit per operation
in the uninstrumented Linux test.

| Quick case | Go benchmark | Workload | Allocations |
| --- | --- | --- | ---: |
| `read/directory` | `Directory` | Look up a row in a compact 1,024-row directory | 0 |
| `sql/text-sort` | `SQLScale/sort` | Scan 1,000 ordered text keys into strings | 16 |
| `sql/pinned` | `CachedPage` | Fetch 20 keys from 10,000 pinned events with a changing cursor | 16 |
| `sql/results` | `Experiment/20` | Fetch position, payload, ID and active flag | 16 |
| `sql/trials` | `Experiment/1000` | Scan positions and decode 1,000 borrowed payloads | 16 |
| `sql/blob` | `BlobDecode/owned` | Decode 1,000 owned 128-byte BLOBs | 1,016 |
| `sql/raw` | `BlobDecode/borrowed` | Decode the same BLOBs with `sql.RawBytes` | 16 |
| `sql/filter-avg` | `GroupedFilter` | Group 1,000 rows by one integer and run COUNT, SUM and filtered AVG | 20 |
| `sql/arm-bucket` | `ArmBucket` | Group 1,000 rows by two integer keys into four groups | 20 |
| — | `ArmBucketWide` | Same query with 100 groups to exercise the hash index | — |

Run `go test -run TestReadBudgets -count=1` from this directory without
`-race`. The check uses the lowest of three warmed batches to tolerate
background allocations. The root package's `TestVersionCache` checks that
each warm reopen uses one HEAD and zero GETs and that remote unpinning
invalidates future opens.

On pull requests to main, CI builds both revisions with the same benchmark
code. It alternates which binary runs first across 12 pairs on one runner.
The job summary reports the median paired change in time per operation.
A warning requires a slowdown above 10% in at least 11 pairs (one-sided
sign test, p ≤ 0.0032). Timing warnings are advisory. Allocation, request
and correctness checks fail CI on regressions.

To reproduce locally, compile each revision with `go test -c -o PATH .`
from its bench directory using identical benchmark files, then run
`go run . compare PATH_TO_BASE PATH_TO_HEAD` with absolute paths.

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

Run `go run . go 'CachedPage|GroupedFilter|ArmBucket|Experiment|BlobDecode|Directory|PinOpen|BatchScan' -count=5`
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
