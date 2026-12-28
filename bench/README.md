# Benchmarks

Run these commands from `table/bench` on Windows, macOS or Linux.

| Command | What it measures |
| --- | --- |
| `go run .` | Quick comparison with the previous run in `bench.gob` |
| `go run . -bench sql/ -n` | Quick SQL cases without updating the baseline |
| `go run . list` | Quick names, Go benchmarks by package, and SQLite suites with seeds and query counts |
| `go run . go` | All Go benchmarks with allocations and workload metrics |
| `go run . go PinnedPage -count=5` | One Go benchmark repeated five times |
| `go run . go . -benchtime=1x` | One iteration of each Go benchmark for a smoke test |
| `go run . sqlite basics/0/001` | One query against Table and SQLite |
| `go run . sqlite` | All timed [SQLite fixtures](../internal/sql/test/README.md) |
| `go run . all` | Quick, Go and SQLite suites in sequence |

The quick suite uses 1,000 rows and a local mock S3 server. The SQL cases
use prepared statements on a pinned view. `pin/open` includes remote
validation against the mock, while `pin/read` reuses the open view.
`write/wait`, `sync/refresh` and the parallel writes include the default
100 ms flush interval. Renamed cases start a new comparison history.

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
