#!/usr/bin/env bash
# Run from a clean checkout. Results are ordinary Go benchmark files.
set -euo pipefail
cd "$(dirname "$0")/.."
out=$(mktemp -d)
echo "Results in $out"
export GOMAXPROCS=${GOMAXPROCS:-4}
unset TABLE_BENCH_S3 TABLE_BENCH_TABLES TABLE_BENCH_CHANGES TABLE_BENCH_ROWS TABLE_BENCH_VECTORS
{ git rev-parse HEAD; go version; echo "GOMAXPROCS=$GOMAXPROCS"; } >"$out/environment.txt"
go test -c -o "$out/table.test" .
(cd bench && go test -c -o "$out/bench.test" .)

run() {
  local file=$1 suite=$2 pattern=$3 duration=$4 count=${5:-1}
  echo "$file"
  time "$out/$suite.test" -test.run '^$' -test.bench "$pattern" -test.benchtime "$duration" \
    -test.count "$count" -test.benchmem -test.timeout 30m >"$out/$file.txt" 2>"$out/$file.log"
}

for n in 2 8 32; do
  TABLE_BENCH_WRITERS=$n run "writers$n" table '^BenchmarkReplication$' 1x 3
done
run core table '^Benchmark(ReadHot|ParallelRead|Each|Outage|Sustained|ScanWriter|WriteAdmission|ColumnFind)$' 200ms 3
run sql bench '^Benchmark(SQL|Refresh|Durable|CheckpointRefresh|CachedPage|GroupedFilter|BlobDecode|Experiment|ArmBucket|ArmBucketWide|Directory)$' 200ms 3
run idle table '^BenchmarkIdleWriter$' 1s 3
run tail table '^BenchmarkScanWriter$/^100000$' 1s 3
run reads table '^BenchmarkReadTail$' 2s 3
for n in 1000 100000; do
  TABLE_BENCH_ROWS=$n run "catalog$n" table '^BenchmarkCatalog$' 1x 3
done
TABLE_BENCH_ROWS=100000 run analytics100k bench '^BenchmarkSQLScale$' 3x
TABLE_BENCH_TABLES=100 run tenants100 table '^BenchmarkTenants$' 60x
run pins100 table '^BenchmarkPinHistory$' 100x

if [[ ${1:-} == --full ]]; then
  export TABLE_BENCH_ROWS=1000000
  run catalog1000000 table '^BenchmarkCatalog$' 1x
  TABLE_BENCH_CHANGES=1 run single table '^BenchmarkCatalog$' 1x
  TABLE_BENCH_VECTORS=1000000 run vector1m table '^BenchmarkColumnFind$/^VECTOR8/columns/1000000$' 3x
  run analytics1m bench '^BenchmarkSQLScale$' 3x
  TABLE_BENCH_TABLES=10000 run tenants10k table '^BenchmarkTenants$' 60x
  run pins10k table '^BenchmarkPinHistory$' 10000x
fi
