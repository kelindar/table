# SQL reference suite

Run these commands from `internal/sql/test`. This module keeps SQLite, YAML
and the benchmark runner out of the driver dependencies.

```sh
go test -count=1 ./...
go test -run '^TestSQLite$' -count=1 -v -timeout 30m -args -sqlbench
```

Both commands run [the same queries](testdata/queries.yaml) through
`database/sql` against Table with mock S3 and in-memory SQLite. The suite
compares column labels, ordered rows, NULLs, values and iteration errors.
It normalizes booleans to integers and bytes to strings and uses an absolute
tolerance of 1e-9 for floating-point results. Writes also check the final
table contents after each statement.

The regular test run also executes `TestSQLiteErrors` in
[reference_test.go](reference_test.go). These cases require both engines
to reject the statement, either when opening the query or while consuming
rows. Error messages are engine-specific. These cases are excluded from
timings.

## Adding a case

Add a `sql` entry under a suite's `queries`. Use explicit aliases for computed
columns and a deterministic order with tie-breakers. Supply `args` for
positional parameters. For a Table extension such as QUALIFY, put an
equivalent SQLite query in `sqlite`.

```yaml
- name: example
  setup:
    - sql: CREATE TABLE t (n INTEGER)
    - sql: INSERT INTO t(n) VALUES (1),(2)
  queries:
    - sql: SELECT n FROM t WHERE n > ? ORDER BY n
      args: [0]
```

Use `bindings` to reuse one prepared statement across an explicit sequence
of argument lists. Run the entire query number to replay type changes and
other transitions in order. For example, the following switches from an
integer to NULL to text and back to an integer.

```yaml
    - sql: SELECT ? AS value
      bindings: [[1], [null], ["1"], [2]]
```

Each seed gets fresh databases. The optional `data` generator uses `insert`
and `missing` prefixes to populate matching rows. Set `repeat` to expand a
template with the [seeded generator](query_cases.go). The `prepared` cases
reuse statements with generated bound and pattern arguments.

Use `exec: true` for writes without RETURNING. Include a suite-level `verify`
query and a `restore` statement for each mutation that undoes its effect.
A benchmark operation labeled `/cycle` times the restore and the write together.

## Reproducing a mismatch

The `frames`, `pipelines` and `nullable` suites vary window boundaries,
set operations, prepared arguments and NULL handling with fixed seeds.
The `collations`, `precision` and `mutations` suites cover specific edge cases.
To rerun one generated query, copy its test path from the failure output.

```sh
go test -count=1 -run '^TestSQLite$/^frames$/^311$/^001$/^12$'
```

Keep existing templates in order. The generator uses the template position
and seed. For writes, run the entire suite because later statements use
the state left by earlier ones.

## Measuring a subset

```sh
go test -run '^TestSQLite$' -count=1 -v -timeout 30m -args \
  -sqlbench -sqlfilter stages/183/002 -sqlsamples 20 -sqltime 10ms
```

Names use `suite/seed/query/iteration`. The prefix filters timings only, so
earlier writes still run. The default is 10 samples of at least 1 ms per
engine. Use `-sqlfile /tmp/sql.gob` to retain a kelindar/bench baseline.
The output shows Table time and allocations per operation and a comparison
to SQLite. The timed work consumes all rows, including Scan. Fixture setup,
explicit preparation and result comparisons are outside the timer. Short
runs are useful for spotting large differences. Repeat selected cases with
longer samples before drawing performance conclusions.
