# SQL internals

The public [database/sql driver](../../sql) calls the executor in this directory.
A statement owns the parsed query and caches reusable execution state. Binding
resolves the schema and arguments for one execution. Keep row readers, borrowed
text and group state scoped to that execution.

| Package | Responsibility |
| --- | --- |
| [plan](plan) | Parse SQL extensions, validate syntax, identify ID access paths and describe the statement. |
| [sql](.) | Bind parameters and columns, select native scans or compiled expressions, stream results and apply writes. |
| [expr](../expr) | Compile SQL expressions and checks, including scalar functions. |
| [record](record) | Share typed values, row readers, ordering rules and results across executors. |
| [compound](compound) | Resolve CTEs, derived inputs, subqueries, VALUES and set operations. |
| [window](window) | Order partitions and evaluate rankings, offsets and aggregate frames. |
| [aggregate](aggregate) | Bind group keys and reducers, accumulate values and rank groups. |
| [function](function) | Register typed implementations and expose their signatures to the catalog. |
| [limit](limit) | Track execution budgets, timings and structured errors. |
| [test](test) | Run the [YAML suite](test/README.md) against SQLite and benchmark each case. |

## Expression execution

The compiler binds each SQL expression to a typed term. A term holds a
constant, an unboxed scalar evaluator, or a general reader. Arithmetic and
comparisons share the same rules across these paths. Each runner owns its
argument and temporary slots. Shared operands are evaluated once inside the
branch that needs them, so skipped branches cannot raise evaluation errors.

## Adding a function

Add a registration in [the scalar registry](../expr/registry.go). For example,
a unary numeric function can reuse the argument checks and NULL handling
of `unaryMath`.

```go
add("sinh", "number", "real", unaryMath(math.Sinh))
```

Use `strict(min, max, fn)` for a function that returns NULL when any input is
NULL. Its evaluator receives the arguments as `[]any` and returns `(any, error)`.
Use `bound` when input types determine the output type. Lazy branches need
access to the original AST. Vector functions use typed readers in [vector.go](vector.go).

For an aggregate, register the input family, step and finish callbacks in
[the aggregate registry](aggregate/registry.go). For example, the existing
average reuses the sum step.

```go
add("avg", "number", "real", numericInput, addSum, finishAverage)
```

The executor handles filtering, DISTINCT, grouping and counting accepted
inputs. A nil finish reads the accumulator's typed value. Empty groups yield
NULL by default. Set `onEmpty` for reducers that produce a value on empty
input. This also drives column nullability metadata.

Both registries are built at startup. The planner and `SHOW FUNCTIONS FULL`
use these entries. Add unit tests for type errors and NULL behavior, then
add a reference query when SQLite has equivalent semantics.

## Verification

Run from the repository root.

```sh
go test ./...
(cd internal/sql/test && go test -count=1 ./...)
(cd bench && go test -run '^$' -bench '^BenchmarkSQL$' -benchmem)
```

The reference suite runs the same statements through both drivers. Give
computed columns explicit aliases and use deterministic ordering with a
tie-breaker. The suite checks labels, row order, values and iteration errors.
It normalizes boolean and byte representations and allows an absolute
floating-point difference of 1e-9. Random cases use a fixed seed.

Table-specific behavior such as vector search, strict typing, metadata and
execution limits is covered by [driver tests](../../sql/driver_test.go).
The SQLite dependency stays in the test module, which CI runs separately.
