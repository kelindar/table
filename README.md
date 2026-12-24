# table

A Go library for multi-writer tables backed by an S3 bucket. Each store keeps a
local view and uploads immutable mutation segments. Stores sharing a bucket and
prefix merge each other's writes during refresh.

Requires Go 1.27 or later. The API uses generic methods and range iterators.

```sh
go get github.com/kelindar/table
```

## Usage

Import `github.com/kelindar/table`. The snippets below use a `ctx` from your
caller. A store reads AWS credentials from the environment or AWS configuration.

```go
store, err := table.New("s3://my-bucket/inventory")
if err != nil {
    return err
}
```

Open or create a table with its schema. This call works on the first run and on
later runs; an existing table opens only when its field IDs and types match:

```go
items, err := store.Open(ctx, "items", table.Schema{
    "name": "TEXT",
})
if err != nil {
    return err
}
```

To open an existing table without supplying its schema, pass `nil`. It returns
`ErrNotFound` if the table does not exist:

```go
items, err := store.Open(ctx, "items", nil)
```

Insert a row with a generated ID. The callback validates and commits its edits
as one mutation:

```go
created, receipt := items.Insert(ctx, func(row *table.Row) error {
    return row.Set("name", "notebook")
})
if err := receipt.Wait(); err != nil {
    return err
}
```

Read it by ID:

```go
row, err := items.Read(ctx, created.ID())
if err != nil {
    return err
}
name, _ := row.Get[string]("name")
fmt.Println(name)
```

For an optional lookup, handle absence separately and return other errors:

```go
row, err := items.Read(ctx, id)
switch {
case err == nil:
    name, _ := row.Get[string]("name")
    fmt.Println(name)
case table.IsNotFound(err):
    // The row is missing or deleted.
default:
    return err
}
```

Close the store before shutdown to drain accepted writes and release resources:

```go
if err := store.Close(ctx); err != nil {
    return err
}
```

The [runnable example](doc_test.go) covers this flow with a mock bucket. Run it
with `go test -run Example .`.

A table's schema is immutable. A non-nil schema creates a missing table or must
match the field IDs and types of an existing table. An empty schema is invalid.
An error from the write
callback rejects its edits. The callback's row is borrowed; keep the returned
row for committed values. Do not call table or store operations inside the
callback.

## SQL

Import `github.com/kelindar/table/sql` as `tablesql` to query an existing
store through Go's `database/sql`. The pool shares the store's local view.
Close the pool before closing the store.

```go
db := tablesql.Open(store)
defer db.Close()

_, err := db.ExecContext(ctx, `
    CREATE TABLE products (
        name TEXT, price REAL, status TEXT CHECK (status IN ('active','archived')),
        embedding VECTOR32(3)
    )`)
if err != nil {
    return err
}

var id string
err = db.QueryRowContext(ctx, `
    INSERT INTO products (name, price, status, embedding)
    VALUES (?, ?, ?, ?) RETURNING _id`,
    "notebook", 12.50, "active", []float32{1, 0, 0},
).Scan(&id)
if err != nil {
    return err
}
```

Alternatively, import `database/sql` and blank-import
`_ "github.com/kelindar/table/sql"`. Then call
`db, err := sql.Open("table", "s3://my-bucket/inventory")`.
This pool owns a single store and closes it on `db.Close()`.

Run one statement per call. Use `?` for positional parameters. These examples
show the supported forms.

```sql
SHOW TABLES;
DESCRIBE products;
SHOW CREATE TABLE products;
SELECT * FROM products WHERE _id = ?;
SELECT COUNT(*) FROM products WHERE status = 'active';
SELECT upper(name), coalesce(price, 0) * ? AS total
FROM products WHERE lower(name) LIKE ? AND price BETWEEN ? AND ?
ORDER BY total DESC LIMIT 10;
SELECT name, cosine_distance(embedding, ?) AS distance
FROM products
WHERE status = 'active' AND price < ? AND embedding IS NOT NULL
ORDER BY distance LIMIT 10;
UPDATE products SET price = price * ? WHERE _id = ?;
DELETE FROM products WHERE _id = ?;
```

- `SHOW TABLES` lists persisted table IDs under the store prefix.
  `DESCRIBE` (or `DESC`) returns field names and canonical types.
  `SHOW CREATE TABLE` returns the table name and its DDL. Creation follows
  `Store.Open` semantics, so an existing table must match the supplied schema.
- Names are case-sensitive. SQL reserves `_id` for the generated string ID.
  `SELECT *` returns it first, followed by fields in name order. Missing
  values read as SQL NULL. Use `IS NULL` or `IS NOT NULL` to test them.
- Single-table queries support parentheses, `AND`, `OR`, `NOT`, aliases, one `ORDER BY` expression,
  `LIMIT` and `OFFSET`. Results are buffered before returning to the caller.
  Use a limit for large queries. Ordered queries with a limit retain at most
  the requested limit plus offset in candidate rows.
- Use SQL expressions in the select list, `WHERE` and `ORDER BY`. These include
  arithmetic, column comparisons, `||`, `IN` lists, `BETWEEN`, `LIKE`, `lower`,
  `upper`, `length`, `COALESCE` and `CASE WHEN`. Division returns a real value.
  Division or remainder by zero returns NULL. Only true predicates match.
  Direct field reads, simple filters and cosine distance keep their native
  paths. The driver translates other supported expressions from the SQL
  syntax tree to Expr bytecode once per execution and reuses it across rows.
- Bind `INTEGER` as `int64`, `REAL` as `float64`, `BOOLEAN` as `bool`, and
  `DATETIME` as `time.Time`. Integer literals and parameters retain all 64 bits.
  Boolean literals are `TRUE` and `FALSE`.
- Bind `BLOB` as `[]byte` or use a hex literal like `X'00FF'`. For `JSON`,
  pass the encoded document as `[]byte` or SQL text, e.g. `'{"a":1}'`.
  Both column types scan into `[]byte`. JSON comparisons use compact bytes
  with sorted object keys. JSON `'null'` is present. Omit a column on insert
  to leave it missing. Explicit SQL `NULL` writes are rejected.
- Bind vectors as `[]float32`. Vector columns scan
  into `[]byte` as JSON arrays. With `WithEmbedder`, a string can also supply
  a vector. Cosine distance returns NULL for missing or zero row vectors.
  NULL sorts first in ascending order.
- Writes affect one row and wait for its receipt. Use `QueryRowContext` for
  `INSERT ... RETURNING` and `ExecContext` for writes without results.
  Updates and deletes require equality on `_id`. All `SET` expressions read
  the original row. Cancellation after admission
  can leave durability uncertain. Transactions, joins and grouping are
  unsupported.

## Field types

```go
schema := table.Schema{
    "name":      "TEXT",
    "quantity":  "INTEGER BETWEEN 0 AND 500",
    "available": "BOOLEAN",
    "photo":     "BLOB",
    "metadata":  "JSON",
    "price":     "REAL >= 0",
    "created":   "DATETIME",
    "status":    "TEXT IN ('pending','active','archived')",
    "embedding": "VECTOR32(1536)",
}
```

`Open` accepts case-insensitive type names. `Table.Schema()` returns canonical
declarations. Existing tables with `NUMBER` or `DATE` open as `REAL` or
`DATETIME`. Use the new names in schema declarations and update Go references
to `TypeReal` and `TypeDateTime`.

* `TEXT` takes a string, `BOOLEAN` a bool, and `DATETIME` a `time.Time`.
* `REAL` stores finite float64 values. Integer inputs must be exactly
  representable. `INTEGER` accepts Go integers in the signed 64-bit range.
  Use `row.Get[int64]("quantity")` for the full range. Narrower integer
  reads return false on overflow.
* `BLOB` copies a `[]byte` on write. `row.Get[[]byte]("photo")` returns
  an independent slice.
* `JSON` takes raw JSON as `[]byte` or `jsontext.Value`. Other Go values
  are marshaled, so a Go string becomes a JSON string. Use
  `row.Get[jsontext.Value]("metadata")` for raw JSON or read into a Go
  type such as a struct. JSON `null` is a present value.
* Use `row.Set("status", "active")` and `row.Get[string]("status")`. Dictionary
  labels are unique and case-sensitive. Double a quote inside a label, as in
  `TEXT IN ('it''s ready','waiting')`. Stored rows use zero-based IDs, so order
  matters. Public row JSON uses the labels.
* Use `row.Set("embedding", values)` with exactly 1536 finite `float32` values
  for this example. You can reuse the slice after the call.
  `row.Get[[]float32]("embedding")` returns an independent slice.

| Declaration | Go value | Packed bytes | Precision |
|---|---|---:|---|
| `VECTOR8(n)` | `[]float32` | n + 4 | Signed int8 with one float32 scale per vector |
| `VECTOR16(n)` | `[]float32` | 2n | IEEE binary16 |
| `VECTOR32(n)` | `[]float32` | 4n | IEEE binary32 |

`VECTOR8` rounds components to the nearest integer in −127 through 127
after dividing by the scale. `VECTOR16` rounds to half precision and rejects
overflow. Both round at `Set`, so staged reads match persisted reads.
`VECTOR32` preserves finite inputs exactly.

Rows with binary fields store JSON and packed bytes in one compressed
payload. JSON holds byte offsets into the binary section. The schema supplies
vector widths. Each BLOB has a variable-length byte count followed by its
raw bytes. Rows without binary fields keep their existing format. Public JSON
uses standard Base64 of the little-endian packed bytes. For `VECTOR8`, the
four-byte scale comes first, followed by the signed bytes.

New declarations require explicit precision. Open an existing `VECTOR(n)`
table with `nil` or `VECTOR32(n)`. Existing Base64 values remain readable.
Upgrade all readers and writers before writing binary fields because older
clients cannot read the new rows, mutations or checkpoints.

Invalid declarations return `ErrInvalidSchema`. Unknown labels and incorrect
vector lengths return `ErrInvalidValue`.

### Column checks

For a single comparison, put the operator after the type. For example,
`"price": "REAL >= 0"` expands to `REAL CHECK (price >= 0)`. Use the full
form for compound expressions and lengths.

```go
schema := table.Schema{
    "status": "TEXT CHECK (status IN ('open','done'))",
    "name":   "TEXT CHECK (length(name) BETWEEN 1 AND 80 AND name LIKE 'A%')",
    "photo":  "BLOB CHECK (length(photo) <= 65536)",
    "score":  "INTEGER CHECK (score = -1 OR score BETWEEN 0 AND 100)",
    "qty":    "INTEGER CHECK (qty > 0 AND qty % 2 = 0)",
}
```

Checks can reference only their own column. Use double quotes around unusual
field names. Missing fields are allowed. `Set` and `UnmarshalJSON` reject
violations with `ErrInvalidValue`. Replay and checkpoint loading enforce
the same rules.

Simple checks use native predicates. Extended `CHECK (...)` expressions
use the same SQL compiler as queries. They compile when the schema opens
and must return true for each supplied value. Parameters and references
to other columns are invalid. Extended checks preserve the spelling inside
the parentheses, so use the stored declaration when reopening a table.

* Compare text, integers, reals, booleans and quoted RFC3339 datetimes with
  `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN` or inclusive `BETWEEN`.
* `length` counts Unicode code points in text and bytes in a BLOB.
  `LIKE` matches the entire string, case-sensitively. `%` matches any
  sequence and `_` matches one code point.
* `AND` binds more tightly than `OR`. Group with parentheses. A check can
  have up to 256 terms and 64 levels of nested parentheses.

A standalone `TEXT IN (...)` check stores compact label IDs and keeps exact
label matching in `Find`. Existing `ENUM` tables reopen with their original
IDs and schema hashes. Use `TEXT IN (...)` for new declarations. The Go
constant `TypeEnum` has been removed.

## Connection

`New` accepts `s3://bucket` or `s3://bucket/prefix`. The bucket must already exist.
Credential discovery runs synchronously and may contact AWS services.
Use `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_REGION`, or your AWS
profile. Temporary credentials can include `AWS_SESSION_TOKEN`. Set
`S3_ENDPOINT` for a compatible service such as MinIO.

For an already configured bucket, pass `WithBucket`:

```go
store, err := table.New("s3://my-bucket/inventory", table.WithBucket(bucket))
```

`WithBucket` supplies the client and bucket directly; the URI still supplies the
object prefix. The store borrows this bucket and does not reconfigure it.

## Visibility and durability

Insert and Write return a row snapshot and a receipt. An admission error,
including a callback error or a full queue, is reported immediately by
`receipt.Wait()`. On admission failure, the returned row is zero. An admitted
write is immediately visible in its own store, and `Wait()` waits for it to
reach S3 using the context passed to the mutation. Delete and Restore also
report errors through their receipts. Ignoring a receipt skips error reporting.

Cancellation before admission rejects the write. Cancellation afterward stops
waiting and leaves durability uncertain; the accepted upload continues in the
background. `Store.Sync(ctx)` drains pending writes with its own context, so
use a fresh context after a canceled wait. Waiting on a completed receipt or
a write that changes nothing succeeds immediately. Receipts are copyable
values, and their zero value succeeds immediately.

Pass `WithWAL(dir)` to sync accepted writes to a local write-ahead log before
returning. Reuse that directory after a restart to recover writes that had not
reached S3. Give each writer its own directory, scoped to one bucket and prefix.
The library rejects concurrent owners of a table's local log. `WithoutWAL()`
disables a WAL enabled by an earlier option. With WAL disabled, an abrupt process
exit can lose writes whose receipts have not completed.

Concurrent writes to different rows of one table can share a WAL sync. A lone
write syncs immediately. Each mutation remains a separate recovery record.
The table publishes the rows only after the sync succeeds. If it fails, every
writer in the group gets an error. Some records may have reached disk, so
reopen the store and check recovered state before retrying.

The byte limit in `WithPending` also caps retained WAL payloads per table
(64 MiB by default, excluding log framing). The table trims the durable prefix
in batches of at least 4 MiB, stopping at the oldest outstanding write. It
also trims when uploads drain, during recovery, or when a write needs space.
If the next write would still exceed the limit, it returns
`ErrBackpressure`. Wait for `Store.Sync(ctx)` to succeed before retrying.

Call `items.Stats()` to check the backlog without loading a sleeping table.
`Rows` includes cached tombstones, `PendingWrites` and `PendingBytes` count
published mutations awaiting S3, and `Uploads` counts prepared batches including
retries. `WALBytes` includes staged records and any retained durable prefix.

`LastError` keeps the latest WAL write, trim, or background upload failure
even after recovery. Check the backlog for current progress and use
`Receipt.Wait()` or `Store.Sync(ctx)` to confirm durability. Uploads retry
after storage errors and panics. A failed trim leaves the WAL budget charged
and does not invalidate a successful upload. Use `RefreshStatus()` separately
for refresh errors. Call `Stats()` outside write callbacks and scan loops.

Set both table and store backpressure limits with paired options:

```go
store, err := table.New("s3://my-bucket/inventory",
    table.WithWAL("/var/lib/myapp/table-wal"),
    table.WithPending(2048, 32<<20),
    table.WithStorePending(8192, 128<<20),
)
```

Active tables refresh every five seconds by default. While a table is unused
and unchanged, maintenance polls every two and then four intervals. A local
read or write restores polling on the next maintenance tick. The first read
after inactivity can return an older local view. `Table.Refresh(ctx)` merges
remote changes immediately; `Table.RefreshStatus()` reports the last refresh
time and error. Concurrent edits to different fields merge. Conflicts on the
same field use timestamp ordering with a writer ID tie-breaker. Reads use the
local view, so different stores may temporarily see different data. There are
no cross-row transactions.

`Store.Close(ctx)` drains accepted writes and releases local resources. If its
context expires, call it again to finish closing. Once closing starts, writes,
maintenance, `Open`, and `Sync` report `ErrClosed`. Mutation receipts report
this error through `Wait()`. `Read` and `Each` can still use loaded tables; sleeping tables cannot reload. Table IDs, schemas,
refresh status, and owned row snapshots remain usable.

## Rows and scans

`Read` returns a row snapshot that can be retained after later writes or closing
the store. A missing or deleted row returns `ErrNotFound` and a zero row.
`table.IsNotFound(err)` recognizes wrapped `ErrNotFound` errors and returns false
for nil, so callers can handle absence separately from other read failures.
`Row.Set` stages edits on that row value; it does not persist them outside an
`Insert` or `Write` callback.

`Each` scans visible rows in unspecified order without allocating a snapshot:

```go
for row, err := range items.Each(ctx) {
    if err != nil {
        return err
    }
    name, _ := row.Get[string]("name")
    fmt.Println(name)
}
```

The row is borrowed and valid only within that loop body. The scan holds the
table's read lock while the body runs. Keep the body short and do not call table
or store operations there. Use `row.Clone()` to retain an independent snapshot.
Ordinary copies can share staged edits, so use `Clone` for independent mutation too.
`Get` lazily decompresses and caches the payload on the row. Repeated field access
reuses that data. The table retains only the compressed payload.
Call `Get` on a row variable, since it has a pointer receiver. JSON marshaling
returns independent bytes, including when the row has already been decoded.
Cancellation or a failed load of a sleeping table yields one error with a zero
row, then ends the scan. A sleeping table yields `ErrClosed` after closing starts.
An early `break` ends the scan normally.
`Store` and `Table` support concurrent use; a `Row` does not.

For repeated reads during a scan, declare `var reader table.RowReader`
outside the loop and call `reader.Reset(row)` inside it. Use
`reader.Get[T](field)` to reuse the decompression and vector buffers.
Copy any returned vector you need to keep before the next `Get` or `Reset`.
The reader borrows the row and cannot extend its lifetime.

## Find rows

`Find(ctx, field, query)` returns an iterator like `Each`. Each match embeds
a row, so `match.ID()`, `match.Get[T](field)` and `match.Clone()` work directly.
Missing fields and deleted rows are skipped.

| Column | Query | Result order |
| --- | --- | --- |
| `TEXT` | Case-sensitive substring, or a whole-string pattern with `*` for any sequence and `?` for one character | Unspecified |
| `REAL`, `INTEGER`, `BOOLEAN`, `DATETIME`, `TEXT IN (...)` | Exact value of the declared type | Unspecified |
| `BLOB` | Identical bytes | Unspecified |
| `JSON` | Whole value after compaction and object key sorting. Numeric spelling matters | Unspecified |
| Vector | Nonzero finite `[]float32` of the column dimension, or text with an embedder | Increasing cosine distance, then row ID |

Scalar matches stream under the same read lock as `Each`. Their distance is
zero. Vector search scans the local table and releases the lock before
yielding. It skips zero vectors and keeps one distance and row reference per
candidate. A heap lets you stop after the nearest results with `break`.
Distance ranges from 0 for the same direction to 2 for opposite directions.

```go
for match, err := range items.Find(ctx, "name", "note*") {
    if err != nil {
        return err
    }
    fmt.Println(match.ID())
}
```

### Use text with a vector column

Pass a model implementing `EmbedText(context.Context, string) ([]float32, error)`
to `WithEmbedder`. Use the same model and dimensions for writes and queries.
The store borrows the model. It must support concurrent calls and stay usable
until all embedding calls finish.

```go
store, err := table.New("s3://my-bucket/inventory", table.WithEmbedder(model))
if err != nil {
    return err
}
defer store.Close(ctx)
items, err := store.Open(ctx, "articles", table.Schema{
    "name": "TEXT", "embedding": "VECTOR16(1536)",
})
if err != nil {
    return err
}
_, receipt := items.Insert(ctx, func(row *table.Row) error {
    if err := row.Set("name", "Green tea"); err != nil {
        return err
    }
    return row.Set("embedding", "Green tea")
})
if err := receipt.Wait(); err != nil {
    return err
}

count := 0
for match, err := range items.Find(ctx, "embedding", "warm drinks") {
    if err != nil {
        return err
    }
    name, _ := match.Get[string]("name")
    fmt.Println(name, match.Distance)
    count++
    if count == 5 {
        break
    }
}
```

`Find` embeds a string once per iteration before taking the read lock.
`Set` embeds a string only inside `Insert` or `Write`, using the write context
while holding the writer lock. Return its error to abort the write. For a slow
model, compute the embedding before entering the callback. Passing a
`[]float32` to either method bypasses the embedder. JSON vector values remain
Base64 strings. The table only stores the embedding unless you also write
the original text to another field.

## Limits and maintenance

Pass options to `New` to change these defaults:

| Option | Default |
| --- | --- |
| `WithEmbedder(model)` | Disabled |
| `WithBucket(bucket)` | Construct from the URI and AWS credentials |
| `WithFlushInterval(interval)` | 10 ms |
| `WithRefreshInterval(interval)` | 5 s |
| `WithWAL(dir)` / `WithoutWAL()` | Disabled; an empty path disables it |
| `WithMaxBatchBytes(bytes)` | 1 MiB |
| `WithPending(writes, bytes)` | 4,096 writes / 64 MiB per table |
| `WithStorePending(writes, bytes)` | 16,384 writes / 256 MiB per store |
| `WithMaxValueBytes(bytes)` | 1 MiB per text, compact JSON, BLOB or packed vector value |
| `WithMaxObjectBytes(bytes)` | 64 MiB per encoded object |

Full pending queues report `ErrBackpressure` through the receipt; oversized
mutations report `ErrTooLarge`. Row.Set and operations that decode stored
objects report size errors directly. Decoded row sizes are bounded by the
schema and value limit.
Later options override earlier ones. Each paired pending option sets both
limits; zero values select their defaults independently. Negative option
values are invalid.

Background maintenance checkpoints tables after 64 known segments and prunes
segments covered by a published checkpoint. Idle tables hibernate after 12
refresh intervals and reload on their next operation.

Small checkpoints retain the single-object KTBL v9 format. When a checkpoint
exceeds 8 MiB or the configured object limit, it splits by row ID hash.
A single row and its merge metadata must still fit in one object. Later
checkpoints reuse untouched shards. A refresh lists segments and reads the
checkpoint pointer once in the quiet case. When the pointer changes, a warm
reader downloads the manifest and only the shards it has not already merged.

Writers upload immutable objects before conditionally updating the pointer.
After publication, they collect obsolete objects listed before they read
the previous pointer. Failed or interrupted cleanup can leave objects until
the next successful checkpoint. A cleanup error can therefore follow a
successful publication. Retrying `Checkpoint` is safe. Keep the table's
`checkpoints/` prefix reserved for the library.

**Upgrade all readers and writers before enabling checkpointing with this
release.** Existing KTBL v9 tables and WALs with only text, number and date
fields remain readable. Replace Go schema constants with string declarations.
Legacy select fields have no declared options. Export those tables with the
previous release and import into a new table using `TEXT` or a `TEXT IN (...)` check.
Older clients cannot open newly created schemas. They also
cannot read the new sharded pointer and manifest, and can miss a checkpoint
object during cleanup. Formats older than v9 remain unsupported.

## Development

Cosine search uses checked-in assembly on ARM64 and AVX2/FMA-capable AMD64
machines. Other targets use Go. Run `go test -tags noasm ./internal/cosine`
to test the portable path. Regenerate the kernels with
`go generate ./internal/cosine` using Clang, llvm-objdump and the pinned
`kelindar/gocc` v0.4.0 generator.

`TestSimulation` runs six writer processes against the same WAL and mock
bucket. Concurrent edits add distinct bits to each row's score. One upload
stalls while another retries after a failed request and a lost response.
The writer exits without closing. The parent checks the bucket before replay,
checks recovered state on restart, and verifies the final drain without the WAL.

Run more scenarios or repeat a logged seed in a POSIX shell.

```sh
go test -run '^TestSimulation$' -count=50 -v .
TABLE_SIM_SEED=42 go test -run '^TestSimulation$' -count=1 -v .
```

The seed reproduces the edits and checkpoint choices. Goroutine scheduling
and disk timing still vary. The test uses process exits, so it cannot verify
device behavior during a power loss.

### Tests and benchmarks

```sh
go test -race ./...
go vet ./...
go test -run '^$' -bench 'Benchmark(Sustained|Recovery|Trim)$' -benchmem . ./internal/wal
go test -run '^$' -bench '^BenchmarkOutage$' -benchtime=30s .
go test -run '^$' -bench '^BenchmarkColumnCheck$' -benchmem -benchtime=300ms -count=5 .
cd bench
go test -race ./...
go vet ./...
go test -run '^$' -bench '^BenchmarkSQL$' -benchmem -benchtime=500ms -count=5 .
go run .
```

`BenchmarkSQL` compares native reads, a reused prepared statement, and
`db.QueryContext` with SQL text on every call. Each path uses the same warm
store. Seeding, syncing, initial table access and statement preparation for
the prepared case happen before timing. SQL timings include scanning results
and closing the cursor.

The lookup reads two fields by ID. The count and filter both scan 1,000
rows and match 100. Compare `count-1000` (`score >= 900`) with `expr-1000`
(`score * 2 >= 1800`) to measure the cost of evaluating an equivalent
predicate in Expr. The filter reads both fields for every match. The vector
case returns the ten smallest cosine distances across 1,000 64-dimensional
vectors. Native `Find` ranks all matches while SQL uses a bounded heap, so
this case compares the full search implementations.

Each sustained round includes 2,048 inserts and a final sync. Percentiles
measure local admission latency in microseconds. Recovery loads roughly
60 MiB of WAL payload. The outage benchmark reports live Go heap growth
at capacity and after continued backpressure. Trim amplification counts
payload bytes appended and rewritten, excluding framing and filesystem I/O.

`TestShardWriters` races two publishers with a paused reader. `TestShardRecovery`
exits a writer process immediately before and after conditional publication
and checks recovery in a fresh store.

Run the replication benchmark from the repository root in a POSIX shell.

```sh
TABLE_BENCH_ROWS=100000 TABLE_BENCH_WRITERS=4 go test -run '^$' -bench '^BenchmarkReplication$' -benchtime=1x .
```

The default is 1,024 rows and two writers against a mock bucket. The benchmark
reports elapsed time, logical storage calls and payload bytes for publication,
manual convergence, quiet refresh, checkpoint with pruning, cold open, and
a one-row update followed by incremental checkpoint and refresh. Counts exclude
listing response bodies, headers, client retries, setup and shutdown.
Set `TABLE_BENCH_S3=s3://bucket/prefix` only for a live run. It creates a
unique `replication-<id>` prefix, performs billable operations and leaves
the resulting objects there.

The benchmark module uses `kelindar/s3/mock`. CI runs library tests on Linux and
Windows and checks the benchmark module on both platforms.

## License

Apache 2.0. See [LICENSE](LICENSE).
