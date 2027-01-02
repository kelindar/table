<p align="center">
<img width="300" height="100" src=".github/logo.png" border="0" alt="kelindar/table">
<br>
<img src="https://img.shields.io/github/go-mod/go-version/kelindar/table" alt="Go version">
<a href="https://pkg.go.dev/github.com/kelindar/table"><img src="https://pkg.go.dev/badge/github.com/kelindar/table.svg" alt="Go reference"></a>
<a href="https://github.com/kelindar/table/actions/workflows/test.yml"><img src="https://github.com/kelindar/table/actions/workflows/test.yml/badge.svg?branch=main" alt="Tests"></a>
<a href="https://coveralls.io/github/kelindar/table?branch=main"><img src="https://coveralls.io/repos/github/kelindar/table/badge.svg?branch=main" alt="Coverage Status"></a>
<a href="https://goreportcard.com/report/github.com/kelindar/table"><img src="https://goreportcard.com/badge/github.com/kelindar/table" alt="Go Report Card"></a>
<a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="Apache 2.0"></a>
</p>

## In-memory tables for Go

`table` is an **in-memory database for Go** with optional local disk or S3 storage.
Each process queries its own local copy. To share tables across services,
point them at the same bucket and prefix.

For the design behind this library, see [Building an In-Memory Database Backed by S3](https://kelindar.dev/posts/2026/12/s3-backed-tables/).

## Features

- **Concurrent writers** merge changes by field. One service can update a
  book's price while another edits its title.
- **[SQL](#sql)** queries and the Go API share the same rows through `database/sql`.
- **[Vector search](#vector-search)** ranks matches by cosine distance directly on packed vectors.
- **[Versioning](#versioning)** lets you pin a table and reopen it later as a read-only snapshot.
- **[Recovery](#pending-writes-and-recovery)** uses an optional local write-ahead log to replay pending uploads after a crash.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset=".github/architecture.svg">
    <img src=".github/architecture-dark.svg" width="900" alt="Two Go processes run SQL and vector search locally. Both can flush and refresh. A flushes a price edit to S3. B refreshes and merges it with a title edit using field-level CRDTs.">
  </picture>
</p>

## Quick Start

Requires Go 1.27 or later.

```sh
go get github.com/kelindar/table
```

Choose a location when opening a store. All three modes use the same table and SQL APIs.

| Location passed to `table.New` | Storage |
| --- | --- |
| `:memory:` | Private to one store. No files, credentials or server. |
| `file:///var/lib/catalog` or `file:///C:/data/catalog` | Persistent local directory, created if missing. |
| `s3://my-bucket/catalog` | Shared S3 bucket and prefix. |

For tests, use `table.New(":memory:")` and close the store at cleanup.
For local persistence, use a dedicated directory on a local filesystem that
supports file locks and atomic rename. Writers can share the directory.
Wait for a write receipt or call `Flush` before relying on a write after a
process crash. To recover pending writes, give each writer its own
`WithWAL` directory and reuse it on restart. Memory stores reject `WithWAL`.
Only S3 accepts `WithBucket` and contributes to the S3 request counters.

The examples use the
`catalog` prefix in an existing bucket. Import `github.com/kelindar/table`
and pass your application's context as `ctx`.

```go
store, err := table.New("s3://my-bucket/catalog")
if err != nil {
    return err
}
defer store.Close(ctx)
```

The store uses your AWS profile or environment credentials. For an
S3-compatible service such as MinIO, set `S3_ENDPOINT`.

The `books` table accepts a title and an optional, nonnegative price.

```go
books, err := store.Open(ctx, "books", table.Schema{
    "title": "TEXT",
    "price": "REAL >= 0",
})
if err != nil {
    return err
}
```

A table's schema is fixed. To reopen the table, pass the same schema
or call `store.Open(ctx, "books", nil)`.

`Insert` gives the book an ID. If either call to `Set` fails, returning
the error from the callback discards the whole edit.

```go
book, receipt := books.Insert(ctx, func(row *table.Row) error {
    if err := row.Set("title", "The Time Machine"); err != nil {
        return err
    }
    return row.Set("price", 9.50)
})
if err := receipt.Wait(); err != nil {
    return err
}
```

An accepted write shows up locally right away and uploads automatically.
`receipt.Wait()` reports errors and waits for S3 to save that write.
You don't need to call `Flush` first.

## Tables larger than memory

Set `WithMaxMemory` once on a filesystem or S3 store. All tables and
versions share the budget. Reads, writes, automatic refresh and
WAL recovery use the same store.

```go
store, err := table.New("file:///var/lib/catalog", table.WithMaxMemory(1 << 30)) // 1 GiB
if err != nil {
    return err
}
defer store.Close(context.Background())

books, err := store.Open(ctx, "books", nil)
if err != nil {
    return err
}
for book, err := range books.Each(ctx) {
    if err != nil {
        return err
    }
    fmt.Println(book.ID())
}
```

For a percentage, use `table.WithMaxMemory("20%")`. Each store calculates its
own budget at open time from the smallest detected limit. This includes the
Go runtime memory limit, physical RAM on Linux, Windows and macOS, Linux
address-space and cgroup limits under `/sys/fs/cgroup`, and Windows job
limits. Use bytes for an exact budget or when limits are hidden. Percentages
are whole numbers from 0 to 100. Both `"0%"` and `0` disable paging.

For large local BLOB and vector shards, new checkpoints can store independently
readable blocks. With paging enabled, `Read` loads one block and caches the
requested row. A paged store reuses local shard handles across tables. The
limit is one handle per 512 KiB of configured cache, with a minimum of one
and a maximum of 512. Eviction and store close release the handles.
For a single BLOB or vector column,
Table can decode the requested slot directly from a dense block.
Older checkpoints, highly compressible shards, shards with
unmerged segments and S3 use whole-shard reads. Existing files remain readable.
Upgrade all local readers before writing these checkpoints as v0.9.0 cannot
read the new blocks.

`Count` scans one page at a time.
`Each`, scalar `Find` and SQL scans stream pages. Single-page and fully
cached views need no extra storage requests. Other scans write a temporary
pin under `tables/<id>/scans/` and check the current checkpoint before
yielding rows. This keeps the required files available during cleanup
without flushing writes or allocating a version number. The pin renews
during long scans and is released when iteration ends. After a crash,
cleanup can reclaim the pin after five minutes. Writers must also support
scan pins. If the pin cannot be written, the reader captures the view
locally and may use temporary disk space.
Open the SQL pool with `sql.Open(store)` using
`github.com/kelindar/table/sql`. Always check iteration errors.

`Cursor` and `Snapshot` capture rows before returning so storage errors
are reported at open. A positive `Snapshot` limit stops capture early.
Vector `Find` sorts batches and merges them by distance and row ID.
Large captures and ranked results use a private memory-mapped file in the
system temporary directory. Allow disk space for the selected rows, including
their binary fields. Exhaust the iterator or close the cursor to release
the mapping promptly.

Pending writes reserve their encoded size and evict least recently used
pages as needed. A write that exceeds the remaining pending-write allowance
returns `ErrBackpressure` through its receipt. Oversized pages pass through
without being cached. The budget estimates retained data. Leave extra memory
for metadata, active readers, decoding, checkpoints and SQL workspace. Large sorts,
distinct values, groups and buffered results can still exhaust memory.
A selective query or a small `LIMIT` can reduce the result size.

Local writes are visible immediately. Call `books.Refresh(ctx)` to pick up
remote changes before the next poll. Many writes since the last checkpoint
can slow scans and compaction because each shard may reread multiple segments.
If cleanup changes the checkpoint while a scan opens or captures rows,
the scan refreshes and retries once. Pin a version and use
`books.Version(ctx, v)` to share the same view across multiple scans.

A zero budget keeps the default resident behavior. The `:memory:` backend
has no persistent storage to page from and requires a zero budget.

## Column Types

A `Schema` maps column names to type declarations and optional checks.

| Column | Declaration | Go value |
| --- | --- | --- |
| Title | `TEXT` | `string` |
| Price | `REAL >= 0` | `float64` |
| Pages | `INTEGER > 0` | `int64` |
| In print | `BOOLEAN` | `bool` |
| Published | `DATETIME` | `time.Time` |
| Cover image | `BLOB` | `[]byte` |
| Metadata | `JSON` | A Go struct or raw JSON as `[]byte` |
| Format | `TEXT IN ('paperback', 'hardcover', 'ebook')` | `string` |
| Embedding | `VECTOR8(384)` | `[]float32` |

A check applies only when you supply a value. For example, you can add
a book before you know its price. Later, `row.Get[float64]("price")`
returns a second value, `ok`, so you can tell a missing price from a free
book. A price of zero gives you `0, true`.

For a more involved rule, use a SQL expression such as
`"title": "TEXT CHECK (length(title) BETWEEN 1 AND 200)"`.
A check can only refer to its own column.

## Creating and Updating Rows

Use `Write(ctx, id, edit)` to supply your own ID. It creates a row if the
ID is absent from the local view and edits it if present. An empty ID works
like `Insert`. A deleted row requires `Restore` before you can edit it.

To change just the price, write to the existing book ID.

```go
_, sale := books.Write(ctx, book.ID(), func(row *table.Row) error {
    return row.Set("price", 7.50)
})
if err := sale.Wait(); err != nil {
    return err
}
```

`Read` returns a snapshot. The original `book` still has the old price.

```go
current, err := books.Read(ctx, book.ID())
if err != nil {
    return err
}
price, _ := current.Get[float64]("price")
fmt.Printf("$%.2f\n", price) // $7.50
```

### Deleting and Restoring Rows

`Delete` hides a book from reads and searches but keeps its ID and fields
for `Restore`.

```go
if err := books.Delete(ctx, book.ID()).Wait(); err != nil {
    return err
}

_, err = books.Read(ctx, book.ID())
fmt.Println(table.IsNotFound(err)) // true

if err := books.Restore(ctx, book.ID()).Wait(); err != nil {
    return err
}
```

Only `Restore` brings the book back. A price update from another writer
won't put a deleted book back on sale.

## Querying Rows

Use `Find` to match part of a title.

```go
for match, err := range books.Find(ctx, "title", "Time") {
    if err != nil {
        return err
    }
    title, _ := match.Get[string]("title")
    fmt.Println(title) // The Time Machine
}
```

Text matching is case-sensitive. Use `"The*"` for titles that start with
"The". The pattern `"The ?ime Machine"` matches any one character in place
of the question mark. To look up an exact price, pass a number instead,
as in `books.Find(ctx, "price", 7.50)`.

### Scanning a Table

To check how many books still need a price, you can walk the catalog with
`Each`. It skips deleted rows and visits the rest in no particular order.

```go
missing := 0
for row, err := range books.Each(ctx) {
    if err != nil {
        return err
    }
    if _, ok := row.Get[float64]("price"); !ok {
        missing++
    }
}
fmt.Println(missing)
```

`Each`, `Find`, `Cursor` and `Snapshot` read a consistent local view.
Loops run without holding table locks, so you can write while scanning.
Changes appear in subsequent scans. Use `row.Clone()` to keep a row
after the loop. Inside write callbacks,
work only with the supplied row.

## SQL

Import `github.com/kelindar/table/sql` as `tablesql` and pass the existing
store to `Open`. The returned `*sql.DB` sees local writes immediately.
For example, `_id` is the same ID returned by `book.ID()`, so you can
read the updated price without a round trip to S3.

```go
db := tablesql.Open(store)
defer db.Close()

var title string
var salePrice float64
err = db.QueryRowContext(ctx,
    "SELECT title, price FROM books WHERE _id = ?", book.ID(),
).Scan(&title, &salePrice)
if err != nil {
    return err
}
fmt.Printf("%s $%.2f\n", title, salePrice) // The Time Machine $7.50
```

Close the pool before closing the store. For SQL-only applications, a
blank import of the driver lets you call
`sql.Open("table", "s3://my-bucket/catalog")`.
In that case the pool owns the store.

To [query a pinned version](sql/README.md#querying-a-pinned-version), pass
the view returned by `Version` to `tablesql.OpenTable(view)`. The pool is
read-only and exposes just that table.

The driver supports `SELECT`, `INSERT`, `UPDATE` and `DELETE` on a single
table. Run one statement per call. Joins and transactions aren't supported.
See the [SQL guide](sql/README.md) for examples of bulk writes, window
functions, vector search and read-only connections.

## Vector Search

You can store embeddings alongside titles or in a separate table.
This example uses three-dimensional vectors so it runs without a model.

```go
descriptions, err := store.Open(ctx, "descriptions", table.Schema{
    "title":     "TEXT",
    "embedding": "VECTOR16(3)",
})
if err != nil {
    return err
}

_, added := descriptions.Insert(ctx, func(row *table.Row) error {
    if err := row.Set("title", "The Time Machine"); err != nil {
        return err
    }
    return row.Set("embedding", []float32{1, 0, 0})
})
if err := added.Wait(); err != nil {
    return err
}
```

`Find` scans the local table and returns matches in order of increasing
cosine distance. If you only want the closest book, stop at the first one.

```go
query := []float32{0.9, 0.1, 0}
for match, err := range descriptions.Find(ctx, "embedding", query) {
    if err != nil {
        return err
    }
    title, _ := match.Get[string]("title")
    fmt.Printf("%s (distance %.3f)\n", title, match.Distance)
    break
}
```

Choose the dimension to match your model. All four formats take and return
`[]float32` in Go. Storage uses [kelindar/floats](https://github.com/kelindar/floats).

| Column | Encoding | Bytes per 768 dimensions |
| --- | --- | ---: |
| `VECTOR32(n)` | IEEE FP32 | 3,072 |
| `VECTOR16(n)` | IEEE FP16 | 1,536 |
| `VECTOR8(n)` | GGML Q8_0 | 816 |
| `VECTOR4(n)` | GGML Q4_0 | 432 |

Use `VECTOR32` to preserve each finite float32 exactly. `VECTOR16` uses half the space.
Q8 and Q4 store one FP16 scale per 32 components. The last block is
zero-padded on disk. Reads and SQL functions see only the declared dimensions.
Cosine search scores packed rows directly and skips zero vectors.

To migrate older per-row `VECTOR8` or Base64 `VECTOR` columns, export the
decoded vectors with the previous release. After upgrading, insert them
into a new table using the format you want.

If your model implements [`Embedder`](store.go), pass
`table.WithEmbedder(model)` when opening the store. You can then search
with text, for example `descriptions.Find(ctx, "embedding", "time travel")`.
Use the same model that produced the stored vectors.

## Syncing Changes

The store uploads local writes and checks for changes from other writers
automatically.

| Operation | Default behavior | When to call it yourself |
| --- | --- | --- |
| `store.Flush(ctx)` | Uploads start after a 100 ms batching delay, sooner for full batches. | Send pending writes across all open tables and wait for S3. |
| `books.Refresh(ctx)` | Polling starts at 5 seconds and backs off to 5 minutes. | Pull other writers' changes into this table before reading. |

Use `table.WithFlushInterval` to tune batching. Upload retries can delay writes.
When a poll finds no new segments or checkpoint, the default interval doubles
up to 5 minutes, even if local reads and writes continue. A new segment from
another writer, a new checkpoint or an explicit refresh resets the delay.
Set a positive `table.WithRefreshInterval` for fixed polling. Busy tables can
skip polls, so the interval is no guarantee of freshness.

Compare two snapshots of `store.Stats()` to measure `Gets`, `Lists`, `Puts`
and `Deletes` across all tables. These count calls to the S3 client since the
store opened, including failed calls. The client can issue additional requests
for pagination, missing keys and retries.

To see the sale price immediately in another process, wait for
`sale.Wait()` to succeed in the writer, then call `books.Refresh(ctx)` in
the reader. If two writers change the same price, the latest timestamp
wins. The writer ID breaks ties.

`Flush` takes a separate snapshot of each table's queue. Writes accepted
after that snapshot may need another flush. A refresh only reads from S3.
If a price looks stale, check `books.Stats().LastRefresh` and
`books.Stats().RefreshError`.

### Checkpoints and Cleanup

The store checkpoints durable writes and deletes covered segments unless
a pinned version still needs them. Releasing a version locally schedules
cleanup on the next maintenance pass. Pinning leaves the checkpoint
threshold unchanged.

Hibernated tables check daily for abandoned objects without reloading
rows. Closing the store drains pending writes and attempts a final cleanup.
Check `books.Stats().CompactionError` for failures.

Uploads, background refreshes and checkpoints have separate deadlines.
After a timeout the store allows more time on the next attempt. It reserves
one upload worker for new batches during extended retries and one maintenance
worker for ordinary polls during checkpoints or extended refresh retries.

## Column Storage

The table groups rows into immutable blocks. The built-in `_row` column
holds scalars, including booleans and JSON. You can still use `_row` as a
field name. Blobs and vectors have separate packed binary columns.
Boolean `Find` queries intersect the true or false bitmap with visible rows.
Missing fields match neither value. The table rebuilds these indexes from
the stored values when loading a checkpoint. Recent edits participate in
queries immediately, before the next block fills.

Vector search scores the packed column directly and checks recent edits
in the same scan. It remains an exact scan over the stored vectors.
Versions reuse unchanged checkpoint shards. Changing one field can
rewrite its shard at compaction.

Small or oversized checkpoint shards use row encoding. The storage format
is experimental. This release cannot open earlier column checkpoints,
including pinned versions that reference them. Use a fresh prefix when
switching from the earlier column format.

## Versioning

Pin a catalog before changing prices. Save the returned number to reopen
the same catalog from any store using this prefix, even after a restart.

```go
v, err := books.Pin(ctx)
if err != nil {
    return err
}
old, err := books.Version(ctx, v)
if err != nil {
    return err
}
count, err := old.Count(ctx)
if err != nil {
    return err
}
fmt.Println("Books in version", v, count)
return books.Unpin(ctx, v)
```

`Pin` flushes this table's pending writes. It captures the durable checkpoint
and the additional segments visible to its listing, including previously
acknowledged writes under the usual field and deletion rules. Concurrent
uploads may be included. Writers publish pins and checkpoints through the
same conditional write. Calls back off on conflicts and can return an error
under sustained contention. Set a context deadline to bound the wait.
Version numbers start at 1 per table and are never reused. If the response
is lost after publication, a retry can create another version.

Only `Pin` creates a version. Uploads, receipt waits, flushes and checkpoints
do not. Tables that never use versioning need no version index.

`Version` loads a read-only table into memory. Reads, scans and vector
searches stay on that version. Writes and `Refresh` return `table.ErrReadOnly`.
A version shares immutable objects with the live table and other versions
until you call `Unpin`. Cleanup can then reclaim unshared objects. New opens
of a released version return `table.ErrNotFound`. Existing views keep working.

A store tracks up to eight recently opened versions. Reopening a view
checks the root in S3 so that a release from another writer takes effect.
Concurrent opens can share a check that begins after they arrive. Sequential
opens use a HEAD request to check the root ETag. An unchanged root needs no
GET. S3 still bills the HEAD request. Keep an open view for repeated reads
without any validation requests.
If the view is still in memory and the table's release counter hasn't
changed, the store reuses the rows and any ordered index. These are weak
references. The garbage collector can reclaim a view after the last caller
lets it go.

Pins on the same checkpoint can share a segment list within an index
page. Each pin records how far to read in that list. New pins reuse older
pages. When a list grows large, later pages link to the shared portion
and record only new segments. Releasing a pin rewrites at most one older
page. Cleanup can run even if the releasing table has gone idle.

There is no automatic expiry. Storage grows with the number of pins and
the distinct segments and checkpoint shards they keep alive. Each pin
lists the table's segments, including those held by older versions. Each
pin or release also updates the page directory. Keeping more history can
therefore increase request counts and bytes transferred per operation.
Call `Unpin` when you no longer need to reopen a version.

If S3 bucket versioning is enabled, configure a lifecycle rule for
noncurrent objects. S3 can keep those even after the table deletes them.

## Storage upgrades

Before upgrading from v0.6.2 or earlier, flush and stop all writers. Keep a
backup if you need to roll back. Older binaries cannot open upgraded tables.

The first `Store.Open` upgrades each table automatically and needs write
access. It checks the live checkpoint and retained version metadata once.
Versions keep their numbers, and the upgrade reuses the original segments
and data shards. A large pin history can make this first open slower.

If the process stops, reopen the table to retry. A conditional root update
publishes the new metadata together. The schema upgrade preserves the same
storage hash and can finish independently. Normal checkpoint cleanup can
reclaim abandoned uploads.

Only formats readable by v0.6.2 can be upgraded. Drain unscoped WALs with
the original writer and bucket first. The old single-scale VECTOR8 format
requires a separate conversion.

## Pending Writes and Recovery

If your context expires while you wait, an accepted upload continues.
Use a fresh context for `store.Flush(ctx)` before deciding whether to retry.
You can check the current backlog without waiting for it to drain.

```go
stats := books.Stats()
fmt.Printf("%d writes waiting for S3 (%d bytes)\n", stats.PendingWrites, stats.PendingBytes)
```

If the queue fills up, `receipt.Wait()` returns `table.ErrBackpressure`.
Wait for `store.Flush(ctx)` to succeed before retrying the rejected write.

By default, a crash can lose writes that haven't reached S3. Pass
`table.WithWAL(dir)` to `table.New` to save accepted writes in a local
write-ahead log. Give each writer its own directory and reuse it on
restart to recover pending writes. Recovery uses the S3 endpoint, bucket,
prefix and table name. Changing destinations leaves the original log in
place. Bucket roots written as `s3://bucket` and `s3://bucket/.` share a log.
When recovered writes exceed the pending queue, opening the table uploads
the queued batches before continuing replay. If a smaller batch or object
limit prevents recovery, restore the previous limits and reopen the store.

If you use the WAL, flush and close each writer on its original bucket
before upgrading. Older logs do not identify the bucket. If an older
log still contains records, open it with the previous release on the original
destination and drain it before retrying the upgrade.

## Testing

From the repository root, run `go test -run '^TestTableCrud$' .` to try the
[CRUD test](table_test.go) with a local mock S3 server.

Run `go run .` in [bench](bench) for a quick comparison with your previous
run. Use `go run . scale` for larger datasets, `go run . load` for mixed
traffic and `go run . cost` for storage and request counts.
Use `go run . list` to find benchmarks or `go run . all` to include
the Go benchmarks and SQLite comparisons.

[Go reference](https://pkg.go.dev/github.com/kelindar/table) · [Store options](store.go)

## License

[Apache License 2.0](LICENSE)
