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

Create a table once, then use `store.Open(ctx, "items")` on later runs:

```go
items, err := store.Create(ctx, "items", table.Schema{
    "name": table.TypeText,
})
if err != nil {
    return err
}
```

Insert a row with a generated ID. The callback validates and commits its edits
as one mutation:

```go
created, receipt, err := items.Insert(ctx, func(row *table.Row) error {
    return row.Set("name", "notebook")
})
if err != nil {
    return err
}
if err := receipt.Wait(ctx); err != nil {
    return err
}
```

Read it by ID:

```go
row, found, err := items.Read(ctx, created.ID())
if err != nil {
    return err
}
if found {
    name, _ := row.Get[string]("name")
    fmt.Println(name)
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

A table's schema is immutable. Fields support text, numbers, dates, and select
values. `Create` returns `ErrExists` for an existing table. An error from the
write callback rejects its edits. The callback's row is borrowed; keep the
returned row for committed values. Do not call table or store operations inside
the callback.

## Connection

`New` accepts `s3://bucket` or `s3://bucket/prefix`. The bucket must already exist.
Credential discovery runs synchronously and may contact AWS services.
Use `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_REGION`, or your AWS
profile. Temporary credentials can include `AWS_SESSION_TOKEN`. Set
`S3_ENDPOINT` for a compatible service such as MinIO.

For an already configured bucket, pass `Bucket`:

```go
store, err := table.New("s3://my-bucket/inventory", table.Bucket(bucket))
```

`Bucket` supplies the client and bucket directly; the URI still supplies the
object prefix. The store borrows this bucket and does not reconfigure it.

## Visibility and durability

An accepted write is immediately visible in its own store. `Receipt.Wait(ctx)`
waits for that mutation to reach S3. `Store.Sync(ctx)` waits for pending writes
across the store. A canceled wait does not undo or cancel an accepted mutation;
its upload continues in the background. A write that changes nothing returns a
nil receipt, whose `Wait` succeeds immediately.

Pass `WALDir(dir)` to sync accepted writes to a local write-ahead log before
returning. Reuse that directory after a restart to recover writes that had not
reached S3. Give each writer its own directory, scoped to one bucket and prefix.
The library rejects concurrent owners of a table's local log. With WAL disabled,
an abrupt process exit can lose writes whose receipts have not completed.

Active tables refresh every five seconds by default. `Table.Refresh(ctx)` merges
remote changes immediately; `Table.RefreshStatus()` reports the last refresh
time and error. Concurrent edits to different fields merge. Conflicts on the
same field use timestamp ordering with a writer ID tie-breaker. Reads use the
local view, so different stores may temporarily see different data. There are
no cross-row transactions.

`Store.Close(ctx)` drains accepted writes and releases local resources. If its
context expires, call it again to finish closing. Once closing starts, writes,
maintenance, `Create`, `Open`, and `Sync` return `ErrClosed`. `Read` and `Each`
can still use loaded tables; sleeping tables cannot reload. Table IDs, schemas,
refresh status, and owned row snapshots remain usable.

## Rows and scans

`Read` returns a row snapshot that can be retained after later writes or closing
the store. A missing or deleted row returns `found == false` without an error.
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
Cancellation or a failed load of a sleeping table yields one error with a zero
row, then ends the scan. A sleeping table yields `ErrClosed` after closing starts.
An early `break` ends the scan normally.
`Store` and `Table` support concurrent use; a `Row` does not.

## Limits and maintenance

Pass options to `New` to change these defaults. Later options override earlier
ones; numeric zero values use the defaults:

| Option | Default |
| --- | --- |
| `Bucket` | Construct from the URI and AWS credentials |
| `FlushInterval` | 10 ms |
| `RefreshInterval` | 5 s |
| `WALDir` | Disabled |
| `MaxBatchBytes` | 1 MiB |
| `MaxPendingWrites` / `MaxPendingBytes` | 4,096 writes / 64 MiB per table |
| `MaxStorePendingWrites` / `MaxStorePendingBytes` | 16,384 writes / 256 MiB per store |
| `MaxValueBytes` | 1 MiB per text or select value |
| `MaxObjectBytes` | 64 MiB per encoded object |

Full pending queues return `ErrBackpressure`; oversized values or objects return
`ErrTooLarge`. Decoded row sizes are bounded by the schema and value limit.
Negative option values are invalid.

Background maintenance checkpoints tables after 64 known segments and prunes
segments covered by a published checkpoint. Idle tables hibernate after 12
refresh intervals and reload on their next operation.

## Development

```sh
go test -race ./...
go vet ./...
cd bench
go test -race ./...
go vet ./...
go run .
```

The benchmark module uses `kelindar/s3/mock`. CI runs library tests on Linux and
Windows and checks the benchmark module on both platforms.

## License

Apache 2.0. See [LICENSE](LICENSE).
