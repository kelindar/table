# table

`table` lets several Go processes read and write tables in the same S3 bucket.
Each process reads from a local copy, uploads its changes to S3, and periodically
picks up changes from other writers.

## Getting started

You'll need Go 1.27 or later and an existing S3 bucket.

```sh
go get github.com/kelindar/table
```

To try it without AWS credentials, run `go test -run Example .` from this
repository. The [example](doc_test.go) uses a mock bucket.

For S3, configure your AWS profile or set `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, and `AWS_REGION`. For MinIO or another S3-compatible
service, set `S3_ENDPOINT` too.

Replace `my-bucket` below with your bucket name. Each run adds a notebook to
the inventory, waits for S3 to save it, then reads it back by ID.

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/kelindar/table"
)

func main() {
    ctx := context.Background()
    store, err := table.New("s3://my-bucket/inventory")
    if err != nil {
        log.Fatal(err)
    }
    defer store.Close(ctx)

    if err := addItem(ctx, store); err != nil {
        log.Print(err)
    }
}

func addItem(ctx context.Context, store *table.Store) error {
    items, err := store.Open(ctx, "items", table.Schema{"name": "TEXT"})
    if err != nil {
        return err
    }

    created, receipt := items.Insert(ctx, func(row *table.Row) error {
        return row.Set("name", "notebook")
    })
    if err := receipt.Wait(); err != nil {
        return err
    }

    row, err := items.Read(ctx, created.ID())
    if err != nil {
        return err
    }
    name, _ := row.Get[string]("name")
    fmt.Println(name) // notebook
    return nil
}
```

`Open` creates the table if it's missing. Once created, the schema is fixed.
Pass the same schema on later calls, or use `store.Open(ctx, "items", nil)`
to open an existing table without repeating its schema.

Columns can hold `TEXT`, `INTEGER`, `REAL`, `BOOLEAN`, `DATETIME`, `BLOB`, `JSON`,
or fixed-length vectors. You can also put checks in the schema, such as
`"price": "REAL >= 0"`.

## Finding rows

Use `Each(ctx)` to scan all rows or `Find` to search one column. This loop
prints the IDs of items whose names start with `note`.

```go
for match, err := range items.Find(ctx, "name", "note*") {
    if err != nil {
        return err
    }
    fmt.Println(match.ID())
}
```

Text searches are case-sensitive. Plain text matches a substring. Patterns
with `*` or `?` match the whole value. For `VECTOR8(n)`, `VECTOR16(n)`, or
`VECTOR32(n)`, pass a nonzero `[]float32` of length `n` to get the closest
matches first by cosine distance.

`Each` and scalar `Find` hold a read lock during the loop. Call `Clone()` to
keep a row. Avoid calling table or store methods inside these loops or inside
`Insert` and `Write` callbacks.

## Using SQL

Import `github.com/kelindar/table/sql` as `tablesql` to query the same local
data through Go's `database/sql`. Close the pool before closing the store.

```go
db := tablesql.Open(store)
defer db.Close()

var itemName string
if err := db.QueryRowContext(ctx,
    "SELECT name FROM items WHERE _id = ?", created.ID(),
).Scan(&itemName); err != nil {
    return err
}
fmt.Println(itemName)
```

Queries run on one table at a time. Updates and deletes require an exact
`_id`. The driver doesn't support joins, grouping, or transactions.

## When writes become visible

An accepted write is visible locally right away. Check `receipt.Wait()` to
catch rejected writes and confirm that S3 saved the change. If the context
expires after acceptance, the upload continues. Use `store.Sync(ctx)` with a
fresh context to wait for pending writes.

Other stores using the same bucket and prefix refresh active tables every
five seconds by default. Call `items.Refresh(ctx)` to pick up changes sooner.
Concurrent edits to different fields merge. For the same field, the latest
timestamp wins, with the writer ID breaking ties.

To recover pending writes after a crash, pass `table.WithWAL(dir)` to
`table.New`. Give each writer its own directory and reuse it on restart.

[Go reference](https://pkg.go.dev/github.com/kelindar/table) · [Store options](options.go) · [Apache 2.0 license](LICENSE)
