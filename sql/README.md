# SQL driver for Table

The `table` driver lets you use Go's `database/sql` with [S3-backed tables](../README.md).
Queries run against the store's local copy. You can insert a book with the
Go API and immediately look it up with SQL in the same store.

## Opening a connection

If you already have a store, import `github.com/kelindar/table/sql` as
`tablesql` and pass it to `Open`. Close the pool before closing the store.

```go
db := tablesql.Open(store)
defer db.Close()
```

If you're only using SQL, import `database/sql` and register the driver with
`import _ "github.com/kelindar/table/sql"`. In this case the pool creates
its own store and closes it when you call `db.Close()`.

```go
db, err := sql.Open("table", "s3://my-bucket/catalog")
if err != nil {
    return err
}
defer db.Close()
```

## Creating a table

Let's use the same catalog as the [Go example](../README.md). If `books`
already exists, the schema must match. Run `SHOW TABLES` to list your tables
or `SHOW CREATE TABLE books` to see the current definition.

```go
if _, err := db.ExecContext(ctx, `
    CREATE TABLE books (
        title TEXT,
        price REAL CHECK (price >= 0)
    )`); err != nil {
    return err
}
```

## Adding a book

Use `?` for parameters. Each row gets a string ID, so we can ask for it
back with `RETURNING _id` and use it later to change the price.

```go
var id string
if err := db.QueryRowContext(ctx, `
    INSERT INTO books (title, price) VALUES (?, ?) RETURNING _id`,
    "The Time Machine", 9.50,
).Scan(&id); err != nil {
    return err
}
```

## Finding books under $10

`QueryContext` buffers results before returning them. Use `LIMIT` if you
only want the first few matches.

```go
rows, err := db.QueryContext(ctx, `
    SELECT title, price FROM books
    WHERE price < ? AND title IS NOT NULL
    ORDER BY price LIMIT 10`, 10.0)
if err != nil {
    return err
}
defer rows.Close()

for rows.Next() {
    var title string
    var price float64
    if err := rows.Scan(&title, &price); err != nil {
        return err
    }
    fmt.Printf("%s costs $%.2f\n", title, price)
}
if err := rows.Err(); err != nil {
    return err
}
```

Missing fields read as SQL `NULL`. To leave a field unset, omit it from
the insert. Explicit `NULL` writes aren't supported.

## Summarizing books

Use `COUNT(*)` to count all matching books. `COUNT(price)` counts books
with a price. `SUM`, `AVG`, `MIN` and `MAX` also skip missing values and
return `NULL` when there are no values. Without `GROUP BY` an aggregate
query returns one row even when the filter matches no books.

```sql
SELECT price < 10 AS under_ten, COUNT(*) AS books,
       AVG(price) AS average_price, SUM(price) AS total
FROM books
WHERE price IS NOT NULL
GROUP BY under_ten
HAVING COUNT(*) >= 2
ORDER BY total DESC;
```

`WHERE` filters books before grouping. `HAVING` filters completed groups.
You can group by multiple columns or expressions. Each selected column
must be grouped or used in an aggregate. Missing keys form one group.
`ORDER BY` takes one expression and applies before `LIMIT` and `OFFSET`.

```sql
SELECT DISTINCT title, price FROM books ORDER BY title LIMIT 20;
SELECT COUNT(DISTINCT title), MIN(price), MAX(price) FROM books;
```

`SELECT DISTINCT` removes duplicate result rows, including duplicate
`NULL` values. With `DISTINCT`, order by a selected column or alias.
Grouping keeps one accumulator per aggregate per group. Distinct
aggregates also keep a set of the unique values within each group.

## Changing the price

Updates and deletes work on one row at a time and require an exact ID match.
Each write waits for S3. Other stores see the change on their next refresh.

```go
if _, err := db.ExecContext(ctx,
    "UPDATE books SET price = ? WHERE _id = ?", 7.50, id,
); err != nil {
    return err
}
```

To remove the book, use `DELETE FROM books WHERE _id = ?` with the same ID.
Run one statement per call. Queries cover a single table, with no joins
or transactions.

## Finding similar books

If your catalog has an `embedding` column, bind a nonzero `[]float32` of
the column's dimension. Smaller cosine distances mean closer matches.
The filter skips missing and zero vectors, which have no cosine distance.

```sql
SELECT title, cosine_distance(embedding, ?) AS distance
FROM books
WHERE cosine_distance(embedding, ?) IS NOT NULL
ORDER BY distance LIMIT 5
```

Pass the same vector for both parameters.
