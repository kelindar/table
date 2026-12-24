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

A plain table scan captures a snapshot of row references and releases
the read lock before returning. Each call to `Next` filters and decodes
only as many rows as needed. Check `rows.Err()` for evaluation errors
and close the rows early if you stop reading. A paused reader can retain
old payloads and uses memory proportional to the table's record count.
An unfiltered scan with a limit captures at most `LIMIT + OFFSET` rows.

ID lookups, ordered results, grouping, distinct results and writes with
`RETURNING` are buffered. For an ordinary ordered scan with `LIMIT`, the
driver keeps at most `LIMIT + OFFSET` candidates.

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

## Sorting results

`ORDER BY` compares keys from left to right before applying `LIMIT` and
`OFFSET`. Each key can have its own direction and NULL placement. By
default, ascending order puts NULLs first and descending order puts
them last. Use `NULLS FIRST` or `NULLS LAST` to override either default.

```sql
SELECT title, price FROM books
ORDER BY price DESC NULLS FIRST, title ASC NULLS LAST, _id LIMIT 10;
```

## Distinct values

```sql
SELECT DISTINCT title, price FROM books ORDER BY title LIMIT 20;
SELECT COUNT(DISTINCT title), MIN(price), MAX(price) FROM books;
```

`SELECT DISTINCT` removes duplicate result rows, including duplicate
`NULL` values. With `DISTINCT`, order by a selected column or alias.
Grouping keeps one accumulator per aggregate per group. Distinct
aggregates also keep a set of the unique values within each group.

## Changing the price

Updates and deletes require `WHERE`. Use `WHERE TRUE` to explicitly target
every row. Each assignment reads the original row. Other stores see the
changes on their next refresh.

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

## Bulk writes

Use `QueryContext` for any write with `RETURNING`. Inserts and updates
return the new values. Deletes return the previous values. Without
`RETURNING`, use `ExecContext` and `RowsAffected`.

```sql
INSERT INTO books (title, price) VALUES ('Dune', 9.50), ('Emma', 4.50)
RETURNING _id, title;

INSERT INTO books (title, price) SELECT title, price FROM incoming;

UPDATE books SET price = round(price * 0.9, 2)
WHERE price >= 10 RETURNING title, price;

DELETE FROM books WHERE _id IN (?, ?) RETURNING *;
```

`INSERT … SELECT` reads the complete source before inserting. Filtered
updates and deletes collect candidate IDs and check the predicate again
under the write lock for each row. The driver waits for durability in
batches of up to 128 receipts. Bulk writes can partially succeed. On
failure, earlier writes remain and the error includes the number of
confirmed writes if any. Check the table before retrying.

## Expressions

You can omit `FROM` for constant expressions and use aliases to qualify
columns in a single table. For example, given a JSON column named `doc`,

```sql
SELECT upper(trim(d.doc ->> 'title')) AS title,
       CAST(json_extract(d.doc, '$.prices[0]') AS REAL) AS price
FROM documents AS d
WHERE json_type(d.doc, '$.title') = 'text';

SELECT datetime('now'), date('2024-02-28', '+1 day'),
       strftime('%Y-%m', current_timestamp);
```

- Text functions include `length`, `upper`, `lower`, `substr`, `substring`,
  `replace`, `trim`, `ltrim` and `rtrim`. Numbers support `abs` and `round`.
- `json_valid`, `json_type`, `json_array_length`, `json_extract`, `->`
  and `->>` support simple field and array paths. `->` returns JSON bytes.
  `->>` and `json_extract` return scalar values or text for objects and
  arrays. Missing paths return NULL. Cast dynamic values to a common
  numeric type before using arithmetic or `SUM`.
- `date`, `time`, `datetime`, `unixepoch`, `julianday` and `strftime`
  use UTC. Inputs include ISO dates, RFC3339 timestamps and integer
  Unix seconds. Use `CURRENT_TIMESTAMP` for a statement-wide clock.
  `datetime` returns a Go `time.Time`.

## Plans and metadata

`db.PrepareContext` reuses the parsed statement and its access plan.
Simple projections reuse bound column readers. Prepared selects can
reuse compiled expressions with unchanged numeric or boolean parameters.
Each active stream has its own evaluation state.

```sql
EXPLAIN QUERY PLAN SELECT title FROM books WHERE _id IN (?, ?) AND price < ?;
EXPLAIN DELETE FROM books WHERE price < 0;
SELECT table_name FROM information_schema.tables;
SELECT column_name, data_type FROM information_schema.columns
WHERE table_name = 'books' ORDER BY ordinal_position;
```

`EXPLAIN` returns one text column named `plan` without executing the
statement. It describes the access strategy before schema or argument
validation. Equality and `IN` on `_id` use direct reads, including within
`AND`. Catalog queries read schemas without loading table rows. Use
`rows.ColumnTypes()` for result types. Dynamic expressions may have an
unknown type until a row is read.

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
