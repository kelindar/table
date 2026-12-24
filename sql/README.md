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

## Read-only access and query limits

Use a separate pool for an agent or reporting tool. It borrows the same store
as `Open`. Options are fixed for the lifetime of the pool.

```go
db := tablesql.OpenWithOptions(store, tablesql.Options{
    ReadOnly: true,
    MaxScannedRows: 100000,
    MaxBufferedRows: 5000,
    MaxResultRows: 1000,
    MaxResultBytes: 1 << 20,
})
defer db.Close()
```

Positive limits apply to `SELECT` and `EXPLAIN ANALYZE`. Exceeding one returns
an error, possibly through `rows.Err()` after some rows have been read.
Scans count candidate rows before filtering. A direct count reads the
visible row counter and scans zero rows. The buffer limit counts retained
sort candidates, groups or buffered rows. Result bytes count string and
binary lengths, four bytes per vector element and eight per other non-NULL
scalar. These are logical limits. They do not cap process memory, temporary
expression values, aggregate contents or the storage cache. Use context
deadlines as well. Keep `ReadOnly` enabled to prevent mutations, including
writes with `RETURNING`.

Use `errors.As(err, &sqlErr)` with `var sqlErr *tablesql.Error` to inspect
`Code`. The driver uses `syntax`, `parameter`, `column`, `read_only`, `limit`
and `execution`. Underlying errors remain available through `errors.Is`.
Go's own argument-count and Scan errors are reported by `database/sql`.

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

Use `?` for positional parameters. You can also write `:price`, `@price`
or `$price` and pass `sql.Named("price", 9.50)` once, even when the name
occurs multiple times. Each row gets a string ID, so we can ask for it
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

A plain scan reads a snapshot in batches of 64 row references and releases
the lock between batches. `Next` filters and decodes rows on demand.
Small unfiltered limits capture just the first `LIMIT + OFFSET` references.
Concurrent writes save the original version of each changed ID for each
active scan. A paused reader can therefore retain additional memory in
proportion to the number of changed IDs. Check `rows.Err()` for evaluation
errors and close the rows early if you stop reading.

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

Use `FILTER` to restrict the input of an individual aggregate. Positions in
`GROUP BY` and `ORDER BY` start at one.

```sql
SELECT lower(title) AS title_key,
       COUNT(*) FILTER (WHERE price < 10) AS cheap,
       GROUP_CONCAT(title, ', ') AS titles
FROM books GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 10;
```

`JSON_GROUP_ARRAY(value)` includes missing values as JSON nulls.
`JSON_GROUP_OBJECT(key, value)` accepts text keys and skips missing keys.
For these functions and `GROUP_CONCAT`, specify input order inside the
call when it matters. Ordered calls buffer their inputs per group.

```sql
SELECT JSON_GROUP_ARRAY(title ORDER BY price NULLS LAST, _id),
       GROUP_CONCAT(title, ', ' ORDER BY price DESC, _id)
FROM books;
```

`COUNT_IF(price < 10)` counts true values. `BOOL_AND` and `BOOL_OR`
ignore NULLs and return NULL without a non-NULL input.
`VARIANCE` and `STDDEV` compute population statistics in one pass.
The `VAR_POP` and `STDDEV_POP` aliases have the same behavior.
`VAR_SAMP` and `STDDEV_SAMP` require at least two values.
`MEDIAN(price)`, `PERCENTILE(price, 90)` and `PERCENTILE_CONT(price, 0.9)`
sort non-NULL samples and interpolate between adjacent values.
The percentile must be a literal or parameter in 0–100 or 0–1 respectively.

A grouped top-N query keeps one state per group and only the best
`LIMIT + OFFSET` sort candidates.

## Sorting results

`ORDER BY` compares keys from left to right before applying `LIMIT` and
`OFFSET`. Each key can have its own direction and NULL placement. By
default, ascending order puts NULLs first and descending order puts
them last. Use `NULLS FIRST` or `NULLS LAST` to override either default.

```sql
SELECT title, price FROM books
ORDER BY price DESC NULLS FIRST, title ASC NULLS LAST, _id LIMIT 10;
```

For keyset pagination, bind the last price and ID from the previous page.
Use a unique final key to break ties. Row comparisons stop at the first
difference. A NULL encountered before that difference makes the ordering
unknown. The predicate still scans the table.

```sql
SELECT title, price, _id FROM books
WHERE (price, _id) > (?, ?) ORDER BY price, _id LIMIT 20;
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

UPDATE books SET price = price + 1
WHERE price < 5 ORDER BY price, _id LIMIT 10 RETURNING title;

DELETE FROM books WHERE price = 0 ORDER BY _id LIMIT 100;
```

`INSERT … SELECT` reads the complete source before inserting. Filtered
updates and deletes collect candidate IDs and check the predicate again
under the write lock for each row. The driver waits for durability in
batches of up to 128 receipts. Bulk writes can partially succeed. On
failure, earlier writes remain and the error includes the number of
confirmed writes if any. Check the table before retrying.

For bounded updates and deletes, place `ORDER BY`, `LIMIT` and `OFFSET`
before `RETURNING`. Ordering requires a limit. The limit selects candidates
before the write-time predicate check, so concurrent edits can reduce
the number of affected rows.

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

- Both `CASE title WHEN 'Emma' THEN 1 ELSE 0 END` and searched `CASE WHEN`
  are supported, along with `IFNULL`, `NULLIF` and `COALESCE`.
- `LIKE` is case sensitive. Use `ILIKE` for case-insensitive patterns,
  `LIKE '50!%' ESCAPE '!'` for a literal percent sign and `COLLATE NOCASE`
  for case-insensitive text comparisons or ordering.
- `MATCH` searches for a case-sensitive substring. With `*` or `?` it
  matches the entire string. `GLOB` also supports ranges like `[a-z]`.
  `REGEXP` uses Go regular expressions. Bind a pattern or supply a literal.
- `IS` and `IS NOT DISTINCT FROM` compare NULLs as equal. `IS NOT` and
  `IS DISTINCT FROM` invert that result. `IN` accepts expressions.
  Integer and real comparisons preserve large integer precision.
  Division returns a real value, including for two integer operands.
- Text functions include `length`, `upper`, `lower`, `substr`, `substring`,
  `replace`, `trim`, `ltrim` and `rtrim`. Numbers support `abs`, `round`, `floor`,
  `ceil`, `sqrt`, `power`, `exp`, `ln`, `log10` and `log` (base 10 or
  `log(base, value)`).
- `json_valid`, `json_type`, `json_array_length`, `json_extract`, `->`
  and `->>` support simple field and array paths. `->` returns JSON bytes.
  `->>` and `json_extract` return scalar values or text for objects and
  arrays. Missing paths return NULL. Numeric JSON values support arithmetic
  directly. Cast dynamic values to a numeric type before using `SUM`.
- `date`, `time`, `datetime`, `unixepoch`, `julianday` and `strftime`
  use UTC. Inputs include ISO dates, RFC3339 timestamps and integer
  Unix seconds. Use `CURRENT_TIMESTAMP` for a statement-wide clock.
  `datetime` returns a Go `time.Time`.

Build and update JSON documents with `json_array`, `json_object`,
`json_set`, `json_remove` and `json_patch`. Paths support simple object
fields and zero-based array indexes. Use `[#]` to append. Patch uses JSON
merge patch semantics, so a null object member removes its key.

```sql
UPDATE documents SET doc = json_set(doc, '$.state', 'ready')
WHERE _id = ? RETURNING doc;

SELECT json_object('title', title, 'price', price) FROM books;
```

## Plans and metadata

`db.PrepareContext` reuses the parsed statement and its access plan.
Simple projections reuse bound column readers. Prepared queries and writes
reuse compiled expressions with numeric and boolean slots. A type change,
a literal-only operation such as an IN list or a text parameter can require
rebinding. Each active stream has its own evaluation state.

```sql
EXPLAIN QUERY PLAN SELECT title FROM books WHERE _id IN (?, ?) AND price < ?;
EXPLAIN DELETE FROM books WHERE price < 0;
EXPLAIN ANALYZE SELECT title FROM books WHERE price > 0 ORDER BY price LIMIT 5;
SHOW FUNCTIONS;
SHOW TABLE STATUS;
SELECT table_name FROM information_schema.tables;
SELECT column_name, data_type FROM information_schema.columns
WHERE table_name = 'books' ORDER BY ordinal_position;
```

`EXPLAIN` returns one text column named `plan` without executing the
statement. It describes the access strategy before schema or argument
validation. `EXPLAIN ANALYZE` executes a SELECT and reports the plan,
scanned, matched and returned row counts, and elapsed nanoseconds for
the entire query. Writes are rejected. Equality and `IN` on `_id` use direct
reads, including unions and intersections of ID predicates.
`SHOW FUNCTIONS` lists scalar and aggregate calls. `SHOW TABLE STATUS`
opens each table and reports visible rows, cached records including
tombstones, and pending writes and bytes. Catalog queries read schemas
without loading table rows. Use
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

Use `dot_product(embedding, ?)`, `l2_distance(embedding, ?)` or
`cosine_similarity(embedding, ?)` with the same query format. The first
argument must be a vector column. `vector_dimensions`, `vector_norm` and
`vector_normalize` take just the column. Normalizing a zero vector returns
NULL. To boost a text match alongside semantic similarity, combine scores
in the query.

```sql
SELECT title, cosine_similarity(embedding, ?)
       + CASE WHEN title MATCH 'history' THEN 0.2 ELSE 0 END AS score
FROM books ORDER BY score DESC, _id LIMIT 5;
```
