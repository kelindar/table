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

## Querying a pinned version

Pass the view returned by `Version` to `OpenTable`. The pool exposes only
that table, under its original name. For a table named `books` you can
page through a stable result using the last price and ID as a cursor.

```go
view, err := books.Version(ctx, version)
if err != nil {
    return err
}
db := tablesql.OpenTable(view)
defer db.Close()

rows, err := db.QueryContext(ctx, `
    SELECT price, _id, title FROM books
    WHERE (price, _id) > (?, ?)
    ORDER BY price, _id LIMIT 20`, lastPrice, lastID)
if err != nil {
    return err
}
defer rows.Close()
```

The pool rejects writes. Closing it leaves the pin in place. Unpinning
prevents new opens while existing views keep their data. Passing a live
table also gives you a read-only pool, but subsequent queries see live changes.

## Read-only access and query limits

Use a separate pool for an agent or reporting tool. It borrows the same store
as `Open`. Options are fixed for the lifetime of the pool.

```go
db := tablesql.OpenWithOptions(store, tablesql.Options{
    ReadOnly: true,
    MaxScannedRows: 100000,
    MaxBufferedRows: 5000,
    MaxBufferedBytes: 8 << 20,
    MaxGroups: 1000,
    MaxResultRows: 1000,
    MaxResultBytes: 1 << 20,
})
defer db.Close()
```

`MaxStatementBytes` limits the SQL text before parsing. `MaxExpressionDepth`
checks nesting after parsing. On writable pools, set `MaxAffectedRows` and
`MaxReturningRows` to bound write candidates before mutation. A direct ID
list can count IDs that no longer exist.

Positive scan and result limits apply to `SELECT`, `EXPLAIN ANALYZE` and `SHOW STATS FROM`. Exceeding one returns
an error, possibly through `rows.Err()` after some rows have been read.
Scans count candidate rows before filtering. A direct count reads the
visible row counter and scans zero rows. The buffer limit counts retained
sort candidates, groups or buffered rows. Result bytes count string and
binary lengths, four bytes per vector element and eight per other non-NULL
scalar. `MaxGroups` bounds group and distinct-key counts. `MaxBufferedBytes`
tracks logical storage for retained sort candidates, keys, group states,
distinct entries, ordered inputs, percentile samples and buffered output.
Estimates use fixed charges for internal records and lengths for variable
data. They exclude allocator overhead, spare capacity, temporary expression
values, shared storage payloads and the storage cache. Use context
deadlines as well. Keep `ReadOnly` enabled to prevent mutations, including
writes with `RETURNING`.

Use `errors.As(err, &sqlErr)` with `var sqlErr *tablesql.Error` to inspect
`Code`. The driver uses `syntax`, `parameter`, `column`, `read_only`, `limit`
and `execution`. Underlying errors remain available through `errors.Is`.
The one-based `Line` and `Column` identify parser and column errors when
available. Zero means unknown. Positions refer to the parsed SQL, so
extensions that rewrite text can shift them. Go's own argument-count and Scan errors are reported by `database/sql`.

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
A NULL separator in `GROUP_CONCAT` joins values without a delimiter.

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

`TOTAL` is a real-valued sum that returns zero for empty input.
`STRING_AGG` aliases `GROUP_CONCAT`. `ANY_VALUE` picks the first non-NULL
input in scan order. `MODE` returns a most frequent non-NULL value.
`PERCENTILE_DISC(value, fraction)` takes the lower adjacent sample.
Percentiles over a common input without separate filters share a sort.

```sql
SELECT arg_min(title, price) AS cheapest,
       arg_max(title, price) AS priciest,
       percentile_disc(price, 0.9) AS p90
FROM books;
```

`ARG_MIN(value, key)` and `ARG_MAX(value, key)` skip missing pairs. Ties
depend on scan order. `CORR(x, y)`, `COVAR_POP(x, y)`, `COVAR_SAMP(x, y)`
and `WEIGHTED_AVG(value, weight)` likewise use complete pairs. Undefined
results such as zero total weight return NULL.

## Query stages and windows

Each SELECT reads at most one source. Use a nonrecursive CTE or a derived
table to feed one stage into another. CTEs can refer to earlier definitions.
Uncorrelated scalar subqueries return the first row or NULL for empty input.
Subqueries also work with `IN` and `EXISTS`. Combine rows with `VALUES`,
`UNION`, `UNION ALL`, `INTERSECT` or `EXCEPT`.

```sql
WITH priced AS (SELECT title, price FROM books WHERE price IS NOT NULL)
SELECT title, price, rank() OVER (ORDER BY price) AS r
FROM priced
QUALIFY r <= 3
ORDER BY price, title;
```

The top-level `QUALIFY` filters window results before final ordering and
pagination. Use named or inline windows with `row_number`, `rank`,
`dense_rank`, `lag`, `lead`, `first_value`, `last_value` or aggregates.
With ordering, the default frame includes all peers of the current row.
For an explicit frame use `ROWS`, for example
`sum(price) OVER (ORDER BY title, _id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)`.
Explicit `RANGE`, `GROUPS` and `EXCLUDE` are unsupported. These queries
materialize intermediate rows. Moving frames may rescan their contents.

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
unknown.

```sql
SELECT title, price, _id FROM books
WHERE (price, _id) > (?, ?) ORDER BY price, _id LIMIT 20;
```

### Ordered range scans

For an `INTEGER` or `TEXT` column, the driver can seek directly to a
range boundary and stop at the end of the range or the page limit.

```sql
SELECT * FROM results ORDER BY ordinal DESC, _id DESC LIMIT 20;

SELECT * FROM results
WHERE (ordinal, _id) < (?, ?)
ORDER BY ordinal DESC, _id DESC LIMIT 20;

SELECT payload FROM dataset
WHERE position >= ? AND position < ?
ORDER BY position;
```

A pinned view builds an in-memory index on the first eligible query.
A live table waits for a second request on the same ordering column.
A write between requests preserves that hint, so alternating writes and
reads can still build the index. Each
snapshot keeps up to two orderings, evicting the least recently used.
After a write, the next query matching the most recent ordering
merges up to 128 changed row IDs with the sorted snapshot. Larger batches
and block replacements reset the index. Open cursors keep their original rows.

An ordered query can use the index without a `WHERE` clause or a `LIMIT`. Missing keys follow the requested `NULLS FIRST` or
`NULLS LAST` ordering.

Building the index takes O(n log n) time. The key array uses 16 bytes
per integer row or 24 bytes per text row on 64-bit platforms, plus any
text that needs copying. The index adds no S3 objects or writes.

Use direct column comparisons with matching parameter types. For a tuple
cursor, sort both keys in the same direction. Other predicates, custom
collations, grouped queries and queries with resource limits use the
regular execution path.

A single equality on another INTEGER or TEXT column can select a sorted
partition. For example, `WHERE team = ? AND ordinal >= ? ORDER BY ordinal`
uses one index for all teams. EXPLAIN ANALYZE reports both columns when
the query uses this index. A contiguous range applies OFFSET by slicing
the index. With pending edits, OFFSET counts the rows after the merge.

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
under the write lock for each row. Uncorrelated subqueries in the
predicate run once before candidate selection. Their results stay fixed
during the per-row checks. The driver waits for durability in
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

Additional expressions include

- Bitwise `&`, `|`, `~`, `<<` and `>>` for integers, empty `IN ()` lists
  and tuple membership such as `(price, title) IN ((9, 'A'), (12, 'B'))`.
- Lazy `IF` and `IIF` use a boolean condition. `TRY_CAST(value AS type)`
  returns NULL on conversion failure. Errors evaluating the input propagate.
- `instr`, `concat`, `concat_ws`, `left`, `right`, `repeat`, `reverse`,
  `lpad`, `rpad` and `split_part`. Text positions are one-based Unicode
  character positions. Negative part indexes count from the end.
  Repetition and added padding are bounded to 16 MiB per call.
- `hex`, `unhex`, `base64`, `unbase64` and `octet_length` for byte-oriented
  operations. Decoders produce blobs.
- `greatest`, `least`, `sign`, `mod`, `trunc`, `pi`, `sin`, `cos`, `tan`,
  `asin`, `acos`, `atan`, `atan2`, `degrees` and `radians`.
- `date_trunc(unit, date)`, `date_part(unit, date)`, `date_add(unit, date, n)`
  and `date_diff(unit, start, end)` use UTC year, month, day, hour, minute
  or second units. Differences count unit boundaries. Month and year
  addition use Go calendar normalization. `timediff(end, start)` returns
  a signed calendar interval with millisecond precision.
- `json_keys(doc)`, `json_exists(doc, path)` and `json_contains(doc, candidate)`.
  The candidate is JSON. Containment checks object subsets and array
  membership recursively. `json_insert` writes only missing paths and
  `json_replace` writes only existing paths.

## Plans and metadata

`db.PrepareContext` reuses the parsed statement and its access plan.
Simple projections reuse bound column readers. Prepared queries and writes
reuse compiled expressions with numeric, boolean and text slots. A type
change or a different specialized pattern or long IN list can require
rebinding. Grouped queries can reuse reducer plans with parameters in
WHERE and pagination. Each pool caches up to 32 statements of at most
4096 bytes each in insertion order. Each active execution has its own evaluation state.

```sql
EXPLAIN FORMAT JSON SELECT title FROM books WHERE _id = ?;
EXPLAIN VALIDATE UPDATE books SET price = ? WHERE _id = ?;
SELECT name, kind FROM information_schema.functions ORDER BY name;
EXPLAIN QUERY PLAN SELECT title FROM books WHERE _id IN (?, ?) AND price < ?;
EXPLAIN DELETE FROM books WHERE price < 0;
EXPLAIN ANALYZE SELECT title FROM books WHERE price > 0 ORDER BY price LIMIT 5;
EXPLAIN VALIDATE SELECT title FROM books WHERE price < ?;
EXPLAIN ANALYZE VERBOSE SELECT title, count(*) FROM books GROUP BY title;
SHOW CAPABILITIES;
SHOW FUNCTIONS;
SHOW FUNCTIONS FULL;
SHOW STATS FROM books;
SHOW TABLE STATUS;
SELECT table_name FROM information_schema.tables;
SELECT column_name, data_type FROM information_schema.columns
WHERE table_name = 'books' ORDER BY ordinal_position;
```

`EXPLAIN` returns one text column named `plan` without executing the
statement. `EXPLAIN FORMAT JSON` returns the plan as JSON. It describes the access strategy before schema or argument
validation. `EXPLAIN ANALYZE` executes a SELECT and reports the plan,
scanned, matched and returned row counts, and elapsed nanoseconds for
the entire query. Writes are rejected. Equality and `IN` on `_id` use direct
reads, including unions and intersections of ID predicates.
`EXPLAIN VALIDATE` binds SELECT, INSERT, UPDATE or DELETE and checks columns
without scanning data rows or calling a text embedder. Row-dependent
errors, type conversions and CHECK failures can still occur at execution. `EXPLAIN ANALYZE VERBOSE` also reports
group and sort counts, peak buffered rows, estimated peak buffered bytes,
result bytes and scan, grouping and sort times in nanoseconds. Grouping
work during the scan is included in scan time.

`SHOW CAPABILITIES` lists supported features and whether writes are enabled.
`SHOW FUNCTIONS` lists scalar, aggregate and window calls. Append `FULL` to include
signatures and return types. `SHOW STATS FROM books` scans the table to
compute per-column row, NULL and exact distinct non-NULL counts,
minimum and maximum values, and the mean for numeric columns. It retains
one key per distinct value per column, so set limits on large tables.

`SHOW TABLE STATUS`
opens each table and reports visible rows, cached records including
tombstones, and pending writes and bytes. Catalog queries read schemas
without loading table rows. Use
`rows.ColumnTypes()` for result types and nullability when known. Dynamic expressions may have an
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

## Development

See [SQL internals](../internal/sql/README.md) for the package layout,
function registration, benchmarks and SQLite differential tests.
