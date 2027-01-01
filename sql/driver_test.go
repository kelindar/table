package sql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	tablesql "github.com/kelindar/table/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const showTables = "SHOW TABLES"

func database(t testing.TB, options ...table.Option) (*sql.DB, *table.Store) {
	t.Helper()
	server := mock.New("example", "us-east-1")
	t.Cleanup(server.Close)
	bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "example")
	store, err := table.New("s3://example/inventory", append(options, table.WithBucket(bucket))...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	db := tablesql.Open(store)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	return db, store
}

func execSQL(t *testing.T, db *sql.DB, query string, args ...any) sql.Result {
	t.Helper()
	result, err := db.Exec(query, args...)
	require.NoError(t, err, "executing %s", query)
	return result
}

func querySQL(t *testing.T, db *sql.DB, query string, args ...any) *sql.Rows {
	t.Helper()
	rows, err := db.Query(query, args...)
	require.NoError(t, err, "querying %s", query)
	return rows
}

func prepareSQL(t *testing.T, db *sql.DB, query string) *sql.Stmt {
	t.Helper()
	stmt, err := db.Prepare(query)
	require.NoError(t, err, "preparing %s", query)
	return stmt
}

func TestCatalog(t *testing.T) {
	db, store := database(t)
	ctx := t.Context()
	execSQL(t, db, "CREATE TABLE products (name TEXT, status TEXT CHECK (status IN ('active','it''s here')), embedding VECTOR8(2))")
	var name, ddl string
	require.NoError(t, db.QueryRow("SHOW TABLES;").Scan(&name))
	assert.Equal(t, "products", name)
	require.NoError(t, db.QueryRow("SHOW CREATE TABLE products").Scan(&name, &ddl))
	execSQL(t, db, ddl)
	rows := querySQL(t, db, "describe products")
	defer rows.Close()
	fields := map[string]string{}
	for rows.Next() {
		var field, typ string
		require.NoError(t, rows.Scan(&field, &typ))
		fields[field] = typ
	}
	assert.NoError(t, rows.Err())
	assert.Equal(t, map[string]string{"_id": "TEXT", "name": "TEXT", "status": "TEXT CHECK (status IN ('active','it''s here'))", "embedding": "VECTOR8(2)"}, fields)
	_, err := db.Exec("INSERT INTO products(status) VALUES ('unknown')")
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	assert.NoError(t, db.Close())
	_, err = store.Open(ctx, "products", nil)
	assert.NoError(t, err)
}

func TestQueries(t *testing.T) {
	db, _ := database(t)
	ctx := t.Context()
	execSQL(t, db, "CREATE TABLE products(name TEXT, status TEXT CHECK (status IN ('active','old')), price REAL CHECK (price >= 0), embedding VECTOR16(2), created DATETIME)")
	insert, err := db.PrepareContext(ctx, "INSERT INTO products(name,status,price,embedding,created) VALUES (?, 'active', ?, ?, ?) RETURNING _id")
	require.NoError(t, err)
	defer insert.Close()
	now := time.Now().UTC()
	var id string
	for i, name := range []string{"a", "b", "c"} {
		require.NoError(t, insert.QueryRowContext(ctx, name, i+1, []float32{1, float32(i)}, now).Scan(&id))
	}
	var name string
	var date time.Time
	var vector []byte
	require.NoError(t, db.QueryRow("SELECT name,created,embedding FROM products WHERE _id = ?", id).Scan(&name, &date, &vector))
	assert.Equal(t, "c", name)
	assert.Equal(t, now, date)
	assert.JSONEq(t, "[1,2]", string(vector))
	var distance float64
	require.NoError(t, db.QueryRow("SELECT name, cosine_distance(embedding, ?) AS distance FROM products WHERE status='active' AND price < ? ORDER BY distance LIMIT 1", []float32{0, 1}, 3).Scan(&name, &distance))
	assert.Equal(t, "b", name)
	assert.InDelta(t, 0.29289, distance, 0.0001)
	require.NoError(t, db.QueryRow("SELECT name FROM products ORDER BY price DESC LIMIT ? OFFSET ?", 1, 1).Scan(&name))
	assert.Equal(t, "b", name)
	result := execSQL(t, db, "UPDATE products SET status = ? WHERE _id = ?", "old", id)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	assert.EqualValues(t, 1, affected)
	var count int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM products WHERE status='active'").Scan(&count))
	assert.Equal(t, 2, count)
	execSQL(t, db, "DELETE FROM products WHERE _id = ?", id)
	assert.ErrorIs(t, db.QueryRow("SELECT name FROM products WHERE _id=?", id).Scan(&name), sql.ErrNoRows)
}

func TestErrors(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items(name TEXT)")
	_, err := db.Begin()
	assert.Error(t, err)
	for name, q := range map[string]string{
		"unfiltered delete":   "DELETE FROM items",
		"unfiltered update":   "UPDATE items SET name='x'",
		"missing argument":    "INSERT INTO items(name) VALUES (?)",
		"returning with exec": "INSERT INTO items(name) VALUES ('x') RETURNING _id",
		"multiple statements": "INSERT INTO items(name) VALUES ('x'); DELETE FROM items",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := db.Exec(q)
			assert.Error(t, err)
		})
	}
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items").Scan(&count))
	assert.Zero(t, count)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, db.QueryRowContext(ctx, showTables).Scan(&count), context.Canceled)
}

func TestRegisteredDriver(t *testing.T) {
	server := mock.New("example", "us-east-1")
	defer server.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("S3_ENDPOINT", server.URL())
	writer, err := sql.Open("table", "s3://example/shared")
	require.NoError(t, err)
	defer writer.Close()
	_, err = writer.Exec("CREATE TABLE things(name TEXT)")
	require.NoError(t, err)
	_, err = writer.Exec("INSERT INTO things(name) VALUES (?)", "blue")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	reader, err := sql.Open("table", "s3://example/shared")
	require.NoError(t, err)
	defer reader.Close()
	var name string
	require.NoError(t, reader.QueryRow(showTables).Scan(&name))
	assert.Equal(t, "things", name)
	require.NoError(t, reader.QueryRow("SELECT name FROM things").Scan(&name))
	assert.Equal(t, "blue", name)

	t.Run("standalone connection", func(t *testing.T) {
		conn, err := reader.Driver().Open("s3://example/shared")
		require.NoError(t, err)
		defer func() { assert.NoError(t, conn.Close()) }()
		query, err := conn.Prepare("SELECT name FROM things WHERE name=?")
		require.NoError(t, err)
		assert.Equal(t, 1, query.NumInput())
		assert.NoError(t, query.Close())
	})

	t.Run("cancel before connect", func(t *testing.T) {
		d, ok := reader.Driver().(driver.DriverContext)
		require.True(t, ok)
		c, err := d.OpenConnector("s3://example/shared")
		require.NoError(t, err)
		pool := sql.OpenDB(c)
		defer func() { assert.NoError(t, pool.Close()) }()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = c.Connect(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestConnectionErrors(t *testing.T) {
	db := tablesql.Open(nil)
	defer func() { assert.NoError(t, db.Close()) }()
	assert.ErrorContains(t, db.Ping(), "nil store")
	_, err := db.Driver().Open("invalid")
	assert.ErrorContains(t, err, "expected s3://")
}

type embedder struct{ calls int }

func (e *embedder) EmbedText(context.Context, string) ([]float32, error) {
	e.calls++
	return []float32{1, 0}, nil
}

func TestSemanticSearch(t *testing.T) {
	model := &embedder{}
	db, _ := database(t, table.WithEmbedder(model))
	execSQL(t, db, "CREATE TABLE docs(title TEXT, vec VECTOR16(2))")
	for _, title := range []string{"alpha", "beta"} {
		execSQL(t, db, "INSERT INTO docs(title,vec) VALUES (?,?)", title, []float32{1, 0})
	}
	execSQL(t, db, "INSERT INTO docs(title) VALUES ('empty')")
	var distance float64
	require.NoError(t, db.QueryRow("SELECT cosine_distance(vec, ?) AS d FROM docs WHERE vec IS NOT NULL ORDER BY d LIMIT 1", "example").Scan(&distance))
	assert.Zero(t, distance)
	assert.Equal(t, 1, model.calls)
	require.NoError(t, db.QueryRow("SELECT cosine_distance(vec,?) AS d FROM docs WHERE cosine_distance(vec,?)<0.5 ORDER BY d LIMIT 1", "same", "same").Scan(&distance))
	assert.Equal(t, 2, model.calls)
	var plan string
	require.NoError(t, db.QueryRow("EXPLAIN VALIDATE SELECT cosine_similarity(vec,?) FROM docs", "probe").Scan(&plan))
	assert.Equal(t, 2, model.calls)
	for i, fn := range []string{"cosine_similarity", "dot_product", "l2_distance"} {
		q := fmt.Sprintf("SELECT %s(vec,?) AS d FROM docs WHERE %s(vec,?) IS NOT NULL ORDER BY d LIMIT 1", fn, fn)
		require.NoError(t, db.QueryRow(q, "same", "same").Scan(&distance))
		assert.Equal(t, 3+i, model.calls)
	}
	var title string
	var vec []byte
	require.NoError(t, db.QueryRow("SELECT title,vec FROM docs WHERE vec IS NULL").Scan(&title, &vec))
	assert.Equal(t, "empty", title)
	assert.Nil(t, vec)
}

func TestScalarTypes(t *testing.T) {
	db, store := database(t)
	for _, old := range []string{"NUMBER", "DATE"} {
		_, err := db.Exec("CREATE TABLE oldtypes (v " + old + ")")
		assert.ErrorIs(t, err, table.ErrInvalidSchema)
	}
	execSQL(t, db, "CREATE TABLE facts (n INTEGER, active BOOLEAN, data BLOB, meta JSON, price REAL, created DATETIME)")
	now := time.Now().UTC()
	var id string
	raw := []byte{0, 255, 1}
	meta := []byte(`{"z":9223372036854775807,"a":true}`)
	require.NoError(t, db.QueryRow("INSERT INTO facts(n,active,data,meta,price,created) VALUES (?,?,?,?,?,?) RETURNING _id", int64(math.MaxInt64), true, raw, meta, 2, now).Scan(&id))
	raw[0] = 9
	var n int64
	var active bool
	var data, doc []byte
	var price float64
	var created time.Time
	require.NoError(t, db.QueryRow(`SELECT n,active,data,meta,price,created FROM facts
 WHERE n = 9223372036854775807 AND active = TRUE AND data = x'00ff01' AND meta = ? AND price = 2 AND created = ?`, meta, now).Scan(&n, &active, &data, &doc, &price, &created))
	assert.Equal(t, int64(math.MaxInt64), n)
	assert.True(t, active)
	assert.Equal(t, []byte{0, 255, 1}, data)
	assert.Equal(t, `{"a":true,"z":9223372036854775807}`, string(doc))
	assert.Equal(t, 2.0, price)
	assert.Equal(t, now, created)
	execSQL(t, db, "UPDATE facts SET n=-9223372036854775808, active=false, data=X'', meta='null' WHERE _id=?", id)
	require.NoError(t, db.QueryRow("SELECT n, active, data, meta FROM facts WHERE n=? AND active=? AND meta IS NOT NULL", int64(math.MinInt64), false).Scan(&n, &active, &data, &doc))
	assert.Equal(t, int64(math.MinInt64), n)
	assert.False(t, active)
	assert.NotNil(t, data)
	assert.Empty(t, data)
	assert.Equal(t, "null", string(doc))
	tbl, err := store.Open(t.Context(), "facts", nil)
	require.NoError(t, err)
	row, err := tbl.Read(t.Context(), id)
	require.NoError(t, err)
	got, ok := row.Get[int64]("n")
	assert.True(t, ok)
	assert.Equal(t, n, got)

	for _, q := range []string{"n) VALUES (9223372036854775808)", "n) VALUES (1.5)", "data) VALUES ('abc')", "meta) VALUES ('bad')", "meta) VALUES (NULL)", "active) VALUES (1)"} {
		_, err := db.Exec("INSERT INTO facts(" + q)
		assert.Error(t, err, q)
	}
}

func TestBufferedValues(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE facts(n INTEGER, active BOOLEAN, data BLOB, meta JSON, vec VECTOR16(2))")
	for i := range 3 {
		execSQL(t, db, "INSERT INTO facts(n,active,data,meta,vec) VALUES(?,?,?,?,?)", int64(1<<53)+int64(i), i != 0, []byte{byte(i)}, []byte(`[1,2]`), []float32{float32(i), 1})
	}
	execSQL(t, db, "INSERT INTO facts(n) VALUES (0)")
	var total int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM facts WHERE meta IS NULL").Scan(&total))
	assert.Equal(t, 1, total)
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM facts WHERE active").Scan(&total))
	assert.Equal(t, 2, total)
	rows := querySQL(t, db, "SELECT data,vec FROM facts WHERE n>0 ORDER BY n DESC LIMIT 3")
	defer rows.Close()
	for i := 2; i >= 0; i-- {
		require.True(t, rows.Next())
		var data, vec []byte
		require.NoError(t, rows.Scan(&data, &vec))
		assert.Equal(t, []byte{byte(i)}, data)
		assert.Equal(t, fmt.Sprintf("[%d,1]", i), string(vec))
	}
	assert.False(t, rows.Next())
	assert.NoError(t, rows.Err())
}

func TestColumnChecks(t *testing.T) {
	db, store := database(t)
	execSQL(t, db, `CREATE TABLE items (name TEXT CHECK (length(name) BETWEEN 1 AND 4), qty INTEGER CHECK (qty >= -2 AND qty < 5), ok BOOLEAN CHECK (ok = TRUE))`)
	var id string
	require.NoError(t, db.QueryRow("INSERT INTO items(name,qty,ok) VALUES ('café',1,true) RETURNING _id").Scan(&id))
	_, err := db.Exec("UPDATE items SET qty = 5 WHERE _id = ?", id)
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	var n int64
	require.NoError(t, db.QueryRow("SELECT qty FROM items WHERE ok").Scan(&n))
	assert.Equal(t, int64(1), n)
	_, err = store.Open(t.Context(), "items", table.Schema{"name": "TEXT CHECK (length(name) BETWEEN 1 AND 4)", "qty": "INTEGER CHECK (qty >= -2 AND qty < 5)", "ok": "BOOLEAN = TRUE"})
	assert.NoError(t, err)
}

func TestPackedSearch(t *testing.T) {
	db, store := database(t)
	ctx := t.Context()
	for _, width := range []int{4, 8, 16, 32} {
		name := fmt.Sprintf("items%d", width)
		tbl, err := store.Open(ctx, name, table.Schema{"name": "TEXT", "vec": fmt.Sprintf("VECTOR%d(33)", width)})
		require.NoError(t, err)
		query := make([]float32, 33)
		query[0], query[32] = 1, -1
		for _, label := range []string{"missing", "zero", "near", "far"} {
			v := make([]float32, 33)
			switch label {
			case "near":
				v[0] = 1
			case "far":
				v[32] = 1
			}
			_, receipt := tbl.Insert(ctx, func(r *table.Row) error {
				if err := r.Set("name", label); err != nil || label == "missing" {
					return err
				}
				return r.Set("vec", v)
			})
			require.NoError(t, receipt.Wait())
		}
		var distances []float64
		for m, err := range tbl.Find(ctx, "vec", query) {
			require.NoError(t, err)
			distances = append(distances, m.Distance)
		}
		require.InDeltaSlice(t, []float64{1 - math.Sqrt(0.5), 1 + math.Sqrt(0.5)}, distances, 1e-6)
		rows := querySQL(t, db, "SELECT name, cosine_distance(vec, ?) AS d, vector_dimensions(vec) FROM "+name+" WHERE vec IS NOT NULL ORDER BY d", query)
		var labels []string
		var scores []float64
		for rows.Next() {
			var label string
			var score sql.NullFloat64
			var dims int
			require.NoError(t, rows.Scan(&label, &score, &dims))
			require.Equal(t, len(query), dims)
			labels = append(labels, label)
			if score.Valid {
				scores = append(scores, score.Float64)
			}
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, []string{"zero", "near", "far"}, labels)
		assert.Equal(t, distances, scores)
	}
}

func TestSQLExpressions(t *testing.T) {
	db, store := database(t)
	execSQL(t, db, `CREATE TABLE products (
 name TEXT CHECK (lower(name) = name), price REAL, qty INTEGER CHECK (qty % 2 = 0), active BOOLEAN, cost REAL, vec VECTOR16(2))`)
	_, err := db.Exec("INSERT INTO products (name,qty) VALUES ('Ada',2)")
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	_, err = db.Exec("INSERT INTO products (name,qty) VALUES ('ada',3)")
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	for i, name := range []string{"apple", "almond", "pear"} {
		execSQL(t, db, "INSERT INTO products(name,price,qty,active,cost,vec) VALUES(?,?,?,?,?,?)", name, 2.5+float64(i), 2*(i+1), true, 1, []float32{1, 0})
	}
	execSQL(t, db, "INSERT INTO products(name) VALUES('absent')")
	stmt := prepareSQL(t, db, `SELECT upper(name), price * qty + ? AS total, CASE WHEN qty >= ? THEN 'bulk' ELSE 'small' END
 FROM products WHERE active AND price > cost AND qty IN (?,?) AND price BETWEEN ? AND ? AND lower(name) LIKE ?
 ORDER BY total DESC LIMIT ?`)
	defer stmt.Close()
	for i := range 2 {
		var name, label string
		var total float64
		require.NoError(t, stmt.QueryRow(i, 4, 2, 4, 2, 5, "a%", 1).Scan(&name, &total, &label))
		assert.Equal(t, "ALMOND", name)
		assert.Equal(t, "bulk", label)
		assert.Equal(t, 14.0+float64(i), total)
	}
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM products WHERE NOT (price >= ?) OR qty NOT IN (2,4)", 3).Scan(&count))
	assert.Equal(t, 2, count)
	var value sql.NullFloat64
	var flag sql.NullBool
	var fallback string
	require.NoError(t, db.QueryRow("SELECT price*qty, NOT active, coalesce(upper(name),?) FROM products WHERE price IS NULL", "none").Scan(&value, &flag, &fallback))
	assert.False(t, value.Valid)
	assert.False(t, flag.Valid)
	assert.Equal(t, "ABSENT", fallback)
	var score float64
	require.NoError(t, db.QueryRow("SELECT 1 - cosine_distance(vec, ?) AS similarity FROM products WHERE qty >= 2 ORDER BY similarity DESC LIMIT 1", []float32{1, 0}).Scan(&score))
	assert.Equal(t, 1.0, score)
	var text string
	input := "a' OR TRUE --"
	require.NoError(t, db.QueryRow("SELECT lower(?) FROM products LIMIT 1", input).Scan(&text))
	assert.Equal(t, "a' or true --", text)
	var ddl string
	require.NoError(t, db.QueryRow("SHOW CREATE TABLE products").Scan(&text, &ddl))
	execSQL(t, db, ddl)
	tbl, err := store.Open(t.Context(), "products", nil)
	require.NoError(t, err)
	_, receipt := tbl.Insert(t.Context(), func(r *table.Row) error { return r.Set("qty", 5) })
	assert.ErrorIs(t, receipt.Wait(), table.ErrInvalidValue)
}

func TestExpressionErrors(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE facts (n INTEGER, name TEXT)")
	execSQL(t, db, "INSERT INTO facts (n,name) VALUES (?,'x')", int64(math.MaxInt64))
	for _, query := range []string{
		"SELECT n + 1 FROM facts", "SELECT n FROM facts WHERE n + 1 > 0", "SELECT n FROM facts ORDER BY n + 1",
		"SELECT lower(n) FROM facts", "SELECT n + name FROM facts", "SELECT unknown(name) FROM facts",
		"SELECT missing + 1 FROM facts", "SELECT n FROM facts WHERE name LIKE ?", "SELECT n FROM facts WHERE n IN (SELECT n,name FROM facts)",
	} {
		t.Run(query, func(t *testing.T) { var v any; err := db.QueryRow(query).Scan(&v); assert.Error(t, err, fmt.Sprint(v)) })
	}
}

func TestExpressionUpdate(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items (qty INTEGER CHECK (qty % 2 = 0), price REAL)")
	var id string
	require.NoError(t, db.QueryRow("INSERT INTO items(qty,price) VALUES (2, 1.5) RETURNING _id").Scan(&id))
	execSQL(t, db, "UPDATE items SET qty=qty+?, price=price*qty WHERE _id=?", 2, id)
	for _, q := range []string{"price=0,qty=qty+1", "qty=qty+9223372036854775807", "price=price/0"} {
		_, err := db.Exec("UPDATE items SET "+q+" WHERE _id=?", id)
		require.Error(t, err, q)
	}
	var qty int
	var price float64
	require.NoError(t, db.QueryRow("SELECT qty,price FROM items WHERE _id=?", id).Scan(&qty, &price))
	assert.Equal(t, 4, qty)
	assert.Equal(t, 3.0, price)
}

func TestAggregates(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE sales (dept TEXT, qty INTEGER, price REAL, active BOOLEAN)")
	check := func(query string, want [][]any, args ...any) {
		t.Helper()
		rows := querySQL(t, db, query, args...)
		defer rows.Close()
		cols, err := rows.Columns()
		require.NoError(t, err)
		var got [][]any
		for rows.Next() {
			row := make([]any, len(cols))
			dest := make([]any, len(cols))
			for i := range row {
				dest[i] = &row[i]
			}
			require.NoError(t, rows.Scan(dest...))
			got = append(got, row)
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, want, got, query)
	}
	check("SELECT count(*), count(qty),sum(qty),avg(qty),min(qty),max(qty) FROM sales", [][]any{{int64(0), int64(0), nil, nil, nil, nil}})
	check("SELECT dept, COUNT(*) FROM sales GROUP BY dept", nil)
	for _, values := range []string{"'a',2,3.5,true", "'a',2,1.5,false", "'b',5,1.0,true", "'b',1,2.0,true"} {
		execSQL(t, db, "INSERT INTO sales(dept,qty,price,active) VALUES ("+values+")")
	}
	for range 2 {
		execSQL(t, db, "INSERT INTO sales(active) VALUES (false)")
	}
	check("SELECT count(*),count(qty),sum(qty),avg(price),max(qty),min(price) FROM sales", [][]any{{int64(6), int64(4), int64(10), 2.0, int64(5), 1.0}})
	check("SELECT count(*),count(qty),count(distinct qty),sum(qty),sum(distinct qty),avg(qty),min(dept),max(price),min(active) FROM sales", [][]any{{int64(6), int64(4), int64(3), int64(10), int64(8), 2.5, "a", 3.5, false}})
	check("SELECT dept,COUNT(*),sum(qty),avg(price) FROM sales GROUP BY dept ORDER BY dept", [][]any{{nil, int64(2), nil, nil}, {"a", int64(2), int64(4), 2.5}, {"b", int64(2), int64(6), 1.5}})
	const filtered = "SELECT qty,COUNT(*) AS c FROM sales WHERE qty<>? GROUP BY qty ORDER BY c DESC,qty"
	check(filtered, [][]any{{int64(2), int64(2)}, {int64(1), int64(1)}, {int64(5), int64(1)}}, 0)
	check(filtered, [][]any{{int64(1), int64(1)}, {int64(5), int64(1)}}, 2)
	check("SELECT qty,COUNT(*),SUM(qty) FROM sales WHERE NOT active OR qty>? GROUP BY qty ORDER BY qty", [][]any{{nil, int64(2), nil}, {int64(2), int64(1), int64(2)}, {int64(5), int64(1), int64(5)}}, 2)
	check("SELECT dept,SUM(qty*price+?) AS revenue FROM sales WHERE qty>=? GROUP BY dept HAVING COUNT(*)>=? AND revenue>? ORDER BY revenue DESC LIMIT ? OFFSET ?", [][]any{{"b", 9.0}}, 1, 1, 2, 5, 1, 1)
	check("SELECT dept FROM sales GROUP BY dept HAVING sum(qty)>? ORDER BY max(price)", [][]any{{"b"}}, 4)
	check("SELECT active,dept,COUNT(*) FROM sales GROUP BY active,dept HAVING count(*)>1 ORDER BY dept", [][]any{{false, nil, int64(2)}, {true, "b", int64(2)}})
	check("SELECT upper(dept) AS team, sum(qty)+1 FROM sales GROUP BY team ORDER BY team", [][]any{{nil, nil}, {"A", int64(5)}, {"B", int64(7)}})
	check("SELECT COUNT(*) FROM sales HAVING COUNT(*)>6", nil)
	check("SELECT DISTINCT dept FROM sales ORDER BY dept LIMIT 1 OFFSET 1", [][]any{{"a"}})
	check("SELECT DISTINCT dept,active FROM sales WHERE dept='a' ORDER BY active", [][]any{{"a", false}, {"a", true}})
	check("SELECT active,dept,COUNT(*) AS n FROM sales GROUP BY active,dept ORDER BY n DESC,dept NULLS LAST,active DESC", [][]any{{true, "b", int64(2)}, {false, nil, int64(2)}, {true, "a", int64(1)}, {false, "a", int64(1)}})
	check("SELECT DISTINCT dept,active FROM sales ORDER BY dept DESC NULLS FIRST,active LIMIT 2 OFFSET 1", [][]any{{"b", true}, {"a", false}})
	check("SELECT dept FROM sales GROUP BY dept ORDER BY COUNT(*) DESC, SUM(qty) DESC NULLS FIRST", [][]any{{nil}, {"b"}, {"a"}})
	check("SELECT DISTINCT COUNT(*) FROM sales GROUP BY dept", [][]any{{int64(2)}})
	check("SELECT count(*),sum(qty) FROM sales WHERE qty > 100", [][]any{{int64(0), nil}})
	check("SELECT DISTINCT dept AS team FROM sales ORDER BY dept DESC LIMIT 1", [][]any{{"b"}})
	check("SELECT count(DISTINCT dept),count(DISTINCT qty),sum(qty*2),avg(DISTINCT qty) FROM sales", [][]any{{int64(2), int64(3), int64(20), 8.0 / 3}})
	check("SELECT active,count(DISTINCT qty) AS n FROM sales GROUP BY active ORDER BY n", [][]any{{false, int64(1)}, {true, int64(3)}})
	check("SELECT dept, SUM(qty * ?),SUM(qty * ?) FROM sales WHERE qty>? GROUP BY dept HAVING SUM(qty * ?) > ? ORDER BY dept", [][]any{{"b", int64(12), int64(18)}}, 2, 3, 0, 1, 4)
	check("SELECT COUNT(*) FROM sales GROUP BY dept ORDER BY COUNT(*) LIMIT 1 OFFSET 9223372036854775807", nil)
	check("SELECT MIN(qty),MAX(qty),COUNT(*) FROM sales WHERE _id=?", [][]any{{nil, nil, int64(0)}}, "missing")
	for _, q := range []string{
		"SELECT dept, SUM(qty) FROM sales", "SELECT qty FROM sales GROUP BY dept",
		"SELECT SUM(dept) FROM sales", "SELECT SUM(*) FROM sales", "SELECT MAX(SUM(qty)) FROM sales",
		"SELECT COUNT(qty,dept) FROM sales", "SELECT count(*) FROM sales HAVING 1",
		"SELECT DISTINCT dept FROM sales ORDER BY price", "SELECT qty FROM sales WHERE sum(price)>1",
		"SELECT COUNT(*) FROM sales GROUP BY avg(price)", "SELECT SUM(qty+9223372036854775807) FROM sales",
	} {
		rows, err := db.Query(q)
		if rows != nil {
			rows.Close()
		}
		assert.Error(t, err, q)
	}
}

func TestOrderBy(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE ranks (name TEXT, tier INTEGER, score REAL, vec VECTOR16(2))")
	for _, q := range []string{
		"(name,tier,score) VALUES ('a',1,1)",
		"(name,tier,score) VALUES ('b',1,3)",
		"(name,tier) VALUES ('c',1)",
		"(name,tier,score) VALUES ('d',2,5)",
		"(name,score) VALUES ('e',2)",
		"(name) VALUES ('f')",
		"(name,tier,score) VALUES ('g',1,3)",
	} {
		execSQL(t, db, "INSERT INTO ranks "+q)
	}
	for _, tc := range []struct{ order, want string }{
		{"tier,score DESC,name", "efbgacd"},
		{"tier ASC NULLS LAST,score DESC NULLS FIRST,name DESC", "cgbadfe"},
		{"tier DESC NULLS FIRST,score ASC NULLS LAST,name", "efdabgc"},
		{"tier DESC,score,name", "dcabgfe"},
		{"score DESC NULLS FIRST,name", "cfdbgea"},
		{"score NULLS LAST,name", "aebgdcf"},
		{"tier NULLS LAST,score DESC,name LIMIT 3 OFFSET 1", "gac"},
	} {
		t.Run(tc.order, func(t *testing.T) {
			rows := querySQL(t, db, "SELECT name FROM ranks ORDER BY "+tc.order)
			defer rows.Close()
			var got string
			for rows.Next() {
				var name string
				require.NoError(t, rows.Scan(&name))
				got += name
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, tc.want, got)
		})
	}
	stmt := prepareSQL(t, db, "SELECT name, tier * ? AS priority FROM ranks WHERE name != ? ORDER BY priority NULLS LAST, score * ? DESC, name LIMIT ? OFFSET ?")
	defer stmt.Close()
	for _, tc := range []struct {
		scale int
		want  string
	}{{1, "b"}, {-1, "a"}} {
		var name string
		var priority int64
		require.NoError(t, stmt.QueryRow(2, "c", tc.scale, 1, 0).Scan(&name, &priority))
		assert.Equal(t, tc.want, name)
		assert.Equal(t, int64(2), priority)
	}
	for _, q := range []string{"SELECT name FROM ranks ORDER BY tier, vec", "SELECT name FROM ranks ORDER BY tier, missing", "SELECT name FROM ranks ORDER BY tier, score NULLS MIDDLE", "SELECT DISTINCT name FROM ranks ORDER BY name,tier", "SELECT tier FROM ranks GROUP BY tier ORDER BY tier,score", "SELECT name FROM ranks ORDER BY tier, tier+9223372036854775807"} {
		rows, err := db.Query(q)
		if rows != nil {
			rows.Close()
		}
		assert.Error(t, err, q)
	}
}

func TestDateOrder(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE moments (stamp TEXT)")
	first := time.Date(1500, 1, 1, 0, 0, 0, 99, time.UTC)
	last := time.Date(2500, 1, 1, 0, 0, 0, 2, time.UTC)
	for _, d := range []time.Time{last, first, last.Add(-1), first} {
		execSQL(t, db, "INSERT INTO moments (stamp) VALUES (?)", d.Format(time.RFC3339Nano))
	}
	for _, q := range []string{
		"SELECT CAST(stamp AS DATETIME) AS d FROM moments ORDER BY d DESC LIMIT 1",
		"SELECT CAST(stamp AS DATETIME) AS d FROM moments ORDER BY d DESC, stamp LIMIT 1",
		"SELECT MAX(CAST(stamp AS DATETIME)) FROM moments",
	} {
		var got time.Time
		require.NoError(t, db.QueryRow(q).Scan(&got), q)
		assert.Equal(t, last, got, q)
	}
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(DISTINCT CAST(stamp AS DATETIME)) FROM moments").Scan(&count))
	assert.Equal(t, 3, count)
	zone := last.In(time.FixedZone("East", 7200))
	var got time.Time
	require.NoError(t, db.QueryRow("SELECT ? AS d ORDER BY d", zone).Scan(&got))
	assert.Equal(t, zone, got)
}

func TestOrderHeap(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE scores (n INTEGER)")
	for i := range 100 {
		execSQL(t, db, "INSERT INTO scores(n) VALUES (?)", i)
	}
	for _, limit := range []int{1, 10, 70, 100} {
		rows := querySQL(t, db, "SELECT n FROM scores ORDER BY n%3 DESC, n%5, n DESC LIMIT ? OFFSET 3", limit)
		var got []int
		for rows.Next() {
			var n int
			require.NoError(t, rows.Scan(&n))
			got = append(got, n)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		var want []int
		for a := 2; a >= 0; a-- {
			for b := 0; b < 5; b++ {
				for i := 99; i >= 0; i-- {
					if i%3 == a && i%5 == b {
						want = append(want, i)
					}
				}
			}
		}
		assert.Equal(t, want[3:min(100, limit+3)], got)
	}
}

func TestBulkWrites(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items (n INTEGER CHECK (n >= 0), label TEXT)")
	rows := querySQL(t, db, "INSERT INTO items(n,label) VALUES (?,upper(?)),(?,?),(?,?) RETURNING _id,n*2", 1, "a", 2, "b", 3, "c")
	var ids []string
	for rows.Next() {
		var id string
		var n int
		require.NoError(t, rows.Scan(&id, &n))
		ids = append(ids, id)
		assert.Equal(t, len(ids)*2, n)
	}
	require.NoError(t, rows.Err())
	require.Len(t, ids, 3)
	var n int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items AS i WHERE i.n >= ? AND i._id IN (?,?,?,NULL) AND i.n < ?", 1, ids[0], ids[0], ids[1], 3).Scan(&n))
	assert.Equal(t, 2, n)
	require.NoError(t, db.QueryRow("UPDATE items SET n=n+? WHERE _id=? AND n=? RETURNING n+?", 10, ids[0], 1, 1).Scan(&n))
	assert.Equal(t, 12, n)
	r := execSQL(t, db, "UPDATE items SET label=upper(label) WHERE n<10")
	count, err := r.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)
	require.NoError(t, db.QueryRow("DELETE FROM items WHERE label='B' RETURNING n").Scan(&n))
	assert.Equal(t, 2, n)
	r = execSQL(t, db, "INSERT INTO items(n,label) SELECT n+?,label FROM items WHERE n>?", 1, 0)
	count, err = r.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)
	_, err = db.Exec("INSERT INTO items(n) VALUES(4),(-1),(5)")
	require.ErrorIs(t, err, table.ErrInvalidValue)
	assert.ErrorContains(t, err, "confirmed rows: 1")
	r = execSQL(t, db, "DELETE FROM items WHERE TRUE")
	count, err = r.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(5), count)
}

func TestSQLFunctions(t *testing.T) {
	db, _ := database(t)
	var now time.Time
	var i int64
	var text string
	require.NoError(t, db.QueryRow("SELECT 1, current_timestamp, upper(?)", "hi").Scan(&i, &now, &text))
	assert.Equal(t, int64(1), i)
	assert.Equal(t, "HI", text)
	assert.WithinDuration(t, time.Now(), now, 5*time.Second)
	execSQL(t, db, "CREATE TABLE docs (doc JSON, stamp DATETIME)")
	execSQL(t, db, `INSERT INTO docs(doc,stamp) VALUES ('{"a":[{"n":42}]}',datetime(?,'unixepoch'))`, 0)
	require.NoError(t, db.QueryRow(`SELECT json_extract(d.doc,?),strftime('%Y',d.stamp) FROM docs d WHERE d.doc ->> '$.a[0].n' > ?`, "$.a[0].n", 10).Scan(&i, &text))
	assert.Equal(t, int64(42), i)
	assert.Equal(t, "1970", text)
}

func TestStreaming(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE readings (n INTEGER)")
	execSQL(t, db, "INSERT INTO readings(n) VALUES(1),(2),(3)")
	stmt := prepareSQL(t, db, "SELECT n+? FROM readings WHERE n*2>=?")
	defer stmt.Close()
	rows, err := stmt.Query(10, 4)
	require.NoError(t, err)
	defer rows.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err = db.ExecContext(ctx, "UPDATE readings SET n=n+10 WHERE TRUE")
	require.NoError(t, err)
	var n int
	require.NoError(t, stmt.QueryRow(1, 26).Scan(&n))
	assert.Equal(t, 14, n)
	var got []int
	for rows.Next() {
		require.NoError(t, rows.Scan(&n))
		got = append(got, n)
	}
	require.NoError(t, rows.Err())
	assert.ElementsMatch(t, []int{12, 13}, got)
	for _, add := range []int{1, 2, 2, 3} {
		require.NoError(t, stmt.QueryRow(add, 26).Scan(&n))
		assert.Equal(t, 13+add, n)
	}
	rows = querySQL(t, db, "SELECT n+9223372036854775807 FROM readings")
	assert.False(t, rows.Next())
	require.ErrorContains(t, rows.Err(), "overflow")
	rows, err = db.QueryContext(ctx, "SELECT r.* FROM readings AS r")
	require.NoError(t, err)
	cancel()
	assert.False(t, rows.Next())
	require.ErrorIs(t, rows.Err(), context.Canceled)
	require.NoError(t, rows.Close())
}

func TestJSONKeys(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE docs(doc JSON)")
	execSQL(t, db, `INSERT INTO docs(doc) VALUES ('{"v":0}'),('{"v":false}'),('{"v":""}'),('{}')`)
	for _, prefix := range []string{"SELECT", "SELECT DISTINCT"} {
		rows := querySQL(t, db, prefix+" json_extract(doc,'$.v') AS v FROM docs ORDER BY v NULLS LAST")
		var got []any
		for rows.Next() {
			var x any
			require.NoError(t, rows.Scan(&x))
			got = append(got, x)
		}
		require.NoError(t, rows.Err())
		assert.Equal(t, []any{int64(0), false, "", nil}, got)
	}
}

func TestColumnTypes(t *testing.T) {
	db, _ := database(t)
	stmt := prepareSQL(t, db, "SELECT table_name FROM information_schema.tables WHERE table_schema='main'")
	defer stmt.Close()
	var name string
	require.ErrorIs(t, stmt.QueryRow().Scan(&name), sql.ErrNoRows)
	execSQL(t, db, "CREATE TABLE books (price REAL, title TEXT)")
	require.NoError(t, stmt.QueryRow().Scan(&name))
	require.Equal(t, "books", name)
	t.Run("catalog star", func(t *testing.T) {
		rows := querySQL(t, db, "SELECT * FROM information_schema.columns WHERE ordinal_position=1")
		defer func() { assert.NoError(t, rows.Close()) }()
		names, err := rows.Columns()
		require.NoError(t, err)
		assert.Equal(t, []string{"column_name", "data_type", "is_nullable", "ordinal_position", "table_name", "table_schema"}, names)
		require.True(t, rows.Next())
		var column, typ, nullable, owner, schema string
		var ordinal int64
		require.NoError(t, rows.Scan(&column, &typ, &nullable, &ordinal, &owner, &schema))
		assert.Equal(t, []string{"_id", "TEXT", "NO", "books", "main"}, []string{column, typ, nullable, owner, schema})
		assert.Equal(t, int64(1), ordinal)
		assert.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.ErrorContains(t, db.QueryRow("SELECT missing FROM information_schema.tables").Scan(&column), "unknown catalog column")
	})
	rows := querySQL(t, db, "SELECT column_name,ordinal_position FROM information_schema.columns WHERE table_name=? ORDER BY ordinal_position DESC", "books")
	defer rows.Close()
	cols, err := rows.ColumnTypes()
	require.NoError(t, err)
	require.Len(t, cols, 2)
	assert.Equal(t, "TEXT", cols[0].DatabaseTypeName())
	assert.Equal(t, "INTEGER", cols[1].DatabaseTypeName())
	assert.Equal(t, "int64", cols[1].ScanType().String())
	var got []string
	for rows.Next() {
		var pos int
		require.NoError(t, rows.Scan(&name, &pos))
		got = append(got, name)
		assert.Equal(t, 4-len(got), pos)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []string{"title", "price", "_id"}, got)
	rows = querySQL(t, db, "SELECT price AS cost,title FROM books")
	defer rows.Close()
	cols, err = rows.ColumnTypes()
	require.NoError(t, err)
	require.Equal(t, "REAL", cols[0].DatabaseTypeName())
}

func TestStatementTime(t *testing.T) {
	db, _ := database(t)
	var a, b time.Time
	require.NoError(t, db.QueryRow("SELECT datetime('now'),CURRENT_TIMESTAMP").Scan(&a, &b))
	assert.Equal(t, a, b)
	assert.WithinDuration(t, time.Now(), a, 5*time.Second)
}

func TestStreamBindings(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items (name TEXT)")
	execSQL(t, db, "INSERT INTO items(name) VALUES ('one'),('two')")
	value := []byte("before")
	rows := querySQL(t, db, "SELECT ? FROM items LIMIT 1", value)
	defer rows.Close()
	clear(value)
	require.True(t, rows.Next())
	var got []byte
	require.NoError(t, rows.Scan(&got))
	assert.Equal(t, "before", string(got))
}

func TestBatchBoundary(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE batch_items(n INTEGER)")
	for _, query := range []string{
		"INSERT INTO batch_items(n) VALUES " + strings.Repeat("(1),", 128) + "(1)",
		"UPDATE batch_items SET n=n+1 WHERE TRUE",
		"DELETE FROM batch_items WHERE n=2",
	} {
		result := execSQL(t, db, query)
		count, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(129), count)
	}
}

func TestExtensions(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items (n INTEGER,name TEXT,doc JSON)")
	execSQL(t, db, "INSERT INTO items(n,name) VALUES(1,'Alpha'),(2,'Beta'),(3,'Gamma')")
	var n int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM items WHERE name ILIKE :pattern OR name ILIKE :pattern", sql.Named("pattern", "a%")).Scan(&n))
	assert.Equal(t, 1, n)
	require.NoError(t, db.QueryRow("SELECT count(*) FROM items WHERE name NOT ILIKE 'a%'").Scan(&n))
	assert.Equal(t, 2, n)
	require.NoError(t, db.QueryRow("UPDATE items SET n=n+:v WHERE TRUE ORDER BY n DESC LIMIT :max RETURNING n", sql.Named("max", 1), sql.Named("v", 10)).Scan(&n))
	assert.Equal(t, 13, n)
	res := execSQL(t, db, "DELETE FROM items WHERE TRUE ORDER BY n LIMIT ?", 1)
	affected, err := res.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(1), affected)
	var data []byte
	require.NoError(t, db.QueryRow("SELECT json_group_object(name,n) FROM items").Scan(&data))
	assert.JSONEq(t, `{"Beta":2,"Gamma":13}`, string(data))
	require.NoError(t, db.QueryRow("SELECT json_group_array(n) FROM items WHERE n<4").Scan(&data))
	assert.JSONEq(t, "[2]", string(data))
	require.NoError(t, db.QueryRow("UPDATE items SET doc=json_set('{}','$.n',n) WHERE n=2 RETURNING doc").Scan(&data))
	assert.JSONEq(t, `{"n":2}`, string(data))
	var f float64
	require.NoError(t, db.QueryRow("SELECT floor(1.5)+ceil(1.2)+sqrt(9)+power(2,3)+log(100)").Scan(&f))
	assert.Equal(t, 16.0, f)
	for _, q := range []string{"SELECT n FROM items ORDER BY 2", "SELECT n FROM items GROUP BY 0", "UPDATE items SET n=1 LIMIT 1", "DELETE FROM items LIMIT 1"} {
		assert.Error(t, db.QueryRow(q).Scan(&n), q)
	}
}

func TestInspection(t *testing.T) {
	db, store := database(t)
	execSQL(t, db, "CREATE TABLE items(n INTEGER)")
	execSQL(t, db, "INSERT INTO items(n) VALUES(1),(2),(3)")
	var plan string
	var scanned, matched, returned, elapsed int
	started := time.Now()
	require.NoError(t, db.QueryRow("EXPLAIN ANALYZE SELECT n FROM items WHERE n>=? ORDER BY n LIMIT 1", 2).Scan(&plan, &scanned, &matched, &returned, &elapsed))
	assert.Contains(t, plan, "TOP N")
	assert.Equal(t, 3, scanned)
	assert.Equal(t, 2, matched)
	assert.Equal(t, 1, returned)
	// A fast query can start and finish within the same clock tick.
	assert.GreaterOrEqual(t, elapsed, 0)
	assert.LessOrEqual(t, int64(elapsed), time.Since(started).Nanoseconds())
	require.NoError(t, db.QueryRow("EXPLAIN ANALYZE SELECT n FROM items").Scan(&plan, &scanned, &matched, &returned, &elapsed))
	assert.Equal(t, 3, returned)
	var name string
	require.NoError(t, db.QueryRow("SHOW TABLE STATUS").Scan(&name, &returned, &scanned, &matched, &elapsed))
	assert.Equal(t, "items", name)
	assert.Equal(t, 3, returned)
	rows := querySQL(t, db, "SHOW FUNCTIONS")
	assert.Contains(t, collectRows(t, rows), map[string]any{"name": "json_object", "kind": "scalar"})
	for _, tc := range []struct {
		q, code, part string
		opts          tablesql.Options
	}{
		{"SELECT nn FROM items", "column", "Did you mean", tablesql.Options{}},
		{"SELECT sqrtt(n) FROM items", "execution", "sqrt", tablesql.Options{}},
		{"UPDATE items SET n=0 WHERE TRUE RETURNING n", "read_only", "read-only", tablesql.Options{ReadOnly: true}},
		{"SELECT n FROM items", "limit", "result", tablesql.Options{MaxResultRows: 2}},
		{"SELECT n FROM items", "limit", "bytes", tablesql.Options{MaxResultBytes: 8}},
		{"SELECT n FROM items ORDER BY n", "limit", "buffer", tablesql.Options{MaxBufferedRows: 2}},
		{"SELECT COUNT(*) FROM items WHERE n>0", "limit", "scan", tablesql.Options{MaxScannedRows: 2}},
	} {
		pool := tablesql.OpenWithOptions(store, tc.opts)
		rows, err := pool.Query(tc.q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		var sqlErr *tablesql.Error
		require.ErrorAs(t, err, &sqlErr, tc.q)
		assert.Equal(t, tc.code, sqlErr.Code)
		assert.ErrorContains(t, err, tc.part)
		require.NoError(t, pool.Close())
	}
}

func TestPreparedChanges(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items(n INTEGER,name TEXT)")
	var id string
	require.NoError(t, db.QueryRow("INSERT INTO items(n,name) VALUES(1,'a') RETURNING _id").Scan(&id))
	stmt := prepareSQL(t, db, "UPDATE items SET n=n+? WHERE _id=? OR _id=? RETURNING n")
	defer stmt.Close()
	got := 0
	for i := 1; i < 6; i++ {
		require.NoError(t, stmt.QueryRow(i, id, id).Scan(&got))
		assert.Equal(t, 1+i*(i+1)/2, got)
	}
	sel := prepareSQL(t, db, "SELECT COUNT(*) FROM items WHERE n*2 >= ?")
	defer sel.Close()
	for _, v := range []int{32, 33, 1, 5000} {
		require.NoError(t, sel.QueryRow(v).Scan(&got))
		assert.Equal(t, v <= 32, got == 1)
	}
}

func TestSubsetPlans(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE items(n INTEGER,name TEXT)")
	rows := querySQL(t, db, "INSERT INTO items(n,name) VALUES(1,'a'),(2,'A'),(3,'B') RETURNING _id")
	ids := collectRows(t, rows)
	require.Len(t, ids, 3)
	a, b, c := ids[0]["_id"], ids[1]["_id"], ids[2]["_id"]
	var n int
	require.NoError(t, db.QueryRow("SELECT n FROM items WHERE (_id=? OR _id=?) AND _id IN (?,?) AND n>?", a, b, b, c, 1).Scan(&n))
	assert.Equal(t, 2, n)
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items WHERE _id=? AND _id=?", a, b).Scan(&n))
	assert.Zero(t, n)
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items GROUP BY name COLLATE NOCASE ORDER BY 1 DESC LIMIT 1").Scan(&n))
	assert.Equal(t, 2, n)
	rows = querySQL(t, db, "SELECT DISTINCT name COLLATE NOCASE FROM items")
	assert.Len(t, collectRows(t, rows), 2)
	require.NoError(t, db.QueryRow("SELECT SUM(n+9223372036854775806) FILTER (WHERE n=1) FROM items").Scan(&n))
	assert.Equal(t, int64(math.MaxInt64), int64(n))
	for _, q := range []string{"UPDATE items SET n=0 LIMIT 1", "DELETE FROM items LIMIT 1", "UPDATE items SET n=0 WHERE TRUE LIMIT -1"} {
		_, err := db.Exec(q)
		assert.Error(t, err, q)
	}
	require.NoError(t, db.QueryRow("SELECT sum(n) FROM items").Scan(&n))
	assert.Equal(t, 6, n)
}

func TestIDSelection(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE docs(n INTEGER)")
	rows := querySQL(t, db, "INSERT INTO docs(n) VALUES(1),(2),(3) RETURNING _id")
	ids := collectRows(t, rows)
	require.Len(t, ids, 3)
	a, b := ids[0]["_id"], ids[1]["_id"]

	for _, query := range []string{
		"UPDATE docs SET n=0 WHERE _id=NULL",
		"DELETE FROM docs WHERE _id IN ('',NULL)",
		"DELETE FROM docs WHERE _id=? AND _id=? ORDER BY n LIMIT 1",
	} {
		var args []any
		if strings.Contains(query, "?") {
			args = []any{a, b}
		}
		res := execSQL(t, db, query, args...)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		assert.Zero(t, n, query)
	}

	var n int
	require.NoError(t, db.QueryRow("UPDATE docs SET n=n+? WHERE n>? AND _id IN (?,?,?,NULL) AND _id=? AND n<? ORDER BY n LIMIT ? RETURNING n", 10, 0, b, a, b, b, 3, 1).Scan(&n))
	assert.Equal(t, 12, n)
	require.NoError(t, db.QueryRow("SELECT sum(n) FROM docs").Scan(&n))
	assert.Equal(t, 16, n)
	err := db.QueryRow("SELECT n FROM docs WHERE _id=NULL AND _id=?", 42).Scan(&n)
	assert.ErrorIs(t, err, table.ErrInvalidID)
}

func TestSQLAnalytics(t *testing.T) {
	db, _ := database(t)
	for _, q := range []string{
		"CREATE TABLE metrics(n INTEGER,word TEXT,active BOOLEAN)",
		"INSERT INTO metrics(n,word,active) VALUES(1,'A',true),(2,'a',false),(3,'B',true),(4,'c',true)",
		"INSERT INTO metrics(n) VALUES(5)",
	} {
		execSQL(t, db, q)
	}
	var avg, dev, med, p90, sample float64
	var count int
	var all, some bool
	require.NoError(t, db.QueryRow("SELECT variance(n),stddev(n),median(n),percentile(n,?),var_samp(n),count_if(active),bool_and(active),bool_or(active) FROM metrics", 90).Scan(&avg, &dev, &med, &p90, &sample, &count, &all, &some))
	assert.Equal(t, 2.0, avg)
	assert.InDelta(t, math.Sqrt(2), dev, 1e-12)
	assert.Equal(t, 3.0, med)
	assert.InDelta(t, 4.6, p90, 1e-12)
	assert.Equal(t, 2.5, sample)
	assert.Equal(t, 3, count)
	assert.False(t, all)
	assert.True(t, some)
	var filtered, unique int
	require.NoError(t, db.QueryRow("SELECT count_if(active) FILTER(WHERE n<=2),count_if(DISTINCT active),bool_and(DISTINCT active),bool_or(DISTINCT active) FROM metrics").Scan(&filtered, &unique, &all, &some))
	assert.Equal(t, 1, filtered)
	assert.Equal(t, 1, unique)
	assert.False(t, all)
	assert.True(t, some)
	var joined, array string
	require.NoError(t, db.QueryRow("SELECT group_concat(DISTINCT word COLLATE NOCASE ORDER BY n DESC), json_group_array(word ORDER BY n DESC) FILTER (WHERE n>?) FROM metrics", 2).Scan(&joined, &array))
	assert.Equal(t, "c,B,a", joined)
	assert.JSONEq(t, `[null,"c","B"]`, array)
	var empty, single *float64
	require.NoError(t, db.QueryRow("SELECT median(n) FILTER(WHERE n<0),stddev_samp(n) FROM metrics WHERE n=1").Scan(&empty, &single))
	assert.Nil(t, empty)
	assert.Nil(t, single)
	for _, q := range []string{"SELECT percentile(n,101) FROM metrics", "SELECT bool_or(n) FROM metrics", "SELECT (n,word)>(1,2,3) FROM metrics"} {
		require.Error(t, db.QueryRow(q).Scan(&count))
	}
	require.NoError(t, db.QueryRow("SELECT group_concat(word, :sep ORDER BY n*:dir,word) FILTER (WHERE n>:min) FROM metrics", sql.Named("dir", -1), sql.Named("min", 1), sql.Named("sep", "|")).Scan(&joined))
	assert.Equal(t, "c|B|a", joined)
	list := prepareSQL(t, db, "SELECT count(*) FROM metrics WHERE word IN (?,?,?,?,?,?,?,?)")
	defer list.Close()
	for _, word := range []string{"a", "b", "A"} {
		require.NoError(t, list.QueryRow("B", "c", "x", "y", "z", "d", "e", word).Scan(&count))
		if word == "b" {
			assert.Equal(t, 2, count)
		} else {
			assert.Equal(t, 3, count)
		}
	}
	stmt := prepareSQL(t, db, "SELECT count(*) FROM metrics WHERE (n,word) > (?,?)")
	defer stmt.Close()
	for _, v := range []string{"z", "a", "A", ""} {
		require.NoError(t, stmt.QueryRow(1, v).Scan(&count))
		if v == "" {
			assert.Equal(t, 5, count)
		} else {
			assert.Equal(t, 4, count)
		}
	}
}

func TestVectorMetrics(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE docs(name TEXT,vec VECTOR16(2))")
	execSQL(t, db, "INSERT INTO docs(name,vec) VALUES('first',?),('second',?)", []float32{3, 4}, []float32{1, 0})
	query := []float32{0, 4}
	var dot, norm, l2, sim float64
	var dims int
	var normalized, name string
	require.NoError(t, db.QueryRow("SELECT dot_product(vec,?),vector_norm(vec),l2_distance(vec,?),cosine_similarity(vec,?),vector_dimensions(vec),vector_normalize(vec) FROM docs WHERE name='first'", query, query, query).Scan(&dot, &norm, &l2, &sim, &dims, &normalized))
	assert.Equal(t, 16.0, dot)
	assert.Equal(t, 5.0, norm)
	assert.Equal(t, 3.0, l2)
	assert.InDelta(t, 0.8, sim, 1e-6)
	assert.Equal(t, 2, dims)
	assert.JSONEq(t, "[0.6,0.8]", normalized)
	require.NoError(t, db.QueryRow("SELECT name FROM docs ORDER BY cosine_similarity(vec,?) + CASE WHEN name MATCH 'second' THEN 1 ELSE 0 END DESC LIMIT 1", query).Scan(&name))
	assert.Equal(t, "second", name)
	require.Error(t, db.QueryRow("SELECT dot_product(vec,?) FROM docs", []float32{1}).Scan(&dot))
}

func TestAgentControls(t *testing.T) {
	db, store := database(t)
	execSQL(t, db, "CREATE TABLE facts(n INTEGER,word TEXT)")
	execSQL(t, db, "INSERT INTO facts(n,word) VALUES(1,'A'),(2,'b'),(3,'c'),(4,'b')")
	var plan string
	require.NoError(t, db.QueryRow("EXPLAIN VALIDATE SELECT word FROM facts WHERE n>?", 1).Scan(&plan))
	assert.Contains(t, plan, "SCAN")
	var e *tablesql.Error
	err := db.QueryRow("EXPLAIN VALIDATE SELECT missing FROM facts").Scan(&plan)
	require.ErrorAs(t, err, &e)
	assert.Positive(t, e.Column)
	err = db.QueryRow("SELECT 1 +").Scan(&plan)
	require.ErrorAs(t, err, &e)
	assert.Equal(t, 1, e.Line)
	assert.Positive(t, e.Column)
	rows := querySQL(t, db, "SHOW STATS FROM facts")
	stats := collectRows(t, rows)
	require.Len(t, stats, 2)
	assert.Equal(t, 3.0, stats[1]["distinct_values"])
	rows = querySQL(t, db, "SHOW FUNCTIONS FULL")
	assert.Contains(t, collectRows(t, rows), map[string]any{"name": "corr", "kind": "aggregate", "signature": "corr(number, number)", "returns": "real"})
	rows = querySQL(t, db, "EXPLAIN ANALYZE VERBOSE SELECT word,sum(n) FROM facts GROUP BY word ORDER BY 2")
	details := collectRows(t, rows)
	require.Len(t, details, 1)
	assert.Equal(t, 3.0, details[0]["groups"])
	assert.Equal(t, 3.0, details[0]["sorted"])
	assert.Positive(t, details[0]["peak_buffered_bytes"])
	rows = querySQL(t, db, "EXPLAIN ANALYZE VERBOSE SELECT row_number() OVER (ORDER BY n) AS rn FROM facts ORDER BY rn DESC")
	details = collectRows(t, rows)
	require.Len(t, details, 1)
	assert.Equal(t, 8.0, details[0]["sorted"]) // Four rows each for the window and final ORDER BY.
	rows = querySQL(t, db, "SELECT word,_id AS id FROM facts")
	types, err := rows.ColumnTypes()
	require.NoError(t, err)
	nullable, ok := types[0].Nullable()
	assert.True(t, nullable && ok)
	nullable, ok = types[1].Nullable()
	assert.True(t, ok && !nullable)
	rows.Close()
	for _, tc := range []struct {
		q    string
		opts tablesql.Options
	}{
		{"SELECT word,count(*) FROM facts GROUP BY word", tablesql.Options{MaxGroups: 2}},
		{"SELECT count(DISTINCT n) FROM facts", tablesql.Options{MaxGroups: 2}},
		{"SELECT count(DISTINCT n) FROM facts", tablesql.Options{MaxBufferedBytes: 144}},
		{"SELECT median(n) FROM facts", tablesql.Options{MaxBufferedBytes: 112}},
		{"SELECT group_concat(word ORDER BY n) FROM facts", tablesql.Options{MaxBufferedBytes: 170}},
		{"SELECT n FROM facts ORDER BY n", tablesql.Options{MaxBufferedBytes: 100}},
		{"SELECT group_concat(word ORDER BY n) FROM facts", tablesql.Options{MaxBufferedRows: 2}},
		{"SHOW STATS FROM facts", tablesql.Options{MaxGroups: 2}},
		{"SHOW STATS FROM facts", tablesql.Options{MaxScannedRows: 1}},
	} {
		limited := tablesql.OpenWithOptions(store, tc.opts)
		err := limited.QueryRow(tc.q).Scan(&plan)
		require.ErrorAs(t, err, &e, tc.q)
		assert.Equal(t, "limit", e.Code)
		limited.Close()
	}
	var val *int
	require.NoError(t, db.QueryRow("SELECT try_cast('x' AS INTEGER)").Scan(&val))
	assert.Nil(t, val)
	require.NoError(t, db.QueryRow("SELECT try_cast(try_cast('42' AS TEXT) AS INTEGER)").Scan(&val))
	require.NotNil(t, val)
	assert.Equal(t, 42, *val)
}

func TestMoreAggregates(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE facts(n INTEGER,word TEXT)")
	execSQL(t, db, "INSERT INTO facts(n,word) VALUES(1,'A'),(2,'b'),(3,'c'),(4,'b')")
	stmt := prepareSQL(t, db, "SELECT total(n),arg_min(word,n),arg_max(word,n),mode(word),percentile_disc(n,0.5),median(n),percentile(n,100),corr(n,n),covar_pop(n,n),covar_samp(n,n),weighted_avg(n,n),string_agg(word,',' ORDER BY n) FROM facts")
	defer stmt.Close()
	for range 3 {
		var total, disc, median, high, corr, pop, samp, avg float64
		var low, maxWord, mode, joined string
		require.NoError(t, stmt.QueryRow().Scan(&total, &low, &maxWord, &mode, &disc, &median, &high, &corr, &pop, &samp, &avg, &joined))
		assert.Equal(t, []string{"A", "b", "b", "A,b,c,b"}, []string{low, maxWord, mode, joined})
		assert.InDeltaSlice(t, []float64{10, 2, 2.5, 4, 1, 1.25, 5.0 / 3, 3}, []float64{total, disc, median, high, corr, pop, samp, avg}, 1e-8)
	}
}

func TestGroupedCounts(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE hits(g INTEGER,n INTEGER)")
	execSQL(t, db, `INSERT INTO hits(g,n) VALUES
      (1,9007199254740992),(1,9007199254740993),(1,9007199254740992),
      (2,9007199254740992),(2,-1)`)
	execSQL(t, db, "INSERT INTO hits(g) VALUES(1),(2),(3)")
	counts := prepareSQL(t, db, "SELECT g,count(*) AS c FROM hits GROUP BY g HAVING count(*) > 1 ORDER BY c DESC")
	defer func() { require.NoError(t, counts.Close()) }()
	ids := prepareSQL(t, db, `SELECT g,count(DISTINCT n) AS c,count(DISTINCT n) FILTER (WHERE n>0) AS pos
          FROM hits GROUP BY g ORDER BY g`)
	defer func() { require.NoError(t, ids.Close()) }()
	for range 2 {
		rows, err := counts.Query()
		require.NoError(t, err)
		assert.Equal(t, []map[string]any{{"g": 1.0, "c": 4.0}, {"g": 2.0, "c": 3.0}}, collectRows(t, rows))
		rows, err = ids.Query()
		require.NoError(t, err)
		assert.Equal(t, []map[string]any{
			{"g": 1.0, "c": 2.0, "pos": 2.0},
			{"g": 2.0, "c": 2.0, "pos": 1.0},
			{"g": 3.0, "c": 0.0, "pos": 0.0},
		}, collectRows(t, rows))
	}
}

func TestDistinctText(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE hits(g INTEGER,word TEXT)")
	execSQL(t, db, `INSERT INTO hits(g,word) VALUES(1,'A'),(1,'a'),(1,''),(2,'a'),(2,'a')`)
	execSQL(t, db, "INSERT INTO hits(g) VALUES(3)")
	stmt := prepareSQL(t, db, `SELECT g,count(DISTINCT word) AS c,count(DISTINCT word COLLATE NOCASE) AS ci
        FROM hits GROUP BY g ORDER BY g`)
	defer func() { require.NoError(t, stmt.Close()) }()
	for range 2 {
		rows, err := stmt.Query()
		require.NoError(t, err)
		assert.Equal(t, []map[string]any{
			{"g": 1.0, "c": 3.0, "ci": 2.0},
			{"g": 2.0, "c": 1.0, "ci": 1.0},
			{"g": 3.0, "c": 0.0, "ci": 0.0},
		}, collectRows(t, rows))
	}
}

func TestGroupReuse(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE scores(n INTEGER, label TEXT)")
	stmt := prepareSQL(t, db, "SELECT median(n),percentile(n,100),group_concat(label ORDER BY n),mode(n) FROM scores")
	defer stmt.Close()
	for i := 1; i <= 5; i++ {
		execSQL(t, db, "INSERT INTO scores(n,label) VALUES (?,?)", i, fmt.Sprint(i))
		var median, high float64
		var joined string
		var mode int
		require.NoError(t, stmt.QueryRow().Scan(&median, &high, &joined, &mode))
		assert.Equal(t, float64(i+1)/2, median)
		assert.Equal(t, float64(i), high)
		assert.Equal(t, "1,2,3,4,5"[:2*i-1], joined)
	}
	done := make(chan error, 8)
	for range 8 {
		go func() {
			var median, high float64
			var joined string
			var mode int
			err := stmt.QueryRow().Scan(&median, &high, &joined, &mode)
			if err == nil && (median != 3 || high != 5 || joined != "1,2,3,4,5") {
				err = fmt.Errorf("unexpected prepared results %v %v %s", median, high, joined)
			}
			done <- err
		}()
	}
	for range 8 {
		assert.NoError(t, <-done)
	}
}

func TestNumericFilters(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE measures (i INTEGER, f REAL)")
	const exact = int64(1 << 53)
	execSQL(t, db, "INSERT INTO measures(i,f) VALUES(?,?)", exact+1, float64(exact))
	for _, tc := range []struct {
		test string
		arg  any
		want bool
	}{
		{"i=?", float64(exact), false},
		{"i>?", float64(exact), true},
		{"f=?", exact + 1, false},
		{"f<?", exact + 1, true},
		{"f=?", exact, true},
		{"i=?", exact + 1, true},
	} {
		var projected bool
		var count int
		require.NoError(t, db.QueryRow("SELECT "+tc.test+" FROM measures", tc.arg).Scan(&projected))
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM measures WHERE "+tc.test, tc.arg).Scan(&count))
		assert.Equal(t, tc.want, projected, tc.test)
		assert.Equal(t, tc.want, count == 1, tc.test)
	}
}

func TestDenseScalars(t *testing.T) {
	server := mock.New("example", "us-east-1")
	defer server.Close()
	server.SetRequestLogging(false)
	bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "example")
	open := func() *table.Store {
		s, err := table.New("s3://example/dense", table.WithBucket(bucket))
		require.NoError(t, err)
		return s
	}
	ctx := t.Context()
	writer := open()
	items, err := writer.Open(ctx, "items", table.Schema{"title": "TEXT", "n": "INTEGER", "price": "REAL"})
	require.NoError(t, err)
	for i := range 1024 {
		item, _ := items.Insert(ctx, func(r *table.Row) error {
			require.NoError(t, r.Set("title", fmt.Sprintf("item-%04d", i)))
			require.NoError(t, r.Set("n", int64(1<<53)+int64(i)))
			return r.Set("price", float64(i)+0.25)
		})
		require.NotEmpty(t, item.ID())
	}
	require.NoError(t, writer.Close(ctx))
	reader := open()
	defer func() { assert.NoError(t, reader.Close(context.Background())) }()
	db := tablesql.Open(reader)
	defer func() { assert.NoError(t, db.Close()) }()
	var id, name string
	var n int64
	var price float64
	require.NoError(t, db.QueryRow("SELECT _id,title,n,price FROM items ORDER BY title DESC LIMIT 1").Scan(&id, &name, &n, &price))
	require.Equal(t, "item-1023", name)
	require.Equal(t, int64(1<<53)+1023, n)
	require.Equal(t, 1023.25, price)
	execSQL(t, db, "UPDATE items SET title='edited' WHERE _id=?", id)
	require.NoError(t, db.QueryRow("SELECT title,n FROM items WHERE _id=?", id).Scan(&name, &n))
	require.Equal(t, "edited", name)
	require.Equal(t, int64(1<<53)+1023, n)
}

func orderedData(b *testing.B, size int) *sql.DB {
	db, store := database(b, table.WithPending(20000, 1<<28), table.WithoutWAL(), table.WithRefreshInterval(time.Hour), table.WithFlushInterval(time.Hour))
	ctx := b.Context()
	t, err := store.Open(ctx, "items", table.Schema{"score": "INTEGER", "name": "TEXT"})
	require.NoError(b, err)
	receipts := make([]table.Receipt, size)
	for i := range size {
		_, receipts[i] = t.Insert(ctx, func(r *table.Row) error {
			if err := r.Set("score", i*7919%1000); err != nil {
				return err
			}
			return r.Set("name", fmt.Sprintf("item-%04d", i*7919%size))
		})
	}
	require.NoError(b, store.Flush(ctx))
	for _, receipt := range receipts {
		require.NoError(b, receipt.Wait())
	}
	return db
}

func benchmarkPage(b *testing.B, db *sql.DB, query string, count int) {
	stmt, err := db.Prepare("SELECT _id FROM items " + query)
	require.NoError(b, err)
	defer func() { assert.NoError(b, stmt.Close()) }()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := stmt.Query()
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if rows.Err() != nil || n != count {
			b.Fatalf("got %d rows: %v", n, rows.Err())
		}
	}
}

func BenchmarkOrdered(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			db := orderedData(b, size)
			for _, test := range []struct {
				name, query string
				count       int
			}{
				{"Score", "ORDER BY score LIMIT 20", 20},
				{"Name", "ORDER BY name LIMIT 20", 20},
				{"Composite", "ORDER BY score, _id LIMIT 20", 20},
				{"Tuple", "WHERE (score,_id) > (500,'a') ORDER BY score, _id LIMIT 20", 20},
				{"TextPage", "WHERE (name,_id) > ('item-0500','a') ORDER BY name, _id LIMIT 20", 20},
				{"Multi", "ORDER BY score, name, _id LIMIT 20", 20},
				{"Keyset", "WHERE score > 500 OR (score = 500 AND _id > 'a') ORDER BY score, _id LIMIT 20", 20},
				{"Full", "ORDER BY score, _id", size},
			} {
				b.Run(test.name, func(b *testing.B) {
					benchmarkPage(b, db, test.query, test.count)
				})
			}
		})
	}
}

func TestOpenTable(t *testing.T) {
	ctx := t.Context()
	live, store := database(t, table.WithEmbedder(&embedder{}))
	execSQL(t, live, "CREATE TABLE docs(title TEXT, vec VECTOR16(2))")
	execSQL(t, live, "CREATE TABLE other(title TEXT)")
	execSQL(t, live, "INSERT INTO docs(title,vec) VALUES ('old',?)", []float32{1, 0})
	docs, err := store.Open(ctx, "docs", nil)
	require.NoError(t, err)
	v, err := docs.Pin(ctx)
	require.NoError(t, err)
	view, err := docs.Version(ctx, v)
	require.NoError(t, err)
	db := tablesql.OpenTable(view)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	stmt := prepareSQL(t, db, "SELECT title FROM docs ORDER BY cosine_distance(vec, ?) LIMIT 1")
	defer func() { assert.NoError(t, stmt.Close()) }()
	execSQL(t, live, "UPDATE docs SET title='new' WHERE TRUE")
	require.NoError(t, docs.Unpin(ctx, v))
	var title string
	require.NoError(t, stmt.QueryRow("search").Scan(&title))
	assert.Equal(t, "old", title)
	require.NoError(t, db.QueryRow("WITH x AS (SELECT title FROM docs) SELECT title FROM x").Scan(&title))
	assert.Equal(t, "old", title)
	for _, query := range []string{showTables, "SELECT table_name FROM information_schema.tables"} {
		rows := querySQL(t, db, query)
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&title))
		assert.Equal(t, "docs", title)
		assert.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
	for _, query := range []string{"SELECT * FROM other", "SHOW STATS FROM other", "DESCRIBE other"} {
		require.ErrorIs(t, db.QueryRow(query).Scan(&title), table.ErrNotFound)
	}
	for _, query := range []string{"CREATE TABLE x(n INTEGER)", "INSERT INTO docs(title) VALUES ('bad')", "DELETE FROM docs WHERE FALSE"} {
		_, err := db.Exec(query)
		require.ErrorIs(t, err, table.ErrReadOnly)
	}
	require.ErrorIs(t, db.QueryRow("UPDATE docs SET title='bad' WHERE TRUE RETURNING title").Scan(&title), table.ErrReadOnly)
	require.NoError(t, db.Close())
	require.NoError(t, live.QueryRow("SELECT title FROM docs").Scan(&title))
	assert.Equal(t, "new", title)
}

func ordinalData(b *testing.B, base int64) *sql.DB {
	db, store := database(b, table.WithPending(20000, 1<<28), table.WithoutWAL(), table.WithRefreshInterval(time.Hour), table.WithFlushInterval(time.Hour))
	ctx := b.Context()
	items, err := store.Open(ctx, "results", table.Schema{"ordinal": "INTEGER", "payload": "BLOB"})
	require.NoError(b, err)
	for i := range 10000 {
		row, r := items.Insert(ctx, func(r *table.Row) error {
			if err := r.Set("ordinal", base+int64(i)); err != nil {
				return err
			}
			return r.Set("payload", []byte("payload"))
		})
		if row.ID() == "" {
			b.Fatal(r.Wait())
		}
	}
	require.NoError(b, store.Flush(ctx))
	return db
}

type ordinalQuery struct {
	name, query string
	args        []any
	n           int
}

func BenchmarkOrdinal(b *testing.B) {
	for _, base := range []int64{1_700_000_000_000, 1_700_000_000_000_000_000} {
		b.Run(fmt.Sprint(base), func(b *testing.B) {
			db := ordinalData(b, base)
			for _, q := range []ordinalQuery{
				{"First", "SELECT * FROM results ORDER BY ordinal DESC,_id DESC LIMIT 20", nil, 20},
				{"Scan", "SELECT count(*) FROM results WHERE ordinal>=?", []any{base + 5000}, 1},
				{"Cursor", "SELECT * FROM results WHERE (ordinal,_id)<(?,?) ORDER BY ordinal DESC,_id DESC LIMIT 20", []any{base + 5000, ""}, 20},
				{"Range", "SELECT payload FROM results WHERE ordinal>=? AND ordinal<? ORDER BY ordinal", []any{base + 5000, base + 5100}, 100},
			} {
				b.Run(q.name, func(b *testing.B) { q.run(b, db) })
			}
		})
	}
}

func (q ordinalQuery) run(b *testing.B, db *sql.DB, dest ...any) {
	stmt, err := db.Prepare(q.query)
	require.NoError(b, err)
	defer func() { assert.NoError(b, stmt.Close()) }()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := stmt.Query(q.args...)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() {
			if dest != nil {
				if err := rows.Scan(dest...); err != nil {
					b.Fatal(err)
				}
			}
			n++
		}
		if rows.Err() != nil || n != q.n {
			b.Fatalf("got %d rows: %v", n, rows.Err())
		}
	}
}

func pinnedPages(t testing.TB) [2]*table.Table {
	t.Helper()
	db, store := database(t)
	ctx := t.Context()
	_, err := db.Exec("CREATE TABLE pages(n INTEGER)")
	require.NoError(t, err)
	items, err := store.Open(ctx, "pages", nil)
	require.NoError(t, err)
	var views [2]*table.Table
	for i := range views {
		_, err = db.Exec("INSERT INTO pages(n) VALUES (?), (?), (?)", i*3, i*3+1, i*3+2)
		require.NoError(t, err)
		v, err := items.Pin(ctx)
		require.NoError(t, err)
		views[i], err = items.Version(ctx, v)
		require.NoError(t, err)
		require.NoError(t, items.Unpin(ctx, v))
	}
	return views
}

const firstPage = "SELECT n FROM pages WHERE n >= ? ORDER BY n DESC LIMIT 1"

func TestPinnedExecution(t *testing.T) {
	views := pinnedPages(t)
	for _, i := range []int{0, 1, 0, 1} {
		db := tablesql.OpenTable(views[i])
		var got int
		require.NoError(t, db.QueryRow(firstPage, i*3).Scan(&got))
		assert.Equal(t, i*3+2, got)
		require.ErrorIs(t, db.QueryRow(firstPage, i*3+3).Scan(&got), sql.ErrNoRows)
		require.NoError(t, db.Close())
	}
}

func BenchmarkPinnedPage(b *testing.B) {
	views := pinnedPages(b)
	read := func(b *testing.B, db *sql.DB, i int) {
		var got int
		if err := db.QueryRow(firstPage, i*3).Scan(&got); err != nil || got != i*3+2 {
			b.Fatalf("view %d returned %d: %v", i, got, err)
		}
	}
	b.Run("SamePool", func(b *testing.B) {
		db := tablesql.OpenTable(views[0])
		defer func() { assert.NoError(b, db.Close()) }()
		b.ReportAllocs()
		for b.Loop() {
			read(b, db, 0)
		}
	})
	b.Run("AlternateViews", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			i ^= 1
			db := tablesql.OpenTable(views[i])
			read(b, db, i)
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestBoundPages(t *testing.T) {
	db, store := database(t)
	execSQL(t, db, "CREATE TABLE results(ordinal INTEGER,payload BLOB)")
	for i, data := range [][]byte{{1, 2}, {3, 4}, {5}, {6, 7, 8}, {}} {
		execSQL(t, db, "INSERT INTO results(ordinal,payload) VALUES(?,?)", int64(1700000000000000000)+int64(i), data)
	}
	ctx := t.Context()
	items, err := store.Open(ctx, "results", nil)
	require.NoError(t, err)
	v, err := items.Pin(ctx)
	require.NoError(t, err)
	view, err := items.Version(ctx, v)
	require.NoError(t, err)
	old := tablesql.OpenTable(view)
	defer func() { assert.NoError(t, old.Close()) }()
	execSQL(t, db, "DELETE FROM results WHERE TRUE")
	require.NoError(t, items.Unpin(ctx, v))
	const query = "SELECT payload FROM results WHERE ordinal>=? AND ordinal<? ORDER BY ordinal"
	rows := querySQL(t, old, query, int64(1700000000000000000), int64(1700000000000000005))
	var values [][]byte
	for rows.Next() {
		var data []byte
		require.NoError(t, rows.Scan(&data))
		values = append(values, data)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, [][]byte{{1, 2}, {3, 4}, {5}, {6, 7, 8}, {}}, values)
	values[0][0] = 99
	var first []byte
	require.NoError(t, old.QueryRow(query, int64(1700000000000000000), int64(1700000000000000001)).Scan(&first))
	assert.Equal(t, []byte{1, 2}, first)
	current := tablesql.OpenTable(items)
	defer func() { assert.NoError(t, current.Close()) }()
	require.ErrorIs(t, current.QueryRow(query, 0, int64(math.MaxInt64)).Scan(&first), sql.ErrNoRows)
}

func BenchmarkBatchScan(b *testing.B) {
	const base = int64(1700000000000000000)
	db := ordinalData(b, base)
	for _, fields := range []string{"payload", "ordinal,payload", "_id,ordinal,payload"} {
		b.Run(fields, func(b *testing.B) {
			query := "SELECT " + fields + " FROM results WHERE ordinal >= ? AND ordinal < ? ORDER BY ordinal"
			var id string
			var ordinal int64
			var payload []byte
			dest := []any{&id, &ordinal, &payload}
			dest = dest[2-strings.Count(fields, ","):]
			ordinalQuery{fields, query, []any{base + 5000, base + 5150}, 150}.run(b, db, dest...)
		})
	}
}

func TestBatchAllocations(t *testing.T) {
	const base = int64(1700000000000000000)
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE results(ordinal INTEGER,payload BLOB)")
	args := make([]any, 0, 300)
	for i := range 150 {
		args = append(args, base+int64(i), []byte{byte(i), 0}[:1+i%2])
	}
	execSQL(t, db, "INSERT INTO results(ordinal,payload) VALUES "+strings.Repeat("(?,?),", 149)+"(?,?)", args...)
	stmt, err := db.Prepare("SELECT _id,ordinal,payload FROM results WHERE ordinal>=? ORDER BY ordinal DESC LIMIT 150")
	require.NoError(t, err)
	defer func() { assert.NoError(t, stmt.Close()) }()
	var ids, keys [150]any
	var data [150][]byte
	read := func() {
		rows, err := stmt.Query(base)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { assert.NoError(t, rows.Close()) }()
		i := 0
		for rows.Next() {
			if err := rows.Scan(&ids[i], &keys[i], &data[i]); err != nil {
				t.Fatal(err)
			}
			i++
		}
		if i != len(keys) || rows.Err() != nil {
			t.Fatal(i, rows.Err())
		}
	}
	read()
	read()
	// Allow one owned BLOB copy per row, statement setup and scalar batches.
	assert.Less(t, testing.AllocsPerRun(5, read), 240.0)
	for i, k := range keys {
		require.Equal(t, base+int64(149-i), k)
		require.NotEmpty(t, ids[i])
		require.Equal(t, []byte{byte(149 - i), 0}[:1+(149-i)%2], data[i])
	}
}

func BenchmarkNumericScan(b *testing.B) {
	db, _ := database(b)
	_, err := db.Exec("CREATE TABLE samples(a INTEGER,b REAL,unused TEXT)")
	require.NoError(b, err)
	_, err = db.Exec("INSERT INTO samples(a,b,unused) VALUES " + strings.Repeat("(7,2.5,'unused'),", 999) + "(7,2.5,'unused')")
	require.NoError(b, err)
	stmt, err := db.Prepare("SELECT count(*),sum(a),avg(b),max(a),min(b) FROM samples")
	require.NoError(b, err)
	defer func() { assert.NoError(b, stmt.Close()) }()
	var n, total, high int64
	var avg, low float64
	b.ReportAllocs()
	for b.Loop() {
		if err := stmt.QueryRow().Scan(&n, &total, &avg, &high, &low); err != nil {
			b.Fatal(err)
		}
	}
	require.Equal(b, []any{int64(1000), int64(7000), 2.5, int64(7), 2.5}, []any{n, total, avg, high, low})
}

func TestBlobKeys(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE files(n INTEGER, data BLOB)")
	execSQL(t, db, "INSERT INTO files(n,data) VALUES(1,?),(2,?),(3,?),(4,?)", []byte{255, 0}, []byte{0, 1}, []byte{255, 0}, []byte{})
	execSQL(t, db, "INSERT INTO files(n) VALUES(5)")
	var count int
	require.NoError(t, db.QueryRow("SELECT count(DISTINCT data) FROM files").Scan(&count))
	require.Equal(t, 3, count)
	for _, query := range []string{
		"SELECT data FROM files WHERE data IS NOT NULL ORDER BY data LIMIT 3",
		"SELECT data FROM files WHERE data IS NOT NULL GROUP BY data ORDER BY data",
	} {
		rows := querySQL(t, db, query)
		var got [][]byte
		for rows.Next() {
			var value []byte
			require.NoError(t, rows.Scan(&value))
			got = append(got, value)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, [][]byte{{}, {0, 1}, {255, 0}}, got)
	}
}

func TestNumericGroups(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE points(k INTEGER,n INTEGER)")
	execSQL(t, db, "INSERT INTO points(k,n) VALUES (1,1),(1,3)")
	execSQL(t, db, "INSERT INTO points(k) VALUES(1),(2)")
	const q = "SELECT k,COUNT(*) FILTER(WHERE n>1),COUNT(n),SUM(n),AVG(n) FILTER(WHERE n<3) FROM points GROUP BY k ORDER BY k"
	for range 3 {
		rows, err := db.Query(q)
		require.NoError(t, err)
		for _, want := range [][]any{{int64(1), int64(1), int64(2), int64(4), float64(1)}, {int64(2), int64(0), int64(0), nil, nil}} {
			require.True(t, rows.Next())
			var got [5]any
			require.NoError(t, rows.Scan(&got[0], &got[1], &got[2], &got[3], &got[4]))
			require.Equal(t, want, got[:])
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
}

func TestWideBlobs(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE docs(a INTEGER,b INTEGER,c INTEGER,d INTEGER,e INTEGER,f INTEGER,g INTEGER,data BLOB)")
	execSQL(t, db, "INSERT INTO docs(a,data) VALUES(1,?),(2,?)", []byte("abc"), []byte("def"))
	for range 2 {
		rows, err := db.Query("SELECT a,b,c,d,e,f,g,data FROM docs")
		require.NoError(t, err)
		var n int
		var discard any
		var raw sql.RawBytes
		for rows.Next() {
			require.NoError(t, rows.Scan(&n, &discard, &discard, &discard, &discard, &discard, &discard, &raw))
			require.Equal(t, []string{"abc", "def"}[n-1], string(raw))
			raw[0] = 'X'
		}
		require.NoError(t, rows.Err())
	}
}

func TestFilteredReads(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE samples(i INTEGER,f REAL)")
	execSQL(t, db, "INSERT INTO samples(i,f) VALUES (9007199254740993,1.5),(42,2.0)")
	execSQL(t, db, "INSERT INTO samples(i) VALUES(7)")
	stmt := prepareSQL(t, db, "SELECT count(*),sum(i),min(i) FROM samples WHERE i >= ?")
	defer func() { assert.NoError(t, stmt.Close()) }()
	for _, tc := range []struct{ limit, count, sum int64 }{
		{42, 2, 9007199254741035}, {9007199254740993, 1, 9007199254740993}, {7, 3, 9007199254741042},
	} {
		var count, sum, minimum int64
		require.NoError(t, stmt.QueryRow(tc.limit).Scan(&count, &sum, &minimum))
		require.Equal(t, []int64{tc.count, tc.sum, tc.limit}, []int64{count, sum, minimum})
	}
	rows := querySQL(t, db, "SELECT i,f FROM samples WHERE f >= ?", 1.5)
	defer func() { assert.NoError(t, rows.Close()) }()
	got := map[int64]float64{}
	for rows.Next() {
		var i int64
		var f float64
		require.NoError(t, rows.Scan(&i, &f))
		got[i] = f
	}
	require.NoError(t, rows.Err())
	require.Equal(t, map[int64]float64{42: 2, 9007199254740993: 1.5}, got)
}

func TestSharedFilters(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE samples(i INTEGER,f REAL)")
	execSQL(t, db, "INSERT INTO samples(i,f) VALUES (9007199254740993,1.5),(42,2.0)")
	execSQL(t, db, "INSERT INTO samples(i) VALUES(0)")
	const query = "SELECT count(*) FILTER(WHERE f>1.5),sum(i) FILTER(WHERE f>=1.5),avg(f),count(*) FILTER(WHERE i>9007199254740992.0),count(*) FILTER(WHERE f>?) FROM samples"
	for i, limit := range []float64{1.0, 1.5, 2.0} {
		var count, total, exact, bound int64
		var avg float64
		require.NoError(t, db.QueryRow(query, limit).Scan(&count, &total, &avg, &exact, &bound))
		require.Equal(t, []int64{1, 9007199254741035, 1, int64(2 - i)}, []int64{count, total, exact, bound})
		require.Equal(t, 1.75, avg)
	}
}

func TestBlobScratch(t *testing.T) {
	db, _ := database(t)
	execSQL(t, db, "CREATE TABLE docs(n INTEGER, data BLOB)")
	payload := []byte(strings.Repeat("x", 20000))
	execSQL(t, db, "INSERT INTO docs(n,data) VALUES(1,?),(2,?),(3,?)", payload, payload, []byte("y"))
	for range 2 {
		rows := querySQL(t, db, "SELECT data FROM docs ORDER BY n")
		for _, want := range [][]byte{payload, payload, []byte("y")} {
			require.True(t, rows.Next())
			var raw sql.RawBytes
			require.NoError(t, rows.Scan(&raw))
			require.Equal(t, want, []byte(raw))
			raw[0] = 'z'
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
	rows := querySQL(t, db, "SELECT data,data FROM docs WHERE n=1")
	require.True(t, rows.Next())
	var a, b sql.RawBytes
	require.NoError(t, rows.Scan(&a, &b))
	a[0] = 'z'
	require.Equal(t, payload, []byte(b))
	require.NoError(t, rows.Close())
}

func TestDriverArguments(t *testing.T) {
	db, _ := database(t)
	for _, value := range []any{
		nil, true, int(-1), int(math.MaxInt), int64(math.MinInt64), 1.25, "hello", []byte{0, 255},
		int32(7), sql.NullInt64{Int64: 55, Valid: true}, sql.NullInt64{},
	} {
		want, err := driver.DefaultParameterConverter.ConvertValue(value)
		require.NoError(t, err)
		var got any
		require.NoError(t, db.QueryRow("SELECT ?", value).Scan(&got))
		assert.Equal(t, want, got)
	}
	require.ErrorContains(t, db.QueryRow("SELECT ?", uint64(math.MaxUint64)).Err(), "high bit")
}
