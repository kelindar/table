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

func database(t *testing.T, options ...table.Option) (*sql.DB, *table.Store) {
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

func TestCatalog(t *testing.T) {
	db, store := database(t)
	ctx := t.Context()
	_, err := db.Exec("CREATE TABLE products (name TEXT, status TEXT CHECK (status IN ('active','it''s here')), embedding VECTOR8(2))")
	require.NoError(t, err)
	var name, ddl string
	require.NoError(t, db.QueryRow("SHOW TABLES;").Scan(&name))
	assert.Equal(t, "products", name)
	require.NoError(t, db.QueryRow("SHOW CREATE TABLE products").Scan(&name, &ddl))
	_, err = db.Exec(ddl)
	require.NoError(t, err)
	rows, err := db.Query("describe products")
	require.NoError(t, err)
	defer rows.Close()
	fields := map[string]string{}
	for rows.Next() {
		var field, typ string
		require.NoError(t, rows.Scan(&field, &typ))
		fields[field] = typ
	}
	assert.NoError(t, rows.Err())
	assert.Equal(t, map[string]string{"_id": "TEXT", "name": "TEXT", "status": "TEXT CHECK (status IN ('active','it''s here'))", "embedding": "VECTOR8(2)"}, fields)
	_, err = db.Exec("INSERT INTO products(status) VALUES ('unknown')")
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	assert.NoError(t, db.Close())
	_, err = store.Open(ctx, "products", nil)
	assert.NoError(t, err)
}

func TestQueries(t *testing.T) {
	db, _ := database(t)
	ctx := t.Context()
	_, err := db.Exec("CREATE TABLE products(name TEXT, status TEXT CHECK (status IN ('active','old')), price REAL CHECK (price >= 0), embedding VECTOR32(2), created DATETIME)")
	require.NoError(t, err)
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
	result, err := db.Exec("UPDATE products SET status = ? WHERE _id = ?", "old", id)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	assert.EqualValues(t, 1, affected)
	var count int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM products WHERE status='active'").Scan(&count))
	assert.Equal(t, 2, count)
	_, err = db.Exec("DELETE FROM products WHERE _id = ?", id)
	require.NoError(t, err)
	assert.ErrorIs(t, db.QueryRow("SELECT name FROM products WHERE _id=?", id).Scan(&name), sql.ErrNoRows)
}

func TestErrors(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE items(name TEXT)")
	require.NoError(t, err)
	_, err = db.Begin()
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
	assert.ErrorIs(t, db.QueryRowContext(ctx, "SHOW TABLES").Scan(&count), context.Canceled)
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
	require.NoError(t, reader.QueryRow("SHOW TABLES").Scan(&name))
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
	_, err := db.Exec("CREATE TABLE docs(title TEXT, vec VECTOR16(2))")
	require.NoError(t, err)
	for _, title := range []string{"alpha", "beta"} {
		_, err = db.Exec("INSERT INTO docs(title,vec) VALUES (?,?)", title, []float32{1, 0})
		require.NoError(t, err)
	}
	_, err = db.Exec("INSERT INTO docs(title) VALUES ('empty')")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE facts (n INTEGER, active BOOLEAN, data BLOB, meta JSON, price REAL, created DATETIME)")
	require.NoError(t, err)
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
	_, err = db.Exec("UPDATE facts SET n=-9223372036854775808, active=false, data=X'', meta='null' WHERE _id=?", id)
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE facts(n INTEGER, active BOOLEAN, data BLOB, meta JSON, vec VECTOR32(2))")
	require.NoError(t, err)
	for i := range 3 {
		_, err = db.Exec("INSERT INTO facts(n,active,data,meta,vec) VALUES(?,?,?,?,?)", int64(1<<53)+int64(i), i != 0, []byte{byte(i)}, []byte(`[1,2]`), []float32{float32(i), 1})
		require.NoError(t, err)
	}
	_, err = db.Exec("INSERT INTO facts(n) VALUES (0)")
	require.NoError(t, err)
	var total int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM facts WHERE meta IS NULL").Scan(&total))
	assert.Equal(t, 1, total)
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM facts WHERE active").Scan(&total))
	assert.Equal(t, 2, total)
	rows, err := db.Query("SELECT data,vec FROM facts WHERE n>0 ORDER BY n DESC LIMIT 3")
	require.NoError(t, err)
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
	_, err := db.Exec(`CREATE TABLE items (name TEXT CHECK (length(name) BETWEEN 1 AND 4), qty INTEGER CHECK (qty >= -2 AND qty < 5), ok BOOLEAN CHECK (ok = TRUE))`)
	require.NoError(t, err)
	var id string
	require.NoError(t, db.QueryRow("INSERT INTO items(name,qty,ok) VALUES ('café',1,true) RETURNING _id").Scan(&id))
	_, err = db.Exec("UPDATE items SET qty = 5 WHERE _id = ?", id)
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
	for _, width := range []int{8, 16, 32} {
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
		require.InDeltaSlice(t, []float64{1 - math.Sqrt(0.5), 1 + math.Sqrt(0.5)}, distances, 1e-14)
		rows, err := db.Query("SELECT name, cosine_distance(vec, ?) AS d FROM "+name+" WHERE vec IS NOT NULL ORDER BY d", query)
		require.NoError(t, err)
		var labels []string
		var scores []float64
		for rows.Next() {
			var label string
			var score sql.NullFloat64
			require.NoError(t, rows.Scan(&label, &score))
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
	_, err := db.Exec(`CREATE TABLE products (
 name TEXT CHECK (lower(name) = name), price REAL, qty INTEGER CHECK (qty % 2 = 0), active BOOLEAN, cost REAL, vec VECTOR32(2))`)
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO products (name,qty) VALUES ('Ada',2)")
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	_, err = db.Exec("INSERT INTO products (name,qty) VALUES ('ada',3)")
	assert.ErrorIs(t, err, table.ErrInvalidValue)
	for i, name := range []string{"apple", "almond", "pear"} {
		_, err = db.Exec("INSERT INTO products(name,price,qty,active,cost,vec) VALUES(?,?,?,?,?,?)", name, 2.5+float64(i), 2*(i+1), true, 1, []float32{1, 0})
		require.NoError(t, err)
	}
	_, err = db.Exec("INSERT INTO products(name) VALUES('absent')")
	require.NoError(t, err)
	stmt, err := db.Prepare(`SELECT upper(name), price * qty + ? AS total, CASE WHEN qty >= ? THEN 'bulk' ELSE 'small' END
 FROM products WHERE active AND price > cost AND qty IN (?,?) AND price BETWEEN ? AND ? AND lower(name) LIKE ?
 ORDER BY total DESC LIMIT ?`)
	require.NoError(t, err)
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
	_, err = db.Exec(ddl)
	require.NoError(t, err)
	tbl, err := store.Open(t.Context(), "products", nil)
	require.NoError(t, err)
	_, receipt := tbl.Insert(t.Context(), func(r *table.Row) error { return r.Set("qty", 5) })
	assert.ErrorIs(t, receipt.Wait(), table.ErrInvalidValue)
}

func TestExpressionErrors(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE facts (n INTEGER, name TEXT)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO facts (n,name) VALUES (?,'x')", int64(math.MaxInt64))
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE items (qty INTEGER CHECK (qty % 2 = 0), price REAL)")
	require.NoError(t, err)
	var id string
	require.NoError(t, db.QueryRow("INSERT INTO items(qty,price) VALUES (2, 1.5) RETURNING _id").Scan(&id))
	_, err = db.Exec("UPDATE items SET qty=qty+?, price=price*qty WHERE _id=?", 2, id)
	require.NoError(t, err)
	for _, q := range []string{"price=0,qty=qty+1", "qty=qty+9223372036854775807", "price=price/0"} {
		_, err = db.Exec("UPDATE items SET "+q+" WHERE _id=?", id)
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
	_, err := db.Exec("CREATE TABLE sales (dept TEXT, qty INTEGER, price REAL, active BOOLEAN)")
	require.NoError(t, err)
	check := func(query string, want [][]any, args ...any) {
		t.Helper()
		rows, err := db.Query(query, args...)
		require.NoError(t, err, query)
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
		_, err = db.Exec("INSERT INTO sales(dept,qty,price,active) VALUES (" + values + ")")
		require.NoError(t, err)
	}
	for range 2 {
		_, err = db.Exec("INSERT INTO sales(active) VALUES (false)")
		require.NoError(t, err)
	}
	check("SELECT count(*),count(qty),count(distinct qty),sum(qty),sum(distinct qty),avg(qty),min(dept),max(price),min(active) FROM sales", [][]any{{int64(6), int64(4), int64(3), int64(10), int64(8), 2.5, "a", 3.5, false}})
	check("SELECT dept,COUNT(*),sum(qty),avg(price) FROM sales GROUP BY dept ORDER BY dept", [][]any{{nil, int64(2), nil, nil}, {"a", int64(2), int64(4), 2.5}, {"b", int64(2), int64(6), 1.5}})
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
	_, err := db.Exec("CREATE TABLE ranks (name TEXT, tier INTEGER, score REAL, vec VECTOR32(2))")
	require.NoError(t, err)
	for _, q := range []string{
		"(name,tier,score) VALUES ('a',1,1)",
		"(name,tier,score) VALUES ('b',1,3)",
		"(name,tier) VALUES ('c',1)",
		"(name,tier,score) VALUES ('d',2,5)",
		"(name,score) VALUES ('e',2)",
		"(name) VALUES ('f')",
		"(name,tier,score) VALUES ('g',1,3)",
	} {
		_, err = db.Exec("INSERT INTO ranks " + q)
		require.NoError(t, err)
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
			rows, err := db.Query("SELECT name FROM ranks ORDER BY " + tc.order)
			require.NoError(t, err)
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
	stmt, err := db.Prepare("SELECT name, tier * ? AS priority FROM ranks WHERE name != ? ORDER BY priority NULLS LAST, score * ? DESC, name LIMIT ? OFFSET ?")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE moments (stamp TEXT)")
	require.NoError(t, err)
	first := time.Date(1500, 1, 1, 0, 0, 0, 99, time.UTC)
	last := time.Date(2500, 1, 1, 0, 0, 0, 2, time.UTC)
	for _, d := range []time.Time{last, first, last.Add(-1), first} {
		_, err := db.Exec("INSERT INTO moments (stamp) VALUES (?)", d.Format(time.RFC3339Nano))
		require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE scores (n INTEGER)")
	require.NoError(t, err)
	for i := range 100 {
		_, err = db.Exec("INSERT INTO scores(n) VALUES (?)", i)
		require.NoError(t, err)
	}
	for _, limit := range []int{1, 10, 70, 100} {
		rows, err := db.Query("SELECT n FROM scores ORDER BY n%3 DESC, n%5, n DESC LIMIT ? OFFSET 3", limit)
		require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE items (n INTEGER CHECK (n >= 0), label TEXT)")
	require.NoError(t, err)
	rows, err := db.Query("INSERT INTO items(n,label) VALUES (?,upper(?)),(?,?),(?,?) RETURNING _id,n*2", 1, "a", 2, "b", 3, "c")
	require.NoError(t, err)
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
	r, err := db.Exec("UPDATE items SET label=upper(label) WHERE n<10")
	require.NoError(t, err)
	count, err := r.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)
	require.NoError(t, db.QueryRow("DELETE FROM items WHERE label='B' RETURNING n").Scan(&n))
	assert.Equal(t, 2, n)
	r, err = db.Exec("INSERT INTO items(n,label) SELECT n+?,label FROM items WHERE n>?", 1, 0)
	require.NoError(t, err)
	count, err = r.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)
	_, err = db.Exec("INSERT INTO items(n) VALUES(4),(-1),(5)")
	require.ErrorIs(t, err, table.ErrInvalidValue)
	assert.ErrorContains(t, err, "confirmed rows: 1")
	r, err = db.Exec("DELETE FROM items WHERE TRUE")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE docs (doc JSON, stamp DATETIME)")
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO docs(doc,stamp) VALUES ('{"a":[{"n":42}]}',datetime(?,'unixepoch'))`, 0)
	require.NoError(t, err)
	require.NoError(t, db.QueryRow(`SELECT json_extract(d.doc,?),strftime('%Y',d.stamp) FROM docs d WHERE d.doc ->> '$.a[0].n' > ?`, "$.a[0].n", 10).Scan(&i, &text))
	assert.Equal(t, int64(42), i)
	assert.Equal(t, "1970", text)
}

func TestStreaming(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE readings (n INTEGER)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO readings(n) VALUES(1),(2),(3)")
	require.NoError(t, err)
	stmt, err := db.Prepare("SELECT n+? FROM readings WHERE n*2>=?")
	require.NoError(t, err)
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
	rows, err = db.Query("SELECT n+9223372036854775807 FROM readings")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE docs(doc JSON)")
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO docs(doc) VALUES ('{"v":0}'),('{"v":false}'),('{"v":""}'),('{}')`)
	require.NoError(t, err)
	for _, prefix := range []string{"SELECT", "SELECT DISTINCT"} {
		rows, err := db.Query(prefix + " json_extract(doc,'$.v') AS v FROM docs ORDER BY v NULLS LAST")
		require.NoError(t, err)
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
	stmt, err := db.Prepare("SELECT table_name FROM information_schema.tables WHERE table_schema='main'")
	require.NoError(t, err)
	defer stmt.Close()
	var name string
	require.ErrorIs(t, stmt.QueryRow().Scan(&name), sql.ErrNoRows)
	_, err = db.Exec("CREATE TABLE books (price REAL, title TEXT)")
	require.NoError(t, err)
	require.NoError(t, stmt.QueryRow().Scan(&name))
	require.Equal(t, "books", name)
	t.Run("catalog star", func(t *testing.T) {
		rows, err := db.Query("SELECT * FROM information_schema.columns WHERE ordinal_position=1")
		require.NoError(t, err)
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
	rows, err := db.Query("SELECT column_name,ordinal_position FROM information_schema.columns WHERE table_name=? ORDER BY ordinal_position DESC", "books")
	require.NoError(t, err)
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
	rows, err = db.Query("SELECT price AS cost,title FROM books")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE items (name TEXT)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO items(name) VALUES ('one'),('two')")
	require.NoError(t, err)
	value := []byte("before")
	rows, err := db.Query("SELECT ? FROM items LIMIT 1", value)
	require.NoError(t, err)
	defer rows.Close()
	clear(value)
	require.True(t, rows.Next())
	var got []byte
	require.NoError(t, rows.Scan(&got))
	assert.Equal(t, "before", string(got))
}

func TestBatchBoundary(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE batch_items(n INTEGER)")
	require.NoError(t, err)
	for _, query := range []string{
		"INSERT INTO batch_items(n) VALUES " + strings.Repeat("(1),", 128) + "(1)",
		"UPDATE batch_items SET n=n+1 WHERE TRUE",
		"DELETE FROM batch_items WHERE n=2",
	} {
		result, err := db.Exec(query)
		require.NoError(t, err)
		count, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(129), count)
	}
}

func TestExtensions(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE items (n INTEGER,name TEXT,doc JSON)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO items(n,name) VALUES(1,'Alpha'),(2,'Beta'),(3,'Gamma')")
	require.NoError(t, err)
	var n int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM items WHERE name ILIKE :pattern OR name ILIKE :pattern", sql.Named("pattern", "a%")).Scan(&n))
	assert.Equal(t, 1, n)
	require.NoError(t, db.QueryRow("SELECT count(*) FROM items WHERE name NOT ILIKE 'a%'").Scan(&n))
	assert.Equal(t, 2, n)
	require.NoError(t, db.QueryRow("UPDATE items SET n=n+:v WHERE TRUE ORDER BY n DESC LIMIT :max RETURNING n", sql.Named("max", 1), sql.Named("v", 10)).Scan(&n))
	assert.Equal(t, 13, n)
	res, err := db.Exec("DELETE FROM items WHERE TRUE ORDER BY n LIMIT ?", 1)
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE items(n INTEGER)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO items(n) VALUES(1),(2),(3)")
	require.NoError(t, err)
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
	rows, err := db.Query("SHOW FUNCTIONS")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE items(n INTEGER,name TEXT)")
	require.NoError(t, err)
	var id string
	require.NoError(t, db.QueryRow("INSERT INTO items(n,name) VALUES(1,'a') RETURNING _id").Scan(&id))
	stmt, err := db.Prepare("UPDATE items SET n=n+? WHERE _id=? OR _id=? RETURNING n")
	require.NoError(t, err)
	defer stmt.Close()
	got := 0
	for i := 1; i < 6; i++ {
		require.NoError(t, stmt.QueryRow(i, id, id).Scan(&got))
		assert.Equal(t, 1+i*(i+1)/2, got)
	}
	sel, err := db.Prepare("SELECT COUNT(*) FROM items WHERE n*2 >= ?")
	require.NoError(t, err)
	defer sel.Close()
	for _, v := range []int{32, 33, 1, 5000} {
		require.NoError(t, sel.QueryRow(v).Scan(&got))
		assert.Equal(t, v <= 32, got == 1)
	}
}

func TestSubsetPlans(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE items(n INTEGER,name TEXT)")
	require.NoError(t, err)
	rows, err := db.Query("INSERT INTO items(n,name) VALUES(1,'a'),(2,'A'),(3,'B') RETURNING _id")
	require.NoError(t, err)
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
	rows, err = db.Query("SELECT DISTINCT name COLLATE NOCASE FROM items")
	require.NoError(t, err)
	assert.Len(t, collectRows(t, rows), 2)
	require.NoError(t, db.QueryRow("SELECT SUM(n+9223372036854775806) FILTER (WHERE n=1) FROM items").Scan(&n))
	assert.Equal(t, int64(math.MaxInt64), int64(n))
	for _, q := range []string{"UPDATE items SET n=0 LIMIT 1", "DELETE FROM items LIMIT 1", "UPDATE items SET n=0 WHERE TRUE LIMIT -1"} {
		_, err = db.Exec(q)
		assert.Error(t, err, q)
	}
	require.NoError(t, db.QueryRow("SELECT sum(n) FROM items").Scan(&n))
	assert.Equal(t, 6, n)
}

func TestIDSelection(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE docs(n INTEGER)")
	require.NoError(t, err)
	rows, err := db.Query("INSERT INTO docs(n) VALUES(1),(2),(3) RETURNING _id")
	require.NoError(t, err)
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
		res, err := db.Exec(query, args...)
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		assert.Zero(t, n, query)
	}

	var n int
	require.NoError(t, db.QueryRow("UPDATE docs SET n=n+? WHERE n>? AND _id IN (?,?,?,NULL) AND _id=? AND n<? ORDER BY n LIMIT ? RETURNING n", 10, 0, b, a, b, b, 3, 1).Scan(&n))
	assert.Equal(t, 12, n)
	require.NoError(t, db.QueryRow("SELECT sum(n) FROM docs").Scan(&n))
	assert.Equal(t, 16, n)
	err = db.QueryRow("SELECT n FROM docs WHERE _id=NULL AND _id=?", 42).Scan(&n)
	assert.ErrorIs(t, err, table.ErrInvalidID)
}

func TestSQLAnalytics(t *testing.T) {
	db, _ := database(t)
	for _, q := range []string{
		"CREATE TABLE metrics(n INTEGER,word TEXT,active BOOLEAN)",
		"INSERT INTO metrics(n,word,active) VALUES(1,'A',true),(2,'a',false),(3,'B',true),(4,'c',true)",
		"INSERT INTO metrics(n) VALUES(5)",
	} {
		_, err := db.Exec(q)
		require.NoError(t, err)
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
	list, err := db.Prepare("SELECT count(*) FROM metrics WHERE word IN (?,?,?,?,?,?,?,?)")
	require.NoError(t, err)
	defer list.Close()
	for _, word := range []string{"a", "b", "A"} {
		require.NoError(t, list.QueryRow("B", "c", "x", "y", "z", "d", "e", word).Scan(&count))
		if word == "b" {
			assert.Equal(t, 2, count)
		} else {
			assert.Equal(t, 3, count)
		}
	}
	stmt, err := db.Prepare("SELECT count(*) FROM metrics WHERE (n,word) > (?,?)")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE docs(name TEXT,vec VECTOR32(2))")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO docs(name,vec) VALUES('first',?),('second',?)", []float32{3, 4}, []float32{1, 0})
	require.NoError(t, err)
	query := []float32{0, 4}
	var dot, norm, l2, sim float64
	var dims int
	var normalized, name string
	require.NoError(t, db.QueryRow("SELECT dot_product(vec,?),vector_norm(vec),l2_distance(vec,?),cosine_similarity(vec,?),vector_dimensions(vec),vector_normalize(vec) FROM docs WHERE name='first'", query, query, query).Scan(&dot, &norm, &l2, &sim, &dims, &normalized))
	assert.Equal(t, 16.0, dot)
	assert.Equal(t, 5.0, norm)
	assert.Equal(t, 3.0, l2)
	assert.Equal(t, 0.8, sim)
	assert.Equal(t, 2, dims)
	assert.JSONEq(t, "[0.6,0.8]", normalized)
	require.NoError(t, db.QueryRow("SELECT name FROM docs ORDER BY cosine_similarity(vec,?) + CASE WHEN name MATCH 'second' THEN 1 ELSE 0 END DESC LIMIT 1", query).Scan(&name))
	assert.Equal(t, "second", name)
	require.Error(t, db.QueryRow("SELECT dot_product(vec,?) FROM docs", []float32{1}).Scan(&dot))
}

func TestAgentControls(t *testing.T) {
	db, store := database(t)
	_, err := db.Exec("CREATE TABLE facts(n INTEGER,word TEXT)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO facts(n,word) VALUES(1,'A'),(2,'b'),(3,'c'),(4,'b')")
	require.NoError(t, err)
	var plan string
	require.NoError(t, db.QueryRow("EXPLAIN VALIDATE SELECT word FROM facts WHERE n>?", 1).Scan(&plan))
	assert.Contains(t, plan, "SCAN")
	var e *tablesql.Error
	err = db.QueryRow("EXPLAIN VALIDATE SELECT missing FROM facts").Scan(&plan)
	require.ErrorAs(t, err, &e)
	assert.Positive(t, e.Column)
	err = db.QueryRow("SELECT 1 +").Scan(&plan)
	require.ErrorAs(t, err, &e)
	assert.Equal(t, 1, e.Line)
	assert.Positive(t, e.Column)
	rows, err := db.Query("SHOW STATS FROM facts")
	require.NoError(t, err)
	stats := collectRows(t, rows)
	require.Len(t, stats, 2)
	assert.Equal(t, 3.0, stats[1]["distinct_values"])
	rows, err = db.Query("SHOW FUNCTIONS FULL")
	require.NoError(t, err)
	assert.Contains(t, collectRows(t, rows), map[string]any{"name": "corr", "kind": "aggregate", "signature": "corr(number, number)", "returns": "real"})
	rows, err = db.Query("EXPLAIN ANALYZE VERBOSE SELECT word,sum(n) FROM facts GROUP BY word ORDER BY 2")
	require.NoError(t, err)
	details := collectRows(t, rows)
	require.Len(t, details, 1)
	assert.Equal(t, 3.0, details[0]["groups"])
	assert.Equal(t, 3.0, details[0]["sorted"])
	assert.Positive(t, details[0]["peak_buffered_bytes"])
	rows, err = db.Query("EXPLAIN ANALYZE VERBOSE SELECT row_number() OVER (ORDER BY n) AS rn FROM facts ORDER BY rn DESC")
	require.NoError(t, err)
	details = collectRows(t, rows)
	require.Len(t, details, 1)
	assert.Equal(t, 8.0, details[0]["sorted"]) // Four rows each for the window and final ORDER BY.
	rows, err = db.Query("SELECT word,_id AS id FROM facts")
	require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE facts(n INTEGER,word TEXT)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO facts(n,word) VALUES(1,'A'),(2,'b'),(3,'c'),(4,'b')")
	require.NoError(t, err)
	stmt, err := db.Prepare("SELECT total(n),arg_min(word,n),arg_max(word,n),mode(word),percentile_disc(n,0.5),median(n),percentile(n,100),corr(n,n),covar_pop(n,n),covar_samp(n,n),weighted_avg(n,n),string_agg(word,',' ORDER BY n) FROM facts")
	require.NoError(t, err)
	defer stmt.Close()
	for range 3 {
		var total, disc, median, high, corr, pop, samp, avg float64
		var low, maxWord, mode, joined string
		require.NoError(t, stmt.QueryRow().Scan(&total, &low, &maxWord, &mode, &disc, &median, &high, &corr, &pop, &samp, &avg, &joined))
		assert.Equal(t, []string{"A", "b", "b", "A,b,c,b"}, []string{low, maxWord, mode, joined})
		assert.InDeltaSlice(t, []float64{10, 2, 2.5, 4, 1, 1.25, 5.0 / 3, 3}, []float64{total, disc, median, high, corr, pop, samp, avg}, 1e-8)
	}
}

func TestGroupReuse(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE scores(n INTEGER, label TEXT)")
	require.NoError(t, err)
	stmt, err := db.Prepare("SELECT median(n),percentile(n,100),group_concat(label ORDER BY n),mode(n) FROM scores")
	require.NoError(t, err)
	defer stmt.Close()
	for i := 1; i <= 5; i++ {
		_, err = db.Exec("INSERT INTO scores(n,label) VALUES (?,?)", i, fmt.Sprint(i))
		require.NoError(t, err)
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
	_, err := db.Exec("CREATE TABLE measures (i INTEGER, f REAL)")
	require.NoError(t, err)
	const exact = int64(1 << 53)
	_, err = db.Exec("INSERT INTO measures(i,f) VALUES(?,?)", exact+1, float64(exact))
	require.NoError(t, err)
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
