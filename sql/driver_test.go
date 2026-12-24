package sql_test

import (
	"context"
	"database/sql"
	"fmt"
	"math"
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
		"SELECT missing + 1 FROM facts", "SELECT n FROM facts WHERE name LIKE ?", "SELECT n FROM facts WHERE n IN (SELECT n FROM facts)",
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
