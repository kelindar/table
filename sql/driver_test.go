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
