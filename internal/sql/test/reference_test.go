package test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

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

func databases(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	db, _ := database(t)
	ref, err := reference()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ref.Close()) })
	return db, ref
}

func execBoth(t *testing.T, db, ref *sql.DB, q string, args ...any) {
	t.Helper()
	for _, d := range []*sql.DB{ref, db} {
		_, err := d.ExecContext(t.Context(), q, args...)
		require.NoError(t, err, q)
	}
}

func compare(t *testing.T, db, ref *sql.DB, q string, args ...any) {
	t.Helper()
	expected, err := ref.QueryContext(t.Context(), q, args...)
	require.NoError(t, err, q)
	defer expected.Close()
	actual, err := db.QueryContext(t.Context(), q, args...)
	require.NoError(t, err, q)
	defer actual.Close()
	compareRows(t, actual, expected, q)
}

func comparePrepared(t *testing.T, db, ref *sql.Stmt, q string, args ...any) {
	t.Helper()
	expected, err := ref.QueryContext(t.Context(), args...)
	require.NoError(t, err, q)
	defer expected.Close()
	actual, err := db.QueryContext(t.Context(), args...)
	require.NoError(t, err, q)
	defer actual.Close()
	compareRows(t, actual, expected, q)
}

func compareRows(t *testing.T, actual, expected *sql.Rows, q string) {
	t.Helper()
	names, err := expected.Columns()
	require.NoError(t, err)
	got, err := actual.Columns()
	require.NoError(t, err)
	require.Equal(t, names, got, q)
	read := func(rows *sql.Rows) []any {
		cells := make([]any, len(names))
		dest := make([]any, len(names))
		for i := range cells {
			dest[i] = &cells[i]
		}
		require.NoError(t, rows.Scan(dest...), q)
		for i, v := range cells {
			switch x := v.(type) {
			case bool:
				cells[i] = int64(0)
				if x {
					cells[i] = int64(1)
				}
			case []byte:
				cells[i] = string(x)
			}
		}
		return cells
	}
	for n := 0; ; n++ {
		a, b := actual.Next(), expected.Next()
		require.Equal(t, b, a, "%s row %d", q, n)
		if !a {
			break
		}
		x, y := read(actual), read(expected)
		for i := range x {
			if f, ok := y[i].(float64); ok {
				require.InDelta(t, f, x[i], 1e-9, "%s row %d col %s", q, n, names[i])
			} else {
				require.Equal(t, y[i], x[i], "%s row %d col %s", q, n, names[i])
			}
		}
	}
	require.NoError(t, expected.Err(), q)
	require.NoError(t, actual.Err(), q)
}

// SQLite can defer evaluation until Next. Check both immediate and iteration errors.
func TestSQLiteErrors(t *testing.T) {
	db, ref := databases(t)
	execBoth(t, db, ref, "CREATE TABLE bad(n INTEGER,doc TEXT)")
	execBoth(t, db, ref, "INSERT INTO bad(n,doc) VALUES (9223372036854775807,'[1]'),(1,'{')")
	for name, q := range map[string]string{
		"overflow": "SELECT sum(n) FROM bad",
		"abs":      "SELECT abs(-9223372036854775808)",
		"document": "SELECT json_extract(doc,'$[0]') FROM bad",
		"path":     "SELECT json_extract('[1]','bad')",
		"escape":   "SELECT 'abc' LIKE 'a%' ESCAPE 'xx'",
		"arity":    "SELECT coalesce(1)",
		"compound": "SELECT 1 UNION ALL SELECT 1,2",
		"frame":    "SELECT sum(n) OVER (ORDER BY n ROWS -1 PRECEDING) FROM bad",
		"buckets":  "SELECT ntile(0) OVER (ORDER BY n) FROM bad",
		"nested":   "SELECT max(sum(n)) FROM bad",
		"ordinal":  "SELECT n FROM bad ORDER BY 2",
		"misuse":   "SELECT n FROM bad WHERE row_number() OVER (ORDER BY n)=1",
	} {
		t.Run(name, func(t *testing.T) {
			for _, d := range []*sql.DB{ref, db} {
				rows, err := d.QueryContext(t.Context(), q)
				if err == nil {
					for rows.Next() {
					}
					err = rows.Err()
					require.NoError(t, rows.Close())
				}
				require.Error(t, err, "%T accepted %s", d.Driver(), q)
			}
		})
	}
}

func TestColumnBlocks(t *testing.T) {
	db, ref := databases(t)
	execBoth(t, db, ref, "CREATE TABLE items(n INTEGER, title TEXT, price REAL)")
	for batch := range 11 {
		var values []string
		for i := range 100 {
			n := batch*100 + i
			values = append(values, fmt.Sprintf("(%d,'title %d',%d.25)", n, n%13, n))
		}
		execBoth(t, db, ref, "INSERT INTO items(n,title,price) VALUES "+strings.Join(values, ","))
	}
	execBoth(t, db, ref, "INSERT INTO items(n) VALUES (-1)")
	execBoth(t, db, ref, "UPDATE items SET price=price+1 WHERE n%17=0")
	execBoth(t, db, ref, "DELETE FROM items WHERE n%19=0")
	compare(t, db, ref, "SELECT n,title,price FROM items WHERE n<5 OR n>990 ORDER BY n")
	compare(t, db, ref, "SELECT title,count(*) AS total,sum(price) AS amount,max(n) AS last_n FROM items GROUP BY title ORDER BY title")
	compare(t, db, ref, "SELECT n FROM items WHERE title LIKE 'title 1%' ORDER BY price DESC,n LIMIT 20 OFFSET 3")
}

func TestColumnVectorSQL(t *testing.T) {
	ctx := t.Context()
	db, store := database(t)
	docs, err := store.Open(ctx, "docs", table.Schema{"n": "INTEGER", "v": "VECTOR16(2)"})
	require.NoError(t, err)
	var winner string
	for n := range 1025 {
		row, receipt := docs.Insert(ctx, func(r *table.Row) error {
			if err := r.Set("n", n); err != nil || n%2 != 0 {
				return err
			}
			if n == 42 || n == 1024 {
				return r.Set("v", []float32{1, 0})
			}
			return r.Set("v", []float32{0, 1})
		})
		if n == 42 {
			winner = row.ID()
		}
		if n == 1024 {
			require.NoError(t, receipt.Wait())
		}
	}
	stmt, err := db.PrepareContext(ctx, "SELECT n,cosine_distance(v,?) AS d FROM docs WHERE v IS NOT NULL AND n>=? ORDER BY d,n LIMIT 1")
	require.NoError(t, err)
	defer stmt.Close()
	check := func(minimum, want int) {
		t.Helper()
		var n int
		var distance float64
		require.NoError(t, stmt.QueryRowContext(ctx, []float32{1, 0}, minimum).Scan(&n, &distance))
		require.Equal(t, want, n)
		require.InDelta(t, 0, distance, 1e-6)
	}
	check(0, 42)
	check(43, 1024)
	require.NoError(t, docs.Delete(ctx, winner).Wait())
	check(0, 1024)
	require.NoError(t, docs.Restore(ctx, winner).Wait())
	check(0, 42)
}
