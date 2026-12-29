package sql

import (
	"database/sql/driver"
	"io"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func directScanner(t *testing.T, r Result) driver.RowsColumnScanner {
	t.Helper()
	scanner, ok := r.Cursor.(driver.RowsColumnScanner)
	require.True(t, ok)
	return scanner
}

func TestDriverRows(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(n INTEGER)")
	mustRun(t, e, "INSERT INTO samples(n) VALUES(1),(2),(3)")
	pageValues(t, mustRun(t, e, "SELECT n FROM samples ORDER BY n"))
	stmt := mustPrepare(t, "SELECT n FROM samples WHERE n>=? ORDER BY n")
	open := func(start int64) driver.RowsColumnScanner {
		r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: start}}, true)
		require.NoError(t, err)
		rows := stmt.Rows(r)
		require.Same(t, r.Cursor, rows)
		return directScanner(t, r)
	}
	first, second := open(1), open(2)
	require.NoError(t, first.NextRow())
	require.NoError(t, second.NextRow())
	require.NoError(t, second.Close())
	third := open(3)
	require.Equal(t, []string{"n"}, first.Columns())
	var n int64
	require.NoError(t, first.ScanColumn(driver.ScanContext{}, 0, &n))
	require.Equal(t, int64(1), n)
	require.NoError(t, first.Close())

	dest := make([]driver.Value, 1)
	require.NoError(t, third.Next(dest))
	require.Equal(t, int64(3), dest[0])
	require.ErrorIs(t, third.Next(dest), io.EOF)
	require.NoError(t, third.Close())
}

func TestBufferedRows(t *testing.T) {
	stmt := mustParse(t, "SELECT _id, embedding FROM samples")
	rows := stmt.Rows(Result{
		Columns: []string{"_id", "embedding"},
		Kinds:   []string{kindText, kindVector},
		Values:  []any{"a", []float32{1, 2}, "b", []float32{float32(math.NaN())}},
	})
	_, direct := rows.(driver.RowsColumnScanner)
	require.False(t, direct)
	dest := make([]driver.Value, 2)
	require.NoError(t, rows.Next(dest))
	require.Equal(t, []driver.Value{"a", []byte("[1,2]")}, dest)
	require.ErrorContains(t, rows.Next(dest), "NaN")
	require.ErrorIs(t, rows.Next(dest), io.EOF)
	require.NoError(t, rows.Close())
}

func TestRowMetadata(t *testing.T) {
	stmt := mustParse(t, "SELECT * FROM samples")
	r := driverRows{statement: &stmt, columns: []string{"_id", "v"}}
	require.Equal(t, "TEXT", r.ColumnTypeDatabaseTypeName(0))
	_, known := r.ColumnTypeNullable(0)
	require.False(t, known)

	r.kinds = []string{kindText, kindText}
	nullable, known := r.ColumnTypeNullable(1)
	require.True(t, nullable && known)
	for _, tc := range []struct {
		kind, name string
		scan       reflect.Type
	}{
		{kindText, plainText, reflect.TypeFor[string]()},
		{kindNumber, "REAL", reflect.TypeFor[float64]()},
		{kindInteger, "INTEGER", reflect.TypeFor[int64]()},
		{kindBool, "BOOLEAN", reflect.TypeFor[bool]()},
		{"date", "DATETIME", reflect.TypeFor[time.Time]()},
		{"blob", "BLOB", reflect.TypeFor[[]byte]()},
		{kindJSON, "JSON", reflect.TypeFor[[]byte]()},
		{kindVector, "VECTOR", reflect.TypeFor[[]byte]()},
		{"null", "", reflect.TypeFor[any]()},
	} {
		r.kinds[1] = tc.kind
		require.Equal(t, tc.name, r.ColumnTypeDatabaseTypeName(1))
		require.Equal(t, tc.scan, r.ColumnTypeScanType(1))
	}
}

// Buffered rows stay private through partial reads, overlapping queries and Close.
func TestGroupRows(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(n INTEGER)")
	mustRun(t, e, "INSERT INTO samples(n) VALUES(1),(2),(3)")
	stmt := mustPrepare(t, "SELECT n, SUM(n) FROM samples WHERE n >= ? GROUP BY n ORDER BY n")
	open := func(start int64) driver.Rows {
		r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: start}}, true)
		require.NoError(t, err)
		require.NotNil(t, r.Release)
		rows := stmt.Rows(r)
		require.IsType(t, &driverRows{}, rows)
		require.Same(t, r.Cursor, rows)
		return rows
	}
	a, b := open(1), open(2)
	dest := make([]driver.Value, 2)
	check := func(r driver.Rows, n int64) {
		require.NoError(t, r.Next(dest))
		require.Equal(t, []driver.Value{n, n}, dest)
	}
	check(a, 1)
	check(b, 2)
	require.NoError(t, a.Close())
	c := open(3)
	check(b, 3)
	require.ErrorIs(t, b.Next(dest), io.EOF)
	require.NoError(t, b.Close())
	check(c, 3)
	require.ErrorIs(t, c.Next(dest), io.EOF)
	require.NoError(t, c.Close())
}
