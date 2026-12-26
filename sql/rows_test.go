package sql_test

import (
	"database/sql"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func collectRows(t *testing.T, rows *sql.Rows) []map[string]any {
	t.Helper()
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	var got []map[string]any
	for rows.Next() {
		vals := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range vals {
			dest[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(dest...))
		row := map[string]any{}
		for i, key := range columns {
			v := vals[i]
			if n, ok := v.(int64); ok {
				v = float64(n)
			}
			row[key] = v
		}
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	return got
}

func TestScanTypes(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE facts (active BOOLEAN, created DATETIME, data BLOB, meta JSON, vec VECTOR16(2))")
	require.NoError(t, err)
	const textType = "TEXT"
	for _, tc := range []struct {
		query, name string
		scan        reflect.Type
	}{
		{"SELECT active FROM facts", "BOOLEAN", reflect.TypeFor[bool]()},
		{"SELECT created FROM facts", "DATETIME", reflect.TypeFor[time.Time]()},
		{"SELECT data FROM facts", "BLOB", reflect.TypeFor[[]byte]()},
		{"SELECT meta FROM facts", "JSON", reflect.TypeFor[[]byte]()},
		{"SELECT vec FROM facts", "VECTOR", reflect.TypeFor[[]byte]()},
		{"SHOW TABLES", textType, reflect.TypeFor[string]()},
		{"SELECT NULL", "", reflect.TypeFor[any]()},
	} {
		t.Run(tc.query, func(t *testing.T) {
			rows, err := db.Query(tc.query)
			require.NoError(t, err)
			defer func() { assert.NoError(t, rows.Close()) }()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 1)
			assert.Equal(t, tc.name, cols[0].DatabaseTypeName())
			assert.Equal(t, tc.scan, cols[0].ScanType())
			if tc.query == "SHOW TABLES" {
				_, known := cols[0].Nullable()
				assert.False(t, known)
			}
		})
	}
}
