package sql_test

import (
	"database/sql"
	"github.com/stretchr/testify/require"
	"testing"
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
