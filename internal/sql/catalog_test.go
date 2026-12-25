package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogAccess(t *testing.T) {
	for _, q := range []string{"DELETE FROM information_schema.tables WHERE TRUE", "SELECT * FROM information_schema.users", "UPDATE information_schema.columns SET x=1 WHERE TRUE RETURNING *"} {
		_, err := Parse(q)
		require.Error(t, err, q)
	}
}

func TestCatalogRefresh(t *testing.T) {
	const books = "books"
	const textType = "TEXT"
	engine, _ := testEngine(t)
	stmt, err := Parse("SELECT table_name FROM information_schema.tables ORDER BY table_name DESC LIMIT 100")
	require.NoError(t, err)
	stmt.Prepare()
	for _, tc := range []struct {
		ddl  string
		want []any
	}{
		{"CREATE TABLE books(title TEXT CHECK (length(title)>0))", []any{books}},
		{"CREATE TABLE authors(name TEXT)", []any{books, "authors"}},
	} {
		_, err := runSQL(t, engine, tc.ddl)
		require.NoError(t, err)
		rows, err := stmt.Run(t.Context(), engine, nil, true)
		require.NoError(t, err)
		require.Equal(t, tc.want, rows.Values)
	}
	columns, err := runSQL(t, engine, "SELECT column_name, data_type, ordinal_position FROM information_schema.columns WHERE table_name='books' ORDER BY ordinal_position")
	require.NoError(t, err)
	require.Equal(t, []any{"_id", textType, int64(1), "title", textType, int64(2)}, columns.Values)
	tables, err := runSQL(t, engine, "SHOW TABLES")
	require.NoError(t, err)
	require.Equal(t, []any{"authors", books}, tables.Values)
	_, err = runSQL(t, engine, "SELECT unknown FROM information_schema.columns")
	require.ErrorContains(t, err, "unknown catalog column")
}
