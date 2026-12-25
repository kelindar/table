package sql

import (
	"database/sql/driver"
	"io"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/require"
)

func TestStreamLimit(t *testing.T) {
	calls := 0
	next := func() (table.Row, bool) { calls++; return table.Row{}, true }
	f := record.Expression{Read: func(*table.RowReader) any { return int64(calls) }}
	stream := rowStream{reader: new(table.RowReader), next: next, fields: []record.Expression{f}, limit: 1, offset: 2}
	read := stream.rows(t.Context())
	require.Zero(t, calls)
	dest := make([]driver.Value, 1)
	require.NoError(t, read(dest))
	require.Equal(t, int64(3), dest[0])
	require.ErrorIs(t, read(dest), io.EOF)
	require.Equal(t, 3, calls)
}

func TestWideProjection(t *testing.T) {
	fields := make([]record.Expression, 8)
	for i, name := range []string{"a", "b", "c", "_id", "e", "f", "g", "h"} {
		fields[i].Name = name
	}
	wide := planWide(fields)
	require.NotNil(t, wide)
	require.Equal(t, 3, wide.id)
	next := func() (table.Row, bool) { return table.Row{}, true }
	stream := rowStream{reader: new(table.RowReader), next: next, fields: fields, limit: 1, wide: wide}
	read := stream.rows(t.Context())
	dest := make([]driver.Value, len(fields))
	require.NoError(t, read(dest))
	require.Equal(t, "", dest[3])
	require.ErrorIs(t, read(dest), io.EOF)
	for _, field := range []record.Expression{{Name: "_id"}, {Name: "e"}, {Name: "x", Kind: "json"}, {Name: "cosine_distance"}, {}} {
		fields[0] = field
		require.Nil(t, planWide(fields))
	}
}
