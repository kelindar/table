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
	out := streamRows(t.Context(), next, Result{}, []record.Expression{f}, nil, 1, 2, nil, nil, nil)
	require.Zero(t, calls)
	dest := make([]driver.Value, 1)
	require.NoError(t, out.Next(dest))
	require.Equal(t, int64(3), dest[0])
	require.ErrorIs(t, out.Next(dest), io.EOF)
	require.Equal(t, 3, calls)
}
