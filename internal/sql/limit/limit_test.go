package limit

import (
	"io"
	"testing"

	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLimits(t *testing.T) {
	m := Meter{Options: Options{MaxGroups: 2, MaxBufferedBytes: 16}}
	require.NoError(t, m.Group(1, 16))
	assert.Error(t, m.Group(3, 0))
	assert.Error(t, m.Reserve(1))
}

func TestAccounting(t *testing.T) {
	row := []any{nil, int64(7), "é", []byte{1, 2, 3}, []float32{1, 2}}
	assert.Equal(t, int64(5*16+13), RowBytes(row))
	m := Meter{Options: Options{MaxResultBytes: 21, MaxResultRows: 2}}
	require.NoError(t, Measure(&m, row))
	assert.Equal(t, int64(21), m.Bytes)
	assert.ErrorContains(t, Measure(&m, []string{"x"}), "exceeds 21 bytes")
	assert.ErrorContains(t, Measure(&m, row), "exceeds 2 rows")
	assert.Equal(t, int64(22), m.Bytes)
}

func TestRowBudgets(t *testing.T) {
	var disabled *Meter
	assert.NoError(t, disabled.Scan())
	assert.NoError(t, disabled.Group(1, 9))
	assert.NoError(t, disabled.Buffer(1))
	assert.NoError(t, disabled.Reserve(9))
	assert.NoError(t, disabled.Retain(nil, 0))

	m := Meter{Options: Options{MaxScannedRows: 1, MaxBufferedRows: 1, MaxBufferedBytes: 19}}
	require.NoError(t, m.Scan())
	assert.ErrorContains(t, m.Scan(), "scan exceeds 1 rows")
	require.NoError(t, m.Buffer(1))
	assert.ErrorContains(t, m.Buffer(2), "buffer exceeds 1 rows")
	require.NoError(t, m.Retain([]any{"ignored", "abc"}, 1))
	assert.Equal(t, int64(19), m.Memory)
	assert.ErrorContains(t, m.Retain([]any{nil}, 1), "buffer exceeds 19 bytes")
}

func TestFailure(t *testing.T) {
	assert.NoError(t, Failure("parse", nil))
	assert.ErrorIs(t, Failure("scan", io.EOF), io.EOF)
	cause := &ast.Error{Pos: ast.Pos{Line: 2, Column: 7}}
	err := Failure("parse", cause)
	var failure *Error
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, 2, failure.Line)
	assert.Equal(t, 7, failure.Column)
	assert.ErrorIs(t, failure, cause)
	assert.Same(t, err, Failure("outer", err))
}
