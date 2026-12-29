package compound

import (
	"testing"

	"github.com/kelindar/table/internal/sql/limit"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSetKeys(t *testing.T) {
	rows := func(v ...any) Result { return Result{Columns: []string{"n"}, Kinds: []string{"scalar"}, Values: v} }
	op := &ast.SelectStatement{Intersect: ast.Pos{Line: 1, Column: 1}}
	out, err := combine(t.Context(), op, rows(int64(1), nil, nil, int64(2), "1"), rows(1.0, nil), nil)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(1), nil}, out.Values)
	assert.NotEqual(t, encode(nil, []any{"a", "bc"}, nil), encode(nil, []any{"ab", "c"}, nil))
}

// INTERSECT only stores the right side. Misses and duplicate matches
// on the left must not count as new groups or allocate another key.
func TestIntersectBudget(t *testing.T) {
	op := &ast.SelectStatement{Intersect: ast.Pos{Line: 1}}
	rows := func(v ...any) Result { return Result{Columns: []string{"value"}, Kinds: []string{"text"}, Values: v} }
	left := func() Result { return rows("miss", "miss", "keep", "keep", "miss") }
	right := rows("keep", "keep")
	for _, opts := range []limit.Options{{MaxGroups: 1}, {MaxBufferedBytes: 64}} {
		m := &limit.Meter{Options: opts}
		out, err := combine(t.Context(), op, left(), right, m)
		require.NoError(t, err)
		assert.Equal(t, []any{"keep"}, out.Values)
		assert.Equal(t, 1, m.Groups)
		_, err = combine(t.Context(), op, left(), rows("first", "second"), &limit.Meter{Options: opts})
		require.Error(t, err)
	}
}

func TestSetBuffers(t *testing.T) {
	rows := func(v ...any) Result { return Result{Columns: []string{"n"}, Kinds: []string{"integer"}, Values: v} }
	pos := ast.Pos{Line: 1}
	for _, tc := range []struct {
		op   ast.SelectStatement
		want []any
	}{
		{ast.SelectStatement{Union: pos}, []any{int64(2), int64(3), int64(1)}},
		{ast.SelectStatement{Intersect: pos}, []any{int64(2)}},
		{ast.SelectStatement{Except: pos}, []any{int64(1)}},
	} {
		left := rows(int64(1), int64(2), int64(2))
		right := rows(int64(2), int64(2), int64(3))
		out, err := combine(t.Context(), &tc.op, left, right, nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, out.Values)
		if tc.op.Union.IsValid() {
			require.Same(t, &right.Values[0], &out.Values[0])
		} else {
			require.Same(t, &left.Values[0], &out.Values[0])
			require.Nil(t, left.Values[1])
			require.Equal(t, []any{int64(2), int64(2), int64(3)}, right.Values)
		}
	}
	empty, err := combine(t.Context(), &ast.SelectStatement{Intersect: pos}, rows(int64(1)), rows(int64(2)), nil)
	require.NoError(t, err)
	require.Nil(t, empty.Values)
	left := rows(make([]any, 2048)...)
	left.Values[0] = int64(1)
	out, err := combine(t.Context(), &ast.SelectStatement{Intersect: pos}, left, rows(int64(1)), nil)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, out.Values)
	require.Less(t, cap(out.Values), len(left.Values))
}
