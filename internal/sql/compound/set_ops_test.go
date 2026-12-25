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
	left := rows("miss", "miss", "keep", "keep", "miss")
	right := rows("keep", "keep")
	for _, opts := range []limit.Options{{MaxGroups: 1}, {MaxBufferedBytes: 64}} {
		m := &limit.Meter{Options: opts}
		out, err := combine(t.Context(), op, left, right, m)
		require.NoError(t, err)
		assert.Equal(t, []any{"keep"}, out.Values)
		assert.Equal(t, 1, m.Groups)
		_, err = combine(t.Context(), op, left, rows("first", "second"), &limit.Meter{Options: opts})
		require.Error(t, err)
	}
}
