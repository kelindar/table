package compound

import (
	"testing"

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
	assert.NotEqual(t, encode(nil, []any{"a", "bc"}), encode(nil, []any{"ab", "c"}))
}
