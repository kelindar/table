package sql

import (
	"database/sql/driver"
	"strings"
	"testing"

	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExplain(t *testing.T) {
	for query, step := range map[string]string{
		"EXPLAIN DELETE FROM t WHERE TRUE":                       "SCAN t -> FILTER -> DELETE",
		"EXPLAIN QUERY PLAN SELECT * FROM t WHERE ?=_id AND x>0": "SEARCH t USING _id (1 keys) -> FILTER",
		"EXPLAIN SELECT x FROM t ORDER BY x LIMIT 1":             "SCAN t -> TOP N -> LIMIT",
		"EXPLAIN SELECT x FROM t":                                "SCAN t -> STREAM",
	} {
		s, err := Parse(query)
		require.NoError(t, err)
		out, err := s.Run(t.Context(), &Engine{}, nil, true)
		require.NoError(t, err)
		assert.Equal(t, []any{step}, out.Values)
	}
}

func TestPlanBindings(t *testing.T) {
	s, err := Parse("SELECT ?+1, upper(?)")
	require.NoError(t, err)
	s.Prepare()
	for _, i := range []int64{1, 1, 2, 1} {
		out, err := s.Run(t.Context(), &Engine{}, []driver.NamedValue{{Value: i}, {Value: "hi"}}, true)
		require.NoError(t, err)
		assert.Equal(t, []any{i + 1, "HI"}, out.Values)
	}
}

func TestStringSlots(t *testing.T) {
	tree, err := Parse("SELECT lower(?)")
	require.NoError(t, err)
	x := tree.node.(*ast.SelectStatement).Columns[0].Expr
	state := newExecution().(*execution)
	var slot *parameter
	for _, s := range []string{"A", "B", "A"} {
		b := binder{execution: state, evalErr: &state.err, args: []driver.NamedValue{{Value: s}}}
		f, err := b.compiled(t.Context(), x)
		require.NoError(t, err)
		assert.Equal(t, strings.ToLower(s), f.value(nil))
		require.Len(t, state.text, 1)
		if slot != nil {
			assert.Same(t, slot, state.text[0])
		}
		slot = state.text[0]
		state.reset()
		assert.Empty(t, slot.value)
	}
}

func TestTypedSlots(t *testing.T) {
	tree, err := Parse("SELECT 2.5*2 >= ?")
	require.NoError(t, err)
	state := newExecution().(*execution)
	for _, v := range []int64{4, 8, 2} {
		b := binder{execution: state, evalErr: &state.err, args: []driver.NamedValue{{Value: v}}}
		x := tree.node.(*ast.SelectStatement).Columns[0].Expr
		f, err := b.compiled(t.Context(), x)
		require.NoError(t, err)
		assert.Equal(t, v <= 5, f.value(nil))
		require.Len(t, state.entries[x].args, 1)
		assert.True(t, state.entries[x].args[0].dynamic)
	}
}
