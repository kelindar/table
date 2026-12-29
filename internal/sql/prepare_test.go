package sql

import (
	"database/sql/driver"
	"math"
	"strings"
	"testing"
	"time"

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
		s := mustParse(t, query)
		out, err := s.Run(t.Context(), &Engine{}, nil, true)
		require.NoError(t, err)
		assert.Equal(t, []any{step}, out.Values)
	}
}

func TestPlanBindings(t *testing.T) {
	s := mustPrepare(t, "SELECT ?+1, upper(?)")
	for _, i := range []int64{1, 1, 2, 1} {
		out, err := s.Run(t.Context(), &Engine{}, []driver.NamedValue{{Value: i}, {Value: "hi"}}, true)
		require.NoError(t, err)
		assert.Equal(t, []any{i + 1, "HI"}, out.Values)
	}
}

func expressionState(t *testing.T, query string) (ast.Expr, *execution) {
	t.Helper()
	tree := mustParse(t, query)
	n, ok := tree.Node.(*ast.SelectStatement)
	require.True(t, ok)
	state, ok := newExecution().(*execution)
	require.True(t, ok)
	return n.Columns[0].Expr, state
}

func TestStringSlots(t *testing.T) {
	x, state := expressionState(t, "SELECT lower(?)")
	var slot *parameter
	for _, s := range []string{"A", "B", "A"} {
		state.binding = binder{execution: state, args: []driver.NamedValue{{Value: s}}}
		f, err := state.binding.compiled(t.Context(), x)
		require.NoError(t, err)
		assert.Equal(t, strings.ToLower(s), f.Value(nil))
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
	x, state := expressionState(t, "SELECT 2.5*2 >= ?")
	for _, v := range []int64{4, 8, 2} {
		state.binding = binder{execution: state, args: []driver.NamedValue{{Value: v}}}
		f, err := state.binding.compiled(t.Context(), x)
		require.NoError(t, err)
		assert.Equal(t, v <= 5, f.Value(nil))
		require.Len(t, state.entries[x].args, 1)
		assert.True(t, state.entries[x].args[0].dynamic)
	}
}

func TestScalarBinding(t *testing.T) {
	x, state := expressionState(t, "SELECT ?")
	for _, v := range []any{"a", "b", nil, int64(9), int64(9007199254740993), 2.5, false, []byte("abc"), time.Unix(2, 0), "c"} {
		b := binder{execution: state, args: []driver.NamedValue{{Value: v}}}
		f, err := b.Expr(t.Context(), x)
		require.NoError(t, err)
		assert.Empty(t, b.args)
		if input, ok := v.([]byte); ok {
			clear(input)
			v = []byte("abc")
		}
		assert.Equal(t, v, f.Value(nil))
		state.reset()
	}
}

func TestRebind(t *testing.T) {
	for _, tc := range []struct {
		query      string
		args, want []any
	}{
		{"SELECT ? = 9223372036854775808.0", []any{int64(1), int64(math.MaxInt64), float64(1 << 63), int64(math.MaxInt64)}, []any{false, false, true, false}},
		{"SELECT ? + 1", []any{1.5, 2.5, int64(2), int64(9007199254740993)}, []any{2.5, 3.5, int64(3), int64(9007199254740994)}},
		{"SELECT 'abc' LIKE ?", []any{"a%", "%z", "a%"}, []any{true, false, true}},
		{"SELECT NOT ?", []any{true, false, nil}, []any{false, true, nil}},
		{"SELECT coalesce(?, 'fallback')", []any{"yes", nil, "again"}, []any{"yes", "fallback", "again"}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			s := mustPrepare(t, tc.query)
			for i, arg := range tc.args {
				out, err := s.Run(t.Context(), &Engine{}, []driver.NamedValue{{Value: arg}}, true)
				require.NoError(t, err)
				assert.Equal(t, []any{tc.want[i]}, out.Values)
			}
			_, err := s.Run(t.Context(), &Engine{}, nil, true)
			assert.Error(t, err)
		})
	}
}

func TestGroupBindings(t *testing.T) {
	for _, tc := range []struct {
		query      string
		args, want []any
	}{
		{"SELECT weighted_avg(?,?),weighted_avg(?,?)", []any{int64(3), int64(0), int64(4), int64(2)}, []any{nil, 4.0}},
		{"WITH r AS (SELECT 2.5 AS x) SELECT total(x),sum(x),avg(x) FROM r WHERE false", nil, []any{0.0, nil, nil}},
		{"SELECT ? AS x, COUNT(*) GROUP BY 1,x", []any{int64(2)}, []any{int64(2), int64(1)}},
		{"SELECT ? AS x, COUNT(*) GROUP BY 1,1", []any{int64(2)}, []any{int64(2), int64(1)}},
		{"SELECT ? AS x, COUNT(*) GROUP BY x,x", []any{int64(2)}, []any{int64(2), int64(1)}},
		{"WITH r AS (SELECT 'x' AS a) SELECT a||'?',COUNT(*) FROM r GROUP BY a||'?'", nil, []any{"x?", int64(1)}},
		{"SELECT ?, COUNT(*) GROUP BY ?", []any{"a", "b"}, []any{"a", int64(1)}},
		{"SELECT ? AS a, ? AS b, COUNT(*) GROUP BY a, b", []any{int64(2), int64(3)}, []any{int64(2), int64(3), int64(1)}},
		{"SELECT ?+1, COUNT(*) GROUP BY 1", []any{int64(2)}, []any{int64(3), int64(1)}},
		{"SELECT ?+1, COUNT(*) GROUP BY ?+1", []any{int64(2), int64(4)}, []any{int64(3), int64(1)}},
		{"SELECT ? AS x, COUNT(*) GROUP BY x HAVING ?=1", []any{int64(2), int64(1)}, []any{int64(2), int64(1)}},
		{"SELECT COUNT(*) GROUP BY ? HAVING ?=1", []any{int64(2), int64(1)}, []any{int64(1)}},
		{"WITH r AS (SELECT 1 AS n) SELECT ?,COUNT(*) FROM r GROUP BY ? HAVING ?=1", []any{int64(2), int64(3), int64(1)}, []any{int64(2), int64(1)}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustParse(t, tc.query)
			args := make([]driver.NamedValue, len(tc.args))
			for i, value := range tc.args {
				args[i].Value = value
			}
			for i := range 3 {
				if i == 1 {
					stmt.Prepare()
				}
				out, err := stmt.Run(t.Context(), &Engine{}, args, true)
				require.NoError(t, err)
				assert.Equal(t, tc.want, out.Values)
			}
		})
	}
}

func TestGroupReuse(t *testing.T) {
	ctx := t.Context()
	e, _ := testEngine(t)
	for _, query := range []string{"CREATE TABLE labels (name TEXT, n INTEGER)", "INSERT INTO labels(name,n) VALUES ('a',1),('A',2),('b',3),('b',4)"} {
		stmt := mustParse(t, query)
		_, err := stmt.Run(ctx, e, nil, false)
		require.NoError(t, err)
	}

	for _, tc := range []struct {
		query   string
		cache   bool
		results [][]any
	}{
		{"SELECT count(*) FROM labels WHERE n <= ? LIMIT 1", true, [][]any{{int64(2)}, {int64(4)}}},
		{"SELECT count(*) FROM labels WHERE n > ? LIMIT 1 OFFSET 1", true, [][]any{nil, nil}},
		{"SELECT lower(name) AS k,sum(n),total(n),avg(n),covar_pop(n,n),covar_samp(n,n) FROM labels WHERE n <= ? GROUP BY k ORDER BY k", true, [][]any{
			{"a", int64(3), 3.0, 1.5, 0.25, 0.5},
			{"a", int64(3), 3.0, 1.5, 0.25, 0.5, "b", int64(7), 7.0, 3.5, 0.25, 0.5},
		}},
		{"SELECT count(*) FROM labels WHERE n <= ? GROUP BY lower(name)", true, [][]any{{int64(2)}, {int64(2), int64(2)}}},
		{"SELECT DISTINCT count(*) FROM labels WHERE n <= ? GROUP BY lower(name)", true, [][]any{{int64(2)}, {int64(2)}}},
		{"SELECT DISTINCT lower(name) AS k FROM labels WHERE n <= ? ORDER BY k", true, [][]any{{"a"}, {"a", "b"}}},
		{"SELECT DISTINCT n FROM labels ORDER BY n DESC LIMIT ?", true, [][]any{{int64(4), int64(3)}, {int64(4), int64(3), int64(2), int64(1)}}},
		{"SELECT DISTINCT ? FROM labels", false, [][]any{{int64(2)}, {int64(4)}}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustPrepare(t, tc.query)
			assert.Equal(t, tc.cache, stmt.CacheProjection)
			require.NotNil(t, stmt.pool)
			for i := range 6 {
				args := []driver.NamedValue{{Value: int64(2 + 2*(i%2))}}
				out, err := stmt.Run(ctx, e, args, true)
				require.NoError(t, err)
				assert.Equal(t, tc.results[i%2], out.Values)
				if out.Release != nil {
					out.Release()
				}
			}
		})
	}

	// Unordered DISTINCT stops as soon as the page is full, even after reuse.
	stmt := mustPrepare(t, "SELECT DISTINCT name COLLATE NOCASE FROM labels LIMIT 1")
	e.Options.MaxScannedRows = 1
	for range 4 {
		out, err := stmt.Run(ctx, e, nil, true)
		require.NoError(t, err)
		assert.Len(t, out.Values, 1)
	}
}

func TestLongList(t *testing.T) {
	x, state := expressionState(t, "SELECT 'a' IN (?, 'b', 'c', 'd', 'e', 'f', 'g', 'h')")
	for _, v := range []string{"a", "a", "z", strings.Repeat("x", 4097), "a"} {
		state.binding = binder{execution: state, args: []driver.NamedValue{{Value: v}}}
		field, err := state.binding.compiled(t.Context(), x)
		require.NoError(t, err)
		assert.Equal(t, v == "a", field.Value(nil))
		assert.Empty(t, state.binding.args)
		state.reset()
	}
}

func TestFiniteBindings(t *testing.T) {
	x, state := expressionState(t, "SELECT ?+1")
	for _, n := range []float64{2, math.Inf(-1), math.NaN(), 3} {
		state.binding = binder{execution: state, args: []driver.NamedValue{{Value: n}}}
		field, err := state.binding.compiled(t.Context(), x)
		if math.IsInf(n, 0) || math.IsNaN(n) {
			assert.Error(t, err)
		} else {
			require.NoError(t, err)
			assert.Equal(t, n+1, field.Value(nil))
		}
		state.reset()
	}
}

func TestIDIntersection(t *testing.T) {
	s := mustParse(t, "SELECT _id FROM t WHERE _id IN ('c','b','a','b','',NULL) AND _id IN (?,?,?,?) AND _id IN ('a','b','c')")
	b := binder{args: []driver.NamedValue{{Value: "a"}, {Value: "a"}, {Value: "c"}, {Value: "d"}}}
	var scratch [1]string
	ids, err := b.bindIDs(s.Access, scratch[:0])
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "a"}, ids)
	assert.Empty(t, b.args)

	// An empty intersection must not hide a later invalid argument.
	s = mustParse(t, "SELECT _id FROM t WHERE _id='a' AND _id='b' AND _id=?")
	b.args = []driver.NamedValue{{Value: int64(1)}}
	_, err = b.bindIDs(s.Access, scratch[:0])
	require.Error(t, err)
}

func TestIDAllocations(t *testing.T) {
	s := mustParse(t, "SELECT _id FROM t WHERE _id=? AND _id IN ("+strings.Repeat("'b',", 1024)+"'a')")
	args := []driver.NamedValue{{Value: "a"}}
	var scratch [1]string
	allocs := testing.AllocsPerRun(20, func() {
		b := binder{args: args}
		ids, err := b.bindIDs(s.Access, scratch[:0])
		if err != nil || len(ids) != 1 || ids[0] != "a" {
			t.Fatal(ids, err)
		}
	})
	assert.Zero(t, allocs)
}
