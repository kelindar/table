package aggregate

import (
	"context"
	"math"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegerCache(t *testing.T) {
	cache := &column.ScanCache{Rows: 512}
	b := numbers{named: true, n: 7}
	p, err := b.plan(t, "count(n)")
	require.NoError(t, err)
	next := func() bool { t.Fatal("unexpected scan"); return false }
	run := func(want bool) {
		t.Helper()
		done, err := p.Integers(t.Context(), cache, nil, next)
		require.NoError(t, err)
		assert.Equal(t, want, done)
	}
	run(false)
	cache.Mu.Lock()
	run(false)
	cache.Mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done, err := p.Integers(ctx, cache, nil, func() bool { cancel(); return true })
	require.True(t, done)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, cache.Fields)
	row, _ := projectionTable(t, table.Schema{"n": "INTEGER"}).Insert(t.Context(), func(r *table.Row) error { return r.Set("n", int64(7)) })
	var reader table.RowReader
	reader.Reset(row)
	rows := cache.Rows
	done, err = p.Integers(t.Context(), cache, &reader, func() bool { rows--; return rows >= 0 })
	require.NoError(t, err)
	require.True(t, done)
	run(true)
	assert.Equal(t, int64(512), p.states[0].count)
	p, err = b.plan(t, "count(distinct n),sum(n),count(*)")
	require.NoError(t, err)
	run(true)
	assert.Equal(t, int64(1), p.states[0].count)
	assert.Equal(t, int64(3584), p.states[1].Int)
	assert.Equal(t, int64(512), p.states[2].count)
	require.ErrorIs(t, p.reduceIntegers(ctx, cache.Rows, []column.Ints{cache.Fields["n"]}), context.Canceled)
	p.Reset()
	require.ErrorContains(t, p.reduceIntegers(t.Context(), 2, []column.Ints{{Values: []int64{math.MaxInt64, 1}}}), "overflow")
}

func TestIntegerFallback(t *testing.T) {
	b := numbers{named: true}
	cache := &column.ScanCache{Rows: 1_000_000, Fields: map[string]column.Ints{"a": {}, "b": {}, "c": {}, "d": {}}}
	for _, query := range []string{"sum(n)", "sum(price)", "min(n)", "sum(n) GROUP BY n", "sum(n) FILTER(WHERE n>1)"} {
		p, err := b.plan(t, query)
		require.NoError(t, err)
		done, err := p.Integers(t.Context(), cache, nil, func() bool { t.Fatal("unexpected scan", query); return false })
		require.NoError(t, err)
		assert.False(t, done, query)
	}
}

func TestGroupedIntegers(t *testing.T) {
	b := numbers{named: true}
	p, err := b.plan(t, "n,sum(x),count(distinct x) GROUP BY n ORDER BY n")
	require.NoError(t, err)
	cache := &column.ScanCache{Rows: 512, Fields: map[string]column.Ints{}}
	var key, data column.Ints
	for i := range cache.Rows {
		key.Append(i, cache.Rows, int64(i%2), true)
		data.Append(i, cache.Rows, int64(i%2+1), i%4 != 1)
	}
	cache.Fields["n"], cache.Fields["x"] = key, data
	for range 2 {
		require.NoError(t, p.Init(nil))
		done, err := p.Integers(t.Context(), cache, nil, func() bool { t.Fatal("unexpected scan"); return false })
		require.NoError(t, err)
		require.True(t, done)
		out, err := p.Finish(t.Context(), record.Result{}, 0, 3)
		require.NoError(t, err)
		require.Equal(t, []any{int64(0), int64(256), int64(1), int64(1), int64(256), int64(1)}, out.Values)
		p.Reset()
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cols := []column.Ints{key, data}
	require.ErrorIs(t, p.groupIntegers(ctx, cache.Rows, cols), context.Canceled)
	cols[1] = column.Ints{Values: []int64{math.MaxInt64, 0, 1}}
	require.ErrorContains(t, p.groupIntegers(t.Context(), 3, cols), "overflow")
}

func TestCountColumn(t *testing.T) {
	b := numbers{named: true}
	p, err := b.plan(t, "n,count(*) GROUP BY n ORDER BY n")
	require.NoError(t, err)
	require.NoError(t, p.Init(nil))
	f := ColumnTest{Name: "n", Value: 1, Node: &ast.BinaryExpr{Op: ast.GE}}
	cache := &column.ScanCache{Rows: 512, Fields: map[string]column.Ints{"n": {Values: []int64{1, 0, 1, 3, -1}}}}
	next := func() bool { t.Fatal("unexpected scan"); return false }
	n, done, err := f.Count(t.Context(), cache, nil, next, nil)
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, int64(3), n)
	cache.Fields["n"] = column.Ints{Small: []int32{1, 0, 1, 3, -1}}
	_, done, err = f.Count(t.Context(), cache, nil, next, p)
	require.NoError(t, err)
	require.True(t, done)
	out, err := p.Finish(t.Context(), record.Result{}, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(2), int64(3), int64(1)}, out.Values)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = f.Count(ctx, cache, nil, next, nil)
	require.ErrorIs(t, err, context.Canceled)
	f.Name = "other"
	_, done, err = f.Count(t.Context(), cache, nil, next, p)
	require.NoError(t, err)
	require.False(t, done)
	_, done, err = f.Count(t.Context(), nil, nil, next, nil)
	require.NoError(t, err)
	require.False(t, done)
}

func TestDenseUnique(t *testing.T) {
	for _, tc := range []struct {
		values []int64
		want   bool
	}{
		{nil, true},
		{[]int64{5, 3, 4}, true},
		{[]int64{math.MinInt64, math.MaxInt64, -1}, false},
		{[]int64{math.MinInt64, math.MaxInt64, math.MinInt64 + 1}, true},
		{[]int64{0, 1, -1, 0}, false},
		{[]int64{1, 1<<32 + 1}, false},
	} {
		require.Equal(t, tc.want, denseUnique(&column.Ints{Values: tc.values}), tc.values)
	}
}

func TestUniqueCount(t *testing.T) {
	b := numbers{named: true}
	for _, group := range []string{"", " GROUP BY n"} {
		p, err := b.plan(t, "count(distinct x), count(*)"+group)
		require.NoError(t, err)
		var key, data column.Ints
		for i := range 512 {
			key.Append(i, 512, 7, true)
			data.Append(i, 512, int64(i/2), i%2 == 0)
		}
		run := func(m *limit.Meter) error {
			t.Helper()
			data.Unique = denseUnique(&data)
			cache := &column.ScanCache{Rows: 512, Fields: map[string]column.Ints{"n": key, "x": data}}
			require.NoError(t, p.Init(m))
			done, err := p.Integers(t.Context(), cache, nil, func() bool { t.Fatal("unexpected scan"); return false })
			require.True(t, done)
			return err
		}
		require.NoError(t, run(nil))
		require.Equal(t, int64(256), p.states[0].count)
		require.Equal(t, int64(512), p.states[1].count)
		require.Empty(t, p.distinctInts.keys)
		require.Empty(t, p.distinctInts.plain)
		p.Reset()
		require.ErrorContains(t, run(&limit.Meter{Options: limit.Options{MaxGroups: 2}}), "exceeds 2 groups")
		p.Reset()
		clear(data.Small)
		require.NoError(t, run(nil))
		require.Equal(t, int64(1), p.states[0].count)
	}
}

func TestColumnSums(t *testing.T) {
	b := numbers{named: true}
	for _, tc := range []struct {
		query  string
		values []int64
		want   []any
		fail   string
	}{
		{"sum(n),sum(n+1),sum(n+1),sum(n+(-2))", []int64{2, 3}, []any{int64(5), int64(7), int64(7), int64(1)}, ""},
		{"sum(n+1),avg(n),total(n)", nil, []any{nil, nil, 0.0}, ""},
		{"avg(n),total(n),sum(n)", []int64{1 << 53, 1, -1 << 53}, []any{0.0, 0.0, int64(1)}, ""},
		{"sum(n+9223372036854775807)", []int64{1}, nil, "expression: integer overflow"},
		{"sum(n+4611686018427387904)", []int64{0, 0}, nil, "overflow in SUM"},
	} {
		p, err := b.plan(t, tc.query)
		require.NoError(t, err)
		require.Len(t, p.inputs, 1)
		var col column.Ints
		for i, v := range tc.values {
			col.Append(i, len(tc.values), v, true)
		}
		err = p.reduceIntegers(t.Context(), len(tc.values), []column.Ints{col})
		if tc.fail != "" {
			require.ErrorContains(t, err, tc.fail)
			continue
		}
		require.NoError(t, err)
		out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
		require.NoError(t, err)
		require.Equal(t, tc.want, out.Values)
	}
	for _, q := range []string{"sum(n+0.5)", "sum(price+1)", "sum(1+n)", "sum(distinct n+1)", "sum(n+?)"} {
		_, err := b.plan(t, q)
		require.ErrorContains(t, err, "expected column")
	}
}

func TestPairFilter(t *testing.T) {
	b := numbers{named: true}
	p, err := b.plan(t, "n,x,sum(x+2) FILTER(WHERE x>0),count(*),count(*) FILTER(WHERE x=0),avg(x) FILTER(WHERE x>0) GROUP BY n,x ORDER BY n,x")
	require.NoError(t, err)
	var key, data column.Ints
	for i := range 512 {
		key.Append(i, 512, int64(i%2), true)
		data.Append(i, 512, int64(i%2), true)
	}
	cache := &column.ScanCache{Rows: 512, Fields: map[string]column.Ints{"n": key, "x": data}}
	done, err := p.Integers(t.Context(), cache, nil, nil)
	require.NoError(t, err)
	require.True(t, done)
	out, err := p.Finish(t.Context(), record.Result{}, 0, 3)
	require.NoError(t, err)
	require.Equal(t, []any{
		int64(0), int64(0), nil, int64(256), int64(256), nil,
		int64(1), int64(1), int64(768), int64(256), int64(0), 1.0,
	}, out.Values)
}

func TestIntegerBudget(t *testing.T) {
	compact := column.Ints{Small: []int32{1}}
	wide := column.Ints{Values: []int64{1 << 33}}
	cache := &column.ScanCache{Rows: 1_000_000, Fields: map[string]column.Ints{"a": compact, "b": compact, "c": wide, "d": wide}}
	var cols intScan
	// The fifth field can still widen. An all-NULL field remains cached.
	require.True(t, cols.load(t.Context(), cache, nil, func() bool { return false }, []string{"e"}))
	require.True(t, cols.load(t.Context(), cache, nil, nil, []string{"e"}))
	require.False(t, cols.load(t.Context(), cache, nil, nil, []string{"f"}))
}

func TestDistinctCounts(t *testing.T) {
	b := numbers{named: true}
	p, err := b.plan(t, "n, count(distinct x) GROUP BY n ORDER BY n")
	require.NoError(t, err)
	var key, data column.Ints
	for i := range 512 {
		key.Append(i, 512, int64(i%2), true)
		data.Append(i, 512, int64(i/2%4), i%8 != 1)
	}
	cache := &column.ScanCache{Rows: 512, Fields: map[string]column.Ints{"n": key, "x": data}}
	require.NoError(t, p.Init(nil))
	done, err := p.Integers(t.Context(), cache, nil, nil)
	require.True(t, done)
	require.NoError(t, err)
	require.Empty(t, p.states)
	out, err := p.Finish(t.Context(), record.Result{}, 0, 10)
	require.NoError(t, err)
	require.Equal(t, []any{int64(0), int64(4), int64(1), int64(3)}, out.Values)
	p.Reset()
	require.NoError(t, p.Init(&limit.Meter{Options: limit.Options{MaxGroups: 2}}))
	_, err = p.Integers(t.Context(), cache, nil, nil)
	require.ErrorContains(t, err, "exceeds 2 groups")
}

func TestScanCapacity(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows int
		fit  bool
	}{
		{"two wide columns", 2_000_000, true},
		{"one row over", 2_000_001, false},
		{"too large", 4_000_001, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &column.ScanCache{Rows: tc.rows, Fields: map[string]column.Ints{"existing": {}}}
			var cols intScan
			scanned := false
			ok := cols.load(t.Context(), cache, nil, func() bool { scanned = true; return false }, []string{"other"})
			require.Equal(t, tc.fit, ok)
			require.Equal(t, tc.fit, scanned)
		})
	}
}
