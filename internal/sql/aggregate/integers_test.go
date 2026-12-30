package aggregate

import (
	"context"
	"math"
	"testing"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegerCache(t *testing.T) {
	cache := &column.IntColumns{Rows: 512}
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
	rows := cache.Rows
	done, err = p.Integers(t.Context(), cache, nil, func() bool { rows--; return rows >= 0 })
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
	cache := &column.IntColumns{Rows: 512, Fields: map[string]column.Ints{"a": {}, "b": {}, "c": {}, "d": {}}}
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
	cache := &column.IntColumns{Rows: 512, Fields: map[string]column.Ints{}}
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
	data.Values[0] = math.MaxInt64
	require.ErrorContains(t, p.groupIntegers(t.Context(), cache.Rows, cols), "overflow")
}
