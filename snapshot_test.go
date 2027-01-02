package table

import (
	"context"
	"crypto/rand"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPageSnapshot(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const location = "s3://table-test/snap"
	s := mustStore(t, location, WithBucket(bucket))
	items := mustOpen(ctx, t, s, "items", Schema{"v": "VECTOR32(2)", "data": blobType, "on": "BOOLEAN"})
	const count = 96
	input := make(map[string][]byte)
	var groups [3][]string
	vectors := [][]float32{{1, 0}, {0, 1}, {-1, 0}}
	for i := range count {
		id := fmt.Sprint(i)
		data := make([]byte, (i+1)<<10) // Include rows larger than the 64 KiB spill batch.
		rand.Read(data)
		input[id] = data
		writeValues(t, items, ctx, id, map[string]any{"v": vectors[i%3], "data": data, "on": true})
		groups[i%3] = append(groups[i%3], id)
	}
	require.NoError(t, s.Close(ctx))
	s = mustStore(t, location, WithBucket(bucket), WithMaxMemory(32<<10))
	items = mustOpen(ctx, t, s, "items", nil)
	t.Run("merge", func(t *testing.T) {
		for _, group := range groups {
			slices.Sort(group)
		}
		var ids []string
		for m, err := range items.Find(ctx, "v", []float32{1, 0}) {
			require.NoError(t, err)
			assert.Equal(t, float64(len(ids)/(count/3)), m.Distance)
			ids = append(ids, m.ID())
			data, ok := m.Get[[]byte]("data")
			require.True(t, ok)
			require.Equal(t, input[m.ID()], data)
		}
		assert.Equal(t, slices.Concat(groups[:]...), ids)
	})
	t.Run("spill failure", func(t *testing.T) {
		bad := filepath.Join(t.TempDir(), "missing")
		t.Setenv("TMP", bad)
		t.Setenv("TEMP", bad)
		t.Setenv("TMPDIR", bad)
		_, _, err := items.Cursor(ctx)
		require.ErrorContains(t, err, "spill")
		_, err = items.Snapshot(ctx, 0)
		require.ErrorContains(t, err, "spill")
		next, err := items.Snapshot(ctx, 1)
		require.NoError(t, err)
		_, ok := next()
		assert.True(t, ok)
		_, ok = next()
		assert.False(t, ok)
		n := 0
		for _, err := range items.Find(ctx, "v", []float32{1, 0}) {
			n++
			require.ErrorContains(t, err, "spill")
		}
		assert.Equal(t, 1, n)
	})
	checkInterruptedScans(t, items)
	checkCapturedRows(t, items, input)
}

func checkInterruptedScans(t *testing.T, items *Table) {
	t.Helper()
	ctx := t.Context()
	t.Run("cancel ranking", func(t *testing.T) {
		scan, cancel := context.WithCancel(ctx)
		defer cancel()
		n := 0
		for _, err := range items.Find(scan, "v", []float32{1, 0}) {
			if n == 0 {
				require.NoError(t, err)
				cancel()
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
			n++
		}
		assert.Equal(t, 2, n)
		for _, err := range items.Find(ctx, "v", []float32{1, 0}) {
			require.NoError(t, err)
			break
		}
	})
	t.Run("interrupted spill", func(t *testing.T) {
		n := 0
		c, err := items.capturePages(ctx, 0, func(Row) (float64, bool, error) {
			n++
			if n == 40 {
				return 0, false, errInjectedCheckpointCrash
			}
			return 0, true, nil
		})
		assert.Nil(t, c)
		assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	})
}

func checkCapturedRows(t *testing.T, items *Table, input map[string][]byte) {
	t.Helper()
	ctx := t.Context()
	open, cancel := context.WithCancel(ctx)
	defer cancel()
	next, closeScan, err := items.Cursor(open)
	require.NoError(t, err)
	defer closeScan()
	limited, err := items.Snapshot(open, 40)
	require.NoError(t, err)
	cancel()
	_, _, err = items.Cursor(open)
	require.ErrorIs(t, err, context.Canceled)
	_, err = items.Snapshot(open, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, items.Delete(ctx, "0").Wait())
	require.NoError(t, items.store.Close(ctx))
	runtime.GC()
	var kept []Row
	for r, ok := next(); ok; r, ok = next() {
		kept = append(kept, r)
	}
	closeScan()
	require.Len(t, kept, len(input))
	for _, r := range kept {
		data, ok := r.Get[[]byte]("data")
		require.True(t, ok)
		require.Equal(t, input[r.ID()], data)
		on, ok := r.Get[bool]("on")
		require.True(t, ok && on)
	}
	n := 0
	for _, ok := limited(); ok; _, ok = limited() {
		n++
	}
	assert.Equal(t, 40, n)
}
