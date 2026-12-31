package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"

	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrderIDs(t *testing.T) {
	items := packedTable(t)
	var reader api.RowReader
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true, Desc: true}, Context: t.Context(), Reader: &reader}
	_, release, err := items.Cursor(q)
	require.NoError(t, err)
	defer release()
	var saved []any
	for range 65 {
		require.True(t, q.NextDirect())
		id := q.BoxedID()
		require.Equal(t, reader.ID(), id)
		saved = append(saved, id)
	}
	require.Equal(t, "row-1023", saved[0])
	require.Equal(t, "row-0959", saved[64])
}

func TestOrderSnapshot(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	for i, id := range []string{"b", "c", "a"} {
		writeValues(ctx, t, items, id, map[string]any{"n": i, nameField: "same"})
	}
	v := pin(t, items)
	old := historical(t, items, v)
	seek := &column.Seek{Order: column.Order{Field: "n"}, Low: column.Bound{Value: int64(0), Inclusive: true}}
	next, closeScan, err := orderedIDs(ctx, items, seek)
	require.NoError(t, err)
	defer closeScan()
	writeValues(ctx, t, items, "b", map[string]any{"n": 9})
	require.NoError(t, items.Delete(ctx, "c").Wait())
	for _, id := range []string{"b", "c", "a"} {
		row, ok := next()
		require.True(t, ok)
		assert.Equal(t, id, row)
	}
	_, ok := next()
	assert.False(t, ok)
	read := func(source *api.Table) []string {
		next, release, err := orderedIDs(ctx, source, seek)
		require.NoError(t, err)
		defer release()
		var ids []string
		for row, ok := next(); ok; row, ok = next() {
			ids = append(ids, row)
		}
		return ids
	}
	assert.Equal(t, []string{"a", "b"}, read(items))
	assert.Equal(t, []string{"b", "c", "a"}, read(old))
	require.NoError(t, items.Restore(ctx, "c").Wait())
	assert.Equal(t, []string{"c", "a", "b"}, read(items))
	require.NoError(t, items.Unpin(ctx, v))
	assert.Equal(t, []string{"b", "c", "a"}, read(old))
}

func TestOrderConcurrent(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	want := make([]string, 100)
	for i := range want {
		want[i] = fmt.Sprintf("r%03d", i)
		writeValues(ctx, t, items, want[i], map[string]any{"n": i, nameField: "a"})
	}
	v := pin(t, items)
	orders := []column.Seek{{Order: column.Order{Field: "n"}}, {Order: column.Order{Field: nameField, Text: true, Desc: true, ReverseID: true}}}
	var views [8]*api.Table
	var ids [8][]string
	var group sync.WaitGroup
	for i := range views {
		group.Go(func() {
			view, err := items.Version(ctx, v)
			if !assert.NoError(t, err) {
				return
			}
			views[i] = view
			next, release, err := orderedIDs(ctx, view, &orders[i%len(orders)])
			if !assert.NoError(t, err) {
				return
			}
			defer release()
			for row, ok := next(); ok; row, ok = next() {
				ids[i] = append(ids[i], row)
			}
		})
	}
	group.Wait()
	for i, view := range views {
		assert.Same(t, views[0], view)
		assert.Equal(t, want, ids[i])
	}
}

func TestOrderBounds(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	for _, id := range []string{"a", "b", "c", "d"} {
		writeValues(ctx, t, items, id, map[string]any{"n": 5})
	}
	q := &column.Seek{Order: column.Order{Field: "n", Desc: true}, Probe: true,
		Low:  column.Bound{Value: int64(5), Tuple: true, ID: "a"},
		High: column.Bound{Value: int64(5), Tuple: true, ID: "c", Inclusive: true}}
	next, _, err := orderedIDs(ctx, items, q)
	require.NoError(t, err)
	require.Nil(t, next)
	next, release, err := orderedIDs(ctx, items, q)
	require.NoError(t, err)
	defer release()
	for _, id := range []string{"c", "b"} {
		row, ok := next()
		require.True(t, ok)
		assert.Equal(t, id, row)
	}
	_, ok := next()
	assert.False(t, ok)
}

func TestOrderProjection(t *testing.T) {
	items := packedTable(t)
	for _, tc := range []struct {
		name        string
		desc        bool
		first, step int
	}{
		{"ascending", false, 0, 1},
		{"descending", true, row.BlockRows - 1, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offset := 37
			q := &column.Seek{Offset: &offset, Order: column.Order{Field: nameField, Text: true, Desc: tc.desc}, Context: t.Context()}
			_, release, err := items.Cursor(q)
			require.NoError(t, err)
			defer release()
			var kept []any
			require.Zero(t, offset)
			for i := range 70 {
				require.True(t, q.NextDirect())
				kept = append(kept, q.BoxedKey())
				if i%3 == 1 {
					require.Equal(t, q.BoxedKey(), q.BoxedID())
					require.Equal(t, q.ID(), q.BoxedID())
				}
			}
			for i, v := range kept {
				require.Equal(t, fmt.Sprintf("row-%04d", tc.first+tc.step*(37+i)), v)
			}
		})
	}
}

func TestProjectID(t *testing.T) {
	items := packedTable(t)
	var reader api.RowReader
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Limit: 1, Reader: &reader, Context: t.Context()}
	_, release, err := items.Cursor(q)
	require.NoError(t, err)
	defer release()
	require.True(t, q.NextDirect())
	require.Equal(t, reader.ID(), q.BoxedID())
}

func TestOrderOffset(t *testing.T) {
	items := packedTable(t)
	for _, tc := range []struct {
		desc   bool
		offset int
		want   string
	}{
		{false, 900, "row-0911"},
		{true, 900, "row-0123"},
		{true, 2000, ""},
	} {
		q := &column.Seek{Order: column.Order{Field: nameField, Text: true, Desc: tc.desc}, Offset: &tc.offset, Low: column.Bound{Value: "row-0010"}}
		next, release, err := orderedIDs(t.Context(), items, q)
		require.NoError(t, err)
		require.Zero(t, tc.offset)
		row, ok := next()
		release()
		assert.Equal(t, tc.want != "", ok)
		assert.Equal(t, tc.want, row)
	}
}

func TestCoveredRange(t *testing.T) {
	items := packedTable(t)
	offset := 1
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true, Desc: true}, Context: t.Context(), Offset: &offset,
		Low: column.Bound{Value: "row-0001"}, High: column.Bound{Value: "row-0005"}}
	next, release, err := items.Cursor(q)
	require.NoError(t, err)
	require.Nil(t, next)
	require.NotNil(t, release)
	defer release()
	require.NotNil(t, q.NextDirect)
	for _, want := range []string{"row-0003", "row-0002"} {
		require.True(t, q.NextDirect())
		require.Equal(t, want, q.BoxedKey())
		require.Equal(t, want, q.BoxedID())
	}
	require.False(t, q.NextDirect())
}

func TestDirectIntegerCursor(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	writeValues(ctx, t, items, "a", map[string]any{"n": 0})
	writeValues(ctx, t, items, "b", map[string]any{"n": 1})
	writeValues(ctx, t, items, "c", map[string]any{nameField: "c"})
	q := &column.Seek{Order: column.Order{Field: "n", Desc: true}, Context: t.Context(), Offset: new(int)}
	for _, v := range []int64{1, 1<<53 + 1} {
		if v != 1 {
			writeValues(ctx, t, items, "b", map[string]any{"n": v})
		}
		next, release, err := items.Cursor(q)
		require.NoError(t, err)
		require.Nil(t, next)
		for _, want := range []struct {
			id  string
			key int64
		}{{"b", v}, {"a", 0}, {"c", 0}} {
			require.True(t, q.NextDirect())
			require.Equal(t, want.id, q.ID())
			require.Equal(t, want.id != "c", q.KeyValid)
			if q.KeyValid {
				require.Equal(t, want.key, q.IntValue)
			}
		}
		require.False(t, q.NextDirect())
		release()
	}
}

func TestDirectReader(t *testing.T) {
	items := packedTable(t)
	var reader api.RowReader
	offset := 1
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true, Desc: true}, Offset: &offset, Reader: &reader, Context: t.Context()}
	next, release, err := items.Cursor(q)
	require.NoError(t, err)
	defer release()
	require.Nil(t, next)
	for i := 1022; i >= 0; i-- {
		require.True(t, q.NextDirect())
		score, ok := reader.Get[float64](scoreField)
		require.True(t, ok)
		require.Equal(t, float64(i), score)
	}
	require.False(t, q.NextDirect())
}

func TestEachCancellation(t *testing.T) {
	table := packedTable(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows, failures := 0, 0
	for row, err := range table.Each(ctx) {
		if err != nil {
			failures++
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, err, context.Canceled)
			continue
		}
		rows++
		cancel()
	}
	assert.Equal(t, 1, rows)
	assert.Equal(t, 1, failures)
}

func TestEachBreak(t *testing.T) {
	table := packedTable(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seen := 0
	for _, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
		cancel()
		break
	}
	assert.Equal(t, 1, seen)
	_, err := table.Read(context.Background(), "row-0000")
	assert.NoError(t, err)
}
