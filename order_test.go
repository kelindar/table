package table

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func orderedTable(t testing.TB) *Table {
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	s := mustStore(t, "s3://table-test/order", WithBucket(bucket), WithoutWAL(), WithPending(20000, 1<<28), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	return mustOpen(t.Context(), t, s, "items", Schema{"n": integerType, nameField: textType})
}

// Give each concurrent scan its own reader and copy of the seek parameters.
func (t *Table) orderedRows(ctx context.Context, params *column.Seek) (func() (Row, bool), func(), error) {
	var reader RowReader
	q := *params
	q.Context, q.Reader = ctx, &reader
	_, release, err := t.Cursor(&q)
	if err != nil || release == nil {
		return nil, nil, err
	}
	return func() (Row, bool) {
		ok := q.NextDirect()
		return reader.row, ok
	}, release, nil
}

func TestOrderIDs(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	var reader RowReader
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
		writeValues(t, items, ctx, id, map[string]any{"n": i, nameField: "same"})
	}
	v := pin(t, items)
	old := historical(t, items, v)
	seek := &column.Seek{Order: column.Order{Field: "n"}, Low: column.Bound{Value: int64(0), Inclusive: true}}
	next, closeScan, err := items.orderedRows(ctx, seek)
	require.NoError(t, err)
	defer closeScan()
	writeValues(t, items, ctx, "b", map[string]any{"n": 9})
	require.NoError(t, items.Delete(ctx, "c").Wait())
	for _, id := range []string{"b", "c", "a"} {
		row, ok := next()
		require.True(t, ok)
		assert.Equal(t, id, row.ID())
	}
	_, ok := next()
	assert.False(t, ok)
	read := func(source *Table) []string {
		next, release, err := source.orderedRows(ctx, seek)
		require.NoError(t, err)
		defer release()
		var ids []string
		for row, ok := next(); ok; row, ok = next() {
			ids = append(ids, row.ID())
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

func seedOrder(b *testing.B) (*Table, string) {
	items := orderedTable(b)
	ctx := b.Context()
	var id string
	for i := range 10000 {
		row, r := items.Insert(ctx, func(r *Row) error {
			if err := r.Set("n", i*7919%10000); err != nil {
				return err
			}
			return r.Set(nameField, fmt.Sprintf("value-%05d", i))
		})
		if row.ID() == "" {
			b.Fatal(r.Wait())
		}
		id = row.ID()
	}
	require.NoError(b, items.store.Flush(ctx))
	return items, id
}

func BenchmarkOrderIndex(b *testing.B) {
	items, id := seedOrder(b)
	ctx := b.Context()
	pin, err := items.Pin(ctx)
	require.NoError(b, err)
	pinned, err := items.Version(ctx, pin)
	require.NoError(b, err)
	v := capturedView(b, pinned)
	for _, q := range []*column.Seek{{Order: column.Order{Field: "n"}}, {Order: column.Order{Field: nameField, Text: true}}} {
		b.Run(q.Field, func(b *testing.B) {
			benchmarkBuild(b, pinned, v, q)
		})
	}
	b.Run("partition", func(b *testing.B) {
		q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Prefix: "n", Equal: int64(42)}
		benchmarkBuild(b, pinned, v, q)
	})
	for _, layout := range []string{"clustered", "interleaved"} {
		b.Run(layout, func(b *testing.B) {
			view := &orderedIndex{}
			for i := range 10000 {
				group := i / 100
				if layout == "interleaved" {
					group = i % 100
				}
				view.delta = append(view.delta, viewRow{
					id:      fmt.Sprintf("row-%05d", i),
					payload: []byte(fmt.Sprintf(`{"name":"team-%d","n":%d}`, group, i*7919%10000)),
				})
			}
			q := &column.Seek{Order: column.Order{Field: "n"}, Prefix: nameField, Equal: "team-42"}
			b.ReportAllocs()
			for b.Loop() {
				entries := buildOrder[int64](ctx, pinned, view, q, len(view.delta))
				if len(restrict(view, q, entries)) != 100 {
					b.Fatal("wrong partition size")
				}
			}
		})
	}
	for _, indexed := range []bool{false, true} {
		b.Run(fmt.Sprintf("Write/rebuild=%t", indexed), func(b *testing.B) {
			benchmarkOrderWrite(b, items, id, indexed)
		})
	}
}

func capturedView(b *testing.B, items *Table) *readView {
	b.Helper()
	_, closeScan, err := items.Cursor(b.Context())
	require.NoError(b, err)
	closeScan()
	return items.view.Load()
}

func benchmarkBuild(b *testing.B, pinned *Table, v *readView, q *column.Seek) {
	q.Context, q.Reader = b.Context(), new(RowReader)
	b.ReportAllocs()
	var bytes int
	for b.Loop() {
		v.order, v.previous = nil, nil
		_, release, err := pinned.Cursor(q)
		if err != nil {
			b.Fatal(err)
		}
		if !q.NextDirect() {
			b.Fatal("empty index")
		}
		release()
		bytes = cap(v.order.numbers)*int(unsafe.Sizeof(entry[int64]{})) + cap(v.order.labels)*int(unsafe.Sizeof(entry[string]{}))
	}
	b.ReportMetric(float64(bytes), "key-array-B")
}

func benchmarkOrderWrite(b *testing.B, items *Table, id string, indexed bool) {
	ctx := b.Context()
	q := &column.Seek{Context: ctx, Order: column.Order{Field: "n"}, Reader: new(RowReader)}
	i := 0
	for b.Loop() {
		if indexed {
			_, release, err := items.Cursor(q)
			if err != nil {
				b.Fatal(err)
			}
			release()
		}
		i++
		row, r := items.Write(ctx, id, func(r *Row) error { return r.Set("n", i) })
		if row.ID() == "" {
			b.Fatal(r.Wait())
		}
	}
}

func TestOrderConcurrent(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	want := make([]string, 100)
	for i := range want {
		want[i] = fmt.Sprintf("r%03d", i)
		writeValues(t, items, ctx, want[i], map[string]any{"n": i, nameField: "a"})
	}
	v := pin(t, items)
	orders := []column.Seek{{Order: column.Order{Field: "n"}}, {Order: column.Order{Field: nameField, Text: true, Desc: true, ReverseID: true}}}
	var views [8]*Table
	var ids [8][]string
	var group sync.WaitGroup
	for i := range views {
		group.Go(func() {
			view, err := items.Version(ctx, v)
			if !assert.NoError(t, err) {
				return
			}
			views[i] = view
			next, release, err := view.orderedRows(ctx, &orders[i%len(orders)])
			if !assert.NoError(t, err) {
				return
			}
			defer release()
			for row, ok := next(); ok; row, ok = next() {
				ids[i] = append(ids[i], row.ID())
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
		writeValues(t, items, ctx, id, map[string]any{"n": 5})
	}
	q := &column.Seek{Order: column.Order{Field: "n", Desc: true}, Probe: true,
		Low:  column.Bound{Value: int64(5), Tuple: true, ID: "a"},
		High: column.Bound{Value: int64(5), Tuple: true, ID: "c", Inclusive: true}}
	next, _, err := items.orderedRows(ctx, q)
	require.NoError(t, err)
	require.Nil(t, next)
	next, release, err := items.orderedRows(ctx, q)
	require.NoError(t, err)
	defer release()
	for _, id := range []string{"c", "b"} {
		row, ok := next()
		require.True(t, ok)
		assert.Equal(t, id, row.ID())
	}
	_, ok := next()
	assert.False(t, ok)
}

func TestOrderMixedRows(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	require.NotEmpty(t, items.columns.Pages)
	// Move a sealed row into the middle of a different range.
	require.NoError(t, items.apply(mutation{
		ID: "row-0001", Field: nameField, Value: cell{Type: items.fields[nameField].Kind, Text: "row-0500x"},
		Stamp: stamp{Physical: 2, Actor: "edit"},
	}))
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Low: column.Bound{Value: "row-0500", Inclusive: true}, High: column.Bound{Value: "row-0502"}}
	next, release, err := items.orderedRows(t.Context(), q)
	require.NoError(t, err)
	defer release()
	for _, want := range []string{"row-0500", "row-0001", "row-0501"} {
		row, ok := next()
		require.True(t, ok)
		require.Equal(t, want, row.ID())
	}
	_, ok := next()
	require.False(t, ok)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = items.orderedRows(ctx, q)
	require.ErrorIs(t, err, context.Canceled)
}

func TestOrderEdits(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	for i, id := range []string{"a", "b", "c", "d"} {
		writeValues(t, items, ctx, id, map[string]any{"n": i})
	}
	q := column.Seek{Order: column.Order{Field: "n"}, Context: ctx}
	open := func() func() (Row, bool) {
		var reader RowReader
		seek := q
		seek.Reader, seek.Limit = &reader, 2
		_, release, err := items.Cursor(&seek)
		require.NoError(t, err)
		require.NotNil(t, seek.NextDirect)
		t.Cleanup(release)
		return func() (Row, bool) {
			if !seek.NextDirect() {
				return Row{}, false
			}
			require.Equal(t, reader.ID(), seek.BoxedID())
			n, valid := reader.Get[int64]("n")
			if valid {
				require.Equal(t, n, seek.BoxedKey())
			} else {
				require.Nil(t, seek.BoxedKey())
			}
			return reader.row, true
		}
	}
	read := func(next func() (Row, bool)) string {
		var ids string
		for r, ok := next(); ok; r, ok = next() {
			ids += r.ID()
		}
		return ids
	}
	require.Equal(t, "abcd", read(open()))
	base := items.view.Load().order
	q.Probe = true
	writeValues(t, items, ctx, "d", map[string]any{"n": -1})
	old := open()
	require.Nil(t, items.view.Load(), "a one-row edit should not recapture the full table")
	require.Same(t, base, items.ordered.view.Load().order.base)
	require.Len(t, items.ordered.view.Load().order.numbers, 1)
	writeValues(t, items, ctx, "d", map[string]any{"n": 1})
	writeValues(t, items, ctx, "e", map[string]any{nameField: "missing key"})
	require.NoError(t, items.Delete(ctx, "a").Wait())
	require.Equal(t, "dabc", read(old))
	require.Equal(t, "ebdc", read(open()))
	require.Same(t, base, items.ordered.view.Load().order.base)
	q.Desc = true
	require.Equal(t, "cdbe", read(open()))
	q.Low = column.Bound{Value: int64(1), ID: "b", Tuple: true, Inclusive: true}
	require.Equal(t, "cdb", read(open()))
	require.NoError(t, items.Restore(ctx, "a").Wait())
	q.Low = column.Bound{}
	require.Equal(t, "cdbae", read(open()))
}

func TestOrderScale(t *testing.T) {
	for rows, limit := range map[int]int{1024: 128, 65536: 256, 1000000: 2048} {
		items := &Table{ordered: &orderDelta{ids: make(map[string]struct{})}}
		items.columns.Visible = rows
		for i := range limit {
			items.changeOrder(fmt.Sprint(i))
		}
		items.changeOrder("0")
		require.NotNil(t, items.ordered)
		items.changeOrder("extra")
		require.Nil(t, items.ordered)
	}
}

func TestOrderEditLimit(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	var reader RowReader
	q := &column.Seek{Context: t.Context(), Reader: &reader, Order: column.Order{Field: nameField, Text: true}}
	_, release, err := items.Cursor(q)
	require.NoError(t, err)
	release()
	for i := range minOrderEdits + 1 {
		id := fmt.Sprintf("row-%04d", i)
		require.NoError(t, items.apply(mutation{ID: id, Field: nameField, Value: cell{Type: items.fields[nameField].Kind, Text: "edited name"}, Stamp: stamp{Physical: 2, Actor: "edit"}}))
	}
	require.Nil(t, items.ordered)
	q.Probe = true
	_, release, err = items.Cursor(q)
	require.NoError(t, err)
	require.Nil(t, release)
	require.Nil(t, q.NextDirect)
	_, release, err = items.Cursor(q)
	require.NoError(t, err)
	defer release()
	require.True(t, q.NextDirect())
	require.Equal(t, "row-0000", reader.ID())
}

func TestOrderProjection(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	for _, tc := range []struct {
		name        string
		desc        bool
		first, step int
	}{
		{"ascending", false, 0, 1},
		{"descending", true, blockRows - 1, -1},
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

// Forty replacements skip more than one batch of the original index.
// Reuse the same cursor in both directions and read columns out of order.
func TestProjectionEdits(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	q := &column.Seek{Context: t.Context(), Order: column.Order{Field: nameField, Text: true}, High: column.Bound{Value: "row-0100"}}
	_, release, err := items.Cursor(q)
	require.NoError(t, err)
	release()
	keys := make([]string, 100)
	for i := range keys {
		id := fmt.Sprintf("row-%04d", i)
		keys[i] = id
		if i >= 30 && i < 70 {
			keys[i] += "!"
			require.NoError(t, items.apply(mutation{
				ID: id, Field: nameField, Value: cell{Type: items.fields[nameField].Kind, Text: keys[i]},
				Stamp: stamp{Physical: 2, Actor: "edit"},
			}))
		}
	}
	for _, desc := range []bool{false, true} {
		q.Desc = desc
		if desc {
			slices.Reverse(keys)
		}
		_, release, err = items.Cursor(q)
		require.NoError(t, err)
		require.NotNil(t, items.ordered)
		require.NotNil(t, items.ordered.view.Load().order.base)
		for _, key := range keys {
			id := strings.TrimSuffix(key, "!")
			require.True(t, q.NextDirect())
			require.Equal(t, id, q.BoxedID())
			require.Equal(t, key, q.BoxedKey())
			require.Equal(t, id, q.BoxedID())
		}
		require.False(t, q.NextDirect())
		require.False(t, q.NextDirect())
		release()
	}
}

func TestProjectID(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	var reader RowReader
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Limit: 1, Reader: &reader, Context: t.Context()}
	_, release, err := items.Cursor(q)
	require.NoError(t, err)
	defer release()
	require.True(t, q.NextDirect())
	require.Equal(t, reader.ID(), q.BoxedID())
}

func TestProjectionBatch(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	for _, tc := range []struct{ limit, width int }{{1, 1}, {5, 8}, {9, 32}} {
		var reader RowReader
		q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Limit: tc.limit, Context: t.Context(), Reader: &reader}
		_, release, err := items.Cursor(q)
		require.NoError(t, err)
		for i := range 35 {
			require.True(t, q.NextDirect())
			require.Equal(t, reader.ID(), q.BoxedID())
			require.Equal(t, fmt.Sprintf("row-%04d", i), q.BoxedKey())
		}
		release()
		require.Equal(t, tc.width, projectionBatch(new([32]string), tc.limit).Len())
	}
}

func TestOrderOffset(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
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
		next, release, err := items.orderedRows(t.Context(), q)
		require.NoError(t, err)
		require.Zero(t, tc.offset)
		row, ok := next()
		release()
		assert.Equal(t, tc.want != "", ok)
		assert.Equal(t, tc.want, row.ID())
	}
}

func TestOrderEviction(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	open := func(q column.Seek) *orderedIndex {
		_, release, err := items.orderedRows(t.Context(), &q)
		require.NoError(t, err)
		release()
		return items.view.Load().order
	}
	a := column.Seek{Order: column.Order{Field: nameField, Text: true}}
	b := column.Seek{Order: column.Order{Field: nameField, Text: true, ReverseID: true}}
	c := column.Seek{Order: column.Order{Field: nameField, Text: true, NullsHigh: true}}
	first, second := open(a), open(b)
	require.Same(t, first, open(a))
	open(c)
	require.Same(t, first, open(a))
	replacement := open(b)
	require.NotSame(t, second, replacement)
	require.NoError(t, items.apply(mutation{ID: "row-0001", Field: nameField, Value: cell{Type: items.fields[nameField].Kind, Text: "aaa"}, Stamp: stamp{Physical: 2, Actor: "edit"}}))
	for _, idx := range []*orderedIndex{first, replacement, first} {
		next, release, err := items.orderedRows(t.Context(), &column.Seek{Order: column.Order{Field: nameField, Text: true, ReverseID: idx.reverseID}})
		require.NoError(t, err)
		r, ok := next()
		release()
		require.True(t, ok)
		require.Equal(t, "row-0001", r.ID())
		require.Nil(t, items.view.Load())
		require.Same(t, idx, items.ordered.view.Load().order.base)
	}
}

func TestOrderPartition(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	for i, id := range []string{"a", "b", "c", "d"} {
		writeValues(t, items, ctx, id, map[string]any{"n": i % 2, nameField: id})
	}
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Prefix: "n", Equal: int64(0)}
	read := func() string {
		next, release, err := items.orderedRows(ctx, q)
		require.NoError(t, err)
		defer release()
		var ids string
		for row, ok := next(); ok; row, ok = next() {
			ids += row.ID()
		}
		return ids
	}
	require.Equal(t, "ac", read())
	base := items.view.Load().order
	q.Equal = int64(1)
	require.Equal(t, "bd", read())
	require.Same(t, base, items.view.Load().order)
	writeValues(t, items, ctx, "a", map[string]any{"n": 1})
	require.Equal(t, "abd", read())
	q.Equal = int64(0)
	require.Equal(t, "c", read())
	q.Equal = int64(3)
	require.Empty(t, read())
	writeValues(t, items, ctx, "e", map[string]any{nameField: "a"})
	q = &column.Seek{Order: column.Order{Field: "n"}, Prefix: nameField, Equal: "a", Low: column.Bound{Value: int64(0)}}
	require.Equal(t, "a", read())
	q.Low = column.Bound{}
	require.Equal(t, "ea", read())
}

// Control snapshot order so both adjacent and split prefix runs are exercised.
func TestPartitionRuns(t *testing.T) {
	items := orderedTable(t)
	rows := []viewRow{
		{id: "a", payload: []byte(`{"name":"one","n":3}`)},
		{id: "b", payload: []byte(`{"name":"one"}`)},
		{id: "c", payload: []byte(`{"name":"one","n":1}`)},
		{id: "d", payload: []byte(`{"name":"one","n":1}`)},
		{id: "e", payload: []byte(`{"name":"two","n":2}`)},
		{id: "f", payload: []byte(`{"name":"two"}`)},
		{id: "g", payload: []byte(`{"n":4}`)},
	}
	// Both prefixes share a scratch buffer when reading compressed frames.
	for _, i := range []int{0, 2, 4, 5} {
		rows[i].payload = codec.Compress(rows[i].payload)
	}
	for _, order := range []string{"abcdefg", "abecgfd", "faegdbc"} {
		for _, high := range []bool{false, true} {
			v := &orderedIndex{nullsHigh: high}
			for _, id := range order {
				v.delta = append(v.delta, rows[id-'a'])
			}
			q := &column.Seek{Order: column.Order{Field: "n"}, Prefix: nameField, Equal: "one"}
			entries := buildOrder[int64](t.Context(), items, v, q, len(rows))
			require.Len(t, entries, 6)
			ids := func() string {
				var found string
				for _, e := range restrict(v, q, entries) {
					found += v.id(e.location)
				}
				return found
			}
			if high {
				require.Equal(t, "cdab", ids())
			} else {
				require.Equal(t, "bcda", ids())
			}
			q.Low = column.Bound{Value: int64(0)}
			require.Equal(t, "cda", ids())
			q.Equal = "two"
			require.Equal(t, "e", ids())
			q.Equal = int64(1) // Wrong prefix type must not select a text partition.
			require.Empty(t, ids())
		}
	}
}

func TestOrderAfterWrite(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	q := &column.Seek{Order: column.Order{Field: "n", Desc: true}, Probe: true}
	for i := range minOrderEdits + 5 {
		id := fmt.Sprintf("item%03d", i)
		writeValues(t, items, ctx, id, map[string]any{"n": i})
		next, release, err := items.orderedRows(ctx, q)
		require.NoError(t, err)
		if i == 0 {
			require.Nil(t, next)
			continue
		}
		require.NotNil(t, next, "query %d fell back to a scan", i)
		row, ok := next()
		release()
		require.True(t, ok)
		require.Equal(t, id, row.ID())
	}
}

func BenchmarkOrderPair(b *testing.B) {
	items, id := seedOrder(b)
	ctx := b.Context()
	var reader RowReader
	q := &column.Seek{Context: ctx, Reader: &reader, Order: column.Order{Field: "n", Desc: true}}
	read := func() string {
		_, release, err := items.Cursor(q)
		if err != nil {
			b.Fatal(err)
		}
		q.NextDirect()
		release()
		q.ReverseID = !q.ReverseID
		return reader.ID()
	}
	read()
	read()
	i := 10000
	b.ReportAllocs()
	for b.Loop() {
		i++
		row, r := items.Write(ctx, id, func(row *Row) error { return row.Set("n", i) })
		if row.ID() == "" {
			b.Fatal(r.Wait())
		}
		if first, second := read(), read(); first != id || second != id {
			b.Fatal("stale ordering")
		}
	}
}

func BenchmarkOrderAfterWrite(b *testing.B) {
	items, id := seedOrder(b)
	ctx := b.Context()
	var reader RowReader
	q := &column.Seek{Context: ctx, Reader: &reader, Order: column.Order{Field: "n", Desc: true}, Probe: true}
	i, scans := 10000, 0
	b.ReportAllocs()
	for b.Loop() {
		i++
		row, receipt := items.Write(ctx, id, func(row *Row) error { return row.Set("n", i) })
		if row.ID() == "" {
			b.Fatal(receipt.Wait())
		}
		_, release, err := items.Cursor(q)
		if err != nil {
			b.Fatal(err)
		}
		if q.NextDirect == nil {
			scans++
			continue
		}
		ok := q.NextDirect()
		release()
		if !ok || reader.ID() != id {
			b.Fatal("stale index")
		}
	}
	b.ReportMetric(float64(scans), "fallbacks")
}

func TestCoveredRange(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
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

func TestDenseOrder(t *testing.T) {
	for _, keys := range [][]int64{
		nil, {9}, {-1, 0, 1}, {-10, 0, 30}, {-2, -3, -4}, {3, 1, 3, 4}, {4, 1, 1, 2}, {1<<63 - 1, -1 << 63}, {-1<<63 + 1, -1 << 63}, {1<<63 - 1, 1<<63 - 3, 1<<63 - 2},
	} {
		var idx orderedIndex
		var entries []entry[int64]
		for i, k := range keys {
			idx.delta = append(idx.delta, viewRow{id: fmt.Sprintf("row-%d", len(keys)-i)})
			entries = append(entries, entry[int64]{k, location{slot: uint32(i)}})
		}
		want := slices.Clone(entries)
		slices.SortFunc(want, func(a, b entry[int64]) int { return compareEntry(a, &idx, b, &idx) })
		idx.dense = sortEntries(&idx, entries, 0)
		require.Equal(t, want, entries)
		dense := len(entries) > 1
		for i := 1; i < len(entries); i++ {
			dense = dense && entries[i].key == entries[i-1].key+1
		}
		require.Equal(t, dense, idx.dense)
	}
}

func TestDenseBounds(t *testing.T) {
	// Compare both cuts with binary search, including the empty suffix
	// when a lower bound skips the entire index.
	for _, start := range []int64{-1 << 63, -2, 1<<63 - 4} {
		idx := orderedIndex{dense: true}
		var entries []entry[int64]
		for i := range 4 {
			idx.delta = append(idx.delta, viewRow{id: "b"})
			entries = append(entries, entry[int64]{start + int64(i), location{slot: uint32(i)}})
		}
		ordinary := idx
		ordinary.dense = false
		check := func(q *column.Seek) {
			t.Helper()
			require.Equal(t, restrict(&ordinary, q, entries), restrict(&idx, q, entries))
		}
		for _, key := range []int64{-1 << 63, start, start + 2, start + 3, 1<<63 - 1} {
			for _, id := range []string{"", "a", "b", "c"} {
				for _, inclusive := range []bool{true, false} {
					bound := column.Bound{Value: key, ID: id, Tuple: id != "", Inclusive: inclusive}
					check(&column.Seek{Low: bound})
					check(&column.Seek{High: bound})
					check(&column.Seek{Low: bound, High: column.Bound{Value: start + 3}})
				}
			}
		}
	}
}

func TestDirectIntegerCursor(t *testing.T) {
	items := orderedTable(t)
	ctx := t.Context()
	writeValues(t, items, ctx, "a", map[string]any{"n": 0})
	writeValues(t, items, ctx, "b", map[string]any{"n": 1})
	writeValues(t, items, ctx, "c", map[string]any{nameField: "c"})
	q := &column.Seek{Order: column.Order{Field: "n", Desc: true}, Context: t.Context(), Offset: new(int)}
	for _, v := range []int64{1, 1<<53 + 1} {
		if v != 1 {
			writeValues(t, items, ctx, "b", map[string]any{"n": v})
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

func TestOrderScratch(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	var reader RowReader
	var offset int
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Context: t.Context(), Offset: &offset}
	for _, covered := range []bool{false, true, false} {
		q.Reader = nil
		if !covered {
			q.Reader = &reader
		}
		next, release, err := items.Cursor(q)
		require.NoError(t, err)
		require.Nil(t, next)
		require.True(t, q.NextDirect())
		require.Equal(t, "row-0000", q.TextValue)
		if !covered {
			require.Equal(t, q.TextValue, reader.ID())
		}
		require.Equal(t, q.TextValue, q.ID())
		c, ok := q.Scratch.(*orderCursor[string])
		require.True(t, ok)
		require.Zero(t, c.current.keys)
		require.Zero(t, c.current.ids)
		release()
		require.Nil(t, c.current)
		require.Nil(t, c.seek)
		require.Nil(t, c.dst)
		require.Zero(t, c.edits)
		require.Zero(t, c.base)
	}
}

func TestDirectReader(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	var reader RowReader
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
