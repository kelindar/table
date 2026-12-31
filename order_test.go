package table

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"testing"
	"time"
	"unsafe"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/order"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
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
			benchmarkPartition(b, pinned, layout)
		})
	}
	for _, indexed := range []bool{false, true} {
		b.Run(fmt.Sprintf("Write/rebuild=%t", indexed), func(b *testing.B) {
			benchmarkOrderWrite(b, items, id, indexed)
		})
	}
}

func benchmarkPartition(b *testing.B, pinned *Table, layout string) {
	view := &orderedIndex{}
	for i := range 10000 {
		group := i / 100
		if layout == "interleaved" {
			group = i % 100
		}
		view.Delta = append(view.Delta, viewRow{
			ID:      fmt.Sprintf("row-%05d", i),
			Payload: []byte(fmt.Sprintf(`{"name":"team-%d","n":%d}`, group, i*7919%10000)),
		})
	}
	q := &column.Seek{Order: column.Order{Field: "n"}, Prefix: nameField, Equal: "team-42"}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		entries := buildOrder[int64](ctx, pinned, view, q, len(view.Delta))
		if len(view.Restrict(q, entries, view.id)) != 100 {
			b.Fatal("wrong partition size")
		}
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
		bytes = cap(v.order.numbers)*int(unsafe.Sizeof(order.Entry[int64]{})) + cap(v.order.labels)*int(unsafe.Sizeof(order.Entry[string]{}))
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

func TestOrderMixedRows(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	require.NotEmpty(t, items.columns.Pages)
	// Move a sealed row into the middle of a different range.
	require.NoError(t, items.apply(mutation{
		ID: indexedRowID, Field: nameField, Value: cell{Type: schema.Text, Text: "row-0500x"},
		Stamp: stamp{Physical: 2, Actor: editActor},
	}))
	q := &column.Seek{Order: column.Order{Field: nameField, Text: true}, Low: column.Bound{Value: "row-0500", Inclusive: true}, High: column.Bound{Value: "row-0502"}}
	next, release, err := items.orderedRows(t.Context(), q)
	require.NoError(t, err)
	defer release()
	for _, want := range []string{"row-0500", indexedRowID, "row-0501"} {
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
		require.NoError(t, items.apply(mutation{ID: id, Field: nameField, Value: cell{Type: schema.Text, Text: "edited name"}, Stamp: stamp{Physical: 2, Actor: editActor}}))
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
				ID: id, Field: nameField, Value: cell{Type: schema.Text, Text: keys[i]},
				Stamp: stamp{Physical: 2, Actor: editActor},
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
	require.NoError(t, items.apply(mutation{ID: indexedRowID, Field: nameField, Value: cell{Type: schema.Text, Text: "aaa"}, Stamp: stamp{Physical: 2, Actor: editActor}}))
	for _, idx := range []*orderedIndex{first, replacement, first} {
		next, release, err := items.orderedRows(t.Context(), &column.Seek{Order: column.Order{Field: nameField, Text: true, ReverseID: idx.reverseID}})
		require.NoError(t, err)
		r, ok := next()
		release()
		require.True(t, ok)
		require.Equal(t, indexedRowID, r.ID())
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
		{ID: "a", Payload: []byte(`{"name":"one","n":3}`)},
		{ID: "b", Payload: []byte(`{"name":"one"}`)},
		{ID: "c", Payload: []byte(`{"name":"one","n":1}`)},
		{ID: "d", Payload: []byte(`{"name":"one","n":1}`)},
		{ID: "e", Payload: []byte(`{"name":"two","n":2}`)},
		{ID: "f", Payload: []byte(`{"name":"two"}`)},
		{ID: "g", Payload: []byte(`{"n":4}`)},
	}
	// Both prefixes share a scratch buffer when reading compressed frames.
	for _, i := range []int{0, 2, 4, 5} {
		rows[i].Payload = codec.Compress(rows[i].Payload)
	}
	for _, sequence := range []string{"abcdefg", "abecgfd", "faegdbc"} {
		for _, high := range []bool{false, true} {
			v := &orderedIndex{Index: order.Index{NullsHigh: high}}
			for _, id := range sequence {
				v.Delta = append(v.Delta, rows[id-'a'])
			}
			q := &column.Seek{Order: column.Order{Field: "n"}, Prefix: nameField, Equal: "one"}
			entries := buildOrder[int64](t.Context(), items, v, q, len(rows))
			require.Len(t, entries, 6)
			ids := func() string {
				var found string
				for _, e := range v.Restrict(q, entries, v.id) {
					found += v.id(e.Location)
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

const flagField = "flag"

func TestPackedDirectory(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.initColumns()
	tbl.start()
	require.Empty(t, tbl.records)
	require.Len(t, tbl.columns.Packed, blockRows)
	const id = "row-0000"
	change := func(n int64, state existence) {
		t.Helper()
		require.NoError(t, tbl.apply(mutation{ID: id, Existence: state, Stamp: stamp{Physical: n, Actor: "packed-writer"}}))
		require.Equal(t, blockRows, tbl.Stats().Rows)
		require.Empty(t, tbl.records)
	}
	change(3, existenceDeleted)
	change(2, existenceVisible)
	_, err := tbl.Read(t.Context(), id)
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, blockRows-1, tbl.columns.Visible)
	next, err := tbl.Snapshot(t.Context(), 3)
	require.NoError(t, err)
	for range 3 {
		r, ok := next()
		require.True(t, ok)
		require.NotEqual(t, id, r.ID())
	}
	_, ok := next()
	require.False(t, ok)
	change(4, existenceVisible)
	r := mustRead(t.Context(), t, tbl, id)
	name, ok := r.Get[string](nameField)
	require.True(t, ok)
	require.Equal(t, id, name)
	require.Equal(t, blockRows, tbl.columns.Visible)

	// Restoring a packed row changes its index entry without creating a payload.
	delta := orderDelta{ids: map[string]struct{}{id: {}}}
	view := delta.capture(tbl)
	require.Len(t, view.Delta, 1)
	ref, payload := view.at(location{})
	require.Same(t, r.base.Block, ref.Block)
	require.Equal(t, r.base.Slot, ref.Slot)
	require.Equal(t, ref.ID, view.id(location{}))
	require.Empty(t, payload)
}

func TestColumnChurn(t *testing.T) {
	ctx := t.Context()
	tbl := benchmarkReadTable()
	tbl.initColumns()
	require.Len(t, tbl.columns.Pages, 1)
	for i := range blockRows + 20 {
		id := fmt.Sprintf("row-%04d", i%blockRows)
		require.NoError(t, tbl.apply(mutation{ID: id, Field: scoreField, Value: cell{Type: schema.Real, Number: float64(i + 1)}, Stamp: stamp{Physical: int64(i + 2), Actor: editActor}}))
	}
	seen := map[string]bool{}
	for r, err := range tbl.Each(ctx) {
		require.NoError(t, err)
		require.False(t, seen[r.ID()])
		seen[r.ID()] = true
	}
	require.Len(t, seen, blockRows)
	require.Len(t, tbl.columns.Pages, 1)
}

func TestBooleanIndex(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, flagField: booleanType, "absent": booleanType})
	ctx := t.Context()
	const first = indexedRowID
	const second = "row-0002"
	change := func(id string, n int64, m mutation) {
		t.Helper()
		m.ID = id
		m.Stamp = stamp{Actor: "flags", Physical: n}
		require.NoError(t, tbl.apply(m))
	}
	flag := func(bit int64) mutation {
		return mutation{Field: flagField, Value: cell{Type: schema.Boolean, Integer: bit}}
	}
	change(first, 2, flag(1))
	change(second, 2, flag(0))
	require.Len(t, tbl.columns.Pages, 1)
	check := func(field string, query any, want ...string) {
		t.Helper()
		var ids []string
		for m, err := range tbl.Find(ctx, field, query) {
			require.NoError(t, err)
			ids = append(ids, m.ID())
		}
		require.ElementsMatch(t, want, ids)
	}
	check(flagField, true, first)
	check(flagField, false, second)
	check("absent", false)
	old := mustRead(ctx, t, tbl, first)
	change(first, 3, mutation{Existence: existenceDeleted})
	check(flagField, true)
	change(first, 4, mutation{Existence: existenceVisible})
	check(flagField, true, first)
	change(first, 5, flag(0))
	check(flagField, false, first, second)
	check(flagField, true)
	v, ok := old.Get[bool](flagField)
	require.True(t, ok && v)
	missing := mustRead(ctx, t, tbl, "row-0003")
	_, ok = missing.Get[bool](flagField)
	require.False(t, ok)
	t.Run("repack", func(t *testing.T) { checkRepack(t, tbl, first, second) })
}

func checkRepack(t *testing.T, tbl *Table, first, second string) {
	t.Helper()
	// Repack a mix of delta and sealed rows. The original block is immutable.
	b, err := row.BuildBlock([]string{first, second}, map[string]recordState{first: tbl.record(first), second: tbl.record(second)}, tbl.fields)
	require.NoError(t, err)
	require.Equal(t, 2, b.Bools[flagField][0].Count())
	require.Empty(t, b.Bools[flagField][1])
	require.Empty(t, b.Fields)
}

func BenchmarkBooleanFind(b *testing.B) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, flagField: booleanType})
	for i := range blockRows {
		id := fmt.Sprintf("row-%04d", i)
		v, _ := schema.CellFrom(i%8 == 0, schema.Definition{Kind: schema.Boolean})
		require.NoError(b, tbl.apply(mutation{ID: id, Field: flagField, Value: v, Stamp: stamp{Physical: 2, Actor: "boolean-bench"}}))
	}
	b.ReportAllocs()
	for b.Loop() {
		n := 0
		for _, err := range tbl.Find(b.Context(), flagField, true) {
			if err != nil {
				b.Fatal(err)
			}
			n++
		}
		if n != blockRows/8 {
			b.Fatal(n)
		}
	}
}

func TestSnapshotChurn(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.initColumns()
	ctx := t.Context()
	next, stop, err := tbl.Cursor(ctx)
	require.NoError(t, err)
	defer stop()
	n := 0
	for row, err := range tbl.Each(ctx) {
		require.NoError(t, err)
		tbl.mu.Lock()
		err = tbl.apply(mutation{ID: row.ID(), Field: nameField, Value: cell{Type: schema.Text, Text: "changed"}, Stamp: stamp{Actor: "churn", Physical: 2}})
		tbl.mu.Unlock()
		require.NoError(t, err)
		n++
	}
	require.Equal(t, blockRows, n)
	for row, ok := next(); ok; row, ok = next() {
		v, _ := row.Get[string](nameField)
		require.Equal(t, row.ID(), v)
		n--
	}
	require.Zero(t, n)
	for row, err := range tbl.Find(ctx, nameField, "changed") {
		require.NoError(t, err)
		tbl.mu.Lock()
		err = tbl.apply(mutation{ID: row.ID(), Existence: existenceDeleted, Stamp: stamp{Actor: "churn", Physical: 3}})
		tbl.mu.Unlock()
		require.NoError(t, err)
		n++
	}
	require.Equal(t, blockRows, n)
}

func TestColumnScan(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, "v": vec4Pair, "tag": "TEXT IN ('a','b')"})
	tbl.initColumns()
	r := mustRead(t.Context(), t, tbl, "row-0000")
	var reader RowReader
	reader.Reset(r)
	_, _, ok := reader.BorrowTextKey("tag")
	require.False(t, ok)
	_, ok = reader.Get[[]float32]("v")
	require.False(t, ok)
	require.NoError(t, tbl.apply(mutation{ID: r.ID(), Field: scoreField, Value: cell{Type: schema.Real, Number: 42}, Stamp: stamp{Actor: "editor", Physical: 2}}))
	for _, err := range tbl.Find(t.Context(), nameField, "*") {
		require.NoError(t, err)
		break
	}
	for _, err := range tbl.Each(t.Context()) {
		require.NoError(t, err)
		break
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var last error
	for _, err := range tbl.Each(ctx) {
		last = err
		cancel()
	}
	require.ErrorIs(t, last, context.Canceled)
	for m, err := range tbl.Find(t.Context(), nameField, "row-0000") {
		require.NoError(t, err)
		require.Equal(t, r.ID(), m.ID())
		break
	}
	score, ok := r.Get[float64](scoreField)
	require.True(t, ok)
	require.Zero(t, score)
}

func TestScanCancellation(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, "v": vec4Pair})
	tbl.initColumns()
	for _, err := range tbl.Find(t.Context(), "v", []float32{1, 0}) {
		t.Fatalf("unexpected result for missing vectors: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := tbl.Cursor(ctx)
	require.ErrorIs(t, err, context.Canceled)
	_, err = tbl.Count(ctx)
	require.ErrorIs(t, err, context.Canceled)
	for _, at := range []int{2, 3, blockRows + 4} {
		var last error
		for _, err := range tbl.Find(&countContext{cancelAt: at}, nameField, "*") {
			last = err
		}
		require.ErrorIs(t, last, context.Canceled)
	}
}
