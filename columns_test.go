package table

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	flagField    = "flag"
	vector768    = "VECTOR4(768)"
	vec4Pair     = "VECTOR4(2)"
	vec8Pair     = "VECTOR8(2)"
	residualName = "_row"
)

func TestColumnVersions(t *testing.T) {
	ctx := t.Context()
	srv, bucket := testBucket(t)
	srv.SetRequestLogging(false)
	schema := Schema{"n": integerType, priceField: realType, "ok": booleanType, "at": dateTimeType, residualName: textType, "tag": "TEXT IN ('a','b')", "doc": jsonType, "raw": blobType, "v": vec4Pair, "v16": vec16Pair, "v8": vec8Pair}
	open := func() *Table {
		s := mustStore(t, "s3://table-test/columns", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		return mustOpen(ctx, t, s, "items", schema)
	}
	a := open()
	id, want := fillColumnTable(t, a)
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.compact(ctx))
	v := pin(t, a)
	b := open()
	require.NotEmpty(t, b.columns.Pages)
	check := func(tbl *Table) { checkColumnRow(t, tbl, id, want) }
	check(b)
	editColumnTable(t, a, b, id)
	require.NoError(t, b.store.Flush(ctx))
	require.NoError(t, b.compact(ctx))
	latest := pin(t, b)
	c := open()
	check(historical(t, c, v))
	live := historical(t, c, latest)
	r := mustRead(ctx, t, live, id)
	n, _ := r.Get[int64]("n")
	price, _ := r.Get[float64](priceField)
	require.EqualValues(t, -3, n)
	require.Equal(t, 4.5, price)
	require.NoError(t, c.Unpin(ctx, v))
	require.NoError(t, c.compact(ctx))
}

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
	require.Len(t, view.delta, 1)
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
		require.NoError(t, tbl.apply(mutation{ID: id, Field: scoreField, Value: cell{Type: tbl.fields[scoreField].Kind, Number: float64(i + 1)}, Stamp: stamp{Physical: int64(i + 2), Actor: editActor}}))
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

func vectorFixture(b *testing.B, w codec.Vector, decl string, dims, n int) (*Table, []float32) {
	b.Helper()
	if n < 10 {
		b.Fatal("vector search needs at least 10 rows")
	}
	tbl := &Table{store: &Store{started: time.Now()}, fields: mustFields(Schema{"v": decl}), records: make(map[string]recordState, n)}
	stamps := testFields(map[string]stamp{"v": {Physical: 1, Actor: "vector-bench"}})
	v := make([]float32, dims)
	for i := range n {
		for j := range v {
			v[j] = float32((i*137+j*37)%997) / 997
		}
		packed, ok := w.Encode(v, dims)
		require.True(b, ok)
		data := []byte(packed)
		tbl.records[strconv.Itoa(i)] = recordState{Exists: true, Fields: stamps, Payload: codec.Compress(codec.JoinRow([]byte(`{"v":0}`), data))}
	}
	return tbl, v
}

func BenchmarkColumnFind(b *testing.B) {
	const dims = 768
	for _, w := range []codec.Vector{4, 8, 16} {
		decl := fmt.Sprintf("VECTOR%d(%d)", w, dims)
		b.Run(decl, func(b *testing.B) {
			for _, n := range []int{1024, benchmarkSize(b, "TABLE_BENCH_VECTORS", 16384)} {
				tbl, v := vectorFixture(b, w, decl, dims, n)
				for _, mode := range []string{"rows", "columns"} {
					if mode == "columns" {
						tbl.initColumns()
					}
					b.Run(fmt.Sprintf("%s/%d", mode, n), func(b *testing.B) {
						benchmarkVectorScan(b, tbl, v)
					})
				}
			}
		})
	}
}

func checkColumnVectors(t *testing.T, tbl *Table, id string, rr *RowReader) {
	t.Helper()
	ctx := t.Context()
	for _, field := range []string{"v", "v8", "v16"} {
		p, ok := rr.Get[simd.Packed](field)
		require.True(t, ok)
		require.NotEmpty(t, p.Data)
		xs, ok := rr.Get[[]float32](field)
		require.True(t, ok)
		require.InDelta(t, 1, xs[0], 0.01)
		found := false
		for m, err := range tbl.Find(ctx, field, []float32{1, 0}) {
			require.NoError(t, err)
			require.Equal(t, id, m.ID())
			title, _ := m.Get[string](residualName)
			require.Equal(t, "雪", title)
			found = true
			break
		}
		require.True(t, found)
	}
}

func checkColumnRow(t *testing.T, tbl *Table, id string, want []byte) {
	t.Helper()
	ctx := t.Context()
	r := mustRead(ctx, t, tbl, id)
	flag, present := r.Get[bool]("ok")
	require.True(t, present && flag)
	require.Len(t, r.base.Block.Fields, 4)
	require.Contains(t, r.base.Block.Fields, "raw")
	raw, e := r.MarshalJSON()
	require.NoError(t, e)
	assert.JSONEq(t, string(want), string(raw))
	n, ok := r.Get[int64]("n")
	require.True(t, ok)
	require.Equal(t, int64(9007199254740993), n)
	var rr RowReader
	rr.Reset(r)
	txt, key, ok := rr.BorrowTextKey("tag")
	require.True(t, ok)
	require.EqualValues(t, 2, key)
	require.Equal(t, "b", txt)
	dst := make([]any, 2)
	rr.Project(map[string]int{"n": 0, residualName: 1}, dst)
	require.Equal(t, []any{n, "雪"}, dst)
	checkColumnVectors(t, tbl, id, &rr)
	count := 0
	for m, err := range tbl.Find(ctx, residualName, "雪") {
		require.NoError(t, err)
		require.Equal(t, id, m.ID())
		count++
	}
	require.Equal(t, 1, count)
}

func benchmarkVectorScan(b *testing.B, tbl *Table, v []float32) {
	b.ReportAllocs()
	for b.Loop() {
		hits := 0
		for _, err := range tbl.Find(b.Context(), "v", v) {
			if err != nil {
				b.Fatal(err)
			}
			hits++
			if hits == 10 {
				break
			}
		}
		if hits != 10 {
			b.Fatal(hits)
		}
	}
}

func fillColumnTable(t *testing.T, a *Table) (string, []byte) {
	t.Helper()
	ctx := t.Context()
	now := time.Unix(123, 999).UTC()
	vector := []float32{1, 0}
	values := map[string]any{"n": int64(9007199254740993), priceField: 2.25, "ok": true, "at": now, residualName: "雪", "tag": "b", "doc": map[string]int{"k": 1}, "raw": []byte{1, 2, 0}, "v": vector, "v16": vector, "v8": vector}
	row, _ := writeValues(t, a, ctx, "", values)
	id := row.ID()
	for i := range blockRows - 1 {
		vals := map[string]any{"n": i}
		if i%3 == 0 {
			vals["v"] = []float32{0, 1}
		}
		if i%5 == 0 {
			vals[residualName] = ""
		}
		writeValues(t, a, ctx, "", vals)
	}
	a.commandMu.Lock()
	if j := a.sealing; j != nil {
		<-j.done
		a.installBlock(j)
	}
	a.commandMu.Unlock()
	require.NotEmpty(t, a.columns.Pages)
	packed := mustRead(ctx, t, a, id)
	require.NotNil(t, packed.base.Block)
	want, err := row.MarshalJSON()
	require.NoError(t, err)
	got, err := packed.MarshalJSON()
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
	require.NoError(t, packed.UnmarshalJSON(want))
	require.Empty(t, packed.editField)
	require.Empty(t, packed.edits)

	return id, want
}

func editColumnTable(t *testing.T, a, b *Table, id string) {
	t.Helper()
	ctx := t.Context()
	next, release, err := b.Cursor(ctx)
	require.NoError(t, err)
	defer release()
	snap, err := b.Snapshot(ctx, 0)
	require.NoError(t, err)
	require.NoError(t, b.Delete(ctx, id).err)
	require.NoError(t, b.Restore(ctx, id).err)
	writeValues(t, b, ctx, id, map[string]any{"n": -3})
	writeValues(t, a, ctx, id, map[string]any{priceField: 4.5})
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.compact(ctx))
	require.NoError(t, b.Refresh(ctx))
	for _, take := range []func() (Row, bool){next, snap} {
		seen := false
		for r, ok := take(); ok; r, ok = take() {
			if r.ID() == id {
				n, _ := r.Get[int64]("n")
				require.Equal(t, int64(9007199254740993), n)
				seen = true
			}
		}
		require.True(t, seen)
	}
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
	require.NoError(t, tbl.apply(mutation{ID: r.ID(), Field: scoreField, Value: cell{Type: tbl.fields[scoreField].Kind, Number: 42}, Stamp: stamp{Actor: "editor", Physical: 2}}))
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

func TestColumnDelta(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, "v": vec4Pair})
	tbl.initColumns()
	const id = "row-0001"
	put := func(n int64, vec []float32) {
		t.Helper()
		v, ok := schema.CellFrom(vec, tbl.fields["v"])
		require.True(t, ok)
		require.NoError(t, tbl.apply(mutation{ID: id, Field: "v", Value: v, Stamp: stamp{Actor: "delta-edit", Physical: n}}))
	}
	put(2, []float32{3, 4})
	first := mustRead(t.Context(), t, tbl, id)
	require.Equal(t, codec.BinaryRowTag, first.payload[0])
	put(3, []float32{4, 3})
	got, ok := first.Get[[]float32]("v")
	require.True(t, ok)
	require.Equal(t, []float32{3, 4}, got)
	tbl.columns.Limit = 1
	tbl.sealDelta()
	next := mustRead(t.Context(), t, tbl, id)
	require.NotNil(t, next.base.Block)
	got, ok = next.Get[[]float32]("v")
	require.True(t, ok)
	require.Equal(t, []float32{4, 3}, got)
}

// Include full block seals while measuring admission of already packed writes.
func BenchmarkColumnAdmission(b *testing.B) {
	defs := mustFields(Schema{"v": vector768})
	var ms []mutation
	rnd := rand.New(rand.NewPCG(42, 32))
	for i := range 8192 {
		v := make([]float32, 768)
		for j := range v {
			v[j] = rnd.Float32()
		}
		value, ok := schema.CellFrom(v, defs["v"])
		require.True(b, ok)
		ms = append(ms, mutation{Field: "v", ID: strconv.Itoa(i), Existence: existenceVisible, Value: value, Stamp: stamp{Physical: 1, Actor: "a"}})
	}
	b.ReportAllocs()
	var tbl Table
	for i := 0; b.Loop(); i++ {
		if i%len(ms) == 0 {
			tbl = Table{fields: defs, records: make(map[string]recordState, len(ms))}
		}
		if err := tbl.apply(ms[i%len(ms)]); err != nil {
			b.Fatal(err)
		}
	}
}

func TestBooleanIndex(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, flagField: booleanType, "absent": booleanType})
	ctx := t.Context()
	const first = "row-0001"
	const second = "row-0002"
	change := func(id string, n int64, m mutation) {
		t.Helper()
		m.ID = id
		m.Stamp = stamp{Actor: "flags", Physical: n}
		require.NoError(t, tbl.apply(m))
	}
	flag := func(bit int64) mutation {
		return mutation{Field: flagField, Value: cell{Type: tbl.fields[flagField].Kind, Integer: bit}}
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

func TestVectorBatches(t *testing.T) {
	const dims = 33
	for _, w := range []codec.Vector{4, 8, 16} {
		fields := mustFields(Schema{"v": fmt.Sprintf("VECTOR%d(%d)", w, dims)})
		tbl := &Table{store: &Store{started: time.Now()}, fields: fields, records: make(map[string]recordState)}
		stamps := testFields(map[string]stamp{"v": {Physical: 1, Actor: "batch-test"}})
		v := make([]float32, dims)
		for i := range 2052 {
			v[dims-1] = float32(i%3 - 1)
			packed, ok := w.Encode(v, dims)
			require.True(t, ok)
			row := codec.JoinRow([]byte(`{"v":0}`), []byte(packed))
			tbl.records[fmt.Sprintf("%04d", i)] = recordState{Exists: true, Fields: stamps, Payload: codec.Compress(row)}
		}
		for _, columns := range []bool{false, true} {
			if columns {
				tbl.initColumns()
				tbl.columns.Compact(fields)
				require.Empty(t, tbl.columns.Packed)
				require.Equal(t, 2*blockRows, tbl.columns.PackedLen())
			}
			seen := make(map[string]bool)
			for hit, err := range tbl.Find(t.Context(), "v", v) {
				require.NoError(t, err)
				id, err := strconv.Atoi(hit.ID())
				require.NoError(t, err)
				require.NotEqual(t, 1, id%3)
				require.InDelta(t, 2-id%3, hit.Distance, 1e-6)
				require.False(t, seen[hit.ID()], "duplicate vector match %s", hit.ID())
				seen[hit.ID()] = true
			}
			require.Len(t, seen, 1368)
		}
	}
}

// Hold commandMu to prevent publication until the frozen rows have
// received a newer local edit and a concurrent remote field update.
func TestFrozenDelta(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.start()
	tbl.commandMu.Lock()
	defer tbl.commandMu.Unlock()
	tbl.initColumns()
	tbl.sealDelta()
	j := tbl.sealing
	require.NotNil(t, j)
	id := j.Block.Refs[0].ID
	other := j.Block.Refs[1].ID
	old := mustRead(t.Context(), t, tbl, id)
	tbl.mu.Lock()
	err := tbl.apply(mutation{ID: id, Field: nameField, Value: cell{Type: tbl.fields[nameField].Kind, Text: "edited"}, Stamp: stamp{Actor: "editor", Physical: 4}})
	require.NoError(t, err)
	require.NoError(t, tbl.apply(mutation{ID: id, Field: scoreField, Value: cell{Type: tbl.fields[scoreField].Kind, Number: 77}, Stamp: stamp{Actor: "replica", Physical: 3}}))
	require.NoError(t, tbl.apply(mutation{ID: other, Existence: existenceDeleted, Stamp: stamp{Actor: "replica", Physical: 5}}))
	tbl.unlockRows()
	next, stop, err := tbl.Cursor(t.Context())
	require.NoError(t, err)
	defer stop()
	<-j.done
	require.True(t, tbl.installBlock(j))
	require.Contains(t, tbl.records, id)
	require.NotNil(t, tbl.record(other).Base)
	name, _ := old.Get[string](nameField)
	require.Equal(t, id, name)
	check := func(r Row) {
		v, _ := r.Get[string](nameField)
		score, _ := r.Get[float64](scoreField)
		require.Equal(t, "edited", v)
		require.Equal(t, 77.0, score)
	}
	check(mustRead(t.Context(), t, tbl, id))
	seen := 0
	for row, ok := next(); ok; row, ok = next() {
		require.NotEqual(t, other, row.ID())
		if row.ID() == id {
			check(row)
		}
		seen++
	}
	require.Equal(t, blockRows-1, seen)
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
		err = tbl.apply(mutation{ID: row.ID(), Field: nameField, Value: cell{Type: tbl.fields[nameField].Kind, Text: "changed"}, Stamp: stamp{Actor: "churn", Physical: 2}})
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

func TestSealPressure(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.start()
	tbl.commandMu.Lock()
	defer tbl.commandMu.Unlock()
	tbl.initColumns()
	tbl.sealDelta()
	// Simulate a second full batch arriving before the builder publishes.
	for i := range blockRows {
		id := fmt.Sprint(i)
		tbl.records[id] = tbl.records["row-0000"]
	}
	tbl.sealDelta()
	require.Len(t, tbl.columns.Pages, 1)
	require.Len(t, tbl.records, blockRows)
	j := tbl.sealing
	require.NotNil(t, j)
	<-j.done
	require.True(t, tbl.installBlock(j))
	require.Len(t, tbl.columns.Pages, 2)
	require.Empty(t, tbl.records)
}

// Measure the writer critical path while a reader continuously scans the table.
// Leave WAL and network latency out of both the throughput and p99 samples.
func BenchmarkScanWriter(b *testing.B) {
	for _, n := range []int{10000, 100000, 1000000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			benchmarkWriter(b, n, true)
		})
	}
}

func BenchmarkIdleWriter(b *testing.B) { benchmarkWriter(b, 100000, false) }

func benchmarkWriter(b *testing.B, n int, scan bool) {
	tbl := &Table{store: &Store{started: time.Now()}, records: make(map[string]recordState, n), fields: mustFields(testSchema())}
	r := recordState{Exists: true, Fields: testFields(map[string]stamp{scoreField: {Physical: 1}}), Payload: []byte(`{"score":1}`)}
	for i := range n {
		tbl.records[strconv.Itoa(i)] = r
		if i == 0 {
			r.Fields = testFields(map[string]stamp{scoreField: {Physical: 1}})
		}
	}
	tbl.initColumns()
	tbl.start()
	if scan {
		stop := scanContinuously(b.Context(), tbl)
		defer stop()
	}
	var samples [32768]int64
	m := mutation{ID: "0", Field: scoreField, Value: cell{Type: tbl.fields[scoreField].Kind}, Stamp: stamp{Physical: 2}}
	for i := 0; b.Loop(); i++ {
		m.Stamp.Physical++
		m.Value.Number = float64(i)
		start := time.Now()
		tbl.commandMu.Lock()
		tbl.mu.Lock()
		err := tbl.apply(m)
		tbl.unlockRows()
		tbl.commandMu.Unlock()
		samples[i%len(samples)] = time.Since(start).Nanoseconds()
		if err != nil {
			b.Fatal(err)
		}
	}

	reportLatency(b, samples[:min(b.N, len(samples))])
}

func reportLatency(b *testing.B, times []int64) {
	slices.Sort(times)
	for _, p := range []int{500, 950, 990, 999} {
		b.ReportMetric(float64(times[(len(times)*p-1)/1000]), fmt.Sprintf("p%g-ns", float64(p)/10))
	}
}

func scanContinuously(parent context.Context, tbl *Table) func() {
	ctx, cancel := context.WithCancel(parent)

	ready, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		first := true
		for ctx.Err() == nil {
			for _, err := range tbl.Each(ctx) {
				if err != nil {
					return
				}
				if first {
					close(ready)
					first = false
				}
			}
		}
	}()
	<-ready

	return func() { cancel(); <-done }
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

func TestSealRetry(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.initColumns()
	require.True(t, tbl.installBlock(&sealJob{err: ErrTooLarge}))
	require.Equal(t, blockRows/2, tbl.columns.Limit)
	require.False(t, tbl.installBlock(&sealJob{err: ErrInvalidSegment}))
	tbl.columns.Limit = 1
	require.False(t, tbl.installBlock(&sealJob{err: ErrTooLarge}))
	bad := recordState{Payload: []byte("broken")}
	_, err := row.BuildBlock([]string{"bad"}, map[string]recordState{"bad": bad}, tbl.fields)
	require.Error(t, err)
}

func TestResidentSlots(t *testing.T) {
	ctx := t.Context()
	srv, bucket := testBucket(t)
	srv.SetRequestLogging(false)
	open := func() *Table {
		s := mustStore(t, "s3://table-test/slots", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		return mustOpen(ctx, t, s, "items", testSchema())
	}
	a := open()
	id := seedResidentSlots(t, a)
	v := pin(t, a)
	b := open()
	require.Empty(t, b.columns.Packed)
	require.Equal(t, blockRows, b.Stats().Rows)
	old := mustRead(ctx, t, b, id)
	require.Nil(t, old.base.Block.Refs)
	raw, err := old.MarshalJSON()
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"quoted \"line\"\nλ","score":1023.25}`, string(raw))
	next, err := b.Snapshot(ctx, 0)
	require.NoError(t, err)
	editResidentSlots(t, a, b, id)
	c := open()
	checkResidentValues(t, c, id)
	seen := 0
	for r, ok := next(); ok; r, ok = next() {
		if r.ID() == id {
			seen++
			got, err := r.MarshalJSON()
			require.NoError(t, err)
			require.JSONEq(t, string(raw), string(got))
		}
	}
	require.Equal(t, 1, seen)
	pinned := historical(t, b, v)
	prior := mustRead(ctx, t, pinned, id)
	require.NotNil(t, prior.base.Block.Scalars)
	score, ok := prior.Get[float64](scoreField)
	require.True(t, ok)
	require.Equal(t, 1023.25, score)
}

func seedResidentSlots(t *testing.T, a *Table) string {
	t.Helper()
	ctx := t.Context()
	const text = "quoted \"line\"\nλ"
	var id string
	for i := range blockRows {
		r, _ := writeValues(t, a, ctx, "", map[string]any{nameField: text, scoreField: float64(i) + 0.25})
		id = r.ID()
	}
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.compact(ctx))
	return id
}

func editResidentSlots(t *testing.T, a, b *Table, id string) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, b.Delete(ctx, id).err)
	_, err := b.Read(ctx, id)
	require.ErrorIs(t, err, ErrNotFound)
	_, receipt := b.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, 99) })
	require.ErrorIs(t, receipt.err, ErrNotFound)
	require.NoError(t, b.Restore(ctx, id).err)
	writeValues(t, b, ctx, id, map[string]any{scoreField: 42})
	writeValues(t, a, ctx, id, map[string]any{nameField: "new"})
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, b.Refresh(ctx))
	require.NoError(t, b.store.Flush(ctx))
	require.NoError(t, b.compact(ctx))
	checkResidentValues(t, b, id)
}

func checkResidentValues(t *testing.T, tbl *Table, id string) {
	t.Helper()
	r := mustRead(t.Context(), t, tbl, id)
	name, ok := r.Get[string](nameField)
	require.True(t, ok)
	require.Equal(t, "new", name)
	score, ok := r.Get[int](scoreField)
	require.True(t, ok)
	require.Equal(t, 42, score)
}

func BenchmarkResidentRows(b *testing.B) {
	for _, layout := range []string{"packed", "compact"} {
		b.Run(layout, func(b *testing.B) {
			tbl := benchmarkReadTable()
			tbl.initColumns()
			if layout == "compact" {
				tbl.columns.Compact(tbl.fields)
			}
			b.Run("read", func(b *testing.B) { benchmarkResidentRead(b, tbl) })
			b.Run("scan", func(b *testing.B) { benchmarkResidentScan(b, tbl) })
		})
	}
}

func benchmarkResidentRead(b *testing.B, tbl *Table) {
	ctx := b.Context()
	ids := make([]string, blockRows)
	for i := range ids {
		ids[i] = fmt.Sprintf("row-%04d", i)
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		slot := i * 317 % blockRows
		r, err := tbl.Read(ctx, ids[slot])
		value, ok := r.Get[float64](scoreField)
		if err != nil || !ok || value != float64(slot) {
			b.Fatal(err, value)
		}
	}
}

func benchmarkResidentScan(b *testing.B, tbl *Table) {
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		var sum float64
		for r, err := range tbl.Each(ctx) {
			value, ok := r.Get[float64](scoreField)
			if err != nil || !ok {
				b.Fatal(err)
			}
			sum += value
		}
		if sum != blockRows*(blockRows-1)/2 {
			b.Fatal(sum)
		}
	}
}
