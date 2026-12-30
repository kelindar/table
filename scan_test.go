package table

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/order"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableEach(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/query", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", Schema{
		nameField:  textType,
		scoreField: realType,
	})
	created, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "one", scoreField: 3.5})
	require.NoError(t, receipt.Wait())
	id := created.ID()

	var seen int
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
		assert.Equal(t, id, row.ID())
		name, ok := row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "one", name)
		require.NoError(t, row.Set(nameField, "changed"))
		name, ok = row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "changed", name)
	}
	assert.Equal(t, 1, seen)

	unchanged := mustRead(ctx, t, table, id)
	name, ok := unchanged.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	checkCanceledScan(ctx, t, table)

	receipt = table.Delete(ctx, id)
	require.NoError(t, receipt.Wait())
	seen = 0
	for _, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Zero(t, seen)
	require.NoError(t, store.Close(ctx))
}

type scanStore struct {
	objectStore
	err error
}

func (s scanStore) ReadVersion(context.Context, string) ([]byte, string, error) {
	return nil, "", s.err
}

func TestEachWake(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/scan-errors", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	original := store.storage
	t.Cleanup(func() {
		store.storage = original
		assert.NoError(t, store.Close(ctx))
	})
	table := mustOpen(ctx, t, store, "items", testSchema())
	_, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "present"})
	require.NoError(t, receipt.Wait())
	hibernateTable(ctx, t, table)

	failure := errors.New("storage unavailable")
	store.storage = scanStore{objectStore: original, err: failure}
	seen := 0
	for row, err := range table.Each(ctx) {
		seen++
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, failure)
	}
	assert.Equal(t, 1, seen)
	assert.NoError(t, ctx.Err())

	store.storage = original
	seen = 0
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		assert.NotEmpty(t, row.ID())
		seen++
	}
	assert.Equal(t, 1, seen)
}

func TestEachCancellation(t *testing.T) {
	table := benchmarkReadTable()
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
	table := benchmarkReadTable()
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

func checkCanceledScan(ctx context.Context, t *testing.T, table *Table) {
	t.Helper()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	seen := 0
	for row, err := range table.Each(canceled) {
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, context.Canceled)
		seen++
	}
	assert.Equal(t, 1, seen)
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	canceled, cancel = context.WithCancel(ctx)
	for _, err := range table.Each(canceled) {
		if err != nil {
			assert.ErrorIs(t, err, context.Canceled)
			break
		}
		cancel()
	}
	cancel()
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

}

func TestDirectScan(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	reader := RowReader{doc: new(jsonField)}
	q := &column.Seek{Context: t.Context(), Reader: &reader}
	for _, tc := range []struct {
		name string
		size int
	}{{"early close", 1}, {"reuse", 1024}} {
		t.Run(tc.name, func(t *testing.T) {
			next, release, err := items.Cursor(q)
			require.NoError(t, err)
			require.Nil(t, next)
			for range tc.size {
				require.True(t, q.NextDirect())
				require.Empty(t, reader.row.data)
				require.Empty(t, reader.doc.name)
				reader.doc.name = "prior"
				reader.row.data = []byte{1}
			}
			release()
			c, ok := q.Scratch.(*directCursor)
			require.True(t, ok)
			require.Nil(t, c.reader)
			require.Zero(t, c.scan)
		})
	}
	canceled, cancel := context.WithCancel(q.Context)
	cancel()
	q.Context = canceled
	_, _, err := items.Cursor(q)
	require.ErrorIs(t, err, context.Canceled)
}

const indexedRowID = "row-0001"
const editActor = "edit"

func TestTextCursor(t *testing.T) {
	items := benchmarkReadTable()
	set := func(id, doc string) {
		r := items.records[id]
		r.Payload = codec.Compress([]byte(doc))
		items.records[id] = r
	}
	set("row-0000", `{"score":0}`)
	set(indexedRowID, `{"name":""}`)
	items.initColumns()
	open := func() (*column.Seek, *RowReader, func()) {
		t.Helper()
		r := new(RowReader)
		q := &column.Seek{Context: t.Context(), Reader: r, AggregateText: nameField}
		_, finish, err := items.Cursor(q)
		require.NoError(t, err)
		return q, r, finish
	}
	_, _, cold := open()
	cold()
	first, _, stop := open()
	require.True(t, first.NextDirect())
	other, rr, release := open()
	require.True(t, other.NextDirect())
	require.Nil(t, rr.text)
	release()
	stop()
	require.Nil(t, first.Cache.Text[nameField].Ends)
	for range 2 {
		q, r, finish := open()
		checkTextScan(t, q, r)
		finish()
		require.NotNil(t, q.Cache.Text[nameField])
		require.Nil(t, r.text)
	}
	items.view.Store(nil)
	set("row-0000", `{"name":"`+strings.Repeat("x", 33000)+`"}`)
	_, _, cold = open()
	cold()
	q, _, finish := open()
	for q.NextDirect() {
	}
	finish()
	require.Contains(t, q.Cache.Text, nameField)
	require.Nil(t, q.Cache.Text[nameField])
}

func checkTextScan(t *testing.T, q *column.Seek, r *RowReader) {
	t.Helper()
	n := 0
	for q.NextDirect() {
		n++
		want := r.ID()
		valid := want != "row-0000"
		if !valid || want == indexedRowID {
			want = ""
		}
		v, ok := r.BorrowText(nameField)
		require.Equal(t, want, v)
		require.Equal(t, valid, ok)
		v, ok = r.Get[string](nameField)
		require.Equal(t, want, v)
		require.Equal(t, valid, ok)
	}

	require.Equal(t, 1024, n)
}

func TestTextCapacity(t *testing.T) {
	cache := &column.ScanCache{Rows: 1_000_000, Text: map[string]*column.Text{"first": nil, "nextColumn": nil}}
	require.Equal(t, 8<<20, textCapacity(cache))
	first := &column.Text{}
	first.Ends, first.Data = []uint32{}, make([]byte, 0, 4<<20)
	cache.Text["first"] = first
	require.Equal(t, 12<<20, textCapacity(cache))
	cache.Rows += 500_000
	require.Equal(t, (12<<20)-4_000_000, textCapacity(cache))
	cache.Text["first"] = nil
	require.Equal(t, (8<<20)-2_000_000, textCapacity(cache))
}

func TestFind(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	schema := Schema{"v.8": vec8Pair, "v16": vec16Pair, "v4": vec4Pair, nameField: textType, scoreField: realType, statusField: "TEXT IN ('active','done')", legacyDate: dateTimeType}
	open := func() (*Store, *Table) {
		s := mustStore(t, "s3://table-test/find", WithBucket(bucket))
		tbl := mustOpen(ctx, t, s, "items", schema)
		return s, tbl
	}
	s, items := open()
	date := time.Unix(1, 2)
	var ids []string
	for i, v := range [][]float32{{1, 0}, {0, 1}, {0, 5}, {-1, 0}, {0, 0}, {1, 0}} {
		name := []string{"Green tea", "green TEA", "tea", "cocoa", "water", "tea"}[i]
		values := map[string]any{nameField: name, scoreField: i, legacyDate: date.Add(time.Duration(i)), statusField: "active", "v.8": v, "v16": v, "v4": v}
		if i == 0 {
			values[statusField] = "done"
		}
		row, _ := writeValues(t, items, ctx, "", values)
		ids = append(ids, row.ID())
	}
	require.NoError(t, items.Delete(ctx, ids[5]).err)
	_, receipt := items.Insert(ctx, func(*Row) error { return nil })
	require.NoError(t, receipt.Wait())
	t.Run("scalar", func(t *testing.T) { checkScalarFind(t, items, ids, date) })
	check := func(t *testing.T) { checkVectorFind(t, items, ids) }
	t.Run("ranking", check)
	t.Run("invalid", func(t *testing.T) { checkInvalidFind(t, items) })
	t.Run("stop", func(t *testing.T) { checkFindStop(t, items) })
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s, items = open()
	t.Run("reopened", check)
	require.NoError(t, s.Close(ctx))
}

func checkScalarFind(t *testing.T, items *Table, ids []string, date time.Time) {
	ctx := t.Context()
	for _, tc := range []struct {
		field string
		query any
		want  []string
	}{
		{nameField, "tea", []string{ids[0], ids[2]}}, {nameField, "*TE?", ids[1:2]},
		{scoreField, int16(3), ids[3:4]}, {legacyDate, date, ids[:1]}, {statusField, "done", ids[:1]},
		{scoreField, 42, nil}, {nameField, "xyz", nil},
	} {
		var got []string
		for match, err := range items.Find(ctx, tc.field, tc.query) {
			require.NoError(t, err)
			assert.Zero(t, match.Distance)
			_, ok := match.Get[string](nameField)
			assert.True(t, ok)
			got = append(got, match.ID())
		}
		assert.ElementsMatch(t, tc.want, got, tc.field)
	}
}

func checkVectorFind(t *testing.T, items *Table, ids []string) {
	ctx := t.Context()
	want := slices.Clone(ids[:4])
	slices.Sort(want[1:3])
	for _, field := range []string{"v.8", "v16", "v4"} {
		query := []float32{1, 0}
		seq := items.Find(ctx, field, query)
		query[0] = 0
		for range 2 {
			var got []string
			var distances []float64
			for match, err := range seq {
				require.NoError(t, err)
				got = append(got, match.ID())
				distances = append(distances, match.Distance)
				_, ok := match.Get[[]float32](field)
				assert.True(t, ok)
			}
			assert.Equal(t, want, got)
			assert.Equal(t, []float64{0, 1, 1, 2}, distances)
		}
	}
}

func checkInvalidFind(t *testing.T, items *Table) {
	ctx := t.Context()
	for _, tc := range []struct {
		field string
		query any
	}{
		{"unknownField", "x"}, {scoreField, "1"}, {nameField, 2}, {statusField, "not-a-status"}, {"v16", []float32{0, 0}}, {"v16", []float32{1}}, {"v4", []float32{float32(math.NaN()), 0}}, {"v.8", "not-a-vector"},
	} {
		n := 0
		for _, err := range items.Find(ctx, tc.field, tc.query) {
			assert.ErrorIs(t, err, ErrInvalidValue)
			n++
		}
		assert.Equal(t, 1, n)
	}
}

func checkFindStop(t *testing.T, items *Table) {
	ctx := t.Context()
	for _, field := range []string{nameField, "v4"} {
		var query any = "*"
		if field == "v4" {
			query = []float32{1, 0}
		}
		n := 0
		for _, err := range items.Find(ctx, field, query) {
			require.NoError(t, err)
			n++
			break
		}
		assert.Equal(t, 1, n)
		stopped, cancel := context.WithCancel(ctx)
		n = 0
		for _, err := range items.Find(stopped, field, query) {
			n++
			if n == 1 {
				require.NoError(t, err)
				cancel()
			} else {
				assert.ErrorIs(t, err, context.Canceled)
			}
		}
		cancel()
		assert.Equal(t, 2, n)
		for _, err := range items.Find(stopped, field, query) {
			assert.ErrorIs(t, err, context.Canceled)
		}
	}
}

func TestFindErrors(t *testing.T) {
	for _, tc := range []struct {
		field, decl, payload string
		query                any
		err                  error
	}{
		{"x", textType, "broken", "", nil},
		{"x", textType, `{"x":123}`, "", ErrInvalidValue},
		{"x", "VECTOR4(1)", `{"x":0}`, []float32{1}, ErrInvalidValue},
	} {
		payload := []byte(tc.payload)
		if payload[0] == '{' {
			payload = codec.Compress(payload)
		}
		tbl := &Table{store: &Store{started: time.Now()}, fields: mustFields(Schema{tc.field: tc.decl}), records: map[string]recordState{"r": {Exists: true, Payload: payload}}}
		n := 0
		for _, err := range tbl.Find(t.Context(), tc.field, tc.query) {
			assert.Error(t, err)
			if tc.err != nil {
				assert.ErrorIs(t, err, tc.err)
			}
			n++
		}
		assert.Equal(t, 1, n)
	}
}

type testEmbedder func(context.Context, string) ([]float32, error)

func (f testEmbedder) EmbedText(ctx context.Context, s string) ([]float32, error) { return f(ctx, s) }

const warmQuery = "warm"

func recordingEmbedder(ctx context.Context, t *testing.T, calls *[]string, failed error) testEmbedder {
	return func(got context.Context, text string) ([]float32, error) {
		assert.Equal(t, ctx, got)
		*calls = append(*calls, text)
		switch text {
		case "error":
			return nil, failed
		case "short":
			return []float32{1}, nil
		case "nan":
			return []float32{1, float32(math.NaN())}, nil
		case "tea", warmQuery:
			return []float32{1, 0}, nil
		default:
			return []float32{0, 1}, nil
		}
	}
}

func TestEmbedder(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, bucket := testBucket(t)
	var calls []string
	failed := errors.New("model offline")
	model := recordingEmbedder(ctx, t, &calls, failed)
	s := mustStore(t, "s3://table-test/embed", WithBucket(bucket), WithEmbedder(model))
	defer func() { assert.NoError(t, s.Close(context.Background())) }()
	tbl := mustOpen(ctx, t, s, "items", Schema{"e": vec8Pair, nameField: textType})
	var clone Row
	tea, receipt := tbl.Insert(ctx, func(r *Row) error {
		require.NoError(t, r.Set(nameField, "tea"))
		require.NoError(t, r.Set[string]("e", "tea"))
		clone = r.Clone()
		v, ok := r.Get[[]float32]("e")
		assert.True(t, ok)
		assert.InDeltaSlice(t, []float32{1, 0}, v, 1e-4)
		return nil
	})
	require.NoError(t, receipt.Wait())
	assert.Nil(t, tea.embed)
	assert.Nil(t, clone.embed)
	cold, receipt := writeValues(t, tbl, ctx, "", map[string]any{"e": []float32{0, 1}, nameField: "ice"})
	require.NoError(t, receipt.Wait())
	seq := tbl.Find(ctx, "e", warmQuery)
	assert.Equal(t, []string{"tea"}, calls)
	for range 2 {
		var ids []string
		for match, err := range seq {
			require.NoError(t, err)
			ids = append(ids, match.ID())
		}
		assert.Equal(t, []string{tea.ID(), cold.ID()}, ids)
	}
	for _, err := range tbl.Find(ctx, "e", []float32{1, 0}) {
		require.NoError(t, err)
	}
	for _, err := range tbl.Find(ctx, nameField, "te") {
		require.NoError(t, err)
	}
	_, receipt = tbl.Write(ctx, cold.ID(), func(r *Row) error {
		raw, ok := r.Get[jsontext.Value]("e")
		require.True(t, ok)
		return r.Set("e", raw)
	})
	require.NoError(t, receipt.Wait())
	assert.Equal(t, []string{"tea", warmQuery, warmQuery}, calls)
	checkEmbedderErrors(ctx, t, tbl, tea.ID(), failed)
	_, receipt = writeValues(t, tbl, ctx, tea.ID(), map[string]any{"e": "ice"})
	require.NoError(t, receipt.Wait())
	n := len(calls)
	cancel()
	for _, err := range seq {
		assert.ErrorIs(t, err, context.Canceled)
	}
	assert.Len(t, calls, n)
}

func checkEmbedderErrors(ctx context.Context, t *testing.T, tbl *Table, id string, failed error) {
	for _, tc := range []struct {
		query string
		want  error
	}{{"error", failed}, {"short", ErrInvalidValue}, {"nan", ErrInvalidValue}} {
		t.Run(tc.query, func(t *testing.T) {
			n := 0
			for _, err := range tbl.Find(ctx, "e", tc.query) {
				assert.ErrorIs(t, err, tc.want)
				n++
			}
			assert.Equal(t, 1, n)
			_, receipt := tbl.Write(ctx, id, func(r *Row) error {
				if err := r.Set(nameField, "changed"); err != nil {
					return err
				}
				return r.Set("e", tc.query)
			})
			assert.ErrorIs(t, receipt.Wait(), tc.want)
			original := mustRead(ctx, t, tbl, id)
			name, _ := original.Get[string](nameField)
			assert.Equal(t, "tea", name)
		})
	}
}

func TestEmbedderDisabled(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/no-model", WithBucket(bucket), WithEmbedder(testEmbedder(nil)), WithEmbedder(nil))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	tbl := mustOpen(ctx, t, s, "items", Schema{"e": vec16Pair})
	_, receipt := tbl.Insert(ctx, func(row *Row) error { return row.Set("e", "text") })
	assert.ErrorIs(t, receipt.Wait(), ErrInvalidValue)
	for _, err := range tbl.Find(ctx, "e", "text") {
		assert.ErrorIs(t, err, ErrInvalidValue)
	}
}

func TestNearest(t *testing.T) {
	v := snapshotRows{delta: []viewRow{{id: "b"}, {id: "z"}, {id: "a"}, {id: "f"}}}
	hits := []order.Entry[float32]{{Key: math.SmallestNonzeroFloat32}, {Key: -1, Location: location{Slot: 1}}, {Location: location{Slot: 2}}, {Key: 1, Location: location{Slot: 3}}}
	want := []order.Entry[float32]{hits[3], hits[2], hits[0], hits[1]}
	assert.Equal(t, want, slices.Collect(v.nearest(hits)))
	assert.Empty(t, slices.Collect(v.nearest(nil)))
	for hit := range v.nearest(hits) {
		assert.Equal(t, "f", v.id(hit.Location))
		break
	}
}

func BenchmarkNearest(b *testing.B) {
	const count = 1024
	v := snapshotRows{delta: make([]viewRow, count)}
	input := make([]order.Entry[float32], count)
	for i := range input {
		input[i] = order.Entry[float32]{Key: -float32(i * 157 % count), Location: location{Slot: uint32(i)}}
	}
	for _, n := range []int{1, 10, count} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			hits := make([]order.Entry[float32], count)
			b.ReportAllocs()
			for b.Loop() {
				copy(hits, input)
				for hit := range v.nearest(hits) {
					if hit.Key == -float32(n-1) {
						break
					}
				}
			}
		})
	}
}
