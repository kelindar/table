package table

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/order"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

func TestDictionaryCursor(t *testing.T) {
	items := benchmarkReadTable()
	items.fields = mustFields(Schema{nameField: "TEXT IN ('open','closed')"})
	for id, r := range items.records {
		r.Payload = []byte(`{"name":1}`)
		if id == indexedRowID {
			r.Payload = []byte(`{}`)
		}
		items.records[id] = r
	}
	items.initColumns()
	for range 3 {
		r := new(RowReader)
		q := &column.Seek{Context: t.Context(), Reader: r, AggregateText: nameField}
		_, finish, err := items.Cursor(q)
		require.NoError(t, err)
		for q.NextDirect() {
			v, key, ok := r.BorrowTextKey(nameField)
			if r.ID() == indexedRowID {
				require.False(t, ok)
				require.Zero(t, key)
				continue
			}
			require.True(t, ok)
			require.Equal(t, "closed", v)
			require.EqualValues(t, 2, key)
		}
		finish()
	}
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

func TestNearest(t *testing.T) {
	v := snapshotRows{Delta: []viewRow{{ID: "b"}, {ID: "z"}, {ID: "a"}, {ID: "f"}}}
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
	v := snapshotRows{Delta: make([]viewRow, count)}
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

type checkpointReads struct {
	objectStore
	reads int
}

func (s *checkpointReads) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") {
		s.reads++
	}
	return s.objectStore.Read(ctx, key)
}

func TestRefreshCheckpoint(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	options := []Option{WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour)}
	writerStore := mustStore(t, "s3://table-test/refresh-checkpoint", options...)
	t.Cleanup(func() { require.NoError(t, writerStore.Close(ctx)) })
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	row, _ := writeValues(t, writer, ctx, "", map[string]any{nameField: "before"})
	require.NoError(t, writerStore.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	readerStore := mustStore(t, "s3://table-test/refresh-checkpoint", options...)
	t.Cleanup(func() { require.NoError(t, readerStore.Close(ctx)) })
	reads := &checkpointReads{objectStore: readerStore.storage}
	readerStore.storage = reads
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	snapshot := mustRead(ctx, t, reader, row.ID())
	assert.JSONEq(t, `{"name":"before"}`, string(snapshot.payload))
	require.Equal(t, 1, reads.reads)
	require.NoError(t, reader.Refresh(ctx))
	assert.Equal(t, 1, reads.reads, "an unchanged checkpoint should not be loaded again")

	_, _ = writeValues(t, writer, ctx, row.ID(), map[string]any{nameField: "after"})
	require.NoError(t, writerStore.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	t.Run("corrupt", func(t *testing.T) {
		root, _, err := writer.disk().ReadRoot(ctx)
		head := root.Head
		require.NoError(t, err)
		require.NotEmpty(t, head.ID)
		key := writer.key("checkpoints/" + head.ID + ".bin")
		object, found := server.GetObject(key)
		require.True(t, found)
		// The in-memory shortcut must never change the durable wire format.
		var disk codec.Checkpoint
		require.NoError(t, codec.Unpack(checkpoint.ObjectRows, object.Content, &disk))
		raw, err := codec.Decompress(disk.Records[row.ID()].Payload, reader.maxRowBytes)
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"after"}`, string(raw))
		server.PutObject(key, []byte("invalid"))
		before := reads.reads
		assert.Error(t, reader.Refresh(ctx))
		server.PutObject(key, object.Content)
		require.NoError(t, reader.Refresh(ctx))
		assert.Equal(t, before+2, reads.reads, "a failed checkpoint load must be retried")
	})
	loaded := mustRead(ctx, t, reader, row.ID())
	assert.JSONEq(t, `{"name":"before"}`, string(snapshot.payload))
	assert.JSONEq(t, `{"name":"after"}`, string(loaded.payload))
	name, ok := loaded.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "after", name)

	hibernateTable(ctx, t, reader)
	before := reads.reads
	loaded = mustRead(ctx, t, reader, row.ID())
	assert.Equal(t, before+1, reads.reads, "reactivation must reload the unchanged checkpoint")
	name, ok = loaded.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "after", name)
}

func TestConcurrentMaintenance(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/maintenance", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "saved"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.writeCheckpoint(ctx))

	start := make(chan struct{})
	results := make(chan error, 3)
	for _, operation := range []func(context.Context) error{table.Refresh, table.writeCheckpoint, table.prune} {
		go func() {
			<-start
			results <- operation(ctx)
		}()
	}
	close(start)
	for range 3 {
		require.NoError(t, <-results)
	}
	require.NoError(t, store.Close(ctx))

	reader := mustStore(t, "s3://table-test/maintenance", WithBucket(bucket))
	reloaded := mustOpen(ctx, t, reader, "items", nil)
	saved := mustRead(ctx, t, reloaded, row.ID())
	name, ok := saved.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "saved", name)
	require.NoError(t, reader.Close(ctx))
}

func TestCheckpointPruneCoverage(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/checkpoint-prune", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "kept"})
	require.NoError(t, receipt.Wait())
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "hidden"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Delete(ctx, hidden.ID()).Wait())
	require.NoError(t, table.writeCheckpoint(ctx))
	checkpoint, found, err := table.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.True(t, found)
	covered := checkpoint.Meta.Coverage
	_, receipt = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set(scoreField, 9) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))
	segments := server.ListObjects("checkpoint-prune/tables/items/segments/")
	require.Len(t, segments, len(covered)+1)
	tail := slices.DeleteFunc(segments, func(key string) bool {
		return slices.Contains(covered, strings.TrimPrefix(key, "checkpoint-prune/tables/items/segments/"))
	})
	require.Len(t, tail, 1)
	interruptPrune(ctx, t, table)
	partial := server.ListObjects("checkpoint-prune/tables/items/segments/")
	assert.Greater(t, len(partial), 1)

	readerStore := mustStore(t, "s3://table-test/checkpoint-prune", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	assert.Len(t, reader.known, len(partial))
	require.NoError(t, table.prune(ctx))
	remaining := server.ListObjects("checkpoint-prune/tables/items/segments/")
	require.Equal(t, tail, remaining)

	assert.Len(t, reader.known, len(partial))
	visibleRow := mustRead(ctx, t, reader, visible.ID())
	score, ok := visibleRow.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 9, score)
	_, err = reader.Read(ctx, hidden.ID())
	assert.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestLoadPanic(t *testing.T) {
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/open-panic", WithBucket(bucket), WithWAL(t.TempDir()))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	storage := &panicListing{objectStore: store.storage}
	store.storage = storage
	storage.fail.Store(true)
	require.PanicsWithValue(t, "listing unavailable", func() {
		_, err := store.Open(t.Context(), "items", testSchema())
		assert.NoError(t, err)
	})
	storage.fail.Store(false)
	// The unpublished table must not keep the WAL locked.
	mustOpen(t.Context(), t, store, "items", testSchema())
}

type panicShard struct{ objectStore }

func (s panicShard) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 {
		panic("shard unavailable")
	}
	return s.objectStore.Read(ctx, key)
}

func TestShardPanic(t *testing.T) {
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	reader := openShards(t, server.URL())
	scores := seedShards(t, openShards(t, server.URL()))
	original := reader.store.storage
	reader.store.storage = panicShard{original}
	require.ErrorContains(t, reader.Refresh(t.Context()), "storage panic: shard unavailable")
	require.Empty(t, reader.checkpoint)
	require.Empty(t, reader.shards)
	reader.store.storage = original
	require.NoError(t, reader.Refresh(t.Context()))
	checkScores(t.Context(), t, reader, scores)
}

func interruptPrune(ctx context.Context, t *testing.T, table *Table) {
	t.Helper()
	base := table.store.storage
	table.store.storage = &storetest.FailDelete{Objects: base, DeleteBeforeFailure: 1, Fail: true}
	assert.ErrorIs(t, table.prune(ctx), storetest.ErrCheckpointCrash)
	table.store.storage = base
}

func BenchmarkColumnFind(b *testing.B) {
	const dims = 768
	for _, w := range []codec.Vector{4, 8, 16, 32} {
		decl := fmt.Sprintf("VECTOR%d(%d)", w, dims)
		b.Run(decl, func(b *testing.B) {
			for _, n := range []int{1024, benchmarkSize(b, "TABLE_BENCH_VECTORS", 16384)} {
				tbl, v := vectorFixture(b, w, decl, dims, n)
				scan := func(b *testing.B) { benchmarkVectorScan(b, tbl, v) }
				b.Run("rows/"+strconv.Itoa(n), scan)
				tbl.initColumns()
				b.Run("columns/"+strconv.Itoa(n), scan)
			}
		})
	}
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
