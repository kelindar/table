package table

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMerge(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T)
	}{
		{name: "properties", test: testMergeProperties},
		{name: "replay", test: testMergeReplay},
	} {
		t.Run(tc.name, tc.test)
	}
}

func testMergeProperties(t *testing.T) {
	schema := Schema{"name": "TEXT", "score": "REAL"}
	left := &Table{records: make(map[string]recordState)}
	right := &Table{records: make(map[string]recordState)}
	first := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "a"}, Existence: existenceVisible, Values: map[string]cell{
		nameField: {Type: column.Text, Text: "one"},
	}}
	second := mutation{ID: "row", Stamp: stamp{Physical: 2, Actor: "b"}, Values: map[string]cell{
		scoreField: {Type: column.Real, Number: 2},
	}}
	require.NoError(t, left.apply(first))
	require.NoError(t, left.apply(second))
	require.NoError(t, right.apply(second))
	require.NoError(t, right.apply(first))
	assertRecordSnapshots(t, left.records, right.records, schema)

	require.NoError(t, left.apply(first))
	assertRecordSnapshots(t, right.records, left.records, schema)

	deleted := mutation{ID: "row", Stamp: stamp{Physical: 3, Actor: "c"}, Existence: existenceDeleted}
	updated := mutation{ID: "row", Stamp: stamp{Physical: 4, Actor: "d"}, Values: map[string]cell{
		nameField: {Type: column.Text, Text: "stale"},
	}}
	require.NoError(t, left.apply(deleted))
	require.NoError(t, left.apply(updated))
	assert.False(t, left.records["row"].Exists)
}

func testMergeReplay(t *testing.T) {
	one := stamp{Physical: 1, Actor: "a"}
	twoB := stamp{Physical: 2, Actor: "b"}
	twoC := stamp{Physical: 2, Actor: "c"}
	three := stamp{Physical: 3, Actor: "d"}
	four := stamp{Physical: 4, Actor: "e"}
	five := stamp{Physical: 5, Actor: "f"}
	six := stamp{Physical: 6, Actor: "g"}
	seven := stamp{Physical: 7, Actor: "h"}
	const rowB = "row-b"
	mutations := []mutation{
		{ID: "row-a", Stamp: one, Existence: existenceVisible, Values: map[string]cell{
			nameField:  {Type: column.Text, Text: "initial"},
			scoreField: {Type: column.Real, Number: 1},
		}},
		{ID: "row-a", Stamp: twoB, Field: nameField, Value: cell{Type: column.Text, Text: "newer"}},
		{ID: "row-a", Stamp: twoC, Field: scoreField, Value: cell{Type: column.Real, Number: 2}},
		{ID: "row-a", Stamp: three, Existence: existenceDeleted},
		{ID: "row-a", Stamp: twoC, Field: nameField, Value: cell{Type: column.Text, Text: "stale"}},
		{ID: "row-a", Stamp: four, Existence: existenceVisible},
		{ID: rowB, Stamp: five, Existence: existenceVisible, Field: nameField, Value: cell{Type: column.Text, Text: "before deletion"}},
		{ID: rowB, Stamp: six, Existence: existenceDeleted},
		{ID: rowB, Stamp: seven, Field: scoreField, Value: cell{Type: column.Real, Number: 9}},
	}
	want := &Table{records: make(map[string]recordState)}
	for _, m := range mutations {
		want.observe(m.Stamp)
		require.NoError(t, want.apply(m))
	}

	for seed := int64(0); seed < 32; seed++ {
		order := rand.New(rand.NewSource(seed)).Perm(len(mutations))
		got := &Table{records: make(map[string]recordState)}
		for _, i := range order {
			m := mutations[i]
			got.observe(m.Stamp)
			require.NoError(t, got.apply(m))
			got.observe(m.Stamp)
			require.NoError(t, got.apply(m))
		}
		assertRecordSnapshots(t, want.records, got.records, Schema{"name": "TEXT", "score": "REAL"})
		assert.Equal(t, want.clock, got.clock)
	}

	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/merge-replay", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	data, err := codec.Pack(objectSegment, segment{
		ID: "replay", SchemaHash: table.hash, Mutations: mutations,
	})
	require.NoError(t, err)
	server.PutObject("merge-replay/tables/items/segments/replay.bin", data)
	require.NoError(t, table.Refresh(ctx))
	assertRecordSnapshots(t, want.records, table.records, testSchema())
	assert.Equal(t, want.clock, table.clock)

	readerStore := mustStore(t, "s3://table-test/merge-replay", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	assertRecordSnapshots(t, want.records, reader.records, testSchema())
	assert.Equal(t, want.clock, reader.clock)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func checkScores(ctx context.Context, t *testing.T, items *Table, want map[string]int64) {
	t.Helper()
	seen := 0
	for row, err := range items.Each(ctx) {
		require.NoError(t, err)
		expected, exists := want[row.ID()]
		require.True(t, exists, "unexpected row %s", row.ID())
		score, ok := row.Get[int64]("score")
		require.True(t, ok)
		require.Equal(t, expected, score, "row %s, differing bits %x", row.ID(), expected^score)
		seen++
	}
	require.Equal(t, len(want), seen)
}

func TestMutationModel(t *testing.T) {
	_, bucket := testBucket(t)
	// Use the test runner's deadline. WAL sync latency varies across filesystems.
	ctx := t.Context()
	dir := t.TempDir()
	open := func(root string) (*Store, *Table) {
		t.Helper()
		store := mustStore(t, "s3://table-test/model", WithBucket(bucket), WithWAL(root),
			WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() {
			// Both normal close and simulated crashes cancel the store.
			if store.ctx.Err() == nil {
				assert.NoError(t, store.Close(context.Background()))
			}
		})
		items := mustOpen(ctx, t, store, "items", testSchema())
		return store, items
	}
	type entry struct {
		id      string
		score   int
		deleted bool
	}
	var model []entry
	check := func(items *Table) {
		t.Helper()
		for _, want := range model {
			row, err := items.Read(ctx, want.id)
			if want.deleted {
				require.ErrorIs(t, err, ErrNotFound, want.id)
				continue
			}
			require.NoError(t, err, want.id)
			got, ok := row.Get[int]("score")
			require.True(t, ok, want.id)
			require.Equal(t, want.score, got, want.id)
		}
	}

	rng := rand.New(rand.NewSource(42))
	store, items := open(dir)
	for round := range 8 {
		for step := range 250 {
			if step == 125 {
				require.NoError(t, store.Flush(ctx))
				require.NoError(t, items.writeCheckpoint(ctx))
			}
			if len(model) == 0 || rng.Intn(12) == 0 {
				row, _ := writeValues(t, items, ctx, "", map[string]any{"score": step})
				model = append(model, entry{id: row.ID(), score: step})
				continue
			}
			e := &model[rng.Intn(len(model))]
			switch {
			case e.deleted:
				require.NoError(t, items.Restore(ctx, e.id).err)
				e.deleted = false
			case rng.Intn(4) == 0:
				require.NoError(t, items.Delete(ctx, e.id).err)
				e.deleted = true
			case rng.Intn(8) == 0:
				var wg sync.WaitGroup
				for range 4 {
					wg.Go(func() {
						_, r := items.Write(ctx, e.id, func(row *Row) error {
							score, _ := row.Get[int]("score")
							return row.Set("score", score+1)
						})
						assert.NoError(t, r.err)
					})
				}
				wg.Wait()
				e.score += 4
			default:
				e.score = rng.Intn(10000)
				writeValues(t, items, ctx, e.id, map[string]any{"score": e.score})
			}
		}
		require.NoError(t, items.Refresh(ctx))
		check(items)

		// Alternate orderly close with a restart that leaves the second half
		// of the round in the WAL only.
		if round%2 == 0 {
			store.cancelRefresh()
			require.NoError(t, wait.For(ctx, store.maintenance))
			require.NoError(t, store.stopUploads())
		} else {
			require.NoError(t, store.Close(ctx))
		}
		store, items = open(dir)
		check(items)
	}
	require.NoError(t, store.Close(ctx))
	store, items = open("")
	check(items)
	require.NoError(t, store.Close(ctx))
}

func TestMutationErrors(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/mutation-errors", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, receipt := table.Write(canceled, "", nil)
	assert.ErrorIs(t, receipt.err, context.Canceled)
	_, receipt = table.Write(ctx, "", nil)
	assert.ErrorIs(t, receipt.err, ErrInvalidValue)
	receipt = table.Delete(canceled, "row")
	assert.ErrorIs(t, receipt.err, context.Canceled)

	_, receipt = table.Write(ctx, "bad/id", func(*Row) error { return nil })
	assert.ErrorIs(t, receipt.err, ErrInvalidID)
	_, receipt = table.Write(ctx, "", func(row *Row) error { return row.Set("missing", "x") })
	assert.ErrorIs(t, receipt.err, ErrInvalidValue)
	receipt = table.Delete(ctx, "row")
	assert.ErrorIs(t, receipt.err, ErrNotFound)

	abort := errors.New("abort")
	_, receipt = table.Write(ctx, "", func(*Row) error { return abort })
	assert.ErrorIs(t, receipt.err, abort)
	assert.Empty(t, table.records)
	cancelAfterEdit, cancelEdit := context.WithCancel(ctx)
	_, receipt = table.Write(cancelAfterEdit, "", func(*Row) error {
		cancelEdit()
		return nil
	})
	assert.ErrorIs(t, receipt.err, context.Canceled)
	assert.Empty(t, table.records)

	func() {
		defer func() { assert.Equal(t, "callback panic", recover()) }()
		_, _ = table.Write(ctx, "", func(*Row) error { panic("callback panic") })
	}()
	assert.Empty(t, table.records)
	store.mu.Lock()
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	store.mu.Unlock()

	row, receipt := writeValues(t, table, ctx, "", nil)
	require.NoError(t, receipt.Wait())
	id := row.ID()
	receipt = table.Delete(ctx, id)
	require.NoError(t, receipt.Wait())
	_, receipt = table.Write(ctx, id, func(row *Row) error { return row.Set("name", "updated") })
	assert.ErrorIs(t, receipt.err, ErrNotFound)
	receipt = table.Delete(ctx, id)
	assert.ErrorIs(t, receipt.err, ErrNotFound)
	receipt = table.Restore(ctx, id)
	require.NoError(t, receipt.Wait())
	receipt = table.Restore(ctx, id)
	assert.ErrorIs(t, receipt.err, ErrExists)
	store.mu.Lock()
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	store.mu.Unlock()

	store.state.Store(storeClosing)
	_, receipt = table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, receipt.err, ErrClosed)
	store.state.Store(storeOpen)

	require.NoError(t, store.Close(ctx))
}

func TestCompressedRowPatch(t *testing.T) {
	fields := mustFields(Schema{"name": "TEXT", "score": "REAL"})
	table := &Table{fields: fields, records: make(map[string]recordState)}
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 3}, Field: nameField, Value: cell{Type: column.Text, Text: "original"}}))
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: scoreField, Value: cell{Type: column.Real, Number: 1}}))
	snapshot := Row{base: blocks.Ref{ID: "row"}, payload: table.records["row"].Payload, schema: fields}
	update := mutation{ID: "row", Stamp: stamp{Physical: 2}, Values: map[string]cell{
		nameField:  {Type: column.Text, Text: "loser"},
		scoreField: {Type: column.Real, Number: 2},
	}}
	require.NoError(t, table.apply(update))
	row := Row{base: blocks.Ref{ID: "row"}, payload: table.records["row"].Payload, schema: fields}
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":2}`, string(raw))
	raw, err = snapshot.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":1}`, string(raw))
	payload := table.records["row"].Payload
	require.NoError(t, table.apply(update))
	assert.Same(t, &payload[0], &table.records["row"].Payload[0])
	require.NoError(t, row.Set("score", 4))
	score, ok := row.Get[float64]("score")
	assert.True(t, ok)
	assert.Equal(t, 4.0, score)
	assert.ErrorIs(t, row.UnmarshalJSON([]byte(`{"score":5,"score":6}`)), ErrInvalidValue)
	assert.Error(t, row.UnmarshalJSON([]byte(`{"name":42}`)))
	raw, err = row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":4}`, string(raw))
	require.NoError(t, row.UnmarshalJSON([]byte(`{"name":"original"}`)))
	assert.NotContains(t, row.edits, "name")
}

func TestMutationPayloadError(t *testing.T) {
	old := stamp{Physical: 1, Actor: "a"}
	table := &Table{records: map[string]recordState{
		"row": {Fields: testFields(map[string]stamp{nameField: old}), Payload: []byte{1}},
	}}
	before := table.records["row"]
	err := table.apply(mutation{ID: "row", Stamp: stamp{Physical: 2, Actor: "b"}, Field: nameField, Value: cell{Type: column.Text, Text: "new"}})
	assert.Error(t, err)
	assert.Equal(t, before, table.records["row"])
}

func assertRecordSnapshots(t *testing.T, want, got map[string]recordState, schema Schema) {
	t.Helper()
	assert.Len(t, got, len(want))
	for id, wantRecord := range want {
		gotRecord, ok := got[id]
		if !assert.True(t, ok, "record %q missing", id) {
			continue
		}
		assert.Equal(t, wantRecord.Exists, gotRecord.Exists)
		assert.Equal(t, wantRecord.Existence, gotRecord.Existence)
		assert.Equal(t, wantRecord.Len(), gotRecord.Len())
		assert.Equal(t, maps.Collect(wantRecord.All), maps.Collect(gotRecord.All))
		wantJSON, err := (Row{payload: wantRecord.Payload, schema: mustFields(schema)}).MarshalJSON()
		require.NoError(t, err)
		gotJSON, err := (Row{payload: gotRecord.Payload, schema: mustFields(schema)}).MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, string(wantJSON), string(gotJSON))
	}
}

func TestClockWrites(t *testing.T) {
	update := func(table *Table, ctx context.Context, id string) Receipt {
		_, receipt := table.Write(ctx, id, func(row *Row) error { return row.Set("name", "after") })
		return receipt
	}
	insert := func(table *Table, ctx context.Context, _ string) Receipt {
		_, receipt := table.Insert(ctx, func(row *Row) error { return row.Set("name", "new") })
		return receipt
	}
	for name, tc := range map[string]struct {
		mutate    func(*Table, context.Context, string) Receipt
		deleted   bool
		exhausted bool
		wantName  string
	}{
		"carry write":       {mutate: update, wantName: "after"},
		"carry restore":     {mutate: (*Table).Restore, deleted: true, wantName: "remote"},
		"exhausted write":   {mutate: update, exhausted: true},
		"exhausted insert":  {mutate: insert, exhausted: true},
		"exhausted delete":  {mutate: (*Table).Delete, exhausted: true},
		"exhausted restore": {mutate: (*Table).Restore, deleted: true, exhausted: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store := mustStore(t, "s3://table-test/clock-writes", WithBucket(bucket), WithRefreshInterval(time.Hour))
			t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
			table := mustOpen(ctx, t, store, "items", testSchema())
			created, receipt := table.Insert(ctx, func(row *Row) error { return row.Set("name", "before") })
			require.NoError(t, receipt.Wait())

			remote := mutation{
				ID: created.ID(), Field: nameField, Value: cell{Type: column.Text, Text: "remote"},
				Stamp: stamp{Physical: time.Now().Add(time.Hour).UnixNano(), Logical: math.MaxUint32, Actor: "remote-writer"},
			}
			if tc.exhausted {
				remote.Stamp.Physical = math.MaxInt64
			}
			if tc.deleted {
				remote.Existence = existenceDeleted
			}
			id, err := identity.New()
			require.NoError(t, err)
			data, err := codec.Pack(objectSegment, segment{ID: id, SchemaHash: table.hash, Mutations: []mutation{remote}})
			require.NoError(t, err)
			require.NoError(t, store.storage.Write(ctx, table.key("segments/"+id+".bin"), data))
			require.NoError(t, table.Refresh(ctx))
			clock := table.clock

			receipt = tc.mutate(table, ctx, created.ID())
			if tc.exhausted {
				require.ErrorContains(t, receipt.err, "mutation clock exhausted")
				assert.Nil(t, receipt.done)
				assert.Equal(t, clock, table.clock)
				assert.Zero(t, store.pending)
				assert.Zero(t, store.pendingBytes)
				assert.Zero(t, table.pending)
				assert.Empty(t, table.queue)
				row, err := table.Read(ctx, created.ID())
				if tc.deleted {
					assert.ErrorIs(t, err, ErrNotFound)
					assert.Empty(t, row.ID())
				} else {
					require.NoError(t, err)
					value, ok := row.Get[string]("name")
					assert.True(t, ok)
					assert.Equal(t, "remote", value)
				}
				seen := 0
				for _, err := range table.Each(ctx) {
					require.NoError(t, err)
					seen++
				}
				expected := 1
				if tc.deleted {
					expected = 0
				}
				assert.Equal(t, expected, seen)
				return
			}
			require.NoError(t, receipt.Wait())
			assert.Equal(t, remote.Stamp.Physical+1, table.clock.Physical)
			assert.Zero(t, table.clock.Logical)
			row := mustRead(ctx, t, table, created.ID())
			value, ok := row.Get[string]("name")
			assert.True(t, ok)
			assert.Equal(t, tc.wantName, value)
		})
	}
}

func TestMutationClock(t *testing.T) {
	table := &Table{store: &Store{actor: "actor"}}
	first, err := table.nextStamp()
	require.NoError(t, err)
	second, err := table.nextStamp()
	require.NoError(t, err)
	assert.True(t, second.Newer(first))
	future := stamp{Physical: second.Physical + 1, Logical: 7}
	table.observe(future)
	assert.Equal(t, future.Physical, table.clock.Physical)
	assert.Equal(t, future.Logical, table.clock.Logical)

	equal := stamp{Physical: future.Physical, Logical: future.Logical + 1}
	table.observe(equal)
	assert.Equal(t, equal.Physical, table.clock.Physical)
	assert.Equal(t, equal.Logical, table.clock.Logical)

	table.observe(stamp{Physical: equal.Physical - 1, Logical: 100})
	assert.Equal(t, equal.Physical, table.clock.Physical)
	assert.Equal(t, equal.Logical, table.clock.Logical)

	table.clock = stamp{Physical: math.MaxInt64, Logical: math.MaxUint32 - 1, Actor: "remote"}
	last, err := table.nextStamp()
	require.NoError(t, err)
	assert.Equal(t, stamp{Physical: math.MaxInt64, Logical: math.MaxUint32, Actor: "actor"}, last)
	_, err = table.nextStamp()
	require.ErrorContains(t, err, "mutation clock exhausted")
	assert.Equal(t, last, table.clock)
}

func FuzzMutationOrder(f *testing.F) {
	f.Add(int64(1), int64(2))
	f.Fuzz(func(t *testing.T, first, second int64) {
		left := &Table{records: make(map[string]recordState)}
		right := &Table{records: make(map[string]recordState)}
		one := mutation{ID: "row", Stamp: stamp{Physical: first, Actor: "a"}, Field: valueField, Value: cell{Type: column.Real, Number: 1}}
		two := mutation{ID: "row", Stamp: stamp{Physical: second, Actor: "b"}, Field: valueField, Value: cell{Type: column.Real, Number: 2}}
		require.NoError(t, left.apply(one))
		require.NoError(t, left.apply(two))
		require.NoError(t, right.apply(two))
		require.NoError(t, right.apply(one))
		assert.Equal(t, left.records, right.records)
	})
}

func TestReceiptWait(t *testing.T) {
	receipt := newReceipt()
	close(receipt.done)

	assert.NoError(t, receipt.Wait())
	assert.NoError(t, receipt.Wait())
}

func TestReceiptZero(t *testing.T) {
	var receipt Receipt
	assert.NoError(t, receipt.Wait())
}

func TestReceiptTimeout(t *testing.T) {
	receipt := newReceipt()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	receipt.ctx = ctx

	assert.ErrorIs(t, receipt.Wait(), context.DeadlineExceeded)
	assert.ErrorIs(t, receipt.Wait(), context.DeadlineExceeded)
	select {
	case <-receipt.done:
		assert.Fail(t, "receipt completed before upload")
	default:
	}
	close(receipt.done)
	assert.NoError(t, receipt.Wait())
}

func TestReceiptConcurrent(t *testing.T) {
	receipt := newReceipt()
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			copied := receipt
			assert.NoError(t, copied.Wait())
		})
	}
	close(receipt.done)
	workers.Wait()
}

func TestRowJSON(t *testing.T) {
	row := Row{schema: mustFields(Schema{
		"name":  "TEXT",
		"score": "REAL",
	})}
	require.NoError(t, json.Unmarshal([]byte(`{"name":"agent","score":3.5}`), &row))
	data, err := json.Marshal(row)
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"agent","score":3.5}`, string(data))

	var name string
	name, _ = row.Get[string]("name")
	assert.Equal(t, "agent", name)
	assert.ErrorIs(t, json.Unmarshal([]byte(`{"score":"bad"}`), &row), ErrInvalidValue)
	name, _ = row.Get[string]("name")
	assert.Equal(t, "agent", name)
}

func BenchmarkMergeCheckpoint(b *testing.B) {
	const count = 1000
	marker := stamp{Physical: 1, Actor: "actor"}
	payload := codec.Compress([]byte(`{"name":"value","score":1}`))
	records := make(map[string]recordState, count)
	for i := range count {
		records[fmt.Sprintf("row-%06d", i)] = recordState{
			Exists: true, Fields: testFields(map[string]stamp{nameField: marker, scoreField: marker}, marker),
			Payload: payload,
		}
	}
	checkpoint := codec.Checkpoint{MaxClock: marker, Records: records}
	empty := make([]map[string]recordState, 256)
	for i := range empty {
		empty[i] = make(map[string]recordState)
	}
	var table Table
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		table.records = empty[i%len(empty)]
		if err := table.mergeCheckpoint(checkpoint); err != nil {
			b.Fatal(err)
		}
		if i%len(empty) == len(empty)-1 {
			b.StopTimer()
			for _, records := range empty {
				clear(records)
			}
			b.StartTimer()
		}
	}
}

func TestCheckpointReplay(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/checkpoint", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	visible, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "before", "score": 1})
	require.NoError(t, receipt.Wait())
	hidden, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "hidden"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Delete(ctx, hidden.ID()).Wait())

	controlStore := mustStore(t, "s3://table-test/checkpoint-control", WithBucket(bucket))
	copySegments := func() {
		for _, key := range server.ListObjects("checkpoint/tables/items/segments/") {
			object, ok := server.GetObject(key)
			require.True(t, ok)
			server.PutObject("checkpoint-control"+strings.TrimPrefix(key, "checkpoint"), object.Content)
		}
	}
	copySegments()
	control := mustOpen(ctx, t, controlStore, "items", testSchema())
	_, err := control.Read(ctx, hidden.ID())
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, table.writeCheckpoint(ctx))
	_, receipt = table.Write(ctx, visible.ID(), func(row *Row) error { return row.Set("score", 2) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.Restore(ctx, hidden.ID()).Wait())
	copySegments()
	require.NoError(t, control.Refresh(ctx))

	restoredStore := mustStore(t, "s3://table-test/checkpoint", WithBucket(bucket))
	restored := mustOpen(ctx, t, restoredStore, "items", nil)
	mustRead(ctx, t, restored, hidden.ID())
	assertRecordSnapshots(t, control.records, restored.records, testSchema())
	assert.Equal(t, control.clock.Physical, restored.clock.Physical)
	assert.Equal(t, control.clock.Logical, restored.clock.Logical)
	assert.Len(t, restored.known, len(server.ListObjects("checkpoint/tables/items/segments/")))

	require.NoError(t, restoredStore.Close(ctx))
	require.NoError(t, controlStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func testFields(values map[string]codec.Stamp, existence ...codec.Stamp) codec.Fields {
	f := codec.NewFields(len(values))
	if len(existence) > 0 {
		f.Existence = existence[0]
	}
	for k, v := range values {
		f.Advance(k, v)
	}
	return f
}

func fieldStamp(f codec.Fields, name string) codec.Stamp {
	s, _ := f.Get(name)
	return s
}

func TestTableWALRecovery(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	options := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour)}
	writerStore := mustStore(t, "s3://table-test/wal-recovery", options...)
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	row, receipt := writer.Write(ctx, "custom-id", func(row *Row) error {
		return row.Set("name", "recovered")
	})
	require.NoError(t, receipt.err)
	require.NotNil(t, receipt.done)
	require.NoError(t, writer.wal.Close())

	readerStore := mustStore(t, "s3://table-test/wal-recovery", options...)
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	assert.Equal(t, "custom-id", row.ID())
	recovered := mustRead(ctx, t, reader, "custom-id")
	name, ok := recovered.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "recovered", name)

	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}

func TestPagedRecovery(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	writer := openShards(t, server.URL())
	seedShards(t, writer)
	opts := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithMaxMemory(1 << 20), WithFlushInterval(time.Hour)}
	open := func() *Store { return mustStore(t, "s3://table-test/sharded", opts...) }
	s := open()
	items := mustOpen(ctx, t, s, "items", nil)
	// Only the WAL survives the crash. The first recovery loses its base shard.
	m := mutation{ID: "recover", Stamp: stamp{Physical: 1, Actor: "recovery"}, Existence: existenceVisible}
	data, err := codec.Pack(objectMutation, m)
	require.NoError(t, err)
	_, err = items.wal.Append(data)
	require.NoError(t, err)
	require.NoError(t, s.Close(ctx))

	s = open()
	objects := &replacedManifest{objectStore: s.storage, skip: int(items.pages.current.head.Parts), replace: func() {}}
	s.storage = objects
	_, err = s.Open(ctx, "items", nil)
	require.ErrorContains(t, err, "checkpoint object")
	require.NoError(t, s.Close(ctx))
	s = open()
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	items = mustOpen(ctx, t, s, "items", nil)
	mustRead(ctx, t, items, m.ID)
}

func TestWALBackpressure(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	opts := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithStorePending(2, 1<<20)}
	writer := mustStore(t, "s3://table-test/wal-budget", opts...)
	items := mustOpen(ctx, t, writer, "items", testSchema())

	// Simulate a crash with the first upload outstanding and two later writes durable.
	var entries []queued
	for i, id := range []string{"pending", "second", "third"} {
		m := mutation{ID: id, Stamp: stamp{Physical: int64(i + 1), Actor: "actor"}, Existence: existenceVisible,
			Field: nameField, Value: cell{Type: column.Text, Text: id}}
		data, err := codec.Pack(objectMutation, m)
		require.NoError(t, err)
		_, err = items.wal.Append(data)
		require.NoError(t, err)
		entries = append(entries, queued{Mutation: m})
	}
	durable, err := items.prepare(entries[1:], 0)
	require.NoError(t, err)
	require.NoError(t, writer.storage.Write(ctx, durable.key, durable.data))
	require.NoError(t, writer.Close(ctx))

	// Even the first record must fit. A failed open must leave the log recoverable.
	small := mustStore(t, "s3://table-test/wal-budget", append(opts, WithPending(0, 1))...)
	_, err = small.Open(ctx, "items", nil)
	require.ErrorIs(t, err, ErrTooLarge)
	require.NoError(t, small.Close(ctx))

	reader := mustStore(t, "s3://table-test/wal-budget", opts...)
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	var uploaded []mutation
	reader.encodeSegment = func(seg segmentOf[queued]) ([]byte, error) {
		for _, item := range seg.Mutations {
			uploaded = append(uploaded, item.Mutation)
		}
		return codec.Pack(objectSegment, seg)
	}
	items = mustOpen(ctx, t, reader, "items", nil)
	require.NoError(t, reader.Flush(ctx))
	require.Len(t, uploaded, 1)
	assert.Equal(t, "pending", uploaded[0].ID)
	for _, entry := range entries {
		row := mustRead(ctx, t, items, entry.Mutation.ID)
		name, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, entry.Mutation.ID, name)
	}
}

func TestWALRollback(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/wal-rollback", WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := table.Write(ctx, "", func(row *Row) error {
		return row.Set("name", "original")
	})
	require.NoError(t, receipt.err)
	require.NoError(t, table.wal.Close())
	pending := table.pending
	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error {
		return row.Set("name", "rejected")
	})
	require.Error(t, receipt.err)
	assert.Nil(t, receipt.done)
	assert.Equal(t, pending, table.pending)
	current := mustRead(ctx, t, table, row.ID())
	name, ok := current.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "original", name)
}

// BenchmarkRecovery measures opening a nearly full WAL without uploading it.
func BenchmarkRecovery(b *testing.B) {
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	ctx := b.Context()
	store, err := New("s3://table-test/recovery", WithBucket(bucket), WithWAL(b.TempDir()))
	require.NoError(b, err)
	defer func() { assert.NoError(b, store.Close(ctx)) }()
	schema := testSchema()
	table := &Table{store: store, id: "items", fields: mustFields(schema), hash: schemaHash(schema), maxRowBytes: column.RowSizeLimit(schema, store.options.MaxValueBytes)}
	log, err := wal.OpenFor(store.options.WALDir, store.destination, store.prefix, table.id)
	require.NoError(b, err)
	value := cell{Type: column.Text, Text: strings.Repeat("x", 15<<10)}
	for i := range maxPending {
		data, err := codec.Pack(objectMutation, mutation{ID: fmt.Sprint(i), Stamp: stamp{Actor: store.actor, Physical: int64(i + 1)}, Existence: existenceVisible, Field: "name", Value: value})
		require.NoError(b, err)
		_, err = log.Stage(data)
		require.NoError(b, err)
		if (i+1)%maxGroupWrites == 0 {
			require.NoError(b, log.Commit())
		}
	}
	b.SetBytes(log.Bytes())
	require.NoError(b, log.Close())
	b.ReportAllocs()
	for b.Loop() {
		recovered, err := table.load(ctx)
		require.NoError(b, err)
		require.Equal(b, maxPending, recovered.pending)
		store.releasePending(recovered.pending, recovered.pendingBytes)
		require.NoError(b, recovered.wal.Close())
	}
}

func TestWALAlias(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	opts := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour)}
	a := mustStore(t, "s3://table-test", opts...)
	x := mustOpen(ctx, t, a, "items", testSchema())
	row, r := writeValues(t, x, ctx, "", map[string]any{scoreField: 42})
	require.NoError(t, r.err)
	a.cancelRefresh()
	require.NoError(t, a.stopUploads())
	b := mustStore(t, "s3://table-test/.", opts...)
	y := mustOpen(ctx, t, b, "items", nil)
	mustRead(ctx, t, y, row.ID())
	c := mustStore(t, "s3://table-test/", opts...)
	_, err := c.Open(ctx, "items", nil)
	require.ErrorContains(t, err, "already open")
	require.NoError(t, b.Close(ctx))
	mustRead(ctx, t, mustOpen(ctx, t, c, "items", nil), row.ID())
	require.NoError(t, c.Close(ctx))
}
