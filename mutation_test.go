package table

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wait"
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

func TestWriteAtomic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/serial-writes", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", Schema{"count": "REAL"})
	created, receipt := writeValues(t, table, ctx, "", map[string]any{"count": 0})
	require.NoError(t, receipt.Wait())

	const writers, increments = 8, 50
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for range increments {
				_, receipt := table.Write(ctx, created.ID(), func(row *Row) error {
					count, ok := row.Get[float64]("count")
					if !ok {
						return ErrInvalidValue
					}
					return row.Set("count", count+1)
				})
				assert.NoError(t, receipt.err)
			}
		})
	}
	wg.Wait()
	require.NoError(t, store.Flush(ctx))
	final := mustRead(ctx, t, table, created.ID())
	count, ok := final.Get[float64]("count")
	assert.True(t, ok)
	assert.Equal(t, float64(writers*increments), count)
	require.NoError(t, store.Close(ctx))
}

func TestReadDuringEdit(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/read-edit", WithBucket(bucket), WithWAL(t.TempDir()))
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	row, _ := writeValues(t, items, ctx, "", map[string]any{"name": "old"})
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan Receipt, 1)
	go func() {
		_, r := items.Write(ctx, row.ID(), func(edit *Row) error {
			close(entered)
			select {
			case <-release:
				return edit.Set("name", "new")
			case <-time.After(3 * time.Second):
				return context.DeadlineExceeded
			}
		})
		done <- r
	}()
	<-entered
	snapshot, err := items.Read(ctx, row.ID())
	close(release)
	require.NoError(t, err)
	require.NoError(t, (<-done).Wait())
	name, ok := snapshot.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "old", name)
}

func TestWriteSnapshot(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/owned-row", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	var retained *Row
	created, receipt := table.Write(ctx, "", func(row *Row) error {
		retained = row
		if err := row.Set("name", "original"); err != nil {
			return err
		}
		return row.Set("score", 1)
	})
	require.NoError(t, receipt.err)
	require.NoError(t, created.Set("name", "outside"))
	require.NoError(t, receipt.Wait())
	readerStore := mustStore(t, "s3://table-test/owned-row", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, readerStore.Close(ctx)) })
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	stored := mustRead(ctx, t, reader, created.ID())
	raw, err := stored.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":1}`, string(raw))
	require.NoError(t, created.Set("name", "original"))

	updated, receipt := table.Write(ctx, created.ID(), func(row *Row) error {
		name, ok := row.Get[string]("name")
		if !ok || name != "original" {
			return ErrInvalidValue
		}
		return row.Set("score", 4)
	})
	require.NoError(t, receipt.Wait())
	name, ok := updated.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "original", name)
	score, ok := updated.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 4, score)
	raw, err = updated.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":4}`, string(raw))

	require.NoError(t, retained.Set("name", "outside"))
	name, ok = created.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "original", name)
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

func TestWriteID(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store, err := New("s3://table-test/write-id", WithBucket(bucket))
	require.NoError(t, err)
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

	const id = "book-42"
	abort := errors.New("abort")
	row, receipt := items.Write(ctx, id, func(row *Row) error {
		assert.Equal(t, id, row.ID())
		require.NoError(t, row.Set("name", "discard"))
		return abort
	})
	assert.ErrorIs(t, receipt.Wait(), abort)
	assert.Empty(t, row.ID())
	assert.Zero(t, items.Stats().Rows)

	created, receipt := writeValues(t, items, ctx, id, nil)
	require.NoError(t, receipt.Wait())
	assert.Equal(t, id, created.ID())
	_, err = items.Read(ctx, id)
	require.NoError(t, err)
	for range 2 {
		_, receipt = writeValues(t, items, ctx, id, map[string]any{"score": 7})
		require.NoError(t, receipt.Wait())
	}
	assert.Equal(t, 1, items.Stats().Rows)
	require.NoError(t, items.Delete(ctx, id).Wait())
	_, receipt = items.Write(ctx, id, func(*Row) error {
		t.Fatal("edit called for deleted row")
		return nil
	})
	assert.ErrorIs(t, receipt.Wait(), ErrNotFound)
	require.NoError(t, items.Restore(ctx, id).Wait())
	row, err = items.Read(ctx, id)
	require.NoError(t, err)
	score, ok := row.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 7, score)
	_, ok = row.Get[string]("name")
	assert.False(t, ok)
}

func TestConcurrentCreation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	open := func(schema Schema) *Table {
		t.Helper()
		store, err := New("s3://table-test/shared-id", WithBucket(bucket), WithRefreshInterval(time.Hour))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items, err := store.Open(ctx, "items", schema)
		require.NoError(t, err)
		return items
	}
	left, right := open(testSchema()), open(nil)
	const id = "shared"
	var writers sync.WaitGroup
	for items, edit := range map[*Table]func(*Row) error{
		left:  func(row *Row) error { return row.Set("name", "book") },
		right: func(row *Row) error { return row.Set("score", 42) },
	} {
		writers.Go(func() {
			row, receipt := items.Write(ctx, id, edit)
			assert.NoError(t, receipt.Wait())
			assert.Equal(t, id, row.ID())
		})
	}
	writers.Wait()

	check := func(items *Table) {
		t.Helper()
		assert.Equal(t, 1, items.Stats().Rows)
		row, err := items.Read(ctx, id)
		require.NoError(t, err)
		name, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "book", name)
		score, ok := row.Get[int]("score")
		assert.True(t, ok)
		assert.Equal(t, 42, score)
	}
	for _, items := range []*Table{left, right} {
		require.NoError(t, items.Refresh(ctx))
		check(items)
	}
	require.NoError(t, left.compact(ctx))
	check(open(nil))

	// Retrying a visible row must only update fields, even if another
	// writer has deleted it since our last refresh.
	require.NoError(t, right.Delete(ctx, id).Wait())
	_, retry := writeValues(t, left, ctx, id, map[string]any{"name": "book"})
	require.NoError(t, retry.Wait())
	require.NoError(t, left.Refresh(ctx))
	_, err := left.Read(ctx, id)
	assert.ErrorIs(t, err, ErrNotFound)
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

func TestReceiptErrors(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/receipt-errors", WithBucket(bucket), WithFlushInterval(time.Hour), WithMaxValueBytes(4), WithPending(1, 0))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	abort := errors.New("abort")
	for _, test := range []struct {
		name string
		id   string
		edit func(*Row) error
		err  error
	}{
		{name: "nil callback", err: ErrInvalidValue},
		{name: "invalid ID", id: "bad/id", edit: func(*Row) error { return nil }, err: ErrInvalidID},
		{name: "new ID callback error", id: "missing", edit: func(*Row) error { return abort }, err: abort},
		{name: "callback error", edit: func(*Row) error { return abort }, err: abort},
		{name: "field error", edit: func(row *Row) error { return row.Set("missing", "x") }, err: ErrInvalidValue},
		{name: "value limit", edit: func(row *Row) error { return row.Set("name", "oversized") }, err: ErrTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			row, receipt := table.Write(ctx, test.id, test.edit)
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, receipt.Wait(), test.err)
			assert.ErrorIs(t, receipt.Wait(), test.err)
			assert.Zero(t, table.pending)
			assert.Empty(t, table.records)
		})
	}

	t.Run("error before canceled wait", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		_, receipt := table.Insert(request, func(*Row) error { return abort })
		cancel()
		assert.ErrorIs(t, receipt.Wait(), abort)
	})
	t.Run("canceled admission", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		cancel()
		_, receipt := table.Insert(request, func(*Row) error { t.Fatal("callback after cancellation"); return nil })
		assert.ErrorIs(t, receipt.Wait(), context.Canceled)
		assert.ErrorIs(t, table.Delete(request, "missing").Wait(), context.Canceled)
		assert.ErrorIs(t, table.Restore(request, "missing").Wait(), context.Canceled)
	})
	assert.ErrorIs(t, table.Delete(ctx, "missing").Wait(), ErrNotFound)
	assert.ErrorIs(t, table.Restore(ctx, "missing").Wait(), ErrNotFound)
	t.Run("backpressure", func(t *testing.T) {
		first, _ := table.Insert(ctx, func(row *Row) error { return row.Set("name", "ok") })
		require.NotEmpty(t, first.ID())
		row, receipt := table.Insert(ctx, func(*Row) error { t.Fatal("callback after queue filled"); return nil })
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, receipt.Wait(), ErrBackpressure)
		assert.Equal(t, 1, table.pending)
	})
}

func TestReceiptCancellation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/receipt-cancellation", WithBucket(bucket), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	created, receipt := table.Insert(request, func(row *Row) error { return row.Set("name", "notebook") })
	require.NotEmpty(t, created.ID())
	cancel()
	assert.ErrorIs(t, receipt.Wait(), context.Canceled)
	row := mustRead(ctx, t, table, created.ID())
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "notebook", name)

	drain, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	require.NoError(t, store.Flush(drain))
	assert.NoError(t, receipt.Wait())
	_, unchanged := table.Write(ctx, created.ID(), func(*Row) error { return nil })
	assert.NoError(t, unchanged.Wait())
	assert.Zero(t, table.pending)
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
