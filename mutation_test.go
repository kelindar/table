package table

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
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
	schema := Schema{"name": TypeText, "score": TypeNumber}
	left := &Table{records: make(map[string]recordState)}
	right := &Table{records: make(map[string]recordState)}
	first := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "a"}, Existence: existenceVisible, Values: map[string]cell{
		"name": {Type: TypeText, Text: "one"},
	}}
	second := mutation{ID: "row", Stamp: stamp{Physical: 2, Actor: "b"}, Values: map[string]cell{
		"score": {Type: TypeNumber, Number: 2},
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
		"name": {Type: TypeText, Text: "stale"},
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
	mutations := []mutation{
		{ID: "row-a", Stamp: one, Existence: existenceVisible, Values: map[string]cell{
			"name":  {Type: TypeText, Text: "initial"},
			"score": {Type: TypeNumber, Number: 1},
		}},
		{ID: "row-a", Stamp: twoB, Field: "name", Value: cell{Type: TypeText, Text: "newer"}},
		{ID: "row-a", Stamp: twoC, Field: "score", Value: cell{Type: TypeNumber, Number: 2}},
		{ID: "row-a", Stamp: three, Existence: existenceDeleted},
		{ID: "row-a", Stamp: twoC, Field: "name", Value: cell{Type: TypeText, Text: "stale"}},
		{ID: "row-a", Stamp: four, Existence: existenceVisible},
		{ID: "row-b", Stamp: five, Existence: existenceVisible, Field: "name", Value: cell{Type: TypeText, Text: "hidden"}},
		{ID: "row-b", Stamp: six, Existence: existenceDeleted},
		{ID: "row-b", Stamp: seven, Field: "score", Value: cell{Type: TypeNumber, Number: 9}},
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
		assertRecordSnapshots(t, want.records, got.records, Schema{"name": TypeText, "score": TypeNumber})
		assert.Equal(t, want.clock, got.clock)
	}

	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/merge-replay", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	data, err := codec.Pack(objectSegment, segment{
		ID: "replay", SchemaHash: table.hash, Mutations: mutations,
	})
	require.NoError(t, err)
	server.PutObject("merge-replay/tables/items/segments/replay.bin", data)
	require.NoError(t, table.Refresh(ctx))
	assertRecordSnapshots(t, want.records, table.records, testSchema())
	assert.Equal(t, want.clock, table.clock)

	readerStore, err := New("s3://table-test/merge-replay", Bucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	assertRecordSnapshots(t, want.records, reader.records, testSchema())
	assert.Equal(t, want.clock, reader.clock)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestMutationErrors(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/mutation-errors", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = table.Write(canceled, "", nil)
	assert.ErrorIs(t, err, context.Canceled)
	_, _, err = table.Write(ctx, "", nil)
	assert.ErrorIs(t, err, ErrInvalidValue)
	_, err = table.Delete(canceled, "row")
	assert.ErrorIs(t, err, context.Canceled)

	_, _, err = table.Write(ctx, "bad/id", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrInvalidID)
	_, _, err = table.Write(ctx, "", func(row *Row) error { return row.Set("missing", "x") })
	assert.ErrorIs(t, err, ErrInvalidValue)
	_, _, err = table.Write(ctx, "row", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = table.Delete(ctx, "row")
	assert.ErrorIs(t, err, ErrNotFound)

	abort := errors.New("abort")
	_, _, err = table.Write(ctx, "", func(*Row) error { return abort })
	assert.ErrorIs(t, err, abort)
	assert.Empty(t, table.records)
	cancelAfterEdit, cancelEdit := context.WithCancel(ctx)
	_, _, err = table.Write(cancelAfterEdit, "", func(*Row) error {
		cancelEdit()
		return nil
	})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, table.records)

	func() {
		defer func() { assert.Equal(t, "callback panic", recover()) }()
		_, _, _ = table.Write(ctx, "", func(*Row) error { panic("callback panic") })
	}()
	assert.Empty(t, table.records)
	store.budgetMu.Lock()
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	store.budgetMu.Unlock()

	row, receipt := writeValues(t, table, ctx, "", nil)
	require.NoError(t, receipt.Wait(context.Background()))
	id := row.ID()
	receipt, err = table.Delete(ctx, id)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
	_, _, err = table.Write(ctx, id, func(row *Row) error { return row.Set("name", "updated") })
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = table.Delete(ctx, id)
	assert.ErrorIs(t, err, ErrNotFound)
	receipt, err = table.Restore(ctx, id)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
	_, err = table.Restore(ctx, id)
	assert.ErrorIs(t, err, ErrExists)
	store.budgetMu.Lock()
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	store.budgetMu.Unlock()

	store.state.Store(storeClosing)
	_, _, err = table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrClosed)
	store.state.Store(storeOpen)

	require.NoError(t, store.Close(ctx))
}

func TestWriteAtomic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/serial-writes", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", Schema{"count": TypeNumber})
	require.NoError(t, err)
	created, receipt := writeValues(t, table, ctx, "", map[string]any{"count": 0})
	require.NoError(t, receipt.Wait(context.Background()))

	const writers, increments = 8, 50
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range increments {
				_, _, err := table.Write(ctx, created.ID(), func(row *Row) error {
					count, ok := row.Get[float64]("count")
					if !ok {
						return ErrInvalidValue
					}
					return row.Set("count", count+1)
				})
				assert.NoError(t, err)
			}
		}()
	}
	wg.Wait()
	require.NoError(t, store.Sync(ctx))
	final, found, err := table.Read(ctx, created.ID())
	require.NoError(t, err)
	require.True(t, found)
	count, ok := final.Get[float64]("count")
	assert.True(t, ok)
	assert.Equal(t, float64(writers*increments), count)
	require.NoError(t, store.Close(ctx))
}

func TestWriteSnapshot(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/owned-row", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	var retained *Row
	created, receipt, err := table.Write(ctx, "", func(row *Row) error {
		retained = row
		if err := row.Set("name", "original"); err != nil {
			return err
		}
		return row.Set("score", 1)
	})
	require.NoError(t, err)
	require.NoError(t, created.Set("name", "outside"))
	require.NoError(t, receipt.Wait(context.Background()))
	readerStore, err := New("s3://table-test/owned-row", Bucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, readerStore.Close(ctx)) })
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	stored, ok, err := reader.Read(ctx, created.ID())
	require.NoError(t, err)
	require.True(t, ok)
	raw, err := stored.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":1}`, string(raw))
	require.NoError(t, created.Set("name", "original"))

	updated, receipt, err := table.Write(ctx, created.ID(), func(row *Row) error {
		name, ok := row.Get[string]("name")
		if !ok || name != "original" {
			return ErrInvalidValue
		}
		return row.Set("score", 4)
	})
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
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
	fields := map[string]Type{"name": TypeText, "score": TypeNumber}
	table := &Table{schema: fields, records: make(map[string]recordState)}
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 3}, Field: "name", Value: cell{Type: TypeText, Text: "original"}}))
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: "score", Value: cell{Type: TypeNumber, Number: 1}}))
	snapshot := Row{id: "row", payload: table.records["row"].Payload, schema: fields}
	update := mutation{ID: "row", Stamp: stamp{Physical: 2}, Values: map[string]cell{
		"name":  {Type: TypeText, Text: "loser"},
		"score": {Type: TypeNumber, Number: 2},
	}}
	require.NoError(t, table.apply(update))
	row := Row{id: "row", payload: table.records["row"].Payload, schema: fields}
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
		"row": {Fields: map[string]stamp{"name": old}, Payload: []byte{1}},
	}}
	before := table.records["row"]
	err := table.apply(mutation{ID: "row", Stamp: stamp{Physical: 2, Actor: "b"}, Field: "name", Value: cell{Type: TypeText, Text: "new"}})
	assert.Error(t, err)
	assert.Equal(t, before, table.records["row"])
}

func assertRecordSnapshots(t *testing.T, want, got map[string]recordState, schema map[string]Type) {
	t.Helper()
	assert.Len(t, got, len(want))
	for id, wantRecord := range want {
		gotRecord, ok := got[id]
		if !assert.True(t, ok, "record %q missing", id) {
			continue
		}
		assert.Equal(t, wantRecord.Exists, gotRecord.Exists)
		assert.Equal(t, wantRecord.Existence, gotRecord.Existence)
		assert.Equal(t, wantRecord.Fields, gotRecord.Fields)
		wantJSON, err := (Row{payload: wantRecord.Payload, schema: schema}).MarshalJSON()
		require.NoError(t, err)
		gotJSON, err := (Row{payload: gotRecord.Payload, schema: schema}).MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, string(wantJSON), string(gotJSON))
	}
}

func TestClockWrites(t *testing.T) {
	update := func(table *Table, ctx context.Context, id string) (*Receipt, error) {
		_, receipt, err := table.Write(ctx, id, func(row *Row) error { return row.Set("name", "after") })
		return receipt, err
	}
	insert := func(table *Table, ctx context.Context, _ string) (*Receipt, error) {
		_, receipt, err := table.Insert(ctx, func(row *Row) error { return row.Set("name", "new") })
		return receipt, err
	}
	for name, tc := range map[string]struct {
		mutate    func(*Table, context.Context, string) (*Receipt, error)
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
			store, err := New("s3://table-test/clock-writes", Bucket(bucket), RefreshInterval(time.Hour))
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
			table, err := store.Create(ctx, "items", testSchema())
			require.NoError(t, err)
			created, receipt, err := table.Insert(ctx, func(row *Row) error { return row.Set("name", "before") })
			require.NoError(t, err)
			require.NoError(t, receipt.Wait(ctx))

			remote := mutation{
				ID: created.ID(), Field: "name", Value: cell{Type: TypeText, Text: "remote"},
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

			receipt, err = tc.mutate(table, ctx, created.ID())
			if tc.exhausted {
				require.ErrorContains(t, err, "mutation clock exhausted")
				assert.Nil(t, receipt)
				assert.Equal(t, clock, table.clock)
				assert.Zero(t, store.pending)
				assert.Zero(t, store.pendingBytes)
				assert.Zero(t, table.pending)
				assert.Empty(t, table.queue)
				row, found, err := table.Read(ctx, created.ID())
				require.NoError(t, err)
				assert.Equal(t, !tc.deleted, found)
				if found {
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
			require.NoError(t, err)
			require.NoError(t, receipt.Wait(ctx))
			assert.Equal(t, remote.Stamp.Physical+1, table.clock.Physical)
			assert.Zero(t, table.clock.Logical)
			row, found, err := table.Read(ctx, created.ID())
			require.NoError(t, err)
			require.True(t, found)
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
	assert.True(t, newer(second, first))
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
		one := mutation{ID: "row", Stamp: stamp{Physical: first, Actor: "a"}, Field: "value", Value: cell{Type: TypeNumber, Number: 1}}
		two := mutation{ID: "row", Stamp: stamp{Physical: second, Actor: "b"}, Field: "value", Value: cell{Type: TypeNumber, Number: 2}}
		require.NoError(t, left.apply(one))
		require.NoError(t, left.apply(two))
		require.NoError(t, right.apply(two))
		require.NoError(t, right.apply(one))
		assert.Equal(t, left.records, right.records)
	})
}
