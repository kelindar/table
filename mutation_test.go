package table

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"testing"

	"github.com/kelindar/table/internal/codec"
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
	left := &Table{records: make(map[string]recordState)}
	right := &Table{records: make(map[string]recordState)}
	first := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "a"}, SetExist: true, Exists: true, Values: map[string]stampedValue{
		"name": {Stamp: stamp{Physical: 1, Actor: "a"}, Value: cell{Type: TypeText, Text: "one"}},
	}}
	second := mutation{ID: "row", Stamp: stamp{Physical: 2, Actor: "b"}, Values: map[string]stampedValue{
		"score": {Stamp: stamp{Physical: 2, Actor: "b"}, Value: cell{Type: TypeNumber, Number: 2}},
	}}
	left.apply(first)
	left.apply(second)
	right.apply(second)
	right.apply(first)
	assert.Equal(t, left.records, right.records)

	left.apply(first)
	assert.Equal(t, right.records, left.records)

	deleted := mutation{ID: "row", Stamp: stamp{Physical: 3, Actor: "c"}, SetExist: true}
	updated := mutation{ID: "row", Stamp: stamp{Physical: 4, Actor: "d"}, Values: map[string]stampedValue{
		"name": {Stamp: stamp{Physical: 4, Actor: "d"}, Value: cell{Type: TypeText, Text: "stale"}},
	}}
	left.apply(deleted)
	left.apply(updated)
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
		{ID: "row-a", Stamp: one, SetExist: true, Exists: true, Values: map[string]stampedValue{
			"name":  {Stamp: one, Value: cell{Type: TypeText, Text: "initial"}},
			"score": {Stamp: one, Value: cell{Type: TypeNumber, Number: 1}},
		}},
		{ID: "row-a", Stamp: twoB, Field: "name", Value: stampedValue{Stamp: twoB, Value: cell{Type: TypeText, Text: "newer"}}},
		{ID: "row-a", Stamp: twoC, Field: "score", Value: stampedValue{Stamp: twoC, Value: cell{Type: TypeNumber, Number: 2}}},
		{ID: "row-a", Stamp: three, SetExist: true, Exists: false},
		{ID: "row-a", Stamp: twoC, Field: "name", Value: stampedValue{Stamp: twoC, Value: cell{Type: TypeText, Text: "stale"}}},
		{ID: "row-a", Stamp: four, SetExist: true, Exists: true},
		{ID: "row-b", Stamp: five, SetExist: true, Exists: true, Field: "name", Value: stampedValue{Stamp: five, Value: cell{Type: TypeText, Text: "hidden"}}},
		{ID: "row-b", Stamp: six, SetExist: true, Exists: false},
		{ID: "row-b", Stamp: seven, Field: "score", Value: stampedValue{Stamp: seven, Value: cell{Type: TypeNumber, Number: 9}}},
	}
	want := &Table{records: make(map[string]recordState)}
	for _, m := range mutations {
		want.observe(m.Stamp)
		want.apply(m)
	}

	for seed := int64(0); seed < 32; seed++ {
		order := rand.New(rand.NewSource(seed)).Perm(len(mutations))
		got := &Table{records: make(map[string]recordState)}
		for _, i := range order {
			m := mutations[i]
			got.observe(m.Stamp)
			got.apply(m)
			got.observe(m.Stamp)
			got.apply(m)
		}
		assert.Equal(t, want.records, got.records)
		assert.Equal(t, want.clock, got.clock)
	}

	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "merge-replay")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	data, err := codec.Pack(objectSegment, segment{
		Version: formatVersion, ID: "replay", SchemaHash: table.hash, CreatedAt: 1, Mutations: mutations,
	})
	require.NoError(t, err)
	server.PutObject("merge-replay/tables/items/segments/replay.bin", data)
	require.NoError(t, table.Refresh(ctx))
	assert.Equal(t, want.records, table.records)
	assert.Equal(t, want.clock, table.clock)

	readerStore, err := New(bucket, "merge-replay")
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items")
	require.NoError(t, err)
	assert.Equal(t, want.records, reader.records)
	assert.Equal(t, want.clock, reader.clock)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestMutationErrors(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "mutation-errors")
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

	store.state.Store(storeClosing)
	_, _, err = table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, err, ErrClosed)
	store.state.Store(storeOpen)

	require.NoError(t, store.Close(ctx))
}

func TestWriteAtomic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "serial-writes")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", Schema{"count": {Type: TypeNumber}})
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
	store, err := New(bucket, "owned-row")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	var retained *Row
	created, receipt, err := table.Write(ctx, "", func(row *Row) error {
		retained = row
		return row.Set("name", "original")
	})
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))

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
	raw, err := updated.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":4}`, string(raw))

	require.NoError(t, retained.Set("name", "outside"))
	name, ok = created.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "original", name)
	require.NoError(t, store.Close(ctx))
}

func TestCompressedRowPatch(t *testing.T) {
	fields := map[string]Field{"name": {Type: TypeText}, "score": {Type: TypeNumber}}
	table := &Table{fields: fields, records: make(map[string]recordState)}
	table.apply(mutation{ID: "row", Values: map[string]stampedValue{
		"name":  {Stamp: stamp{Physical: 3}, Value: cell{Type: TypeText, Text: "original"}},
		"score": {Stamp: stamp{Physical: 1}, Value: cell{Type: TypeNumber, Number: 1}},
	}})
	snapshot := Row{payload: table.payloads["row"], schema: fields}
	update := mutation{ID: "row", Values: map[string]stampedValue{
		"name":  {Stamp: stamp{Physical: 2}, Value: cell{Type: TypeText, Text: "loser"}},
		"score": {Stamp: stamp{Physical: 2}, Value: cell{Type: TypeNumber, Number: 2}},
	}}
	table.apply(update)
	row := Row{payload: table.payloads["row"], schema: fields}
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":2}`, string(raw))
	raw, err = snapshot.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":1}`, string(raw))
	payload := table.payloads["row"]
	table.apply(update)
	assert.Same(t, &payload[0], &table.payloads["row"][0])
	require.NoError(t, row.Set("score", 4))
	assert.Len(t, row.fields, 1)
	assert.ErrorIs(t, row.UnmarshalJSON([]byte(`{"score":5,"score":6}`)), ErrInvalidValue)
	assert.Error(t, row.UnmarshalJSON([]byte(`{"name":42}`)))
	raw, err = row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":4}`, string(raw))
	require.NoError(t, row.UnmarshalJSON([]byte(`{"name":"original"}`)))
	assert.False(t, row.fields["name"].changed)
}

func TestMutationClock(t *testing.T) {
	table := &Table{store: &Store{actor: "actor"}}
	first := table.nextStamp()
	second := table.nextStamp()
	assert.True(t, newer(second, first))
	table.observe(stamp{Physical: first.Physical + 1, Logical: 7})
	assert.Equal(t, uint32(7), table.clock.Logical)
	table.observe(stamp{Physical: table.clock.Physical, Logical: 8})
	assert.Equal(t, uint32(8), table.clock.Logical)
	table.observe(stamp{Physical: table.clock.Physical - 1, Logical: 100})
	assert.Equal(t, uint32(8), table.clock.Logical)
}

func FuzzMutationOrder(f *testing.F) {
	f.Add(int64(1), int64(2))
	f.Fuzz(func(t *testing.T, first, second int64) {
		left := &Table{records: make(map[string]recordState)}
		right := &Table{records: make(map[string]recordState)}
		one := mutation{ID: "row", Stamp: stamp{Physical: first, Actor: "a"}, Field: "value", Value: stampedValue{Stamp: stamp{Physical: first, Actor: "a"}, Value: cell{Type: TypeNumber, Number: 1}}}
		two := mutation{ID: "row", Stamp: stamp{Physical: second, Actor: "b"}, Field: "value", Value: stampedValue{Stamp: stamp{Physical: second, Actor: "b"}, Value: cell{Type: TypeNumber, Number: 2}}}
		left.apply(one)
		left.apply(two)
		right.apply(two)
		right.apply(one)
		assert.Equal(t, left.records, right.records)
	})
}
