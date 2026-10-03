package table

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testBucket(t testing.TB) (*mock.Server, *s3.Bucket) {
	t.Helper()
	server := mock.New("table-test", "us-east-1")
	t.Cleanup(server.Close)
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	return server, s3.NewBucket(key, "table-test")
}

func testSchema() Schema {
	return Schema{
		"name":  TypeText,
		"score": TypeNumber,
	}
}

func writeValues(t *testing.T, table *Table, ctx context.Context, id string, values map[string]any) (Row, *Receipt) {
	t.Helper()
	row, receipt, err := table.Write(ctx, id, func(row *Row) error {
		for field, value := range values {
			if err := row.Set(field, value); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	return row, receipt
}

func TestTableCrud(t *testing.T) {
	_, bucket := testBucket(t)
	store, err := New("s3://table-test/tests", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(context.Background(), "items", testSchema())
	require.NoError(t, err)

	ctx := context.Background()
	created, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "one", "score": 1})
	require.NoError(t, receipt.Wait(context.Background()))
	id := created.ID()

	record, ok, err := table.Read(ctx, id)
	require.NoError(t, err)
	require.True(t, ok)
	name, ok := record.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	_, receipt = writeValues(t, table, ctx, id, map[string]any{"score": 2})
	require.NoError(t, receipt.Wait(context.Background()))
	receipt, err = table.Delete(ctx, id)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
	_, ok, err = table.Read(ctx, id)
	require.NoError(t, err)
	assert.False(t, ok)

	receipt, err = table.Restore(ctx, id)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
	_, ok, err = table.Read(ctx, id)
	require.NoError(t, err)
	assert.True(t, ok)
	require.NoError(t, store.Close(context.Background()))
}

func TestTableValidation(t *testing.T) {
	_, bucket := testBucket(t)
	store, err := New("s3://table-test/tests", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(context.Background(), "items", testSchema())
	require.NoError(t, err)
	_, _, err = table.Write(context.Background(), "", func(row *Row) error {
		return row.Set("score", "wrong")
	})
	assert.ErrorIs(t, err, ErrInvalidValue)
	_, _, err = table.Write(context.Background(), "", func(row *Row) error {
		return row.Set("unknown", "wrong")
	})
	assert.ErrorIs(t, err, ErrInvalidValue)
}

func TestTableReads(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/reads", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)

	_, ok, err := table.Read(ctx, "missing")
	require.NoError(t, err)
	assert.False(t, ok)
	_, ok, err = table.Read(ctx, "bad/id")
	assert.ErrorIs(t, err, ErrInvalidID)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = table.Read(canceled, "missing")
	assert.ErrorIs(t, err, context.Canceled)
	seen := 0
	for row, err := range table.Each(canceled) {
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, context.Canceled)
		seen++
	}
	assert.Equal(t, 1, seen)
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	row1, r := writeValues(t, table, ctx, "", map[string]any{"name": "one"})
	require.NoError(t, r.Wait(context.Background()))
	id1 := row1.ID()
	row2, r := writeValues(t, table, ctx, "", map[string]any{"name": "two"})
	require.NoError(t, r.Wait(context.Background()))
	id2 := row2.ID()

	record, ok, err := table.Read(ctx, id1)
	require.NoError(t, err)
	require.True(t, ok)
	_, receipt := writeValues(t, table, ctx, id1, map[string]any{"name": "changed"})
	require.NoError(t, receipt.Wait(context.Background()))
	name, ok := record.Get[string]("name")
	require.True(t, ok)
	assert.Equal(t, "one", name)
	again, ok, err := table.Read(ctx, id1)
	require.NoError(t, err)
	require.True(t, ok)
	name, ok = again.Get[string]("name")
	require.True(t, ok)
	assert.Equal(t, "changed", name)

	ids := make([]string, 0, 2)
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		ids = append(ids, row.ID())
	}
	assert.Len(t, ids, 2)
	seen = 0
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		if row.ID() == id1 {
			seen++
		}
	}
	assert.Equal(t, 1, seen)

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

	receipt, err = table.Delete(ctx, id2)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
	_, ok, err = table.Read(ctx, id2)
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestTableConcurrentReads(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/readers", Bucket(bucket))
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	ids := make([]string, 32)
	for i := range ids {
		row, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(i)})
		require.NoError(t, receipt.Wait(context.Background()))
		ids[i] = row.ID()
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				id := ids[(offset+j)%len(ids)]
				_, _, err := table.Read(ctx, id)
				assert.NoError(t, err)
				seen := 0
				for row, err := range table.Each(ctx) {
					if !assert.NoError(t, err) {
						return
					}
					if row.ID() == id {
						seen++
					}
				}
				assert.Equal(t, 1, seen)
			}
		}(i)
	}
	wg.Wait()
}

func benchmarkReadTable() *Table {
	table := &Table{store: &Store{}, schema: testSchema(), records: make(map[string]recordState, 1024)}
	for i := 0; i < 1024; i++ {
		id := fmt.Sprintf("row-%04d", i)
		marker := stamp{Physical: 1, Actor: "benchmark"}
		table.records[id] = recordState{
			Exists:    true,
			Existence: marker,
			Fields:    map[string]stamp{"name": marker, "score": marker},
			Payload:   codec.Compress([]byte(fmt.Sprintf(`{"name":%q,"score":%d}`, id, i))),
		}
	}
	return table
}

func BenchmarkReadHot(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row, ok, err := table.Read(ctx, "row-0512")
		score, scoreOK := row.Get[float64]("score")
		if err != nil || !ok || !scoreOK || score != 512 {
			b.Fatal(err)
		}
	}
}

func BenchmarkEach(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var score float64
		for row, err := range table.Each(ctx) {
			if err != nil {
				b.Fatal(err)
			}
			value, ok := row.Get[float64]("score")
			if ok {
				score += value
			}
		}
		runtime.KeepAlive(score)
	}
}

func BenchmarkParallelRead(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _, err := table.Read(ctx, "row-0512")
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkParallelEach(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			for row, err := range table.Each(ctx) {
				if err != nil {
					b.Error(err)
					return
				}
				_, _ = row.Get[float64]("score")
			}
		}
	})
}

func BenchmarkParallelGet(b *testing.B) {
	table := benchmarkReadTable()
	ctx := context.Background()
	snapshot, ok, err := table.Read(ctx, "row-0512")
	if err != nil || !ok {
		b.Fatal(err)
	}
	for _, fields := range []string{"field", "two"} {
		b.Run(fields, func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				row := snapshot
				for pb.Next() {
					score, scoreOK := row.Get[float64]("score")
					if !scoreOK || score != 512 {
						b.Error("score changed")
						return
					}
					if fields == "two" {
						name, nameOK := row.Get[string]("name")
						if !nameOK || name != "row-0512" {
							b.Error("name changed")
							return
						}
					}
				}
			})
		})
	}
}

func BenchmarkParallelApply(b *testing.B) {
	table := benchmarkReadTable()
	mutation := mutation{
		ID:    "row-0512",
		Stamp: stamp{Physical: 1},
		Field: "score",
		Value: cell{Type: TypeNumber, Number: 1},
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			table.mu.Lock()
			err := table.apply(mutation)
			table.mu.Unlock()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkWriteAdmission(b *testing.B) {
	table := benchmarkReadTable()
	ctx, cancel := context.WithCancel(context.Background())
	table.store = &Store{actor: "bench", ctx: ctx}
	defer cancel()
	table.schema = map[string]Type{
		"name":  TypeText,
		"score": TypeNumber,
	}
	options, err := (options{}).withDefaults()
	if err != nil {
		b.Fatal(err)
	}
	options.FlushInterval = time.Hour
	table.store.options = options
	table.queue = make([]queued, 0, 1)
	table.start()
	defer func() { cancel(); assert.ErrorIs(b, table.storageLoop.Wait(), context.Canceled) }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row, _, err := table.Write(ctx, "row-0512", func(row *Row) error {
			return row.Set("score", float64(i))
		})
		if err != nil {
			b.Fatal(err)
		}
		runtime.KeepAlive(row)
		// This fixture has no uploads and its flush timer is an hour away.
		table.store.releasePending(1, table.pendingBytes)
		table.queue = table.queue[:0]
		table.queueBytes, table.pending, table.pendingBytes = 0, 0, 0
	}
}

func BenchmarkWriteRows(b *testing.B) {
	for _, width := range []int{2, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", width), func(b *testing.B) {
			options, err := (options{}).withDefaults()
			require.NoError(b, err)
			ctx, cancel := context.WithCancel(context.Background())
			options.FlushInterval = time.Hour
			table := &Table{
				store:  &Store{actor: "bench", options: options, ctx: ctx},
				schema: make(map[string]Type, width), records: make(map[string]recordState),
				queue: make([]queued, 0, 1),
			}
			values := make(map[string]cell, width)
			for i := 0; i < width; i++ {
				id := fmt.Sprintf("field-%d", i)
				table.schema[id] = TypeNumber
				values[id] = cell{Type: TypeNumber, Number: float64(i)}
			}
			require.NoError(b, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Existence: existenceVisible, Values: values}))
			table.start()
			defer func() { cancel(); assert.ErrorIs(b, table.storageLoop.Wait(), context.Canceled) }()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row, _, err := table.Write(ctx, "row", func(row *Row) error {
					return row.Set("field-0", float64(i))
				})
				if err != nil {
					b.Fatal(err)
				}
				runtime.KeepAlive(row)
				table.store.releasePending(1, table.pendingBytes)
				table.queue = table.queue[:0]
				table.queueBytes, table.pending, table.pendingBytes = 0, 0, 0
			}
		})
	}
}
