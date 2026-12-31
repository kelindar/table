package integration

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableCrud(t *testing.T) {
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/tests", api.WithBucket(bucket))
	table := mustOpen(context.Background(), t, store, "items", testSchema())

	ctx := context.Background()
	created, receipt := writeValues(ctx, t, table, "", map[string]any{nameField: "one", scoreField: 1})
	require.NoError(t, receipt.Wait())
	id := created.ID()

	record := mustRead(ctx, t, table, id)
	name, ok := record.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	_, receipt = writeValues(ctx, t, table, id, map[string]any{scoreField: 2})
	require.NoError(t, receipt.Wait())
	receipt = table.Delete(ctx, id)
	require.NoError(t, receipt.Wait())
	_, err := table.Read(ctx, id)
	assert.ErrorIs(t, err, api.ErrNotFound)

	receipt = table.Restore(ctx, id)
	require.NoError(t, receipt.Wait())
	mustRead(ctx, t, table, id)
	require.NoError(t, store.Close(context.Background()))
}

func TestTableValidation(t *testing.T) {
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/tests", api.WithBucket(bucket))
	table := mustOpen(context.Background(), t, store, "items", testSchema())
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	for _, field := range []string{scoreField, "unknown"} {
		t.Run(field, func(t *testing.T) {
			_, receipt := table.Write(t.Context(), "", func(row *api.Row) error { return row.Set(field, "wrong") })
			assert.ErrorIs(t, receipt.Wait(), api.ErrInvalidValue)
		})
	}
}

func TestTableReads(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/reads", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	table := mustOpen(ctx, t, store, "items", testSchema())

	checkMissingRow(ctx, t, table)
	row1, r := writeValues(ctx, t, table, "", map[string]any{nameField: "one"})
	require.NoError(t, r.Wait())
	id1 := row1.ID()
	row2, r := writeValues(ctx, t, table, "", map[string]any{nameField: "two"})
	require.NoError(t, r.Wait())
	id2 := row2.ID()

	record := mustRead(ctx, t, table, id1)
	_, receipt := writeValues(ctx, t, table, id1, map[string]any{nameField: "changed"})
	require.NoError(t, receipt.Wait())
	name, ok := record.Get[string](nameField)
	require.True(t, ok)
	assert.Equal(t, "one", name)
	again := mustRead(ctx, t, table, id1)
	name, ok = again.Get[string](nameField)
	require.True(t, ok)
	assert.Equal(t, "changed", name)

	ids := make([]string, 0, 2)
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		ids = append(ids, row.ID())
	}
	assert.Len(t, ids, 2)
	seen := 0
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		if row.ID() == id1 {
			seen++
		}
	}
	assert.Equal(t, 1, seen)

	checkCanceledScan(ctx, t, table)
	receipt = table.Delete(ctx, id2)
	require.NoError(t, receipt.Wait())
	deleted, err := table.Read(ctx, id2)
	assert.ErrorIs(t, err, api.ErrNotFound)
	assert.True(t, api.IsNotFound(err))
	assert.Empty(t, deleted.ID())
}

func checkMissingRow(ctx context.Context, t *testing.T, table *api.Table) {
	t.Helper()
	missing, err := table.Read(ctx, "missing")
	assert.ErrorIs(t, err, api.ErrNotFound)
	assert.True(t, api.IsNotFound(err))
	assert.Empty(t, missing.ID())
	_, err = table.Read(ctx, "bad/id")
	assert.ErrorIs(t, err, api.ErrInvalidID)
	assert.False(t, api.IsNotFound(err))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = table.Read(canceled, "missing")
	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, api.IsNotFound(err))

}

func TestTableConcurrentReads(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/readers", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	ids := make([]string, 32)
	for i := range ids {
		row, receipt := writeValues(ctx, t, table, "", map[string]any{scoreField: float64(i)})
		require.NoError(t, receipt.Wait())
		ids[i] = row.ID()
	}

	var wg sync.WaitGroup
	for offset := range 4 {
		wg.Go(func() {
			for j := 0; j < 100; j++ {
				id := ids[(offset+j)%len(ids)]
				_, err := table.Read(ctx, id)
				assert.NoError(t, err)
				checkVisibleID(ctx, t, table, id)
			}
		})
	}
	wg.Wait()
}

func TestSnapshotCursor(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/snapshot", api.WithBucket(bucket))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	created, r := writeValues(ctx, t, items, "", map[string]any{nameField: "one"})
	require.NoError(t, r.Wait())
	next, err := items.Snapshot(ctx, 0)
	require.NoError(t, err)
	require.ErrorIs(t, items.DeleteIf(ctx, created.ID(), func(api.Row) error { return api.ErrInvalidValue }).Wait(), api.ErrInvalidValue)
	require.NoError(t, items.DeleteIf(ctx, created.ID(), func(row api.Row) error {
		assert.Equal(t, created.ID(), row.ID())
		return nil
	}).Wait())
	_, err = items.Read(ctx, created.ID())
	require.ErrorIs(t, err, api.ErrNotFound)
	row, ok := next()
	require.True(t, ok)
	name, ok := row.Get[string](nameField)
	require.True(t, ok)
	assert.Equal(t, "one", name)
	_, ok = next()
	assert.False(t, ok)
	for range 2 {
		_, r = writeValues(ctx, t, items, "", map[string]any{nameField: "two"})
		require.NoError(t, r.Wait())
	}
	next, err = items.Snapshot(ctx, 1)
	require.NoError(t, err)
	_, ok = next()
	require.True(t, ok)
	_, ok = next()
	require.False(t, ok)
}

func TestCursorChanges(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/view", api.WithBucket(bucket))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	ids := make([]string, 150)
	for i := range ids {
		row, _ := writeValues(ctx, t, items, "", map[string]any{nameField: "old"})
		ids[i] = row.ID()
	}
	next, stop, err := items.Cursor(ctx)
	require.NoError(t, err)
	defer stop()
	first, ok := next()
	require.True(t, ok)
	seen := map[string]bool{first.ID(): true}
	for i, id := range ids {
		if i%2 == 0 {
			items.Delete(ctx, id)
		} else {
			writeValues(ctx, t, items, id, map[string]any{nameField: "new"})
		}
		writeValues(ctx, t, items, "", map[string]any{nameField: "inserted"})
	}
	for row, ok := next(); ok; row, ok = next() {
		assert.False(t, seen[row.ID()])
		seen[row.ID()] = true
		v, ok := row.Get[string](nameField)
		require.True(t, ok)
		assert.Equal(t, "old", v)
	}
	assert.Len(t, seen, len(ids))
	stop()
	stop()
	count, err := items.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 225, count)
	require.NoError(t, items.Restore(ctx, ids[0]).Wait())
	count, err = items.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 226, count)
}

func TestWriteAtomic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/serial-writes", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", api.Schema{"count": "REAL"})
	created, receipt := writeValues(ctx, t, table, "", map[string]any{"count": 0})
	require.NoError(t, receipt.Wait())

	const writers, increments = 8, 50
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for range increments {
				written, receipt := table.Write(ctx, created.ID(), func(row *api.Row) error {
					count, ok := row.Get[float64]("count")
					if !ok {
						return api.ErrInvalidValue
					}
					return row.Set("count", count+1)
				})
				if written.ID() == "" {
					assert.NoError(t, receipt.Wait())
				}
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
	store := mustStore(t, "s3://table-test/read-edit", api.WithBucket(bucket), api.WithWAL(t.TempDir()))
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	row, _ := writeValues(ctx, t, items, "", map[string]any{nameField: "old"})
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan api.Receipt, 1)
	go func() {
		_, r := items.Write(ctx, row.ID(), func(edit *api.Row) error {
			close(entered)
			select {
			case <-release:
				return edit.Set(nameField, "new")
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
	name, ok := snapshot.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "old", name)
}

func TestWriteID(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store, err := api.New("s3://table-test/write-id", api.WithBucket(bucket))
	require.NoError(t, err)
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)

	const id = "book-42"
	abort := errors.New("abort")
	row, receipt := items.Write(ctx, id, func(row *api.Row) error {
		assert.Equal(t, id, row.ID())
		require.NoError(t, row.Set(nameField, "discard"))
		return abort
	})
	assert.ErrorIs(t, receipt.Wait(), abort)
	assert.Empty(t, row.ID())
	assert.Zero(t, items.Stats().Rows)

	created, receipt := writeValues(ctx, t, items, id, nil)
	require.NoError(t, receipt.Wait())
	assert.Equal(t, id, created.ID())
	_, err = items.Read(ctx, id)
	require.NoError(t, err)
	for range 2 {
		_, receipt = writeValues(ctx, t, items, id, map[string]any{scoreField: 7})
		require.NoError(t, receipt.Wait())
	}
	assert.Equal(t, 1, items.Stats().Rows)
	require.NoError(t, items.Delete(ctx, id).Wait())
	_, receipt = items.Write(ctx, id, func(*api.Row) error {
		t.Fatal("edit called for deleted row")
		return nil
	})
	assert.ErrorIs(t, receipt.Wait(), api.ErrNotFound)
	require.NoError(t, items.Restore(ctx, id).Wait())
	row, err = items.Read(ctx, id)
	require.NoError(t, err)
	score, ok := row.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 7, score)
	_, ok = row.Get[string](nameField)
	assert.False(t, ok)
}

func checkVisibleID(ctx context.Context, t *testing.T, table *api.Table, id string) {
	t.Helper()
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
