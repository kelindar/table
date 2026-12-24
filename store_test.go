package table

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreLimit(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{WithBucket(bucket), WithMaxObjectBytes(math.MaxInt64)}
	writer, err := New("s3://table-test/store-limit", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, writer.Close(ctx)) })
	table, err := writer.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	created, receipt := table.Insert(ctx, func(row *Row) error { return row.Set("name", "retained") })
	require.NoError(t, receipt.Wait())
	require.NoError(t, writer.Close(ctx))

	reader, err := New("s3://table-test/store-limit", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	opened, err := reader.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, testSchema(), opened.Schema())
	row, err := opened.Read(ctx, created.ID())
	require.NoError(t, err)
	value, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "retained", value)
}

func TestPendingBudget(t *testing.T) {
	store := &Store{options: options{MaxStorePendingWrites: 2, MaxStorePendingBytes: 4}}
	require.NoError(t, store.reservePending(1, 3))
	assert.ErrorIs(t, store.reservePending(1, 2), ErrBackpressure)
	assert.Equal(t, 1, store.pending)
	assert.Equal(t, int64(3), store.pendingBytes)
	require.NoError(t, store.reservePending(1, 0))
	require.NoError(t, store.reservePending(0, 1))
	assert.ErrorIs(t, store.reservePending(1, 0), ErrBackpressure)
	assert.Equal(t, 2, store.pending)
	assert.Equal(t, int64(4), store.pendingBytes)
	store.releasePending(1, 3)
	require.NoError(t, store.reservePending(1, 3))
}

func TestStoreOpen(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T)
	}{
		{name: "existing", test: testStoreOpen},
		{name: "branches", test: testStoreOpenBranches},
	} {
		t.Run(tc.name, tc.test)
	}
}

func testStoreOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/open", WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	assert.Empty(t, store.tables)

	schema := testSchema()
	created, err := store.Open(ctx, "items", schema)
	require.NoError(t, err)
	schema["name"] = "NUMBER"
	assert.Equal(t, testSchema(), created.Schema())
	again, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	assert.Same(t, created, again)
	opened, err := store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Same(t, created, opened)

	reader, err := New("s3://table-test/open", WithBucket(bucket))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	_, err = reader.Open(ctx, "items", Schema{"other": "TEXT"})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = reader.Open(ctx, "items", schema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, reader.tables)
	loaded, err := reader.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	assert.Equal(t, created.Schema(), loaded.Schema())
}

func TestTableWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	first, err := New("s3://table-test/shared", WithBucket(bucket))
	require.NoError(t, err)
	second, err := New("s3://table-test/shared", WithBucket(bucket))
	require.NoError(t, err)
	t1, err := first.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	t2, err := second.Open(ctx, "items", nil)
	require.NoError(t, err)

	row1, r1 := writeValues(t, t1, ctx, "", map[string]any{"name": "one"})
	row2, r2 := writeValues(t, t2, ctx, "", map[string]any{"name": "two"})
	id1, id2 := row1.ID(), row2.ID()
	require.NoError(t, r1.Wait())
	require.NoError(t, r2.Wait())
	require.NoError(t, t1.Refresh(ctx))
	require.NoError(t, t2.Refresh(ctx))

	seen := 0
	for _, err := range t1.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Equal(t, 2, seen)
	_, err = t1.Read(ctx, id2)
	require.NoError(t, err)
	_, r1 = writeValues(t, t1, ctx, id1, map[string]any{"name": "first"})
	_, r2 = writeValues(t, t2, ctx, id1, map[string]any{"score": 9})
	require.NoError(t, r1.Wait())
	require.NoError(t, r2.Wait())
	require.NoError(t, t1.Refresh(ctx))
	record, err := t1.Read(ctx, id1)
	require.NoError(t, err)
	name, ok := record.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "first", name)
	score, ok := record.Get[float64]("score")
	assert.True(t, ok)
	assert.Equal(t, 9.0, score)
}

func TestStoreValidation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	_, err := New("invalid")
	assert.Error(t, err)
	store, err := New("s3://table-test/prefix", WithBucket(bucket))
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = store.Open(canceled, "items", testSchema())
	assert.ErrorIs(t, err, context.Canceled)
	_, err = store.Open(canceled, "items", nil)
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, store.Sync(canceled), context.Canceled)

	for _, id := range []string{"", ".", "..", "a/b"} {
		_, err = store.Open(ctx, id, testSchema())
		assert.ErrorIs(t, err, ErrInvalidID)
	}
	_, err = store.Open(ctx, "items", Schema{})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = store.Open(ctx, "items", Schema{"name": ""})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, store.tables)
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	created, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	opened, err := store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Same(t, created, opened)

	store.state.Store(storeClosing)
	_, err = store.Open(ctx, "other", testSchema())
	assert.ErrorIs(t, err, ErrClosed)
	_, err = store.Open(ctx, "other", nil)
	assert.ErrorIs(t, err, ErrClosed)
	store.state.Store(storeOpen)
	require.NoError(t, store.Close(ctx))
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.ErrorIs(t, store.Sync(ctx), ErrClosed)
	assert.NoError(t, store.Close(ctx))
}

func testStoreOpenBranches(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/open-branches", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	otherSchema := Schema{"other": "TEXT"}
	require.NoError(t, store.lockLifecycle(ctx))
	_, err = store.openTableLocked(ctx, "items", otherSchema, mustFields(otherSchema))
	store.unlockLifecycle()
	assert.ErrorIs(t, err, ErrInvalidSchema)

	closing, err := New("s3://table-test/closing", WithBucket(bucket))
	require.NoError(t, err)
	closing.state.Store(storeClosing)
	_, err = closing.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.NoError(t, closing.Close(ctx))

	assert.NoError(t, store.Close(ctx))
	assert.NotNil(t, table)
}

func TestStoreManyTables(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/many", WithBucket(bucket))
	require.NoError(t, err)
	const count = 24
	for i := 0; i < count; i++ {
		table, err := store.Open(ctx, fmt.Sprintf("items-%d", i), testSchema())
		require.NoError(t, err)
		_, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(i)})
		require.NoError(t, receipt.Wait())
	}
	require.NoError(t, store.Sync(ctx))
	other, err := New("s3://table-test/many", WithBucket(bucket))
	require.NoError(t, err)
	for i := 0; i < count; i++ {
		table, err := other.Open(ctx, fmt.Sprintf("items-%d", i), nil)
		require.NoError(t, err)
		seen := 0
		for row, err := range table.Each(ctx) {
			require.NoError(t, err)
			seen++
			score, ok := row.Get[float64]("score")
			assert.True(t, ok)
			assert.Equal(t, float64(i), score)
		}
		assert.Equal(t, 1, seen)
	}
	require.NoError(t, other.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestConcurrent(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T)
	}{
		{name: "close", test: testConcurrentClose},
		{name: "writers", test: testConcurrentWriters},
	} {
		t.Run(tc.name, tc.test)
	}
}

func testConcurrentClose(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/concurrent-close", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	_, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(1)})

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- store.Close(ctx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		assert.NoError(t, err)
	}
	assert.NoError(t, receipt.Wait())
	assert.ErrorIs(t, store.Sync(ctx), ErrClosed)
}

func TestCloseDuringOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	writer, err := New("s3://table-test/close-during-open", WithBucket(bucket))
	require.NoError(t, err)
	_, err = writer.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	require.NoError(t, writer.Close(ctx))

	store, err := New("s3://table-test/close-during-open", WithBucket(bucket), WithRefreshInterval(time.Millisecond))
	require.NoError(t, err)
	barrier := &checkpointListBarrier{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = barrier
	opened := make(chan error, 1)
	go func() {
		_, err := store.Open(ctx, "items", nil)
		opened <- err
	}()
	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("Open did not reach refresh")
	}
	closed := make(chan error, 1)
	go func() { closed <- store.Close(ctx) }()
	assert.Eventually(t, func() bool { return store.state.Load() == storeClosing }, time.Second, time.Millisecond)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before initialization finished: %v", err)
	default:
	}
	close(barrier.release)
	require.NoError(t, <-opened)
	require.NoError(t, <-closed)
	assert.Contains(t, store.tables, "items")
	assert.Equal(t, storeClosed, store.state.Load())
}

func testConcurrentWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const writerCount = 6
	const rowsPerWriter = 24
	base, err := New("s3://table-test/stress", WithBucket(bucket))
	require.NoError(t, err)
	first, err := base.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	stores := []*Store{base}
	tables := []*Table{first}
	for i := 1; i < writerCount; i++ {
		store, err := New("s3://table-test/stress", WithBucket(bucket))
		require.NoError(t, err)
		table, err := store.Open(ctx, "items", nil)
		require.NoError(t, err)
		stores = append(stores, store)
		tables = append(tables, table)
	}

	start := make(chan struct{})
	errs := make(chan error, writerCount*rowsPerWriter+writerCount*20)
	ids := make(chan string, writerCount*rowsPerWriter)
	var wg sync.WaitGroup
	for writer, table := range tables {
		wg.Add(1)
		go func(writer int, table *Table) {
			defer wg.Done()
			<-start
			for n := 0; n < rowsPerWriter; n++ {
				created, receipt := table.Write(ctx, "", func(row *Row) error {
					if err := row.Set("name", fmt.Sprintf("writer-%d-row-%d", writer, n)); err != nil {
						return err
					}
					return row.Set("score", float64(n))
				})
				if receipt.err != nil {
					errs <- receipt.err
					continue
				}
				ids <- created.ID()
				if err := receipt.Wait(); err != nil {
					errs <- err
				}
			}
		}(writer, table)
	}
	readerStore, err := New("s3://table-test/stress", WithBucket(bucket))
	require.NoError(t, err)
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 20; j++ {
				if err := reader.Refresh(ctx); err != nil {
					errs <- err
					return
				}
				for _, err := range reader.Each(ctx) {
					if err != nil {
						errs <- err
						return
					}
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		assert.NoError(t, err)
	}
	assert.Len(t, ids, writerCount*rowsPerWriter)
	require.NoError(t, reader.Refresh(ctx))
	firstID := ""
	seen := 0
	for row, err := range reader.Each(ctx) {
		require.NoError(t, err)
		if firstID == "" {
			firstID = row.ID()
		}
		seen++
	}
	assert.Equal(t, writerCount*rowsPerWriter, seen)
	require.NotEmpty(t, firstID)

	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	var updateWG sync.WaitGroup
	updateErrs := make(chan error, len(tables))
	for writer, table := range tables {
		updateWG.Add(1)
		go func(writer int, table *Table) {
			defer updateWG.Done()
			_, receipt := table.Write(ctx, firstID, func(row *Row) error {
				return row.Set("score", float64(writer))
			})
			if receipt.err != nil {
				updateErrs <- receipt.err
				return
			}
			if err := receipt.Wait(); err != nil {
				updateErrs <- err
			}
		}(writer, table)
	}
	updateWG.Wait()
	close(updateErrs)
	for err := range updateErrs {
		assert.NoError(t, err)
	}
	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	require.NoError(t, reader.Refresh(ctx))
	final, err := reader.Read(ctx, firstID)
	require.NoError(t, err)
	score, ok := final.Get[float64]("score")
	require.True(t, ok)
	assert.GreaterOrEqual(t, score, float64(0))
	assert.Less(t, score, float64(writerCount))

	require.NoError(t, readerStore.Close(ctx))
	for _, store := range stores {
		require.NoError(t, store.Close(ctx))
	}
}
