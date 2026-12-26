package table

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreStats(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/stats", WithBucket(bucket), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	require.Zero(t, s.Stats())
	a := mustOpen(ctx, t, s, "a", testSchema())
	b := mustOpen(ctx, t, s, "b", testSchema())
	want := s.Stats()
	require.EqualValues(t, 2, want.Puts)
	for range 3 {
		a.maintain(ctx)
		want.Gets++
		want.Lists++
		require.Equal(t, want, s.Stats())
	}
	for _, items := range []*Table{a, b} {
		for range 3 {
			writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
		}
	}
	require.Equal(t, want, s.Stats())
	require.NoError(t, s.Flush(ctx))
	want.Puts += 2
	require.Equal(t, want, s.Stats())
	require.NoError(t, s.Close(ctx))
	require.Greater(t, s.Stats().Puts, want.Puts)
	require.EqualValues(t, 2, s.Stats().Deletes)
}

func TestStoreLimit(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{WithBucket(bucket), WithMaxObjectBytes(math.MaxInt64)}
	writer := mustStore(t, "s3://table-test/store-limit", opts...)
	t.Cleanup(func() { assert.NoError(t, writer.Close(ctx)) })
	table := mustOpen(ctx, t, writer, "items", testSchema())
	created, receipt := table.Insert(ctx, func(row *Row) error { return row.Set("name", "retained") })
	require.NoError(t, receipt.Wait())
	require.NoError(t, writer.Close(ctx))

	reader := mustStore(t, "s3://table-test/store-limit", opts...)
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	opened := mustOpen(ctx, t, reader, "items", nil)
	assert.Equal(t, testSchema(), opened.Schema())
	row := mustRead(ctx, t, opened, created.ID())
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

func TestTableWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	first := mustStore(t, "s3://table-test/shared", WithBucket(bucket))
	second := mustStore(t, "s3://table-test/shared", WithBucket(bucket))
	t1 := mustOpen(ctx, t, first, "items", testSchema())
	t2 := mustOpen(ctx, t, second, "items", nil)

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
	mustRead(ctx, t, t1, id2)
	_, r1 = writeValues(t, t1, ctx, id1, map[string]any{"name": "first"})
	_, r2 = writeValues(t, t2, ctx, id1, map[string]any{"score": 9})
	require.NoError(t, r1.Wait())
	require.NoError(t, r2.Wait())
	require.NoError(t, t1.Refresh(ctx))
	record := mustRead(ctx, t, t1, id1)
	name, ok := record.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "first", name)
	score, ok := record.Get[float64]("score")
	assert.True(t, ok)
	assert.Equal(t, 9.0, score)
}

func TestStoreManyTables(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/many", WithBucket(bucket))
	const count = 24
	for i := 0; i < count; i++ {
		table := mustOpen(ctx, t, store, fmt.Sprintf("items-%d", i), testSchema())
		_, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(i)})
		require.NoError(t, receipt.Wait())
	}
	require.NoError(t, store.Flush(ctx))
	other := mustStore(t, "s3://table-test/many", WithBucket(bucket))
	for i := 0; i < count; i++ {
		table := mustOpen(ctx, t, other, fmt.Sprintf("items-%d", i), nil)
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
	store := mustStore(t, "s3://table-test/concurrent-close", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	_, receipt := writeValues(t, table, ctx, "", map[string]any{"score": float64(1)})

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { assert.NoError(t, store.Close(ctx)) })
	}
	wg.Wait()
	assert.NoError(t, receipt.Wait())
	assert.ErrorIs(t, store.Flush(ctx), ErrClosed)
}

func testConcurrentWriters(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const writerCount = 6
	const rowsPerWriter = 24
	// Refresh explicitly below. Periodic polling would issue a second set
	// of reads under load and race the test's controlled refresh points.
	open := func(schema Schema) *Table {
		t.Helper()
		store := mustStore(t, "s3://table-test/stress", WithBucket(bucket), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items := mustOpen(ctx, t, store, "items", schema)
		return items
	}
	tables := make([]*Table, writerCount)
	tables[0] = open(testSchema())
	for i := 1; i < writerCount; i++ {
		tables[i] = open(nil)
	}

	reader := open(nil)
	start := make(chan struct{})
	ids := make([]string, writerCount*rowsPerWriter)
	var wg sync.WaitGroup
	for writer, table := range tables {
		wg.Go(func() {
			<-start
			for n := range rowsPerWriter {
				created, receipt := table.Write(ctx, "", func(row *Row) error {
					if err := row.Set("name", fmt.Sprintf("writer-%d-row-%d", writer, n)); err != nil {
						return err
					}
					return row.Set("score", float64(n))
				})
				assert.NoError(t, receipt.Wait())
				ids[writer*rowsPerWriter+n] = created.ID()
			}
		})
	}
	for range 2 {
		wg.Go(func() {
			<-start
			for range 20 {
				if !assert.NoError(t, reader.Refresh(ctx)) {
					return
				}
				for _, err := range reader.Each(ctx) {
					if !assert.NoError(t, err) {
						return
					}
				}
			}
		})
	}
	close(start)
	wg.Wait()
	require.NoError(t, reader.Refresh(ctx))
	var seen []string
	for row, err := range reader.Each(ctx) {
		require.NoError(t, err)
		seen = append(seen, row.ID())
	}
	require.ElementsMatch(t, ids, seen)
	firstID := ids[0]
	require.NotEmpty(t, firstID)

	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	for writer, table := range tables {
		wg.Go(func() {
			_, receipt := table.Write(ctx, firstID, func(row *Row) error {
				return row.Set("score", float64(writer))
			})
			assert.NoError(t, receipt.Wait())
		})
	}
	wg.Wait()
	for _, table := range tables {
		require.NoError(t, table.Refresh(ctx))
	}
	require.NoError(t, reader.Refresh(ctx))
	final := mustRead(ctx, t, reader, firstID)
	score, ok := final.Get[float64]("score")
	require.True(t, ok)
	assert.GreaterOrEqual(t, score, float64(0))
	assert.Less(t, score, float64(writerCount))
}

type panicListing struct {
	objectStore
	fail atomic.Bool
}

func (s *panicListing) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if s.fail.Load() {
		panic("listing unavailable")
	}
	return s.objectStore.List(ctx, key)
}

func TestMaintenancePanic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/maintenance-panic", WithBucket(bucket), WithRefreshInterval(10*time.Millisecond), WithWAL(t.TempDir()))
	storage := &panicListing{objectStore: store.storage}
	store.storage = storage
	t.Cleanup(func() {
		storage.fail.Store(false)
		assert.NoError(t, store.Close(context.Background()))
	})
	table := mustOpen(ctx, t, store, "items", testSchema())
	storage.fail.Store(true)
	require.Eventually(t, func() bool {
		return table.Stats().RefreshError != nil
	}, time.Second, time.Millisecond)
	assert.ErrorContains(t, table.Stats().RefreshError, "listing unavailable")
	storage.fail.Store(false)
	require.Eventually(t, func() bool {
		return table.Stats().RefreshError == nil
	}, time.Second, time.Millisecond)
	require.NoError(t, store.Close(ctx))
}

func TestFlushClose(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/flush-close", WithBucket(bucket), WithFlushInterval(time.Hour))
	items := mustOpen(ctx, t, store, "items", testSchema())
	_, receipt := items.Insert(ctx, func(*Row) error { return nil })
	require.NoError(t, receipt.err)

	// Pause an admitted flush between taking the snapshot and locking a table.
	tables, err := store.snapshot(ctx)
	require.NoError(t, err)
	mustOpen(ctx, t, store, "later", testSchema())
	require.Len(t, tables, 1)
	assert.Same(t, items, tables[0])
	require.NoError(t, store.Close(ctx))
	assert.NoError(t, receipt.Wait())
	assert.NoError(t, flushTables(ctx, tables))
	assert.ErrorIs(t, store.Flush(ctx), ErrClosed)
}

// Opening an unrelated table can take several requests. Existing handles must
// still be able to flush while that handle is being initialized.
func TestFlushDuringOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/flush-open", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items := mustOpen(ctx, t, store, "items", testSchema())

	barrier := &checkpointListBarrier{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = barrier
	opened := make(chan error, 1)
	go func() {
		_, err := store.Open(ctx, "more", testSchema())
		opened <- err
	}()
	select {
	case <-barrier.entered:
		defer func() {
			close(barrier.release)
			assert.NoError(t, <-opened)
		}()
	case err := <-opened:
		t.Fatalf("Open returned before loading: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, receipt := items.Insert(ctx, func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	flush, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	require.NoError(t, store.Flush(flush))
	require.NoError(t, receipt.Wait())
}

func TestAmbientConnection(t *testing.T) {
	server, _ := testBucket(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("S3_ENDPOINT", server.URL())
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/ambient")
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", Schema{"name": "TEXT"})
	row, receipt := table.Write(ctx, "", func(row *Row) error {
		return row.Set("name", "notebook")
	})
	require.NoError(t, receipt.Wait())

	other := mustStore(t, "s3://table-test/ambient")
	t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
	opened := mustOpen(ctx, t, other, "items", nil)
	loaded := mustRead(ctx, t, opened, row.ID())
	name, ok := loaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "notebook", name)
}

func TestEmbeddingOwnership(t *testing.T) {
	raw := []float32{1, 2}
	var s Store
	_, err := s.EmbedText(t.Context(), "input")
	require.ErrorIs(t, err, ErrInvalidValue)
	s.options.Embedder = testEmbedder(func(context.Context, string) ([]float32, error) { return raw, nil })
	got, err := s.EmbedText(t.Context(), "input")
	require.NoError(t, err)
	require.Equal(t, raw, got)
	got[0] = 0
	assert.Equal(t, float32(1), raw[0])
}
