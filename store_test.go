package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/wait"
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

func testOptionComposition(t *testing.T) {
	_, bucket := testBucket(t)
	dir := t.TempDir()
	opts := []Option{
		WithBucket(bucket), WithFlushInterval(time.Second), WithWAL(dir),
		WithMaxBatchBytes(512), WithPending(3, 2048), WithStorePending(6, 4096),
		WithMaxValueBytes(100), WithMaxObjectBytes(8192), WithRefreshInterval(time.Hour),
	}
	first := mustStore(t, "s3://table-test/first", opts...)
	t.Cleanup(func() { assert.NoError(t, first.Close(context.Background())) })
	assert.Equal(t, options{
		Bucket: bucket, FlushInterval: time.Second, WALDir: dir,
		MaxBatchBytes: 512, MaxPendingWrites: 3, MaxPendingBytes: 2048,
		MaxStorePendingWrites: 6, MaxStorePendingBytes: 4096,
		MaxValueBytes: 100, MaxObjectBytes: 8192, RefreshInterval: time.Hour, fixedRefresh: true,
	}, first.options)

	overrides := append(append([]Option(nil), opts...), WithFlushInterval(25*time.Millisecond), WithPending(0, 0), WithoutWAL())
	second := mustStore(t, "s3://table-test/second", overrides...)
	t.Cleanup(func() { assert.NoError(t, second.Close(context.Background())) })
	assert.Equal(t, 25*time.Millisecond, second.options.FlushInterval)
	assert.Equal(t, 4096, second.options.MaxPendingWrites)
	assert.Equal(t, int64(64<<20), second.options.MaxPendingBytes)
	assert.Empty(t, second.options.WALDir)
	assert.Equal(t, 6, second.options.MaxStorePendingWrites)
	assert.Equal(t, int64(4096), second.options.MaxStorePendingBytes)
	assert.Equal(t, time.Second, first.options.FlushInterval)
	assert.Equal(t, 3, first.options.MaxPendingWrites)
	assert.Equal(t, int64(2048), first.options.MaxPendingBytes)
	assert.NotEmpty(t, first.options.WALDir)
}

func testWALOptions(t *testing.T) {
	_, bucket := testBucket(t)
	disabledDir := t.TempDir()
	disabled := mustStore(t, "s3://table-test/wal-disabled", WithBucket(bucket), WithWAL(disabledDir), WithoutWAL())
	t.Cleanup(func() { assert.NoError(t, disabled.Close(context.Background())) })
	assert.Empty(t, disabled.options.WALDir)

	enabledDir := t.TempDir()
	enabled := mustStore(t, "s3://table-test/wal-enabled", WithBucket(bucket), WithoutWAL(), WithWAL(enabledDir))
	t.Cleanup(func() { assert.NoError(t, enabled.Close(context.Background())) })
	assert.Equal(t, enabledDir, enabled.options.WALDir)

	empty := mustStore(t, "s3://table-test/wal-empty", WithBucket(bucket), WithWAL(enabledDir), WithWAL(""))
	t.Cleanup(func() { assert.NoError(t, empty.Close(context.Background())) })
	assert.Empty(t, empty.options.WALDir)
}

func testInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		option Option
	}{
		{"flush", WithFlushInterval(-1)}, {"refresh", WithRefreshInterval(-1)},
		{"batch", WithMaxBatchBytes(-1)}, {"pending writes", WithPending(-1, 1)},
		{"pending bytes", WithPending(1, -1)}, {"store pending writes", WithStorePending(-1, 1)},
		{"store pending bytes", WithStorePending(1, -1)}, {"value", WithMaxValueBytes(-1)},
		{"object", WithMaxObjectBytes(-1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := New("invalid", tc.option)
			assert.Nil(t, store)
			assert.ErrorContains(t, err, "options must not be negative")
		})
	}

	store, err := New("invalid", nil)
	assert.Nil(t, store)
	assert.ErrorContains(t, err, "nil option")
}

func TestOptions(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		_, bucket := testBucket(t)
		store := mustStore(t, "s3://table-test", WithBucket(bucket), WithFlushInterval(0))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		assert.Equal(t, options{
			Bucket: bucket, FlushInterval: 100 * time.Millisecond, RefreshInterval: 5 * time.Second,
			MaxBatchBytes: 1 << 20, MaxPendingWrites: 4096, MaxPendingBytes: 64 << 20,
			MaxStorePendingWrites: 16384, MaxStorePendingBytes: 256 << 20,
			MaxValueBytes: 1 << 20, MaxObjectBytes: 64 << 20,
		}, store.options)
	})

	t.Run("composition", testOptionComposition)

	t.Run("paired zero values", func(t *testing.T) {
		_, bucket := testBucket(t)
		store := mustStore(t, "s3://table-test/zero-values", WithBucket(bucket), WithPending(23, 0), WithStorePending(0, 12345))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		assert.Equal(t, 23, store.options.MaxPendingWrites)
		assert.Equal(t, int64(64<<20), store.options.MaxPendingBytes)
		assert.Equal(t, 16384, store.options.MaxStorePendingWrites)
		assert.Equal(t, int64(12345), store.options.MaxStorePendingBytes)
	})

	t.Run("paired ordering", func(t *testing.T) {
		_, bucket := testBucket(t)
		store := mustStore(t, "s3://table-test/paired-ordering", WithBucket(bucket),
			WithPending(1, 2), WithPending(3, 0),
			WithStorePending(4, 5), WithStorePending(0, 6),
		)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		assert.Equal(t, 3, store.options.MaxPendingWrites)
		assert.Equal(t, int64(64<<20), store.options.MaxPendingBytes)
		assert.Equal(t, 16384, store.options.MaxStorePendingWrites)
		assert.Equal(t, int64(6), store.options.MaxStorePendingBytes)
	})

	t.Run("WAL ordering", testWALOptions)

	t.Run("invalid before connection", testInvalidOptions)
}

func TestIsNotFound(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil"},
		{name: "direct match", err: ErrNotFound, want: true},
		{name: "wrapped", err: fmt.Errorf("read: %w", ErrNotFound), want: true},
		{name: "joined", err: errors.Join(ErrClosed, ErrNotFound), want: true},
		{name: "same message", err: errors.New(ErrNotFound.Error())},
		{name: "invalid ID", err: ErrInvalidID},
		{name: "closed", err: ErrClosed},
		{name: "canceled", err: context.Canceled},
		{name: "deadline", err: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, IsNotFound(test.err))
		})
	}
}

func TestFlushError(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/tests", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	row, receipt := writeValues(t, table, ctx, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, wait.For(waitCtx, receipt.done), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Flush(waitCtx), context.DeadlineExceeded)
	cancel()
	id := row.ID()
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	other := mustStore(t, "s3://table-test/tests", WithBucket(bucket))
	reloaded := mustOpen(ctx, t, other, "items", nil)
	record := mustRead(ctx, t, reloaded, id)
	_, ok := record.Get[string]("name")
	assert.False(t, ok)
	require.NoError(t, other.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCloseRetry(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/close-retry", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, receipt := writeValues(t, table, ctx, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, wait.For(waitCtx, receipt.done), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(waitCtx), context.DeadlineExceeded)
	cancel()
	row, rejected := table.Insert(ctx, func(*Row) error { return nil })
	assert.Empty(t, row.ID())
	assert.ErrorIs(t, rejected.Wait(), ErrClosed)
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait())
	assert.NoError(t, store.Close(ctx))
}

func TestCloseAdmission(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/close", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())

	const n = 256
	start := make(chan struct{})
	var wg sync.WaitGroup
	receipts := make([]Receipt, n)
	for i := range receipts {
		wg.Go(func() {
			<-start
			_, receipts[i] = table.Write(ctx, "", func(*Row) error { return nil })
		})
	}
	close(start)
	err := store.Close(ctx)
	wg.Wait()
	require.NoError(t, err)
	accepted := 0
	for _, receipt := range receipts {
		if errors.Is(receipt.err, ErrClosed) {
			continue
		}
		require.NoError(t, receipt.Wait())
		accepted++
	}

	other := mustStore(t, "s3://table-test/close", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
	reloaded := mustOpen(ctx, t, other, "items", nil)
	seen := 0
	for _, err := range reloaded.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Equal(t, accepted, seen)
}

func TestRetryDrain(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/retry-drain", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)

	const tableCount = maxUploads * 2
	tables := make([]*Table, tableCount)
	receipts := make([]Receipt, tableCount)
	for i := range tables {
		tables[i], err = store.Open(ctx, fmt.Sprintf("items-%d", i), testSchema())
		require.NoError(t, err)
		_, receipts[i] = tables[i].Write(ctx, "", func(row *Row) error {
			return row.Set("score", i)
		})
		require.NoError(t, receipts[i].err)
	}

	var flush sync.WaitGroup
	for _, table := range tables {
		flush.Go(func() { assert.NoError(t, table.call(ctx, table.flushQueued)) })
	}
	flush.Wait()

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for _, receipt := range receipts {
		require.NoError(t, wait.For(waitCtx, receipt.done))
	}
	require.NoError(t, store.Close(ctx))
}

// Keep refresh and flush running while the writers race Close.
func raceStoreClose(t *testing.T, reader *Table, writerStore *Store) func() {
	t.Helper()
	ctx := context.Background()
	ready := make(chan error, 2)

	stop := make(chan struct{})
	var background sync.WaitGroup
	background.Go(func() {
		err := reader.Refresh(ctx)
		ready <- err
		for err == nil {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				err = reader.Refresh(ctx)
			}
		}
		assert.NoError(t, err)
	})
	background.Go(func() {
		err := writerStore.Flush(ctx)
		ready <- err
		for err == nil {
			select {
			case <-stop:
				return
			default:
				err = writerStore.Flush(ctx)
			}
		}
		assert.ErrorIs(t, err, ErrClosed)
	})
	for range 2 {
		assert.NoError(t, <-ready)
	}
	return func() {
		close(stop)
		background.Wait()
	}
}

func incrementUntilClosed(t *testing.T, writer *Table, id string, ready chan<- error, resume <-chan struct{}) (pending []Receipt) {
	ctx := context.Background()
	for i := range 20 {
		_, next := writer.Write(ctx, id, func(r *Row) error {
			value, ok := r.Get[int]("score")
			if !ok {
				return ErrInvalidValue
			}
			return r.Set("score", value+1)
		})
		if i == 0 {
			ready <- next.err
			select {
			case <-resume:
			case <-t.Context().Done():
				return
			}
		}
		if errors.Is(next.err, ErrClosed) {
			return
		}
		pending = append(pending, next)
	}
	return pending
}

func TestConcurrentLifecycle(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore := mustStore(t, "s3://table-test/concurrent-shutdown", WithBucket(bucket), WithWAL(t.TempDir()))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{"score": 0})
	require.NoError(t, receipt.Wait())
	readerStore := mustStore(t, "s3://table-test/concurrent-shutdown", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)

	// All writers must admit one increment before shutdown can race the rest.
	const writers = 4
	start, resume := make(chan struct{}), make(chan struct{})
	ready := make(chan error, writers)
	var pending [writers][]Receipt
	var group sync.WaitGroup
	for w := range writers {
		group.Go(func() {
			<-start
			pending[w] = incrementUntilClosed(t, writer, row.ID(), ready, resume)
		})
	}
	close(start)
	for range writers {
		select {
		case err := <-ready:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("writers did not reach the synchronization barrier")
		}
	}

	stop := raceStoreClose(t, reader, writerStore)
	close(resume)
	err := writerStore.Close(ctx)
	group.Wait()
	stop()
	require.NoError(t, err)
	require.NoError(t, receipt.Wait())
	successful := 0
	for _, receipts := range pending {
		for _, r := range receipts {
			require.NoError(t, r.Wait())
		}
		successful += len(receipts)
	}
	require.NoError(t, reader.Refresh(ctx))
	for _, table := range []*Table{writer, reader} {
		got := mustRead(ctx, t, table, row.ID())
		score, ok := got.Get[int]("score")
		require.True(t, ok)
		assert.Equal(t, successful, score)
	}
	require.NoError(t, readerStore.Close(ctx))
}

func TestPendingLimit(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/limit", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	for i := 0; i < maxPending; i++ {
		_, receipt := table.Write(ctx, "", func(*Row) error { return nil })
		require.NoError(t, receipt.err)
	}
	_, rejected := table.Write(ctx, "", func(*Row) error { return nil })
	assert.ErrorIs(t, rejected.Wait(), ErrBackpressure)
	server.DisableErrorSimulation()
	require.NoError(t, store.Flush(ctx))
}

func TestAcceptedRetry(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/accepted-retry", WithBucket(bucket), WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	flushNow := func() (int, error) {
		var pending int
		err := table.call(ctx, func() error {
			err := table.flushQueued()
			table.stopFlush()
			pending = table.pending
			return err
		})
		return pending, err
	}

	store.newSegmentID = func() (string, error) {
		return "", errors.New("temporary ID failure")
	}
	first, receipt := writeValues(t, table, ctx, "", nil)
	pending, err := flushNow()
	require.Error(t, err)
	assert.Equal(t, 1, pending)

	var id uint32
	store.newSegmentID = func() (string, error) {
		id++
		return fmt.Sprintf("retry-%d", id), nil
	}
	second, _ := writeValues(t, table, ctx, "", nil)
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())

	store.encodeSegment = func(segmentOf[queued]) ([]byte, error) {
		return nil, errors.New("temporary encoding failure")
	}
	third, receipt := writeValues(t, table, ctx, "", nil)
	pending, err = flushNow()
	require.Error(t, err)
	assert.Equal(t, 1, pending)
	store.encodeSegment = nil
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())

	readerStore := mustStore(t, "s3://table-test/accepted-retry", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	for _, row := range []Row{first, second, third} {
		_, err := reader.Read(ctx, row.ID())
		require.NoError(t, err, "accepted row %q was lost", row.ID())
	}
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestReceiptDurable(t *testing.T) {
	lostResponse := storetest.NewLostResponse()
	server, bucket := storetest.Bucket(t, lostResponse.Handle)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/response-loss", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", nil)
	select {
	case <-lostResponse.Entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not start")
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, wait.For(waitCtx, receipt.done), context.DeadlineExceeded)
	select {
	case <-receipt.done:
		t.Fatal("receipt completed before upload")
	default:
	}
	cancel()
	close(lostResponse.Release)
	select {
	case <-lostResponse.Lost:
	case <-time.After(5 * time.Second):
		t.Fatal("mock S3 response was not lost")
	}
	assert.Len(t, server.ListObjects("response-loss/tables/items/segments/"), 1)

	waitCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
	require.NoError(t, wait.For(waitCtx, receipt.done))
	segmentWrites := 0
	for _, request := range server.GetRequestLog() {
		if request.Method == http.MethodPut && strings.Contains(request.Path, "/segments/") {
			segmentWrites++
		}
	}
	assert.Equal(t, 2, segmentWrites)
	require.NoError(t, store.Flush(waitCtx))
	cancel()
	readerStore := mustStore(t, "s3://table-test/response-loss", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	mustRead(ctx, t, reader, row.ID())
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestQueueDeadline(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/queue-deadline", WithBucket(bucket), WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	objects := &stalledObjects{
		objectStore: store.storage,
		entered:     make(chan struct{}, maxUploads),
		release:     make(chan struct{}),
	}
	store.storage = objects
	flushNow := func() error {
		return table.call(ctx, func() error {
			err := table.flushQueued()
			table.stopFlush()
			return err
		})
	}
	receipts := make([]Receipt, 0, maxUploads+uploadBacklog+1)
	flushDone := make(chan error, 1)
	for i := 0; i < maxUploads+uploadBacklog+1; i++ {
		_, receipt := table.Write(ctx, "", func(row *Row) error {
			return row.Set("name", fmt.Sprintf("row-%d", i))
		})
		require.NoError(t, receipt.err)
		receipts = append(receipts, receipt)
		if i == maxUploads+uploadBacklog {
			go func() {
				flushDone <- flushNow()
			}()
		} else {
			require.NoError(t, flushNow())
		}
	}

	for range maxUploads {
		select {
		case <-objects.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("upload workers did not stall")
		}
	}
	select {
	case err := <-flushDone:
		require.NoError(t, err)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("full upload queue blocked coordinator flush")
	}

	deadline, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, store.Flush(deadline), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(deadline), context.DeadlineExceeded)
	cancel()
	close(objects.release)
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait())
	}
	assert.Zero(t, table.Stats().PendingWrites)
	require.NoError(t, store.Close(ctx))
}
