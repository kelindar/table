package table

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/waltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaxMemory(t *testing.T) {
	for _, invalid := range []string{"", "20", "-1%", "101%", "20.5%", "20%%", " 20%"} {
		_, err := New(":memory:", WithMaxMemory(invalid))
		assert.ErrorContains(t, err, "percentage")
	}
	_, bucket := testBucket(t)
	const location = "s3://table-test/percent"
	for _, tc := range []struct {
		opts  []Option
		paged bool
	}{
		{nil, false},
		{[]Option{WithMaxMemory("20%")}, true},
		{[]Option{WithMaxMemory("20%"), WithMaxMemory(0)}, false},
		{[]Option{WithMaxMemory(int64(1024)), WithMaxMemory("0%")}, false},
	} {
		s := mustStore(t, location, append(tc.opts, WithBucket(bucket))...)
		assert.Equal(t, tc.paged, s.cache != nil)
		if tc.paged {
			require.Positive(t, s.cache.budget)
			t.Logf("20%% = %d bytes", s.cache.budget)
		}
		require.NoError(t, s.Close(t.Context()))
	}
}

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

func TestQueueDeadline(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/queue-deadline", WithBucket(bucket), WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	objects := &storetest.StalledObjects{
		Objects: store.storage,
		Entered: make(chan struct{}, maxUploads),
		Release: make(chan struct{}),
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
		case <-objects.Entered:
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
	close(objects.Release)
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait())
	}
	assert.Zero(t, table.Stats().PendingWrites)
	require.NoError(t, store.Close(ctx))
}

var errInjectedRefresh = errors.New("injected refresh failure")

func TestStorageFailureBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/failures", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())

	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	assert.Error(t, table.loadSchema(ctx))
	server.DisableErrorSimulation()

	objects := &storetest.StalledObjects{
		Objects: store.storage,
		Entered: make(chan struct{}, 1),
		Release: make(chan struct{}),
	}
	store.storage = objects
	_, receipt := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	require.NoError(t, table.call(ctx, func() error { return table.flushQueued() }))
	select {
	case <-objects.Entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not stall")
	}
	deadline, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, store.Flush(deadline), context.DeadlineExceeded)
	cancel()
	close(objects.Release)
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())

	emptyStore := mustStore(t, "s3://table-test/missing-list", WithBucket(bucket))
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err := emptyStore.Open(ctx, "items", nil)
	assert.Error(t, err)
	server.DisableErrorSimulation()

	assert.NoError(t, store.Close(ctx))
}

func TestCloseCheckpoint(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/close-checkpoint", WithBucket(bucket), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	for _, id := range []string{"one", "two"} {
		items := mustOpen(ctx, t, store, id, testSchema())
		_, receipt := writeValues(t, items, ctx, "", nil)
		require.NoError(t, receipt.Wait())
	}
	// Fail the first checkpoint, then cancel the second, in either table order.
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	objects := &storetest.FailingFinalization{Objects: store.storage, Cancel: cancel}
	store.storage = objects
	err := store.Close(request)
	store.storage = objects.Objects
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, storeClosing, store.state.Load())
	require.NoError(t, store.Close(ctx))
}

func benchmarkSize(b *testing.B, name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	require.NoError(b, err, name)
	require.Positive(b, n, name)
	return n
}

// BenchmarkReplication uses the mock bucket unless TABLE_BENCH_S3 is set.
// Live runs leave objects under a fresh prefix. Use -benchtime=1x.
func BenchmarkReplication(b *testing.B) {
	rows := benchmarkSize(b, "TABLE_BENCH_ROWS", 1024)
	writers := benchmarkSize(b, "TABLE_BENCH_WRITERS", 2)
	require.LessOrEqual(b, writers, rows)
	options := []Option{WithRefreshInterval(time.Hour)}
	location := os.Getenv("TABLE_BENCH_S3")
	if location == "" {
		server, bucket := testBucket(b)
		server.SetRequestLogging(false)
		options = append(options, WithBucket(bucket))
		location = "s3://table-test"
	}
	id, err := identity.New()
	require.NoError(b, err)
	location = strings.TrimRight(location, "/") + "/replication-" + id
	b.Logf("replication-%s (%d rows, %d writers)", id, rows, writers)

	metrics := replication{phases: make(map[string]phaseTotals)}
	for b.Loop() {
		metrics.run(b, location, options, rows, writers)
		b.StartTimer()
	}
	for name, t := range metrics.phases {
		b.ReportMetric(float64(t.elapsed)/float64(b.N)/1e6, name+"-ms/op")
		b.ReportMetric(float64(t.requests)/float64(b.N), name+"-calls/op")
		b.ReportMetric(float64(t.read)/float64(b.N), name+"-read-B/op")
		b.ReportMetric(float64(t.written)/float64(b.N), name+"-write-B/op")
	}
}

type phaseTotals struct {
	elapsed                 time.Duration
	requests, read, written int64
}

type replication struct {
	calls  storetest.Calls
	phases map[string]phaseTotals
}

func (r *replication) measure(name string, run func()) {
	calls := &r.calls
	calls.Requests.Store(0)
	calls.Read.Store(0)
	calls.Written.Store(0)
	start := time.Now()
	run()
	elapsed := time.Since(start)
	t := r.phases[name]
	t.elapsed += elapsed
	t.requests += calls.Requests.Load()
	t.read += calls.Read.Load()
	t.written += calls.Written.Load()
	r.phases[name] = t
}

func (r *replication) run(b *testing.B, location string, options []Option, rows, writers int) {
	ctx := b.Context()
	b.StopTimer()
	tableID, err := identity.New()
	require.NoError(b, err)
	stores := make([]*Store, writers+1)
	tables := make([]*Table, writers)
	for i := range stores {
		store, err := New(location, options...)
		require.NoError(b, err)
		defer func() { assert.NoError(b, store.Close(ctx)) }()
		stores[i] = store
		store.storage = r.calls.Count(store.storage)
		if i < writers {
			tables[i], err = store.Open(ctx, tableID, Schema{"i": realType})
			require.NoError(b, err)
		}
	}
	b.StartTimer()
	r.measure("publish", func() { publishRows(b, tables, rows) })
	r.verify(b, tables, rows, stores[writers])
}

func publishRows(b *testing.B, tables []*Table, rows int) {
	ctx := b.Context()
	writers := len(tables)
	var group sync.WaitGroup
	errs := make([]error, writers)
	for i, table := range tables {
		group.Go(func() {
			for n := i; n < rows; n += writers {
				_, receipt := table.Insert(ctx, func(r *Row) error { return r.Set("i", n) })
				errs[i] = receipt.err
				if errs[i] == nil && (n/writers+1)%2048 == 0 {
					errs[i] = table.store.Flush(ctx)
				}
				if errs[i] != nil {
					return
				}
			}
			errs[i] = table.store.Flush(ctx)
		})
	}
	group.Wait()
	for _, err := range errs {
		require.NoError(b, err)
	}
}

func (r *replication) verify(b *testing.B, tables []*Table, rows int, cold *Store) {
	ctx := b.Context()
	var err error
	r.measure("converge", func() {
		for _, table := range tables {
			require.NoError(b, table.Refresh(ctx))
			require.Equal(b, rows, table.Stats().Rows)
		}
	})
	r.measure("idle", func() { require.NoError(b, tables[0].Refresh(ctx)) })
	r.measure("checkpoint", func() {
		require.NoError(b, tables[0].runActive(ctx, tables[0].compact))
	})
	var reader *Table
	r.measure("cold", func() {
		reader, err = cold.Open(ctx, tables[0].ID(), nil)
		require.NoError(b, err)
		require.Equal(b, rows, reader.Stats().Rows)
	})
	var id string
	for row, err := range reader.Each(ctx) {
		require.NoError(b, err)
		id = row.ID()
		break
	}
	_, receipt := tables[0].Write(ctx, id, func(row *Row) error { return row.Set("i", -1) })
	require.NoError(b, receipt.Wait())
	r.measure("incremental", func() {
		require.NoError(b, tables[0].runActive(ctx, tables[0].compact))
	})
	r.measure("refresh", func() { require.NoError(b, reader.Refresh(ctx)) })
	row, err := reader.Read(ctx, id)
	require.NoError(b, err)
	value, ok := row.Get[int]("i")
	require.True(b, ok)
	require.Equal(b, -1, value)
	b.StopTimer()
}

// BenchmarkCatalog measures the whole lifecycle of a fresh table. Each round
// reopens a checkpoint and changes one 8-byte score per thousand rows by default.
func BenchmarkCatalog(b *testing.B) {
	n := benchmarkSize(b, "TABLE_BENCH_ROWS", 1000)
	changed := benchmarkSize(b, "TABLE_BENCH_CHANGES", max(1, n/1000))
	require.LessOrEqual(b, changed, n)
	ctx := b.Context()
	totals := make(map[string]float64)
	for b.Loop() {
		server := mock.New("table-test", "us-east-1")
		bucket := testBucketAt(server.URL())
		server.SetRequestLogging(false)
		calls := new(storetest.Calls)
		open := func() *Store {
			s := mustStore(b, "s3://table-test/catalog", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			s.storage = calls.Count(s.storage)
			return s
		}
		writer := open()
		items := mustOpen(ctx, b, writer, "items", Schema{scoreField: realType, nameField: textType})
		calls.Written.Store(0)
		start := time.Now()
		ids := seedCatalog(b, items, n, changed)
		totals["ingest-ms"] += float64(time.Since(start)) / 1e6
		totals["segment-B/row"] += float64(calls.Written.Load()) / float64(n)
		start = time.Now()
		require.NoError(b, writer.Close(ctx))
		totals["checkpoint-ms"] += float64(time.Since(start)) / 1e6
		require.True(b, server.ObjectExists(items.key("checkpoint.bin")))
		require.Empty(b, server.ListObjects(items.key("segments")+"/"))
		totals["stored-B/row"] += float64(storedBytes(server)) / float64(n)

		reader := open()
		t := coldCatalog(b, reader, n, calls, totals)
		measureSparse(b, t, ids, calls, totals)
		require.NoError(b, reader.Close(ctx))
		verifyCatalog(b, open(), ids)
		server.Close()
	}
	for name, total := range totals {
		b.ReportMetric(total/float64(b.N), name)
	}
	b.ReportMetric(float64(n*b.N)*1000/totals["ingest-ms"], "rows/s")
}

func coldCatalog(b *testing.B, reader *Store, n int, calls *storetest.Calls, totals map[string]float64) *Table {
	ctx := b.Context()
	calls.Read.Store(0)
	before := liveHeap()
	start := time.Now()
	t := mustOpen(ctx, b, reader, "items", nil)
	totals["cold-ms"] += float64(time.Since(start)) / 1e6
	totals["cold-B"] += float64(calls.Read.Load())
	totals["heap-B/row"] += float64(liveHeap()-before) / float64(n)
	require.Equal(b, n, t.Stats().Rows)
	return t
}

func verifyCatalog(b *testing.B, check *Store, ids []string) {
	ctx := b.Context()
	reopened := mustOpen(ctx, b, check, "items", nil)
	for _, id := range ids {
		row, err := reopened.Read(ctx, id)
		require.NoError(b, err)
		v, ok := row.Get[int](scoreField)
		require.True(b, ok && v == -1)
	}
	require.NoError(b, check.Close(ctx))
}

func measureSparse(b *testing.B, t *Table, ids []string, calls *storetest.Calls, totals map[string]float64) {
	ctx := b.Context()
	calls.Written.Store(0)
	for i, id := range ids {
		_, r := t.Write(ctx, id, func(row *Row) error { return row.Set(scoreField, -1) })
		require.NoError(b, r.err)
		if (i+1)%2048 == 0 {
			require.NoError(b, t.store.Flush(ctx))
		}
	}
	require.NoError(b, t.store.Flush(ctx))
	upload := calls.Written.Swap(0)
	calls.Read.Store(0)
	start := time.Now()
	require.NoError(b, t.runActive(ctx, t.compact))
	totals["sparse-ms"] += float64(time.Since(start)) / 1e6
	totals["sparse-upload-B"] += float64(upload)
	totals["sparse-rewrite-B"] += float64(calls.Written.Load())
	totals["sparse-read-B"] += float64(calls.Read.Load())
	totals["write-amp"] += float64(upload+calls.Written.Load()) / float64(8*len(ids))
}

func seedCatalog(b *testing.B, items *Table, n, changed int) []string {
	ids := make([]string, 0, changed)
	ctx := b.Context()
	for i := range n {
		r, receipt := items.Insert(ctx, func(r *Row) error {
			if err := r.Set(nameField, "item-"+strconv.Itoa(i)); err != nil {
				return err
			}
			return r.Set(scoreField, i)
		})
		if receipt.err != nil {
			b.Fatal(receipt.err)
		}
		if i%(n/changed) == 0 && len(ids) < changed {
			ids = append(ids, r.ID())
		}
		if (i+1)%1024 == 0 {
			require.NoError(b, items.store.Flush(ctx))
		}
	}
	require.NoError(b, items.store.Flush(ctx))
	return ids
}

func storedBytes(s *mock.Server) int64 {
	var total int64
	for _, key := range s.ListObjects("") {
		obj, _ := s.GetObject(key)
		total += int64(len(obj.Content))
	}
	return total
}

func liveHeap() int64 {
	// The first collection moves pooled buffers to the victim cache.
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

const (
	crashExit     = 77
	simulationURI = "s3://table-test/simulation"
)

func TestSimulation(t *testing.T) {
	if dir := os.Getenv("TABLE_SIM_DIR"); dir != "" {
		runSimulationRound(t, dir)
		return
	}
	seed := time.Now().UnixNano()
	if value := os.Getenv("TABLE_SIM_SEED"); value != "" {
		var err error
		seed, err = strconv.ParseInt(value, 10, 64)
		require.NoError(t, err)
	}
	t.Logf("TABLE_SIM_SEED=%d", seed)
	rng := rand.New(rand.NewSource(seed))
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	dir := t.TempDir()
	open := func(root string) (*Store, *Table) {
		t.Helper()
		store := mustStore(t, simulationURI, WithBucket(bucket), WithWAL(root))
		return store, mustOpen(ctx, t, store, "items", testSchema())
	}
	store, items := open("")
	var ids []string
	model := make(map[string]int64)

	// The high bits identify the row, so swapping two rows is also detectable.
	for i := range 16 {
		initial := int64(i) << 48
		row, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: initial})
		ids = append(ids, row.ID())
		model[row.ID()] = initial
	}
	require.NoError(t, store.Close(ctx))

	// Six rounds of eight bits fit exactly in the numeric field.
	for round := range 6 {
		plan := waltest.Plan(rng, round, ids, model)
		t.Logf("round %d: %d blocked, %d uploaded, checkpoint/prune=%t", round, len(plan.Blocked), len(plan.Uploaded), plan.Compact)
		crashRound(ctx, t, dir, server.URL(), plan)
		remote := plan.Advance()
		store, items = open("")
		checkScores(ctx, t, items, remote)
		require.NoError(t, store.Close(ctx))
	}

	// Recover the final WAL, drain it, then verify without access to it.
	for _, root := range []string{dir, ""} {
		store, items = open(root)
		checkScores(ctx, t, items, model)
		require.NoError(t, store.Close(ctx))
	}
}

func crashRound(ctx context.Context, t *testing.T, dir, url string, plan waltest.Round) {
	t.Helper()
	input, err := json.Marshal(plan)
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSimulation$")
	cmd.Env = append(os.Environ(), "TABLE_SIM_DIR="+dir, "TABLE_SIM_URL="+url)
	cmd.Stdin = bytes.NewReader(input)
	output, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.NotNil(t, cmd.ProcessState, "start writer: %v", err)
	require.Equal(t, crashExit, cmd.ProcessState.ExitCode(), "%v\n%s", err, output)
	require.NotContains(t, string(output), "DATA RACE")
}

func runSimulationRound(t *testing.T, dir string) {
	var plan waltest.Round
	require.NoError(t, json.NewDecoder(os.Stdin).Decode(&plan))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	bucket := testBucketAt(os.Getenv("TABLE_SIM_URL"))
	store := mustStore(t, simulationURI, WithBucket(bucket), WithWAL(dir), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	items := mustOpen(ctx, t, store, "items", nil)
	checkScores(ctx, t, items, plan.Before)
	require.NoError(t, store.Flush(ctx))

	faults := &storetest.SimulationStorage{Objects: store.storage, Started: make(chan struct{})}
	store.storage = faults
	pending := writeScores(ctx, t, items, plan.Blocked)
	select {
	case <-faults.Started:
	case <-ctx.Done():
		t.Fatal("first upload never started")
	}
	for _, r := range writeScores(ctx, t, items, plan.Uploaded) {
		require.NoError(t, r.Wait())
	}
	require.GreaterOrEqual(t, faults.Attempts.Load(), int32(3))
	if plan.Compact {
		require.NoError(t, items.writeCheckpoint(ctx))
		require.NoError(t, items.prune(ctx))
		require.NoError(t, items.Refresh(ctx))
	}
	require.Equal(t, len(pending), items.Stats().PendingWrites)
	for _, r := range pending {
		select {
		case <-r.done:
			t.Fatal("acknowledged an offline upload")
		default:
		}
	}
	os.Exit(crashExit) // All local writes returned. Skip Close and every deferred cleanup.
}

func writeScores(ctx context.Context, t *testing.T, items *Table, edits []waltest.Edit) []Receipt {
	t.Helper()
	receipts := make([]Receipt, len(edits))
	var wg sync.WaitGroup
	for i, a := range edits {
		wg.Go(func() {
			_, receipts[i] = items.Write(ctx, a.ID, func(row *Row) error {
				score, ok := row.Get[int64](scoreField)
				if !ok || score&a.Delta != 0 {
					return fmt.Errorf("unexpected score %d for %v", score, a)
				}
				return row.Set(scoreField, score+a.Delta)
			})
		})
	}
	wg.Wait()
	for _, r := range receipts {
		require.NoError(t, r.err)
	}
	require.NoError(t, items.call(ctx, items.flushQueued))
	return receipts
}

func TestWALDestination(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	dir := t.TempDir()
	opts := []Option{WithBucket(bucket), WithWAL(dir), WithFlushInterval(time.Hour)}
	const location = "s3://table-test/recovery"
	writer := mustStore(t, location, opts...)
	items := mustOpen(ctx, t, writer, "items", testSchema())
	row, _ := writeValues(t, items, ctx, "", map[string]any{nameField: strings.Repeat("x", 512)})

	// Simulate a restart with a durable local write but no upload.
	writer.cancelRefresh()
	require.NoError(t, writer.stopUploads())
	_, other := testBucket(t)
	peer := mustStore(t, location, WithBucket(other), WithWAL(dir))
	assert.Zero(t, mustOpen(ctx, t, peer, "items", testSchema()).Stats().Rows)
	require.NoError(t, peer.Close(ctx))
	for _, limit := range []Option{WithMaxBatchBytes(256), WithMaxObjectBytes(256)} {
		small := mustStore(t, location, append(opts, limit)...)
		_, err := small.Open(ctx, "items", nil)
		require.ErrorIs(t, err, ErrTooLarge)
		require.NoError(t, small.Close(ctx))
	}
	restored := mustStore(t, location, WithBucket(testBucketAt(server.URL())), WithWAL(dir))
	recovered := mustOpen(ctx, t, restored, "items", nil)
	mustRead(ctx, t, historical(t, recovered, pin(t, recovered)), row.ID())
	require.NoError(t, restored.Close(ctx))
}
