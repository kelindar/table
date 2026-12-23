package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/table/internal/upload"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type discardedUploads struct{ objectStore }

func (discardedUploads) Write(context.Context, string, []byte) error { return nil }

type failingUploads struct {
	objectStore
	started   chan string
	recovered atomic.Bool
}

func (s *failingUploads) Write(ctx context.Context, key string, data []byte) error {
	if strings.Contains(key, "/tables/failed-") && !s.recovered.Load() {
		select {
		case s.started <- key:
		default:
		}
		return errors.New("upload unavailable")
	}
	return s.objectStore.Write(ctx, key, data)
}

func TestUploadFairness(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/upload-fairness", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	failed := make([]*Table, maxUploads)
	for i := range failed {
		failed[i], err = store.Open(ctx, fmt.Sprintf("failed-%d", i), testSchema())
		require.NoError(t, err)
	}
	healthy, err := store.Open(ctx, "healthy", testSchema())
	require.NoError(t, err)
	storage := &failingUploads{objectStore: store.storage, started: make(chan string, maxUploads)}
	store.storage = storage
	t.Cleanup(func() {
		storage.recovered.Store(true)
		assert.NoError(t, store.Close(context.Background()))
	})
	for _, table := range failed {
		_, receipt := table.Insert(ctx, func(*Row) error { return nil })
		require.NoError(t, receipt.err)
		require.NoError(t, table.call(ctx, table.flushQueued))
	}
	started := make(map[string]bool)
	for len(started) < maxUploads {
		select {
		case key := <-storage.started:
			started[key] = true
		case <-ctx.Done():
			t.Fatal("failed uploads did not start")
		}
	}
	require.Eventually(t, func() bool { return failed[0].Stats().LastError != nil }, time.Second, time.Millisecond)
	assert.ErrorContains(t, failed[0].Stats().LastError, "upload unavailable")
	_, receipt := healthy.Insert(ctx, func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	require.NoError(t, healthy.call(ctx, healthy.flushQueued))
	wait, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	assert.NoError(t, receipt.wait(wait), "healthy upload must progress while other batches back off")
}

func BenchmarkUpload(b *testing.B) {
	options, err := (options{}).defaults()
	require.NoError(b, err)
	ctx, cancel := context.WithCancel(context.Background())
	store := &Store{ctx: ctx, options: options, storage: discardedUploads{}, uploads: upload.New(ctx, 1)}
	table := &Table{store: store, known: make(map[string]struct{})}
	table.start()
	defer func() {
		assert.NoError(b, store.uploads.Stop())
		table.timer.Stop()
		cancel()
	}()
	data := []byte("encoded batch")
	b.ReportAllocs()
	for b.Loop() {
		receipt := newReceipt()
		batch := &batch{key: "segments/batch.bin", data: data, items: []queued{{done: receipt.done}}}
		require.NoError(b, table.call(ctx, func() error {
			if err := store.reservePending(1, 0); err != nil {
				return err
			}
			table.pending++
			table.batches = append(table.batches, batch)
			table.submit(batch)
			return nil
		}))
		require.NoError(b, receipt.Wait())
	}
}

type blockedList struct {
	objectStore
	entered chan struct{}
	release chan struct{}
}

func (s *blockedList) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	close(s.entered)
	select {
	case <-s.release:
		return s.objectStore.List(ctx, key)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestCoordinatorWork(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/coordinator-work", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	original := store.storage
	blocked := &blockedList{objectStore: original, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = blocked
	refreshCtx, cancelRefresh := context.WithCancel(ctx)
	refreshed := make(chan error, 1)
	go func() { refreshed <- table.Refresh(refreshCtx) }()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("refresh did not start")
	}

	row, receipt := table.Write(ctx, "", func(row *Row) error { return row.Set("name", "admitted") })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Sync(ctx))
	_, err = table.Read(ctx, row.ID())
	require.NoError(t, err)
	cancelRefresh()
	assert.ErrorIs(t, <-refreshed, context.Canceled)
	store.storage = original
	require.NoError(t, store.Close(ctx))
}

func TestCoordinatorCancel(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/coordinator-cancel", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, receipt := table.Write(ctx, "", func(*Row) error {
			close(entered)
			<-release
			return nil
		})
		first <- receipt.err
	}()
	<-entered
	request, cancelRequest := context.WithCancel(ctx)
	second := make(chan error, 1)
	called := make(chan struct{}, 1)
	go func() {
		_, receipt := table.Write(request, "", func(*Row) error {
			called <- struct{}{}
			return nil
		})
		second <- receipt.err
	}()
	// The second writer may be waiting for the view or command lock.
	cancelRequest()
	close(release)
	require.NoError(t, <-first)
	assert.ErrorIs(t, <-second, context.Canceled)
	assert.Empty(t, called)
	require.NoError(t, store.Close(ctx))
	store.budgetMu.Lock()
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	store.budgetMu.Unlock()
}

func TestStorageGate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	table := &Table{store: &Store{ctx: ctx}}
	table.start()
	defer table.timer.Stop()
	entered, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- table.run(ctx, func(ctx context.Context) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	<-entered
	request, stop := context.WithCancel(ctx)
	second := make(chan error, 1)
	go func() {
		second <- table.run(request, func(context.Context) error {
			t.Error("canceled operation acquired the storage gate")
			return nil
		})
	}()
	stop()
	select {
	case err := <-second:
		assert.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("canceled operation waited for the active storage operation")
	}
	close(release)
	assert.NoError(t, <-first)
}

func TestCoordinatorOps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	table := &Table{store: &Store{ctx: ctx}}
	table.start()
	var posted sync.WaitGroup
	var count int
	for range 8 {
		posted.Go(func() {
			for range 20 {
				table.post(func() { count++ })
			}
		})
	}
	posted.Wait()
	table.post(func() { panic("background operation") })
	assert.ErrorContains(t, table.Stats().LastError, "background operation")
	require.NoError(t, table.call(ctx, func() error { assert.Equal(t, 160, count); return nil }))
	assert.PanicsWithValue(t, "callback", func() {
		_ = table.call(ctx, func() error { panic("callback") })
	})
	require.NoError(t, table.call(ctx, func() error { return nil }))
	cancel()
	assert.ErrorIs(t, table.run(context.Background(), func(context.Context) error { t.Fatal("storage after shutdown"); return nil }), context.Canceled)
	assert.ErrorIs(t, table.call(context.Background(), func() error { t.Fatal("command after shutdown"); return nil }), ErrClosed)
	table.post(func() { t.Fatal("operation after shutdown") })
}

type blockedBatches struct {
	objectStore
	started chan string
	release map[string]chan struct{}
}

func (s *blockedBatches) Write(ctx context.Context, key string, data []byte) error {
	s.started <- key
	select {
	case <-s.release[key]:
		return s.objectStore.Write(ctx, key, data)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestSyncBatch(t *testing.T) {
	first, last := newReceipt(), newReceipt()
	close(first.done)
	table := &Table{store: &Store{ctx: context.Background()}, timer: time.NewTimer(time.Hour), pending: 2,
		batches: []*batch{{running: true, items: []queued{{done: first.done}, {done: last.done}}}},
	}
	defer table.timer.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, table.sync(ctx), context.DeadlineExceeded)
	close(last.done)
	assert.NoError(t, table.sync(context.Background()))

	// Replayed rows have no original receipt. Sync must still wait for the batch.
	replayed := &table.batches[0].items[1]
	replayed.done = nil
	ctx, cancelReplay := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelReplay()
	assert.ErrorIs(t, table.sync(ctx), context.DeadlineExceeded)
	require.NotNil(t, replayed.done)
	close(replayed.done)
	assert.NoError(t, table.sync(t.Context()))
}

// Completed receipts isolate snapshot and wait overhead from storage latency.
func BenchmarkSyncSnapshot(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("writes-%d", count), func(b *testing.B) {
			items := make([]queued, count)
			for i := range items {
				items[i].done = newReceipt().done
				close(items[i].done)
			}
			table := &Table{store: &Store{ctx: context.Background()}, timer: time.NewTimer(time.Hour), pending: count,
				batches: []*batch{{running: true, items: items}},
			}
			defer table.timer.Stop()
			b.ReportAllocs()
			for b.Loop() {
				if err := table.sync(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSyncSnapshot(t *testing.T) {
	for _, order := range []string{"snapshot", "out-of-order"} {
		t.Run(order, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			store, err := New("s3://table-test/sync-snapshot", WithBucket(bucket), WithWAL(t.TempDir()),
				WithPending(0, 512), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			require.NoError(t, err)
			table, err := store.Open(ctx, "items", testSchema())
			require.NoError(t, err)
			firstKey, secondKey := table.key("segments/1.bin"), table.key("segments/2.bin")
			ready := make(chan struct{})
			close(ready)
			blocked := &blockedBatches{objectStore: store.storage, started: make(chan string, 2), release: map[string]chan struct{}{
				firstKey: make(chan struct{}), secondKey: make(chan struct{}), table.key("segments/3.bin"): ready,
			}}
			store.storage = blocked
			var id int
			store.newSegmentID = func() (string, error) { id++; return fmt.Sprint(id), nil }
			// The WAL has room for two of these writes.
			edit := func(row *Row) error { return row.Set("name", strings.Repeat("x", 120)) }
			_, first := table.Write(ctx, "", edit)
			synced := make(chan error, 1)
			go func() { synced <- store.Sync(ctx) }()
			select {
			case key := <-blocked.started:
				require.Equal(t, firstKey, key)
			case <-ctx.Done():
				t.Fatal("first batch did not start")
			}
			firstBytes := table.wal.Bytes()
			_, second := table.Write(ctx, "", edit)
			totalBytes := table.wal.Bytes()
			require.Greater(t, totalBytes, firstBytes)
			require.NoError(t, table.call(ctx, table.flushQueued))
			select {
			case key := <-blocked.started:
				require.Equal(t, secondKey, key)
			case <-ctx.Done():
				t.Fatal("second batch did not start")
			}
			switch order {
			case "snapshot":
				close(blocked.release[firstKey])
				require.NoError(t, <-synced)
				require.NoError(t, first.Wait())
				assert.Equal(t, totalBytes, table.wal.Bytes(), "small durable prefixes wait for a batched trim")
				_, third := table.Write(ctx, "", edit)
				require.NoError(t, third.err, "a write needing space forces a small trim")
				assert.LessOrEqual(t, table.wal.Bytes(), int64(512))
				select {
				case <-second.done:
					t.Fatal("later batch completed before release")
				default:
				}
				close(blocked.release[secondKey])
			case "out-of-order":
				close(blocked.release[secondKey])
				require.NoError(t, second.Wait())
				assert.Equal(t, totalBytes, table.wal.Bytes(), "a later upload cannot free an earlier gap")
				_, third := table.Write(ctx, "", edit)
				require.ErrorIs(t, third.err, ErrBackpressure)
				select {
				case err := <-synced:
					t.Fatalf("Sync missed the earlier batch: %v", err)
				default:
				}
				close(blocked.release[firstKey])
				require.NoError(t, <-synced)
			}
			require.NoError(t, store.Sync(ctx))
			assert.Zero(t, table.wal.Bytes())
			require.NoError(t, store.Close(ctx))
		})
	}
}

type panicUploads struct {
	objectStore
	recovered atomic.Bool
}

func (s *panicUploads) Write(ctx context.Context, key string, data []byte) error {
	if !s.recovered.Load() {
		panic("broken storage")
	}
	return s.objectStore.Write(ctx, key, data)
}

func TestUploadPanic(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/panic", WithBucket(bucket), WithWAL(t.TempDir()), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	storage := &panicUploads{objectStore: store.storage}
	store.storage = storage
	defer func() { storage.recovered.Store(true); assert.NoError(t, store.Close(ctx)) }()
	row, receipt := writeValues(t, items, ctx, "", map[string]any{"name": "durable"})
	require.NoError(t, items.call(ctx, items.flushQueued))
	require.Eventually(t, func() bool { return items.Stats().LastError != nil }, time.Second, time.Millisecond)
	stats := items.Stats()
	assert.ErrorContains(t, stats.LastError, "broken storage")
	assert.Equal(t, 1, stats.Rows)
	assert.Equal(t, 1, stats.Uploads)
	assert.Equal(t, 1, stats.PendingWrites)
	assert.Positive(t, stats.PendingBytes)
	assert.Equal(t, stats.PendingBytes, stats.WALBytes)
	select {
	case <-receipt.done:
		t.Fatal("acknowledged a failed upload")
	default:
	}
	storage.recovered.Store(true)
	require.NoError(t, receipt.Wait())
	require.NoError(t, items.Delete(ctx, row.ID()).err)
	require.NoError(t, store.Close(ctx))
	assert.Equal(t, Stats{Rows: 1, LastError: stats.LastError}, items.Stats())
}
