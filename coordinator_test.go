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
	"testing/synctest"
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
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		opts, err := (options{FlushInterval: time.Hour}).defaults()
		require.NoError(t, err)
		storage := &failingUploads{objectStore: discardedUploads{}}
		store := &Store{ctx: ctx, actor: "uploader", prefix: "fairness", options: opts, storage: storage, uploads: upload.New(maxUploads, uploadBacklog)}
		defer store.uploads.Stop()
		flush := func(id string) Receipt {
			t.Helper()
			table := &Table{store: store, id: id, fields: mustFields(testSchema()), records: make(map[string]recordState), known: make(map[string]uint64)}
			table.start()
			store.opened = append(store.opened, table)
			_, receipt := table.Insert(ctx, func(*Row) error { return nil })
			require.NoError(t, receipt.err)
			require.NoError(t, table.call(ctx, table.flushQueued))
			return receipt
		}

		for i := range maxUploads {
			flush(fmt.Sprintf("failed-%d", i))
		}
		synctest.Wait()
		for _, table := range store.opened {
			assert.ErrorContains(t, table.Stats().LastError, "upload unavailable")
		}

		// No retry timer can advance until we block. A healthy upload
		// must finish even while every failed batch is backing off.
		receipt := flush("healthy")
		synctest.Wait()
		select {
		case <-receipt.done:
		default:
			t.Error("healthy upload stalled behind retries")
		}
		storage.recovered.Store(true)
		require.NoError(t, store.Sync(ctx))
	})
}

func BenchmarkUpload(b *testing.B) {
	options, err := (options{}).defaults()
	require.NoError(b, err)
	ctx, cancel := context.WithCancel(context.Background())
	store := &Store{ctx: ctx, options: options, storage: discardedUploads{}, uploads: upload.New(1, 1)}
	table := &Table{store: store, known: make(map[string]uint64)}
	table.start()
	defer func() {
		store.uploads.Stop()
		table.stopFlush()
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
	cancelRequest()
	select {
	case err := <-second:
		assert.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Error("canceled writer waited for the active callback")
	}
	close(release)
	require.NoError(t, <-first)
	assert.Empty(t, called)
	require.NoError(t, store.Close(ctx))
	store.mu.Lock()
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)
	store.mu.Unlock()
}

func TestStorageGate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	table := &Table{store: &Store{ctx: ctx}}
	table.start()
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
				table.post(func() error { count++; return nil })
			}
		})
	}
	posted.Wait()
	table.post(func() error { panic("background operation") })
	assert.ErrorContains(t, table.Stats().LastError, "background operation")
	require.NoError(t, table.call(ctx, func() error { assert.Equal(t, 160, count); return nil }))
	assert.PanicsWithValue(t, "callback", func() {
		_ = table.call(ctx, func() error { panic("callback") })
	})
	require.NoError(t, table.call(ctx, func() error { return nil }))
	cancel()
	assert.ErrorIs(t, table.run(context.Background(), func(context.Context) error { t.Fatal("storage after shutdown"); return nil }), context.Canceled)
	assert.ErrorIs(t, table.call(context.Background(), func() error { t.Fatal("command after shutdown"); return nil }), ErrClosed)
	table.post(func() error { t.Fatal("operation after shutdown"); return nil })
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
	for _, name := range []string{"queued", "replayed"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first := newReceipt()
				close(first.done)
				pending := &batch{running: true, items: []queued{{done: first.done}, {}}}
				last := &pending.items[1]
				// Replayed rows have no original receipt. Sync must still wait.
				if name == "queued" {
					last.done = newReceipt().done
				}
				store := &Store{ctx: t.Context()}
				store.opened = []*Table{{store: store, commandMu: make(gate, 1), pending: 2, batches: []*batch{pending}}}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				assert.ErrorIs(t, store.Sync(ctx), context.DeadlineExceeded)
				require.NotNil(t, last.done)
				close(last.done)
				assert.NoError(t, store.Sync(t.Context()))
			})
		})
	}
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
			table := &Table{store: &Store{ctx: context.Background()}, commandMu: make(gate, 1), pending: count,
				batches: []*batch{{running: true, items: items}},
			}
			table.store.opened = []*Table{table}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := syncTables(ctx, table.store.opened); err != nil {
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

func BenchmarkStoreSync(b *testing.B) {
	for _, count := range []int{1, 16, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			s := &Store{ctx: context.Background()}
			for range count {
				done := make(chan struct{})
				close(done)
				table := &Table{store: s, commandMu: make(gate, 1), pending: 1,
					batches: []*batch{{running: true, items: []queued{{done: done}}}},
				}
				s.opened = append(s.opened, table)

			}
			b.ReportAllocs()
			for b.Loop() {
				if err := s.Sync(b.Context()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSyncTables(t *testing.T) {
	const segmentID = "shared-segment"
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, err := New("s3://table-test/sync-tables", WithBucket(bucket), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	release := make(chan struct{})
	defer func() { close(release); assert.NoError(t, store.Close(context.Background())) }()
	store.newSegmentID = func() (string, error) { return segmentID, nil }
	blocked := &blockedBatches{objectStore: store.storage, started: make(chan string, 2), release: make(map[string]chan struct{})}
	for _, id := range []string{"orders", "customers"} {
		table, err := store.Open(ctx, id, testSchema())
		require.NoError(t, err)
		blocked.release[table.key("segments/"+segmentID+".bin")] = release
		_, receipt := table.Insert(ctx, func(*Row) error { return nil })
		require.NoError(t, receipt.err)
	}
	store.storage = blocked
	wait, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() { result <- store.Sync(wait) }()
	// Both uploads must start before either can finish.
	for range 2 {
		select {
		case key := <-blocked.started:
			require.Contains(t, blocked.release, key)
		case <-ctx.Done():
			t.Fatal("Sync did not schedule both tables")
		}
	}
	// An admitted Sync must not hold the store lock while uploads block.
	open, cancelOpen := context.WithTimeout(ctx, time.Second)
	defer cancelOpen()
	_, err = store.Open(open, "invoices", testSchema())
	require.NoError(t, err)
	select {
	case err := <-result:
		t.Fatalf("Sync returned before the uploads completed: %v", err)
	default:
	}
	stop()
	require.ErrorIs(t, <-result, context.Canceled)
}

func TestFlushReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		table := &Table{store: &Store{ctx: t.Context()}}
		table.start()
		assert.Nil(t, table.timer)
		table.commandMu.Lock()
		table.schedule(time.Second)
		// The expired callback is waiting for commandMu. A manual flush
		// consumes that deadline and another write starts a fresh interval.
		time.Sleep(time.Second)
		synctest.Wait()
		err := table.flushQueued()
		table.schedule(time.Minute)
		table.commandMu.Unlock()

		synctest.Wait()
		require.NoError(t, err)
		table.commandMu.Lock()
		assert.Equal(t, time.Minute, time.Until(table.flushAt))
		table.commandMu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		table.commandMu.Lock()
		assert.True(t, table.flushAt.IsZero())
		table.commandMu.Unlock()
	})
}

func TestCancelQueued(t *testing.T) {
	for _, dir := range []string{"", "wal"} {
		t.Run(dir, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				table := &Table{store: &Store{options: options{WALDir: dir}}, records: map[string]recordState{}}
				table.start()
				table.commandMu.Lock()
				ctx, cancel := context.WithCancel(t.Context())
				result := make(chan error, 1)
				go func() {
					_, r := table.Insert(ctx, func(*Row) error {
						t.Error("canceled callback ran")
						return nil
					})
					result <- r.err
				}()
				synctest.Wait()
				cancel()
				synctest.Wait()
				select {
				case err := <-result:
					assert.ErrorIs(t, err, context.Canceled)
				default:
					t.Error("canceled writer still waiting for command lock")
				}
				table.commandMu.Unlock()
				synctest.Wait()
				assert.Zero(t, table.waiting.Load())
			})
		})
	}
}
