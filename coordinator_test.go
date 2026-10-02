package table

import (
	"context"
	"fmt"
	"io/fs"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/table/internal/upload"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type discardedUploads struct{ objectStore }

func (discardedUploads) Write(context.Context, string, []byte) error { return nil }

func BenchmarkUpload(b *testing.B) {
	options, err := (Options{}).withDefaults()
	require.NoError(b, err)
	ctx, cancel := context.WithCancel(context.Background())
	store := &Store{ctx: ctx, options: options, storage: discardedUploads{}, uploads: upload.New(ctx, 1)}
	table := &Table{store: store, known: make(map[string]struct{})}
	table.coordinator.start(table)
	defer func() {
		assert.NoError(b, store.uploads.Stop())
		table.timer.Stop()
		cancel()
		assert.ErrorIs(b, table.storageLoop.Wait(), context.Canceled)
	}()
	data := []byte("encoded batch")
	b.ReportAllocs()
	for b.Loop() {
		receipt := newReceipt()
		batch := &batch{key: "segments/batch.bin", data: data, items: []queued{{receipt: receipt}}}
		require.NoError(b, table.call(ctx, func() error {
			if err := store.reservePending(1, 0); err != nil {
				return err
			}
			table.pending++
			table.batches = append(table.batches, batch)
			table.submit(batch)
			return nil
		}))
		require.NoError(b, receipt.Wait(ctx))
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
	store, err := New(bucket, "coordinator-work", Options{RefreshInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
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

	row, receipt, err := table.Write(ctx, "", func(row *Row) error { return row.Set("name", "admitted") })
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, store.Sync(ctx))
	_, found, err := table.Read(ctx, row.ID())
	require.NoError(t, err)
	assert.True(t, found)
	cancelRefresh()
	assert.ErrorIs(t, <-refreshed, context.Canceled)
	store.storage = original
	require.NoError(t, store.Close(ctx))
}

func TestCoordinatorCancel(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := New(bucket, "coordinator-cancel", Options{RefreshInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, _, err := table.Write(ctx, "", func(*Row) error {
			close(entered)
			<-release
			return nil
		})
		first <- err
	}()
	<-entered
	request, cancelRequest := context.WithCancel(ctx)
	second := make(chan error, 1)
	called := make(chan struct{}, 1)
	go func() {
		_, _, err := table.Write(request, "", func(*Row) error {
			called <- struct{}{}
			return nil
		})
		second <- err
	}()
	// The second writer may be waiting for the view or coordinator lock.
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

func TestCoordinatorOps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	table := &Table{store: &Store{ctx: ctx}}
	table.coordinator.start(table)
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
	require.NoError(t, table.call(ctx, func() error { assert.Equal(t, 160, count); return nil }))
	assert.PanicsWithValue(t, "callback", func() {
		_ = table.call(ctx, func() error { panic("callback") })
	})
	require.NoError(t, table.call(ctx, func() error { return nil }))
	cancel()
	assert.ErrorIs(t, table.storageLoop.Wait(), context.Canceled)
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
	first.finish()
	table := &Table{store: &Store{ctx: context.Background()}}
	table.coordinator = coordinator{table: table, timer: time.NewTimer(time.Hour), pending: 2, batches: []*batch{
		{running: true, items: []queued{{receipt: first}, {receipt: last}}},
	}}
	defer table.timer.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, table.sync(ctx), context.DeadlineExceeded)
	last.finish()
	assert.NoError(t, table.sync(context.Background()))
}

// Completed receipts isolate snapshot and wait overhead from storage latency.
func BenchmarkSyncSnapshot(b *testing.B) {
	for _, count := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("writes-%d", count), func(b *testing.B) {
			items := make([]queued, count)
			for i := range items {
				items[i].receipt = newReceipt()
				items[i].receipt.finish()
			}
			table := &Table{store: &Store{ctx: context.Background()}}
			table.coordinator = coordinator{table: table, timer: time.NewTimer(time.Hour), pending: count, batches: []*batch{
				{running: true, items: items},
			}}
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
			store, err := New(bucket, "sync-snapshot", Options{FlushInterval: time.Hour, RefreshInterval: time.Hour})
			require.NoError(t, err)
			table, err := store.Create(ctx, "items", testSchema())
			require.NoError(t, err)
			firstKey, secondKey := table.key("segments/1.bin"), table.key("segments/2.bin")
			blocked := &blockedBatches{objectStore: store.storage, started: make(chan string, 2), release: map[string]chan struct{}{
				firstKey: make(chan struct{}), secondKey: make(chan struct{}),
			}}
			store.storage = blocked
			var id int
			store.newSegmentID = func() (string, error) { id++; return fmt.Sprint(id), nil }
			_, first, err := table.Write(ctx, "", func(*Row) error { return nil })
			require.NoError(t, err)
			synced := make(chan error, 1)
			go func() { synced <- store.Sync(ctx) }()
			select {
			case key := <-blocked.started:
				require.Equal(t, firstKey, key)
			case <-ctx.Done():
				t.Fatal("first batch did not start")
			}
			_, second, err := table.Write(ctx, "", func(*Row) error { return nil })
			require.NoError(t, err)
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
				require.NoError(t, first.Wait(ctx))
				select {
				case <-second.done:
					t.Fatal("later batch completed before release")
				default:
				}
				close(blocked.release[secondKey])
			case "out-of-order":
				close(blocked.release[secondKey])
				require.NoError(t, second.Wait(ctx))
				select {
				case err := <-synced:
					t.Fatalf("Sync missed the earlier batch: %v", err)
				default:
				}
				close(blocked.release[firstKey])
				require.NoError(t, <-synced)
			}
			require.NoError(t, store.Close(ctx))
		})
	}
}
