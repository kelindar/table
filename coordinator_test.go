package table

import (
	"context"
	"fmt"
	"io/fs"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
	assert.False(t, table.post(func() { t.Fatal("operation after shutdown") }))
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
