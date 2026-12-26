package table

import (
	"context"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A receipt can wake its waiter while the upload callback still holds the
// command lock. Maintenance intentionally skips a busy table.
func hibernateTable(ctx context.Context, t *testing.T, table *Table) {
	t.Helper()
	require.NoError(t, table.commandMu.Acquire(ctx))
	table.lastUsed.Store(-int64(24 * time.Hour))
	table.commandMu.Unlock()
	table.maintain(ctx)
	require.False(t, table.isActive())
}

func TestClosedReads(t *testing.T) {
	for _, sleeping := range []bool{false, true} {
		name := "active"
		if sleeping {
			name = "sleeping"
		}
		t.Run(name, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store := mustStore(t, "s3://table-test/closed-reads", WithBucket(bucket), WithRefreshInterval(time.Hour))
			t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
			table := mustOpen(ctx, t, store, "items", testSchema())
			created, receipt := table.Insert(ctx, func(row *Row) error {
				return row.Set("name", "retained")
			})
			require.NoError(t, receipt.Wait())
			if sleeping {
				hibernateTable(ctx, t, table)
			}

			canceled, cancel := context.WithCancel(ctx)
			cancel()
			assert.ErrorIs(t, store.Close(canceled), context.Canceled)
			for attempt := range 2 {
				row, err := table.Read(ctx, created.ID())
				if sleeping {
					assert.Empty(t, row.ID())
					assert.ErrorIs(t, err, ErrClosed)
				} else {
					require.NoError(t, err)
					value, ok := row.Get[string]("name")
					assert.True(t, ok)
					assert.Equal(t, "retained", value)
				}
				seen := 0
				for row, err := range table.Each(ctx) {
					seen++
					if sleeping {
						assert.Empty(t, row.ID())
						assert.ErrorIs(t, err, ErrClosed)
					} else {
						assert.NoError(t, err)
						assert.Equal(t, created.ID(), row.ID())
					}
				}
				assert.Equal(t, 1, seen)
				if attempt == 0 {
					require.NoError(t, store.Close(ctx))
				}
			}
			value, ok := created.Get[string]("name")
			assert.True(t, ok)
			assert.Equal(t, "retained", value)
			assert.Equal(t, testSchema(), table.Schema())
		})
	}
}

func TestIdleReload(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/idle-reload", WithBucket(bucket), WithRefreshInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "saved"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	table.commandMu.Lock()
	table.lastUsed.Store(-int64(24 * time.Hour))
	table.maintain(ctx)
	table.commandMu.Unlock()
	require.True(t, table.isActive())
	table.maintain(ctx)
	assert.False(t, table.isActive())
	assert.Nil(t, table.records)

	reloaded := mustRead(ctx, t, table, row.ID())
	name, ok := reloaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "saved", name)
	assert.True(t, table.isActive())
	require.NoError(t, store.Close(ctx))
}

func TestIdleClosed(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/idle-closed", WithBucket(bucket), WithRefreshInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	hibernateTable(ctx, t, table)
	require.NoError(t, store.Close(ctx))
	_, err := table.Read(ctx, "row")
	assert.ErrorIs(t, err, ErrClosed)
	_, receipt := table.Write(ctx, "", func(*Row) error { t.Fatal("callback after close"); return nil })
	assert.ErrorIs(t, receipt.err, ErrClosed)
	receipt = table.Delete(ctx, "row")
	assert.ErrorIs(t, receipt.err, ErrClosed)
	assert.ErrorIs(t, table.Refresh(ctx), ErrClosed)
	assert.ErrorIs(t, table.writeCheckpoint(ctx), ErrClosed)
	assert.ErrorIs(t, table.prune(ctx), ErrClosed)
}

func TestWakeClosing(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := []Option{WithBucket(bucket), WithWAL(t.TempDir()), WithRefreshInterval(time.Hour)}
	store := mustStore(t, "s3://table-test/wake-closing", options...)
	table := mustOpen(ctx, t, store, "items", testSchema())
	hibernateTable(ctx, t, table)

	// Leave a recovered mutation in the sleeping table's log.
	log, err := wal.Open(store.options.WALDir, store.prefix, table.id)
	require.NoError(t, err)
	payload, err := codec.Pack(objectMutation, mutation{ID: "recovered", Stamp: stamp{Physical: 1, Actor: "writer"}, Existence: existenceVisible})
	require.NoError(t, err)
	_, err = log.Append(payload)
	require.NoError(t, err)
	require.NoError(t, log.Close())
	blocked := &blockedList{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = blocked
	read := make(chan error, 1)
	go func() { _, err := table.Read(ctx, "recovered"); read <- err }()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("wake did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- store.Close(ctx) }()
	require.Eventually(t, func() bool { return store.state.Load() == storeClosing }, time.Second, time.Millisecond)
	close(blocked.release)
	assert.ErrorIs(t, <-read, ErrClosed)
	require.NoError(t, <-closed)
	assert.False(t, table.isActive())
	assert.Zero(t, store.pending)
	assert.Zero(t, store.pendingBytes)

	reopened := mustStore(t, "s3://table-test/wake-closing", options...)
	recovered := mustOpen(ctx, t, reopened, "items", nil)
	mustRead(ctx, t, recovered, "recovered")
	require.NoError(t, reopened.Close(ctx))
}

func TestBusyPoll(t *testing.T) {
	// A foreground operation already owns storage. The store's only
	// maintenance loop must be free to move on to the next table.
	table := &Table{records: make(map[string]recordState), storageGate: wait.NewGate(), store: &Store{ctx: t.Context()}}
	table.storageGate.Lock()
	defer table.storageGate.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	table.maintain(ctx)
	require.NoError(t, ctx.Err())
}

func TestIdlePolling(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/poll", WithBucket(bucket), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	calls := new(objectCalls)
	store.storage = countedStore{store.storage, calls}
	items := mustOpen(ctx, t, store, "items", testSchema())
	poll := func(want int64) {
		t.Helper()
		calls.requests.Store(0)
		items.maintain(ctx)
		assert.Equal(t, want, calls.requests.Load())
	}

	items.lastUsed.Store(-int64(2 * time.Hour))
	poll(2)
	poll(2)
	poll(0)
	poll(2)
	poll(0)
	poll(0)
	poll(0)
	poll(2)
	require.NoError(t, items.Refresh(ctx))
	poll(2)
	items.lastUsed.Store(-int64(2 * time.Hour))
	poll(2)
	poll(2)
	poll(0)

	other := mustStore(t, "s3://table-test/poll", WithBucket(bucket), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, other.Close(context.Background())) })
	writer := mustOpen(ctx, t, other, "items", nil)
	row, r := writeValues(t, writer, ctx, "", map[string]any{"score": 1})
	require.NoError(t, r.Wait())
	poll(3)
	poll(2)
	mustRead(ctx, t, items, row.ID())
	poll(2)
	hibernateTable(ctx, t, items)
}

func TestCompactBacklog(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	peer := openShards(t, server.URL())
	writer := openShards(t, server.URL())
	_, r := writeValues(t, writer, ctx, "", map[string]any{"score": 42})
	require.NoError(t, r.err)
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, peer.Refresh(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))

	calls := new(objectCalls)
	peer.store.storage = countedStore{peer.store.storage, calls}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, peer.compactBacklog(canceled), context.Canceled)
	require.NoError(t, peer.compactBacklog(ctx))
	assert.EqualValues(t, 1, calls.requests.Load(), "only recheck the pointer after a peer published")
	require.NoError(t, peer.Refresh(ctx))
	require.NoError(t, peer.compactBacklog(ctx))
	assert.Empty(t, peer.known)
}

func TestLoadPanic(t *testing.T) {
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/open-panic", WithBucket(bucket), WithWAL(t.TempDir()))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	storage := &panicListing{objectStore: store.storage}
	store.storage = storage
	storage.fail.Store(true)
	require.PanicsWithValue(t, "listing unavailable", func() {
		_, err := store.Open(t.Context(), "items", testSchema())
		assert.NoError(t, err)
	})
	storage.fail.Store(false)
	// The unpublished table must not keep the WAL locked.
	mustOpen(t.Context(), t, store, "items", testSchema())
}

func TestPinnedBacklog(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	store := mustStore(t, "s3://table-test/pinned-backlog", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items := mustOpen(ctx, t, store, "items", testSchema())
	for i := range checkpointSegmentLimit {
		writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.NoError(t, store.Flush(ctx))
	}
	v := pin(t, items)
	items.maintain(ctx)
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, root.Head.ID)
	require.NotEmpty(t, root.Coverage.ID)
	items.maintain(ctx)
	calls := new(objectCalls)
	store.storage = countedStore{store.storage, calls}
	items.maintain(ctx)
	assert.EqualValues(t, 2, calls.requests.Load(), "only list and pointer, even with a full backlog held by a pin")
	require.NoError(t, items.Unpin(ctx, v))
	items.maintain(ctx)
	assert.Empty(t, server.ListObjects(items.key("segments/")))
	require.NoError(t, items.Refresh(ctx))
	n, err := items.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, checkpointSegmentLimit, n)
	require.NoError(t, items.compact(ctx))
	drained, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	assert.Empty(t, drained.Coverage)
	m, err := items.readCurrent(ctx, drained, keepFrames)
	require.NoError(t, err)
	assert.Empty(t, m.Meta.Coverage)
	assert.Len(t, server.ListObjects(items.key("checkpoints/")), 1)
}
