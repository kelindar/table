package table

import (
	"context"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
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
	log, err := wal.OpenFor(store.options.WALDir, store.destination, store.prefix, table.id)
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

type failedDrain struct{ objectStore }

func (failedDrain) Write(context.Context, string, []byte) error { return errInjectedCheckpointCrash }

// Simulate two pre-upgrade writers using different root spellings.
func seedRootLogs(t *testing.T, writer *Store, aliasID string) string {
	t.Helper()
	ctx := t.Context()
	items := mustOpen(ctx, t, writer, "items", testSchema())
	row, r := writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, r.err)
	alias, err := wal.OpenFor(writer.options.WALDir, writer.destination, ".", "items")
	require.NoError(t, err)
	data, err := codec.Pack(objectMutation, mutation{ID: aliasID, Stamp: stamp{Physical: 1, Actor: "peer"}, Existence: existenceVisible})
	require.NoError(t, err)
	_, err = alias.Append(data)
	require.NoError(t, err)
	require.NoError(t, alias.Close())
	writer.cancelRefresh()
	require.NoError(t, writer.stopUploads())

	return row.ID()
}

func TestReplayBudget(t *testing.T) {
	const aliasID = "peer-row"
	_, bucket := testBucket(t)
	ctx := t.Context()
	dir := t.TempDir()
	open := func() *Store {
		return mustStore(t, "s3://table-test", WithBucket(bucket), WithWAL(dir), WithStorePending(1, 1<<20), WithFlushInterval(time.Hour))
	}
	rowID := seedRootLogs(t, open(), aliasID)
	reader := open()
	reader.newSegmentID = func() (string, error) { return "", errInjectedCheckpointCrash }
	_, err := reader.Open(ctx, "items", nil)
	require.ErrorIs(t, err, errInjectedCheckpointCrash)
	require.Zero(t, reader.pending)
	reader.newSegmentID = nil
	original := reader.storage
	reader.storage = failedDrain{original}
	_, err = reader.Open(ctx, "items", nil)
	require.ErrorIs(t, err, errInjectedCheckpointCrash)
	require.Zero(t, reader.pending)
	require.Zero(t, reader.pendingBytes)
	reader.storage = original
	require.NoError(t, reader.Close(ctx))
	// The per-table limit alone must also trigger a drain.
	reader = mustStore(t, "s3://table-test", WithBucket(bucket), WithWAL(dir), WithPending(1, 1<<20))
	recovered := mustOpen(ctx, t, reader, "items", nil)
	mustRead(ctx, t, recovered, rowID)
	mustRead(ctx, t, recovered, aliasID)
	require.NoError(t, reader.Close(ctx))
	peer := open()
	reopened := mustOpen(ctx, t, peer, "items", nil)
	mustRead(ctx, t, reopened, rowID)
	mustRead(ctx, t, reopened, aliasID)
	require.NoError(t, peer.Close(ctx))
}
