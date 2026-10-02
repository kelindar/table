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

func TestIdleReload(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "idle-reload", Options{RefreshInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "saved"})
	require.NoError(t, receipt.Wait(ctx))
	require.NoError(t, store.Sync(ctx))

	table.mu.Lock()
	table.lastUsed = time.Now().Add(-24 * time.Hour)
	table.mu.Unlock()
	table.maintain(ctx)
	assert.False(t, table.isActive())
	assert.Nil(t, table.records)

	reloaded, found, err := table.Read(ctx, row.ID())
	require.NoError(t, err)
	require.True(t, found)
	name, ok := reloaded.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "saved", name)
	assert.True(t, table.isActive())
	require.NoError(t, store.Close(ctx))
}

func TestIdleClosed(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "idle-closed", Options{RefreshInterval: time.Hour})
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	table.mu.Lock()
	table.lastUsed = time.Now().Add(-24 * time.Hour)
	table.mu.Unlock()
	table.maintain(ctx)
	require.False(t, table.isActive())
	require.NoError(t, store.Close(ctx))
	_, _, err = table.Read(ctx, "row")
	assert.ErrorIs(t, err, ErrClosed)
	_, _, err = table.Write(ctx, "", func(*Row) error { t.Fatal("callback after close"); return nil })
	assert.ErrorIs(t, err, ErrClosed)
	_, err = table.Delete(ctx, "row")
	assert.ErrorIs(t, err, ErrClosed)
	assert.ErrorIs(t, table.Refresh(ctx), ErrClosed)
	assert.ErrorIs(t, table.Checkpoint(ctx), ErrClosed)
	assert.ErrorIs(t, table.Prune(ctx), ErrClosed)
}

func TestWakeClosing(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	options := Options{WALDir: t.TempDir(), RefreshInterval: time.Hour}
	store, err := New(bucket, "wake-closing", options)
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", testSchema())
	require.NoError(t, err)
	table.mu.Lock()
	table.lastUsed = time.Now().Add(-24 * time.Hour)
	table.mu.Unlock()
	table.maintain(ctx)
	require.False(t, table.isActive())

	// Leave a recovered mutation in the sleeping table's log.
	log, err := wal.Open(options.WALDir, store.prefix, table.id)
	require.NoError(t, err)
	payload, err := codec.Pack(objectMutation, mutation{ID: "recovered", Stamp: stamp{Physical: 1, Actor: "writer"}, Existence: existenceVisible})
	require.NoError(t, err)
	require.NoError(t, log.Append(payload))
	require.NoError(t, log.Close())
	blocked := &blockedList{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	store.storage = blocked
	read := make(chan error, 1)
	go func() { _, _, err := table.Read(ctx, "recovered"); read <- err }()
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

	reopened, err := New(bucket, "wake-closing", options)
	require.NoError(t, err)
	recovered, err := reopened.Open(ctx, "items")
	require.NoError(t, err)
	_, found, err := recovered.Read(ctx, "recovered")
	require.NoError(t, err)
	assert.True(t, found)
	require.NoError(t, reopened.Close(ctx))
}
