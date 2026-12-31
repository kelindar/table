package storetest

import (
	"context"
	"io/fs"
	"testing"

	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const uploadKey = "test/tables/failed-items/segments/one.bin"

func TestUploadFailures(t *testing.T) {
	ctx := t.Context()
	_, bucket := Bucket(t, nil)
	objects := store.New(bucket, 256)
	payload := []byte("data")
	failing := FailingUploads{Objects: objects, Started: make(chan string, 1)}
	require.Error(t, failing.Write(ctx, uploadKey, payload))
	assert.Equal(t, uploadKey, <-failing.Started)
	failing.Recovered.Store(true)
	require.NoError(t, failing.Write(ctx, uploadKey, payload))

	panicking := PanicUploads{Objects: objects}
	assert.Panics(t, func() { assert.NoError(t, panicking.Write(ctx, uploadKey, payload)) })
	panicking.Recovered.Store(true)
	require.NoError(t, panicking.Write(ctx, uploadKey, payload))

	delay := DelayedUploads{Objects: objects, Fail: true}
	require.Error(t, delay.Write(ctx, uploadKey, payload))
	require.NoError(t, delay.Write(ctx, uploadKey, payload))
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	final := FailingFinalization{Objects: objects, Cancel: cancel}
	_, err := final.List(request, "")
	require.ErrorIs(t, err, fs.ErrPermission)
	_, err = final.List(request, "")
	require.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, delay.Write(request, uploadKey, payload), context.Canceled)
}

func TestUploadBarriers(t *testing.T) {
	ctx := t.Context()
	_, bucket := Bucket(t, nil)
	objects := store.New(bucket, 256)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	payload := []byte("data")
	stalled := StalledObjects{Objects: objects, Entered: make(chan struct{}, 1), Release: make(chan struct{})}
	require.ErrorIs(t, stalled.Write(canceled, uploadKey, payload), context.Canceled)
	require.Len(t, stalled.Entered, 1)
	close(stalled.Release)
	require.NoError(t, stalled.Write(ctx, uploadKey, payload))

	blocked := BlockedBatches{Objects: objects, Started: make(chan string, 1), Release: map[string]chan struct{}{uploadKey: make(chan struct{})}}
	require.ErrorIs(t, blocked.Write(canceled, uploadKey, payload), context.Canceled)
	assert.Equal(t, uploadKey, blocked.WaitStart(ctx, t))
	close(blocked.Release[uploadKey])
	require.NoError(t, blocked.Write(ctx, uploadKey, payload))
}

func TestSimulationStorage(t *testing.T) {
	ctx := t.Context()
	_, bucket := Bucket(t, nil)
	objects := store.New(bucket, 256)
	faults := SimulationStorage{Objects: objects, Started: make(chan struct{})}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, faults.Write(canceled, "offline", nil), context.Canceled)
	payload := []byte("data")
	assert.ErrorContains(t, faults.Write(ctx, uploadKey, payload), "disconnected")
	_, err := objects.Read(ctx, uploadKey)
	require.ErrorIs(t, err, fs.ErrNotExist)
	assert.ErrorContains(t, faults.Write(ctx, uploadKey, payload), "lost PUT")
	data, err := objects.Read(ctx, uploadKey)
	require.NoError(t, err)
	assert.Equal(t, payload, data)
	require.NoError(t, faults.Write(ctx, uploadKey, payload))
}
