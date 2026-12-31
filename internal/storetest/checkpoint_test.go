package storetest

import (
	"context"
	"testing"

	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckpointFailures(t *testing.T) {
	ctx := t.Context()
	_, bucket := Bucket(t, nil)
	objects := store.New(bucket, 64)
	const key = "tables/items/checkpoint.bin"
	tag, ok, err := objects.Create(ctx, key, []byte("old"))
	require.NoError(t, err)
	require.True(t, ok)
	r := FailReplace{Objects: objects, Fail: true}
	_, _, err = r.Replace(ctx, key, tag, []byte("new"))
	assert.ErrorIs(t, err, ErrCheckpointCrash)
	_, ok, err = r.Replace(ctx, key, tag, []byte("new"))
	require.NoError(t, err)
	assert.True(t, ok)
	d := FailDelete{Objects: objects, Fail: true, DeleteBeforeFailure: 1}
	require.NoError(t, d.Delete(ctx, "other"))
	assert.ErrorIs(t, d.Delete(ctx, key), ErrCheckpointCrash)
	require.NoError(t, d.Delete(ctx, key))
}

func TestCheckpointBarriers(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, bucket := Bucket(t, nil)
	objects := store.New(bucket, 64)
	r := NewReplaceBarrier(objects, 1)
	_, _, err := r.Replace(ctx, "root", "", nil)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Len(t, r.Entered, 1)
	close(r.Release)
	tag, ok, err := objects.Create(t.Context(), "root", []byte("old"))
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = r.Replace(t.Context(), "root", tag, []byte("new"))
	require.NoError(t, err)
	assert.True(t, ok)
	p := NewPausedShard(objects)
	const shard = "items/checkpoints/one.bin"
	_, err = p.Read(ctx, shard)
	assert.ErrorIs(t, err, context.Canceled)
	require.NoError(t, objects.Write(t.Context(), shard, []byte("one")))
	close(p.Release)
	data, err := p.Read(t.Context(), shard)
	require.NoError(t, err)
	assert.Equal(t, "one", string(data))
	l := NewListBarrier(objects)
	close(l.Release)
	_, err = l.List(t.Context(), "items/segments")
	require.NoError(t, err)
	select {
	case <-l.Entered:
	default:
		t.Fatal("listing did not reach barrier")
	}
}
