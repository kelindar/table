package wal

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/wait"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriter(t *testing.T) {
	for _, failure := range []bool{false, true} {
		name := "success"
		if failure {
			name = "sync failure"
		}
		t.Run(name, func(t *testing.T) {
			log, err := Open(t.TempDir(), "writers", "rows")
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, log.Close()) })
			var w Writer
			var waiting atomic.Int32
			item := Write{Mutation: row.Mutation{ID: "a"}, Size: 1}
			waiting.Store(1)
			require.NoError(t, w.Append(log, []byte("a"), &item, &waiting))
			group := w.Group
			require.NotNil(t, group)
			assert.True(t, w.Contains("a"))
			assert.False(t, w.Contains("b"))
			waiting.Store(0)
			second := Write{Mutation: row.Mutation{ID: "b"}, Size: 2}
			require.NoError(t, w.Append(log, []byte("bc"), &second, &waiting))
			require.Same(t, group, w.Group)
			assert.Equal(t, 2, w.Len())
			if failure {
				require.NoError(t, log.Close())
			}
			var last error
			published, released := false, false
			w.Commit(log, func(writes []Write) {
				published = true
				assert.Equal(t, []Write{item, second}, writes)
			}, func(n int, size int64) {
				released = true
				assert.Equal(t, 2, n)
				assert.EqualValues(t, 3, size)
			}, &last)
			assert.Equal(t, failure, released)
			assert.Equal(t, !failure, published)
			assert.Equal(t, failure, last != nil)
			assert.Equal(t, last, group.Wait())
			assert.Nil(t, w.Group)
			assert.Zero(t, w.Len())
		})
	}
}

func TestWriterSolo(t *testing.T) {
	var w Writer
	var waiting atomic.Int32
	var item Write
	require.NoError(t, w.Append(nil, nil, &item, &waiting))
	assert.NotNil(t, item.Done)
	assert.NoError(t, w.Group.Wait())
	w.Commit(nil, nil, nil, nil)
	log, err := Open(t.TempDir(), "writers", "solo")
	require.NoError(t, err)
	require.NoError(t, w.Append(log, []byte("row"), &item, &waiting))
	assert.NotZero(t, item.Pos.Index)
	require.NoError(t, log.Close())
	assert.Error(t, w.Append(log, nil, &item, &waiting))
}

func TestHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := wait.NewGate()
		var waiting atomic.Int32
		handoff := make(chan struct{})
		var w Writer
		require.NoError(t, Acquire(t.Context(), gate, nil, &waiting))
		assert.False(t, w.Group.Handoff(handoff, w.Len()))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		assert.ErrorIs(t, Acquire(ctx, gate, handoff, &waiting), context.Canceled)
		done := make(chan error, 1)
		go func() { done <- Acquire(t.Context(), gate, handoff, &waiting) }()
		synctest.Wait()
		assert.EqualValues(t, 1, waiting.Load())
		w.Group = new(Group)
		w.staged = make([]Write, MaxGroupWrites)
		assert.False(t, w.Group.Handoff(handoff, w.Len()))
		w.staged = nil
		require.True(t, w.Group.Handoff(handoff, w.Len()))
		require.NoError(t, <-done)
		gate.Unlock()
		require.NoError(t, Acquire(t.Context(), gate, handoff, &waiting))
		gate.Unlock()
	})
}
