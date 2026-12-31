package version

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidation(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	objects := store.New(bucket, 8192)
	var mu sync.Mutex
	var v Validation[uint64]
	const key = "checkpoint.bin"
	root := Root[uint64]{Last: 1}
	tag, ok, err := root.Publish(ctx, objects, key, "")
	require.NoError(t, err)
	require.True(t, ok)
	v.Published(&mu, root, tag)
	got, etag, err := v.Read(ctx, &mu, objects, key)
	require.NoError(t, err)
	assert.Equal(t, root, got)
	assert.Equal(t, tag, etag)
	assert.Zero(t, objects.Gets.Load())

	root.Released++
	next, ok, err := root.Publish(ctx, objects, key, tag)
	require.NoError(t, err)
	require.True(t, ok)
	got, etag, err = v.Read(ctx, &mu, objects, key)
	require.NoError(t, err)
	assert.Equal(t, root, got)
	assert.Equal(t, next, etag)
	assert.EqualValues(t, 1, objects.Gets.Load())
}

func TestValidationWait(t *testing.T) {
	var mu sync.Mutex
	prev := &check[uint64]{done: make(chan struct{})}
	v := Validation[uint64]{current: prev}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := v.Read(ctx, &mu, nil, "")
	assert.ErrorIs(t, err, context.Canceled)
	prev.root.Last = 3
	prev.etag = "valid"
	close(prev.done)
	root, tag, err := v.Read(t.Context(), &mu, nil, "")
	require.NoError(t, err)
	assert.Equal(t, prev.root, root)
	assert.Equal(t, prev.etag, tag)
}

func TestValidationRetry(t *testing.T) {
	var mu sync.Mutex
	previous := &check[uint64]{done: make(chan struct{}), err: context.Canceled}
	close(previous.done)
	v := Validation[uint64]{current: previous}
	_, bucket := storetest.Bucket(t, nil)
	objects := store.New(bucket, 8192)
	_, _, err := v.Read(t.Context(), &mu, objects, "missing")
	require.NoError(t, err)
	assert.EqualValues(t, 1, objects.Gets.Load())
}

// A follower that arrived during a GET needs a new validation. All callers
// behind that follower can share its result, even if the GET is still blocked.
func TestQueuedValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var v Validation[uint64]
		objects := &queuedObjects{release: make(chan struct{})}
		results := make(chan uint64, 3)
		for range cap(results) {
			go func() {
				root, _, err := v.Read(t.Context(), &mu, objects, "checkpoint.bin")
				assert.NoError(t, err)
				results <- root.Last
			}()
			synctest.Wait()
		}
		close(objects.release)
		require.ElementsMatch(t, []uint64{1, 2, 2}, []uint64{<-results, <-results, <-results})
		require.Equal(t, uint64(2), objects.reads)
	})
}

type queuedObjects struct {
	store.Objects
	release chan struct{}
	reads   uint64
}

func (s *queuedObjects) ReadVersion(context.Context, string) ([]byte, string, error) {
	s.reads++
	<-s.release
	data, err := Root[uint64]{Last: s.reads}.Encode()
	return data, "", err
}
