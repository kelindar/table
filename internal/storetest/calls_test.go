package storetest

import (
	"testing"

	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCalls(t *testing.T) {
	ctx := t.Context()
	_, bucket := Bucket(t, nil)
	var calls Calls
	objects := calls.Count(store.New(bucket, 64))
	const key = "dir/one.bin"
	_, created, err := objects.Create(ctx, key, []byte("first"))
	require.NoError(t, err)
	require.True(t, created)
	data, etag, err := objects.ReadVersion(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "first", string(data))
	_, replaced, err := objects.Replace(ctx, key, etag, []byte("second"))
	require.NoError(t, err)
	require.True(t, replaced)
	data, err = objects.Read(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "second", string(data))
	require.NoError(t, objects.Write(ctx, key, []byte("third")))
	entries, err := objects.List(ctx, "dir")
	require.NoError(t, err)
	assert.Len(t, entries, 1)
	require.NoError(t, objects.Delete(ctx, key))
	_, err = objects.Read(ctx, key)
	assert.Error(t, err)
	assert.EqualValues(t, 8, calls.Requests.Load())
	assert.EqualValues(t, 11, calls.Read.Load())
	assert.EqualValues(t, 16, calls.Written.Load())
}
