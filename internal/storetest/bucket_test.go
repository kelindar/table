package storetest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBarrier(t *testing.T) {
	barrier := NewBarrier(2)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPut, "/tables/a/schema.bin", nil)
	for range 2 {
		assert.True(t, barrier.Handle(nil, nil, req))
	}
	assert.False(t, barrier.Handle(nil, nil, req))
	assert.Len(t, barrier.Arrived, 2)
	close(barrier.Release)
}

func TestLostResponse(t *testing.T) {
	lost := NewLostResponse()
	server, bucket := Bucket(t, lost.Handle)
	objects := store.New(bucket, 64)
	const key = "tables/a/segments/one.bin"
	close(lost.Release)
	require.NoError(t, objects.Write(t.Context(), "other.bin", nil))
	// The client may retry the first request. Either way the mock must store it.
	err := objects.Write(t.Context(), key, []byte("first"))
	select {
	case <-lost.Lost:
	default:
		t.Fatalf("response was not dropped, write returned %v", err)
	}
	object, ok := server.GetObject(key)
	require.True(t, ok)
	assert.Equal(t, "first", string(object.Content))
	require.NoError(t, objects.Write(t.Context(), key, []byte("second")))
}
