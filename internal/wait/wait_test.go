package wait

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGate(t *testing.T) {
	g := NewGate()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, g.Acquire(ctx), context.Canceled)
	require.True(t, g.TryLock())
	assert.ErrorIs(t, g.Acquire(ctx), context.Canceled)
	assert.False(t, g.TryLock())
	g.Unlock()
	require.NoError(t, g.Acquire(t.Context()))
	g.Unlock()
}

func TestFor(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan struct{})
	close(done)
	assert.NoError(t, For(ctx, nil, done))
	assert.ErrorIs(t, For(ctx, done, make(chan struct{})), context.Canceled)
}
