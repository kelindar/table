package upload

import (
	"context"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sync/atomic"
	"testing"
	"time"
)

func TestAttempt(t *testing.T) {
	var budget time.Duration
	err := Attempt(t.Context(), &budget, time.Second, func(ctx context.Context) error {
		_, ok := ctx.Deadline()
		assert.True(t, ok)
		return context.DeadlineExceeded
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 2*time.Second, budget)
	require.NoError(t, Attempt(t.Context(), &budget, time.Second, func(ctx context.Context) error { return ctx.Err() }))
	assert.Equal(t, 2*time.Second, budget)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = Attempt(ctx, &budget, time.Second, func(context.Context) error { return context.DeadlineExceeded })
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, 2*time.Second, budget)
}

func TestTryLong(t *testing.T) {
	var busy atomic.Int32
	require.True(t, TryLong(&busy, 2))
	assert.False(t, TryLong(&busy, 2))
	assert.EqualValues(t, 1, busy.Load())
}
