package upload

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/async"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPool(t *testing.T) {
	pool := New(context.Background(), 2)
	var done atomic.Int32
	for range 8 {
		task := async.NewTask(func(context.Context) (struct{}, error) {
			done.Add(1)
			return struct{}{}, nil
		})
		for pool.Enqueue(context.Background(), task) != nil {
			time.Sleep(time.Millisecond)
		}
	}
	require.NoError(t, pool.Stop())
	assert.Equal(t, int32(8), done.Load())
}

func TestDelay(t *testing.T) {
	tests := map[string]struct {
		attempt int
		base    time.Duration
	}{
		"first attempt":  {attempt: 0, base: 10 * time.Millisecond},
		"third attempt":  {attempt: 2, base: 40 * time.Millisecond},
		"capped attempt": {attempt: 50, base: 1280 * time.Millisecond},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			for range 32 {
				delay := Delay(tc.attempt)
				assert.GreaterOrEqual(t, delay, tc.base/2)
				assert.LessOrEqual(t, delay, tc.base)
			}
		})
	}
}

func TestWait(t *testing.T) {
	t.Run("elapsed", func(t *testing.T) {
		assert.True(t, Wait(context.Background(), time.Millisecond))
	})
	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		assert.False(t, Wait(ctx, time.Hour))
	})
}
