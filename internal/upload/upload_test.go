package upload

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := New(2, 2)
		release := make(chan struct{})
		var done atomic.Int32
		upload := func() {
			<-release
			done.Add(1)
		}
		// Block both workers before filling the two queue slots.
		assert.True(t, pool.TryEnqueue(upload))
		assert.True(t, pool.TryEnqueue(upload))
		synctest.Wait()
		assert.True(t, pool.TryEnqueue(upload))
		assert.True(t, pool.TryEnqueue(upload))
		assert.False(t, pool.TryEnqueue(upload))
		close(release)
		pool.Stop()
		assert.Equal(t, int32(4), done.Load())
	})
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

func TestWorkerLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var total atomic.Int32
		release := make(chan struct{})
		p := Start(2, 0, func(n int32) { <-release; total.Add(n) })
		p.Jobs <- 1
		p.Jobs <- 2
		synctest.Wait()
		assert.False(t, p.TryEnqueue(4))
		close(release)
		p.Stop()
		assert.Equal(t, int32(3), total.Load())
	})
}
