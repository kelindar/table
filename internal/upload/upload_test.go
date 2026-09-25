package upload

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/async"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type flakyWriter struct {
	failures int32
	calls    atomic.Int32
	err      error
}

func (w *flakyWriter) Write(context.Context, string, []byte) error {
	if w.calls.Add(1) <= w.failures {
		return w.err
	}
	return nil
}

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

func TestWrite(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	tests := map[string]struct {
		failures  int32
		timeout   time.Duration
		wantErr   error
		wantCalls int32
	}{
		"succeeds first try":      {failures: 0, wantCalls: 1},
		"retries until success":   {failures: 2, wantCalls: 3},
		"returns cause on cancel": {failures: 1 << 30, timeout: 50 * time.Millisecond, wantErr: storageErr},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			writer := &flakyWriter{failures: tc.failures, err: storageErr}
			err := Write(ctx, writer, "key", []byte("data"))
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantCalls, writer.calls.Load())
		})
	}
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
