package upload

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// Attempt bounds each background operation separately. Sharded reads can need
// many round trips. Retain the learned budget across successful polls.
func Attempt(ctx context.Context, budget *time.Duration, initial time.Duration, run func(context.Context) error) error {
	*budget = max(initial, *budget)
	attempt, cancel := context.WithTimeout(ctx, *budget)
	defer cancel()
	err := run(attempt)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		*budget = min(*budget*2, 24*time.Hour)
	}
	return err
}

// TryLong reserves one worker in each pool for short attempts.
func TryLong(busy *atomic.Int32, workers int32) bool {
	if busy.Add(1) < workers {
		return true
	}
	busy.Add(-1)
	return false
}
