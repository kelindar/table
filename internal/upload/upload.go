// Package upload runs bounded background work and supplies retry delays.
package upload

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/kelindar/async"
)

// ErrBackpressure reports a full pending-work queue.
var ErrBackpressure = errors.New("table: pending writes full")

// Pool owns a bounded worker queue. Stop must follow completion of all producers.
type Pool struct {
	tasks   chan async.Task[struct{}]
	consume async.Awaiter
}

// New starts workers using ctx for their lifetime.
func New(ctx context.Context, workers int) *Pool {
	tasks := make(chan async.Task[struct{}], workers)
	return &Pool{tasks: tasks, consume: async.Consume(ctx, workers, tasks)}
}

// Enqueue submits work without waiting for queue capacity.
func (p *Pool) Enqueue(ctx context.Context, task async.Task[struct{}]) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.tasks <- task:
		return nil
	default:
		return ErrBackpressure
	}
}

// Stop closes the queue and waits for all tasks. Call exactly once after draining.
func (p *Pool) Stop() error {
	close(p.tasks)
	return p.consume.Wait()
}

// Delay returns capped exponential backoff with jitter.
func Delay(attempt int) time.Duration {
	attempt = min(attempt, 7)
	base := 10 * time.Millisecond << attempt
	return base/2 + time.Duration(rand.Int63n(int64(base/2)+1))
}

// Wait reports whether a retry delay elapsed before cancellation.
func Wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
