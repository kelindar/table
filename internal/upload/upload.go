// Package upload runs bounded background work and retries object writes.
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

// Writer stores an object, borrowing data until Write returns.
type Writer interface {
	Write(context.Context, string, []byte) error
}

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

// Write retries an immutable object until success or cancellation. It returns
// the last storage error on cancellation so the caller can retain its cause.
func Write(ctx context.Context, writer Writer, key string, data []byte) error {
	for attempt := 0; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := writer.Write(attemptCtx, key, data)
		cancel()
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil || !Wait(ctx, Delay(attempt)):
			return err
		}
	}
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
