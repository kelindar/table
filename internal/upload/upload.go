// Package upload runs bounded background work and supplies retry delays.
package upload

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

// Pool runs a bounded queue of jobs. Only the producer closes the queue.
type Pool[T any] struct {
	Jobs    chan T
	workers sync.WaitGroup
}

// Start runs a fixed number of workers until Stop drains the queue.
func Start[T any](workers, backlog int, run func(T)) *Pool[T] {
	p := &Pool[T]{Jobs: make(chan T, backlog)}
	for range workers {
		p.workers.Go(func() {
			for job := range p.Jobs {
				run(job)
			}
		})
	}
	return p
}

// New creates the nonblocking upload queue.
func New(workers, backlog int) *Pool[func()] {
	return Start(workers, backlog, func(upload func()) { upload() })
}

// TryEnqueue must not block while the caller holds the table's command lock.
func (p *Pool[T]) TryEnqueue(job T) bool {
	select {
	case p.Jobs <- job:
		return true
	default:
		return false
	}
}

// Stop drains accepted uploads. Call once after all producers have stopped.
func (p *Pool[T]) Stop() {
	close(p.Jobs)
	p.workers.Wait()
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
