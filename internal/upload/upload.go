// Package upload runs bounded background work and supplies retry delays.
package upload

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

// Pool runs uploads on a fixed number of workers. Stop owns their lifetime.
type Pool struct {
	tasks   chan func()
	workers sync.WaitGroup
}

// New starts a fixed number of workers with a bounded waiting queue.
func New(workers, backlog int) *Pool {
	p := &Pool{tasks: make(chan func(), backlog)}
	for range workers {
		p.workers.Go(func() {
			for upload := range p.tasks {
				upload()
			}
		})
	}
	return p
}

// TryEnqueue must not block while the caller holds the table's command lock.
func (p *Pool) TryEnqueue(upload func()) bool {
	select {
	case p.tasks <- upload:
		return true
	default:
		return false
	}
}

// Stop drains accepted uploads. Call once after all producers have stopped.
func (p *Pool) Stop() {
	close(p.tasks)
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
