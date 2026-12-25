// Package wait coordinates cancelable locks and completion signals.
package wait

import "context"

// Gate serializes operations while allowing a caller to abandon its wait.
type Gate chan struct{}

// NewGate returns an unlocked gate.
func NewGate() Gate { return make(Gate, 1) }

// Lock waits for exclusive access.
func (g Gate) Lock() { g <- struct{}{} }

// Unlock releases the gate.
func (g Gate) Unlock() { <-g }

// TryLock acquires the gate only if it is free.
func (g Gate) TryLock() bool {
	select {
	case g <- struct{}{}:
		return true
	default:
		return false
	}
}

// Acquire waits for the gate and releases it if cancellation wins.
func (g Gate) Acquire(ctx context.Context) error {
	if !g.TryLock() {
		select {
		case g <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		g.Unlock()
		return err
	}
	return nil
}

// For waits for each non-nil signal in order. Check completion
// first so a durable receipt wins over a canceled context.
func For(ctx context.Context, signals ...<-chan struct{}) error {
	for _, done := range signals {
		if done == nil {
			continue
		}
		select {
		case <-done:
			continue
		default:
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
