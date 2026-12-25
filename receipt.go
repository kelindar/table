package table

import "context"

func newReceipt() Receipt {
	return Receipt{done: make(chan struct{}), ctx: context.Background()}
}

// Wait returns an admission error immediately, or waits until the mutation is
// durable using the context passed to Insert, Write, Delete, or Restore. A write
// that staged no change succeeds immediately. A canceled wait does not undo an
// admitted mutation or stop its upload. Its durable outcome may be unresolved;
// use Store.Flush with a fresh context to drain pending writes.
// Wait may be called concurrently or repeatedly. Completion takes precedence
// over cancellation when the mutation is already known to be durable.
func (r Receipt) Wait() error {
	if r.err != nil {
		return r.err
	}
	return waitFor(r.ctx, r.done)
}

// A nil signal means there was no work to wait for. Check completion
// first so a durable receipt wins over a canceled context.
func waitFor(ctx context.Context, signals ...<-chan struct{}) error {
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
