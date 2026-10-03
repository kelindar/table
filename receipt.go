package table

import "context"

func newReceipt() Receipt {
	return Receipt{done: make(chan struct{}), ctx: context.Background()}
}

// Wait returns an admission error immediately, or waits until the mutation is
// durable using the context passed to Insert, Write, Delete, or Restore. A write
// that staged no change succeeds immediately. A canceled wait does not undo an
// admitted mutation or stop its upload. Its durable outcome may be unresolved;
// use Store.Sync with a fresh context to drain pending writes.
// Wait may be called concurrently or repeatedly. Completion takes precedence
// over cancellation when the mutation is already known to be durable.
func (r Receipt) Wait() error {
	if r.err != nil || r.done == nil {
		return r.err
	}
	return r.wait(r.ctx)
}

// wait lets store-wide draining use its own context rather than the writer's.
func (r Receipt) wait(ctx context.Context) error {
	select {
	case <-r.done:
		return nil
	default:
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
