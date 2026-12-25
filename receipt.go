package table

import "context"

func newReceipt() Receipt {
	return Receipt{done: make(chan struct{}), ctx: context.Background()}
}

// Wait reports an admission error or waits for S3 to save this write.
// Uploads start automatically. A write with no changes succeeds immediately.
// Wait uses the context passed to the mutation. Canceling it leaves an accepted
// write queued or in flight. Use [Store.Flush] with a fresh context to wait
// for all pending writes.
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
