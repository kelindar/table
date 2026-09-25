package table

import "context"

func newReceipt() *Receipt {
	return &Receipt{done: make(chan struct{})}
}

func (r *Receipt) finish(err error) {
	r.once.Do(func() {
		r.err = err
		close(r.done)
	})
}

// Wait blocks until the mutation is durable or ctx expires. A wait error does
// not roll back local state, and the durable outcome may remain unresolved.
// A caller's timeout does not cancel the accepted mutation. A nil Receipt,
// returned by a Write that staged no change, has nothing to wait for.
func (r *Receipt) Wait(ctx context.Context) error {
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return r.err
	default:
	}
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
