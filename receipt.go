package table

import "context"

func newReceipt() *Receipt {
	return &Receipt{done: make(chan struct{})}
}

func (r *Receipt) finish(err error) {
	if r.result.CompareAndSwap(nil, &receiptResult{err: err}) {
		close(r.done)
	}
}

// Wait blocks until the mutation is durable or ctx expires. A wait error does
// not roll back local state, and the durable outcome may remain unresolved.
// A caller's timeout does not cancel the accepted mutation.
func (r *Receipt) Wait(ctx context.Context) error {
	select {
	case <-r.done:
		return r.result.Load().err
	default:
	}
	select {
	case <-r.done:
		return r.result.Load().err
	case <-ctx.Done():
		return ctx.Err()
	}
}
