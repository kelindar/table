package store

import (
	"context"
	"fmt"

	"golang.org/x/sync/errgroup"
)

// MaxShardReads bounds concurrent reads in a checkpoint batch.
const MaxShardReads = 4

// Recover converts a storage worker panic into its returned error.
func Recover(err *error) {
	if v := recover(); v != nil {
		*err = fmt.Errorf("storage panic: %v", v)
	}
}

// ReadBatch runs n reads concurrently and returns results in listing order.
// A single read runs in the caller. Concurrent workers cancel on the first error.
func ReadBatch[T any](ctx context.Context, n int, read func(context.Context, int) (T, error)) ([]T, error) {
	results := make([]T, n)
	if n == 1 {
		value, err := read(ctx, 0)
		results[0] = value
		return results, err
	}
	group, ctx := errgroup.WithContext(ctx)
	for i := range n {
		group.Go(func() (err error) {
			defer Recover(&err)
			results[i], err = read(ctx, i)
			return err
		})
	}
	return results, group.Wait()
}
