package store

import (
	"context"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadBatch(t *testing.T) {
	t.Run("single", func(t *testing.T) {
		got, err := ReadBatch(t.Context(), 1, func(_ context.Context, i int) (int, error) { return i + 1, fs.ErrPermission })
		assert.ErrorIs(t, err, fs.ErrPermission)
		assert.Equal(t, []int{1}, got)
	})
	t.Run("ordered", func(t *testing.T) {
		ready := make(chan struct{})
		got, err := ReadBatch(t.Context(), 2, func(_ context.Context, i int) (int, error) {
			if i == 0 {
				<-ready
			} else {
				close(ready)
			}
			return i, nil
		})
		require.NoError(t, err)
		assert.Equal(t, []int{0, 1}, got)
	})
	t.Run("worker panic", func(t *testing.T) {
		_, err := ReadBatch(t.Context(), 2, func(ctx context.Context, i int) (int, error) {
			if i == 0 {
				panic("shard unavailable")
			}
			<-ctx.Done()
			return i, ctx.Err()
		})
		assert.ErrorContains(t, err, "storage panic: shard unavailable")
	})
}
