package persistence

import (
	"context"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
	"golang.org/x/sync/errgroup"
)

// MergeShards reads changed shards concurrently. The caller serializes installation.
func (t Table[V]) MergeShards(ctx context.Context, previous []checkpoint.Shard, m checkpoint.Manifest, merge func(context.Context, codec.Checkpoint) error) error {
	changed := checkpoint.Changed(previous, m.Shards)
	switch len(changed) {
	case 0:
		return nil
	case 1:
		return t.mergeShard(ctx, m, changed[0], merge)
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(store.MaxShardReads)
	for _, i := range changed {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error { return t.mergeShard(ctx, m, i, merge) })
	}
	return group.Wait()
}

func (t Table[V]) mergeShard(ctx context.Context, m checkpoint.Manifest, i int, merge func(context.Context, codec.Checkpoint) error) (err error) {
	defer store.Recover(&err)
	if err := ctx.Err(); err != nil {
		return err
	}
	records, err := t.Checkpoints().ReadShard(ctx, m, i, row.CacheRows)
	if err != nil {
		return err
	}
	return merge(ctx, codec.Checkpoint{Records: records, MaxClock: m.Meta.MaxClock})
}
