package table

import (
	"context"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/version"
	"golang.org/x/sync/errgroup"
)

type compaction = version.Retention[Version]

// Read only one batch ahead. Apply results in listing order so worker
// timing cannot affect mutation replay or the shared mark set.
func readBatch[T any](ctx context.Context, n int, read func(context.Context, int) (T, error)) ([]T, error) {
	results := make([]T, n)
	if n == 1 {
		value, err := read(ctx, 0)
		results[0] = value
		return results, err
	}
	group, ctx := errgroup.WithContext(ctx)
	for i := range n {
		group.Go(func() (err error) {
			defer recoverStorage(&err)
			results[i], err = read(ctx, i)
			return err
		})
	}
	return results, group.Wait()
}

// Retained manifests and their shared shards are roots for the same
// sweep as the live checkpoint. Count multipart objects only once.
func (t *Table) retain(ctx context.Context, plan *compaction, root tableRoot, previous checkpoint.Manifest) error {
	plan.Begin(root.Index)
	if root.Index.ID == "" {
		return nil
	}
	c, err := root.ReadCatalog(ctx, t.parts())
	if err != nil {
		return err
	}

	// Keep only distinct object names after marking each page.
	for start := 0; start < len(c.Pages); start += maxShardReads {
		pages := c.Pages[start:min(start+maxShardReads, len(c.Pages))]
		blocks, err := readBatch(ctx, len(pages), func(ctx context.Context, i int) (version.Groups, error) {
			return c.ReadPage(ctx, t.parts(), start+i)
		})
		if err != nil {
			return err
		}
		for i, p := range pages {
			plan.Live[p.Data.ID] = int(p.Data.Parts)
			if err := t.markVersions(ctx, plan, root.Head, previous, blocks[i]); err != nil {
				return err
			}
		}
	}
	return t.markVersions(ctx, plan, root.Head, previous, c.Tail)
}

func (t *Table) markVersions(ctx context.Context, plan *compaction, head checkpoint.Pointer, previous checkpoint.Manifest, pins version.Groups) error {
	var heads []checkpoint.Pointer
	for _, p := range pins {
		prefix, err := version.ReadPrefix(ctx, t.parts(), p.Prefix, plan.Live)
		if err != nil {
			return err
		}
		heads = plan.Mark(heads, p, prefix)
	}
	return t.markShards(ctx, plan, head, previous, heads)
}

func (t *Table) markShards(ctx context.Context, plan *compaction, head checkpoint.Pointer, previous checkpoint.Manifest, heads []checkpoint.Pointer) error {
	for batch := range slices.Chunk(heads, maxShardReads) {
		manifests, err := readBatch(ctx, len(batch), func(ctx context.Context, i int) (checkpoint.Manifest, error) {
			if batch[i] == head {
				return previous, nil
			}
			return t.checkpoints().ReadManifest(ctx, batch[i], keepFrames)
		})
		if err != nil {
			return err
		}
		for _, m := range manifests {
			for _, s := range m.Shards {
				plan.Live[s.ID] = 1
			}
		}
	}
	return nil
}
