package version

import (
	"context"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
)

// Retain marks all objects and segments reachable from pinned versions.
// Reuse the live manifest and count shared multipart objects only once.
func (plan *Retention[V]) Retain(ctx context.Context, objects checkpoint.Store, root Root[V], previous checkpoint.Manifest) error {
	plan.Begin(root.Index)
	if root.Index.ID == "" {
		return nil
	}
	c, err := root.ReadCatalog(ctx, objects.Parts)
	if err != nil {
		return err
	}

	// Keep only distinct object names after marking each page.
	for start := 0; start < len(c.Pages); start += store.MaxShardReads {
		pages := c.Pages[start:min(start+store.MaxShardReads, len(c.Pages))]
		blocks, err := store.ReadBatch(ctx, len(pages), func(ctx context.Context, i int) (Groups, error) {
			return c.ReadPage(ctx, objects.Parts, start+i)
		})
		if err != nil {
			return err
		}
		for i, p := range pages {
			plan.Live[p.Data.ID] = int(p.Data.Parts)
			if err := plan.markVersions(ctx, objects, root.Head, previous, blocks[i]); err != nil {
				return err
			}
		}
	}
	return plan.markVersions(ctx, objects, root.Head, previous, c.Tail)
}

func (plan *Retention[V]) markVersions(ctx context.Context, objects checkpoint.Store, head checkpoint.Pointer, previous checkpoint.Manifest, pins Groups) error {
	var heads []checkpoint.Pointer
	for _, p := range pins {
		prefix, err := ReadPrefix(ctx, objects.Parts, p.Prefix, plan.Live)
		if err != nil {
			return err
		}
		heads = plan.Mark(heads, p, prefix)
	}
	return plan.markShards(ctx, objects, head, previous, heads)
}

func (plan *Retention[V]) markShards(ctx context.Context, objects checkpoint.Store, head checkpoint.Pointer, previous checkpoint.Manifest, heads []checkpoint.Pointer) error {
	for batch := range slices.Chunk(heads, store.MaxShardReads) {
		manifests, err := store.ReadBatch(ctx, len(batch), func(ctx context.Context, i int) (checkpoint.Manifest, error) {
			if batch[i] == head {
				return previous, nil
			}
			return objects.ReadManifest(ctx, batch[i], row.KeepFrames)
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
