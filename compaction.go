package table

import (
	"context"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/version"
	"golang.org/x/sync/errgroup"
)

// One listing and one version index serve both checkpointing and cleanup.
type compaction struct {
	released Version
	live     map[string]int
	held     map[string]bool
	names    []string
}

func (plan compaction) prunable() []string {
	if len(plan.held) == 0 {
		return plan.names
	}
	return slices.DeleteFunc(plan.names, func(name string) bool { return plan.held[name] })
}

// Count retained objects outside the current generation.
func (plan compaction) extra(head checkpoint.Pointer, shards []checkpoint.Shard) int {
	live := plan.live
	if len(live) == 0 {
		return 0
	}
	n := -live[head.ID]
	for _, parts := range live {
		n += parts
	}
	for _, part := range shards {
		n -= live[part.ID]
	}
	return n
}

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
	plan.live = make(map[string]int)
	plan.held = nil
	if root.Index.ID == "" {
		return nil
	}
	c, err := t.readCatalog(ctx, root)
	if err != nil {
		return err
	}
	plan.held = make(map[string]bool)
	plan.live[root.Index.ID] = int(root.Index.Parts)
	// Keep only distinct object names after marking each page.
	for start := 0; start < len(c.Pages); start += maxShardReads {
		pages := c.Pages[start:min(start+maxShardReads, len(c.Pages))]
		blocks, err := readBatch(ctx, len(pages), func(ctx context.Context, i int) (version.Groups, error) {
			return t.readPage(ctx, c, start+i)
		})
		if err != nil {
			return err
		}
		for i, p := range pages {
			plan.live[p.Data.ID] = int(p.Data.Parts)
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
		prefix, err := t.readPrefix(ctx, p.Prefix, plan.live)
		if err != nil {
			return err
		}
		for _, name := range prefix {
			plan.held[name] = true
		}
		for _, name := range p.Segments {
			plan.held[name] = true
		}
		h := p.Head
		if h.ID == "" || plan.live[h.ID] != 0 {
			continue
		}
		plan.live[h.ID] = max(1, int(h.Parts))
		if h.Parts == 0 {
			continue
		}
		heads = append(heads, h)
	}
	return t.markShards(ctx, plan, head, previous, heads)
}

func (t *Table) markShards(ctx context.Context, plan *compaction, head checkpoint.Pointer, previous checkpoint.Manifest, heads []checkpoint.Pointer) error {
	for batch := range slices.Chunk(heads, maxShardReads) {
		manifests, err := readBatch(ctx, len(batch), func(ctx context.Context, i int) (checkpoint.Manifest, error) {
			if batch[i] == head {
				return previous, nil
			}
			return t.readManifest(ctx, batch[i], keepFrames)
		})
		if err != nil {
			return err
		}
		for _, m := range manifests {
			for _, s := range m.Shards {
				plan.live[s.ID] = 1
			}
		}
	}
	return nil
}
