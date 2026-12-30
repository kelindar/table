package table

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/version"
)

// Pin can seal one page. Unpin can replace or empty one.
type pageChange struct{ before, after, chunk checkpoint.Pointer }

func (t *Table) discardProposal(ctx context.Context, change pageChange) {
	t.parts().Discard(ctx, change.after)
	t.parts().Discard(ctx, change.chunk)
}

func (t *Table) updateIndex(ctx context.Context, root *tableRoot, remove Version, change *pageChange) error {
	c, err := root.ReadCatalog(ctx, t.parts())
	if err != nil {
		return err
	}
	switch {
	case remove != 0:
		err = t.releasePin(ctx, &c, remove, change)
		root.Released++
	case root.Last == math.MaxUint64:
		return ErrTooLarge
	default:
		err = t.appendPin(ctx, &c, root, change)
	}
	if err != nil {
		return err
	}
	root.Index = checkpoint.Pointer{}
	if len(c.Pages)+len(c.Tail) > 0 {
		root.Index, err = t.parts().Write(ctx, version.HistoryTag, c)
	}
	return err
}

func (t *Table) appendPin(ctx context.Context, c *version.Catalog, root *tableRoot, change *pageChange) error {
	names, err := t.uncovered(ctx, *root)
	if err != nil {
		return err
	}
	last := c.Latest(root.Head)
	seal := c.Full()
	if seal {
		change.after, err = t.parts().Write(ctx, version.PageTag, c.Tail)
		if err != nil {
			return err
		}
		c.Seal(uint64(root.Last), change.after)
	}
	prefix := last.Prefix
	// Freeze long prefixes once. Subsequent pages store only deltas.
	if seal && len(last.Segments) > version.PageSize/8 {
		change.chunk, err = t.parts().Write(ctx, version.ChunkTag, version.Chunk{Previous: last.Prefix, Segments: last.Segments})
		if err != nil {
			return err
		}
		prefix = change.chunk
	}
	if prefix.ID != "" {
		names, err = t.withoutPrefix(ctx, last, prefix, names)
		if err != nil {
			return err
		}
	}
	root.Last++
	c.Tail = c.Tail.Add(uint64(root.Last), root.Head, prefix, names)
	return nil
}

// Keep a bounded metadata cache even when Pin runs without resident rows.
const idlePrefixLimit = 4096

// A checkpoint cannot lose an uncovered segment without advancing the
// root. Refuse to publish a snapshot missing part of its common prefix.
func (t *Table) withoutPrefix(ctx context.Context, last version.Generation, p checkpoint.Pointer, names []string) ([]string, error) {
	covered, err := t.prefixSegments(ctx, last, p)
	if err != nil {
		return nil, err
	}
	rest := version.ExcludeNames(names, covered)
	if len(names)-len(rest) != len(covered) {
		return nil, fmt.Errorf("table: missing segment from version prefix: %w", fs.ErrNotExist)
	}
	return rest, nil
}

func (t *Table) prefixSegments(ctx context.Context, last version.Generation, p checkpoint.Pointer) ([]string, error) {
	if t.prefix.Head == p {
		return t.prefix.Segments, nil
	}
	// A local seal already has the delta. Only a foreign prefix needs I/O.
	segments := t.prefix.Segments
	if t.prefix.Head != last.Prefix {
		var err error
		segments, err = version.ReadPrefix(ctx, t.parts(), last.Prefix, nil)
		if err != nil {
			return nil, err
		}
	}
	if p != last.Prefix {
		segments = append(segments, last.Segments...)
	}
	slices.Sort(segments)

	if len(segments) <= idlePrefixLimit || t.isActive() {
		t.prefix = snapshot{p, segments}
	} else {
		t.prefix = snapshot{}
	}
	return segments, nil
}

func (t *Table) releasePin(ctx context.Context, c *version.Catalog, v Version, change *pageChange) error {
	i := c.Locate(uint64(v))
	pins, err := c.ReadPage(ctx, t.parts(), i)
	if err != nil {
		return err
	}
	pins, ok := pins.Remove(uint64(v))
	if !ok {
		return ErrNotFound
	}
	var rewrite bool
	change.before, rewrite = c.Release(i, pins)
	if !rewrite {
		return nil
	}
	change.after, err = t.parts().Write(ctx, version.PageTag, pins)
	c.Pages[i].Data = change.after
	return err
}
