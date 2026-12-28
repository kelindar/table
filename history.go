package table

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
)

func (t *Table) readCatalog(ctx context.Context, root tableRoot) (version.Catalog, error) {
	if root.Index.ID == "" {
		return version.Catalog{}, nil
	}
	data, err := t.readParts(ctx, root.Index)
	if err != nil {
		return version.Catalog{}, err
	}
	return decodeCatalog(data, root.Last)
}

func decodeCatalog(data []byte, last Version) (version.Catalog, error) {
	c, err := version.DecodeCatalog(data)
	if err != nil {
		return version.Catalog{}, err
	}
	if !c.Valid(uint64(last)) {
		return version.Catalog{}, ErrInvalidSegment
	}
	return c, nil
}

// Page ranges remain stable even when the last pin in a page is released.
func (t *Table) readPage(ctx context.Context, c version.Catalog, i int) (version.Groups, error) {
	if i == len(c.Pages) {
		return c.Tail, nil
	}
	data, err := t.readParts(ctx, c.Pages[i].Data)
	if err != nil {
		return nil, err
	}
	return decodePage(data, c, i)
}

func decodePage(data []byte, c version.Catalog, i int) (version.Groups, error) {
	pins, err := version.DecodePage(data)
	if err != nil {
		return nil, err
	}
	if !c.ValidPage(i, pins) {
		return nil, ErrInvalidSegment
	}
	return pins, nil
}

// Pin can seal one page. Unpin can replace or empty one.
type pageChange struct{ before, after, chunk checkpoint.Pointer }

func (t *Table) discardProposal(ctx context.Context, change pageChange) {
	t.discardParts(ctx, change.after)
	t.discardParts(ctx, change.chunk)
}

func (t *Table) updateIndex(ctx context.Context, root *tableRoot, remove Version, change *pageChange) error {
	c, err := t.readCatalog(ctx, *root)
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
		root.Index, err = t.writeParts(ctx, version.HistoryTag, c)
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
		change.after, err = t.writeParts(ctx, version.PageTag, c.Tail)
		if err != nil {
			return err
		}
		c.Seal(uint64(root.Last), change.after)
	}
	prefix := last.Prefix
	// Freeze long prefixes once. Subsequent pages store only deltas.
	if seal && len(last.Segments) > version.PageSize/8 {
		change.chunk, err = t.writeParts(ctx, version.ChunkTag, version.Chunk{Previous: last.Prefix, Segments: last.Segments})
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
	cached := t.prefix
	if cached.Head != p {
		// A local seal already has the delta. Only a foreign prefix needs I/O.
		segments := cached.Segments
		if cached.Head != last.Prefix {
			var err error
			segments, err = t.readPrefix(ctx, last.Prefix, nil)
			if err != nil {
				return nil, err
			}
		}
		if p != last.Prefix {
			segments = append(segments, last.Segments...)
		}
		slices.Sort(segments)
		cached = snapshot{p, segments}
		if len(segments) <= idlePrefixLimit || t.isActive() {
			t.prefix = cached
		} else {
			t.prefix = snapshot{}
		}
	}
	rest := version.ExcludeNames(names, cached.Segments)
	if len(names)-len(rest) != len(cached.Segments) {
		return nil, fmt.Errorf("table: missing segment from version prefix: %w", fs.ErrNotExist)
	}
	return rest, nil
}

// Mark each shared prefix once per collection. A historical open always
// reads the chain from storage and never touches the live writer's cache.
func (t *Table) readPrefix(ctx context.Context, p checkpoint.Pointer, live map[string]int) ([]string, error) {
	var names []string
	seen := make(map[string]bool)
	for p.ID != "" {
		if seen[p.ID] {
			return nil, ErrInvalidSegment
		}
		if live[p.ID] != 0 {
			break
		}
		seen[p.ID] = true
		data, err := t.readParts(ctx, p)
		if err != nil {
			return nil, err
		}
		var chunk version.Chunk
		if err := codec.Unpack(version.ChunkTag, data, &chunk); err != nil {
			return nil, err
		}
		if !version.ValidParts(chunk.Previous) || len(chunk.Segments) == 0 || !version.ValidNames(chunk.Segments) {
			return nil, ErrInvalidSegment
		}
		if live != nil {
			live[p.ID] = int(p.Parts)
		}
		names = append(names, chunk.Segments...)
		p = chunk.Previous
	}
	return names, nil
}

func (t *Table) releasePin(ctx context.Context, c *version.Catalog, v Version, change *pageChange) error {
	i := c.Locate(uint64(v))
	pins, err := t.readPage(ctx, *c, i)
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
	change.after, err = t.writeParts(ctx, version.PageTag, pins)
	c.Pages[i].Data = change.after
	return err
}
