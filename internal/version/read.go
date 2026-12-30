package version

import (
	"context"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
)

// ReadCatalog loads the history index and validates its version range.
func (root Root[V]) ReadCatalog(ctx context.Context, parts checkpoint.Parts) (Catalog, error) {
	if root.Index.ID == "" {
		return Catalog{}, nil
	}
	data, err := parts.Read(ctx, root.Index)
	if err != nil {
		return Catalog{}, err
	}
	var c Catalog
	if err := codec.Unpack(HistoryTag, data, &c); err != nil {
		return Catalog{}, err
	}
	if !c.Valid(uint64(root.Last)) {
		return Catalog{}, checkpoint.ErrInvalidSegment
	}
	return c, nil
}

// ReadPage returns a sealed page or the catalog tail.
func (c Catalog) ReadPage(ctx context.Context, parts checkpoint.Parts, i int) (Groups, error) {
	if i == len(c.Pages) {
		return c.Tail, nil
	}
	data, err := parts.Read(ctx, c.Pages[i].Data)
	if err != nil {
		return nil, err
	}
	var pins Groups
	if err := codec.Unpack(PageTag, data, &pins); err != nil {
		return nil, err
	}
	if !c.ValidPage(i, pins) {
		return nil, checkpoint.ErrInvalidSegment
	}
	return pins, nil
}

// ReadPrefix follows the immutable segment chain. A non-nil live map marks
// each chunk once during garbage collection and stops at shared prefixes.
func ReadPrefix(ctx context.Context, parts checkpoint.Parts, p checkpoint.Pointer, live map[string]int) ([]string, error) {
	var names []string
	seen := make(map[string]bool)
	for p.ID != "" {
		if seen[p.ID] {
			return nil, checkpoint.ErrInvalidSegment
		}
		if live[p.ID] != 0 {
			break
		}
		seen[p.ID] = true
		data, err := parts.Read(ctx, p)
		if err != nil {
			return nil, err
		}
		var chunk Chunk
		if err := codec.Unpack(ChunkTag, data, &chunk); err != nil {
			return nil, err
		}
		if !ValidParts(chunk.Previous) || len(chunk.Segments) == 0 || !ValidNames(chunk.Segments) {
			return nil, checkpoint.ErrInvalidSegment
		}
		if live != nil {
			live[p.ID] = int(p.Parts)
		}
		names = append(names, chunk.Segments...)
		p = chunk.Previous
	}
	return names, nil
}
