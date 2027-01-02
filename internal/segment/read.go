package segment

import (
	"context"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
)

// Reader reads immutable segments using one table's schema.
type Reader struct {
	Objects       store.Objects
	Prefix, Table string
	Fields        map[string]schema.Definition
	Hash          uint64
	MaxValueBytes int
}

// Read validates the frame, identity and mutations before returning a segment.
func (r Reader) Read(ctx context.Context, name string) (Segment[row.Mutation], error) {
	data, err := r.Objects.Read(ctx, store.Key(r.Prefix, r.Table, "segments/"+name))
	if err != nil {
		return Segment[row.Mutation]{}, fmt.Errorf("table: read segment %q: %w", name, err)
	}
	if err := ctx.Err(); err != nil {
		return Segment[row.Mutation]{}, err
	}
	var seg Segment[row.Mutation]
	switch err := codec.Unpack(Kind, data, &seg); {
	case err != nil:
		return Segment[row.Mutation]{}, fmt.Errorf("table: decode segment %q: %w", name, err)
	case seg.ID != strings.TrimSuffix(name, ".bin") || seg.SchemaHash != r.Hash:
		return Segment[row.Mutation]{}, fmt.Errorf("table: invalid segment %q: %w", name, row.ErrInvalidSegment)
	}
	if !Valid(seg, r.Fields, r.MaxValueBytes) {
		return Segment[row.Mutation]{}, fmt.Errorf("table: validate segment %q: %w", name, row.ErrInvalidSegment)
	}
	return seg, nil
}

// Names returns sorted, distinct segment object names.
func (r Reader) Names(ctx context.Context) ([]string, error) {
	entries, err := store.List(ctx, r.Objects, r.Prefix, r.Table, "segments")
	if err != nil {
		return nil, err
	}
	return Names(ctx, entries)
}

// Names returns sorted, distinct segments from an existing listing.
func Names(ctx context.Context, entries []fs.DirEntry) ([]string, error) {
	names := make([]string, 0, len(entries))
	ordered := true
	for _, entry := range entries {
		switch err := ctx.Err(); {
		case err != nil:
			return nil, err
		case entry.IsDir():
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".bin") {
			continue
		}
		if n := len(names); n > 0 && names[n-1] >= name {
			ordered = false
		}
		names = append(names, name)
	}
	if ordered {
		return names, nil
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}
