package checkpoint

import (
	"context"
	"fmt"
	"slices"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
)

// Build replays uncovered segments in listing order, rewriting only dirty ranges.
// It consumes the inline records of previous. Immutable shards are reused.
func (s Store) Build(ctx context.Context, previous, next Manifest, names []string, reader segment.Reader) (*Manifest, error) {
	// Publication and cleanup still need the complete listing.
	if len(previous.Meta.Coverage) > 0 {
		names = ExcludeNames(slices.Clone(names), previous.Meta.Coverage)
	}
	b := builder{Store: s, reader: reader, previous: previous, next: &next}
	if !s.Paged {
		return b.resident(ctx, names)
	}
	dirty, err := previous.Route(ctx, reader, names)
	if err != nil {
		return nil, err
	}
	for i, parts := range dirty {
		if len(parts) == 0 && len(previous.Shards) > 0 {
			next.Shards = append(next.Shards, previous.Shards[i])
		} else if err := b.writeRange(ctx, previous.Span(i), parts); err != nil {
			return nil, err
		}
	}
	return &next, nil
}

type builder struct {
	Store
	reader   segment.Reader
	previous Manifest
	next     *Manifest
}

// Resident builds apply each segment once, even when it spans many shards.
func (b *builder) resident(ctx context.Context, names []string) (*Manifest, error) {
	dirty := make([]map[string]codec.Record, max(1, len(b.previous.Shards)))
	dirty[0] = b.previous.Meta.Records
	for chunk := range slices.Chunk(names, store.MaxShardReads) {
		segments, err := store.ReadBatch(ctx, len(chunk), func(ctx context.Context, i int) (segment.Segment[row.Mutation], error) {
			return b.reader.Read(ctx, chunk[i])
		})
		if err != nil {
			return nil, err
		}
		for _, seg := range segments {
			if err := b.apply(ctx, dirty, seg); err != nil {
				return nil, err
			}
		}
	}
	for i, records := range dirty {
		if records == nil && len(b.previous.Shards) > 0 {
			b.next.Shards = append(b.next.Shards, b.previous.Shards[i])
			continue
		}
		Frame(records)
		if err := b.WriteShard(ctx, b.next, b.previous.Span(i).High, records, len(b.previous.Shards) == 0); err != nil {
			return nil, err
		}
	}
	return b.next, nil
}

func (b *builder) apply(ctx context.Context, dirty []map[string]codec.Record, seg segment.Segment[row.Mutation]) error {
	batch := row.Replay{Clock: b.next.Meta.MaxClock}
	for _, m := range seg.Mutations {
		i := Index(b.previous.Shards, m.ID)
		if dirty[i] == nil {
			records, err := b.ReadRange(ctx, Pointer{ID: b.next.ParentID}, b.previous, b.previous.Span(i))
			if err != nil {
				return err
			}
			dirty[i] = records
		}
		if err := m.Apply(dirty[i], b.Fields, &batch); err != nil {
			return fmt.Errorf("table: apply segment %q for checkpoint: %w", seg.ID+".bin", err)
		}
	}
	b.next.Meta.MaxClock = batch.Clock
	return nil
}

// Route groups segment names by touched shard in replay order. A single
// range needs no routing pass.
func (m Manifest) Route(ctx context.Context, reader segment.Reader, pending []string) ([][]string, error) {
	if len(m.Shards) <= 1 {
		return [][]string{pending}, nil
	}
	dirty := make([][]string, len(m.Shards))
	for _, name := range pending {
		seg, err := reader.Read(ctx, name)
		if err != nil {
			return nil, err
		}
		for _, edit := range seg.Mutations {
			i := Index(m.Shards, edit.ID)
			if n := len(dirty[i]); n == 0 || dirty[i][n-1] != name {
				dirty[i] = append(dirty[i], name)
			}
		}
	}
	return dirty, nil
}

func (b *builder) writeRange(ctx context.Context, span Range, names []string) error {
	inline := len(b.previous.Shards) == 0 && span == b.previous.Span(0)
	records, err := b.ReadRange(ctx, Pointer{ID: b.next.ParentID}, b.previous, span)
	if err != nil {
		return err
	}
	b.previous.Meta.Records = nil // A split must reopen the unmodified parent.
	clock, split, err := span.Replay(ctx, b.reader, names, records)
	switch {
	case err != nil:
		return err
	case split:
		left, right := span.Split()
		if err := b.writeRange(ctx, left, names); err != nil {
			return err
		}
		return b.writeRange(ctx, right, names)
	case clock.Newer(b.next.Meta.MaxClock):
		b.next.Meta.MaxClock = clock
	}
	Frame(records)
	return b.WriteShard(ctx, b.next, span.High, records, inline)
}

// ExcludeNames removes covered entries in place from a sorted listing.
func ExcludeNames(names, covered []string) []string {
	return slices.DeleteFunc(names, func(name string) bool {
		for len(covered) > 0 && covered[0] < name {
			covered = covered[1:]
		}
		return len(covered) > 0 && covered[0] == name
	})
}
