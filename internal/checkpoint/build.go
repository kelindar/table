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
	if s.Paged {
		return s.buildPaged(ctx, previous, next, names, reader)
	}
	// Load only ranges touched by new durable mutations. An empty table
	// and a legacy checkpoint both start with one full-range partition.
	inline := len(previous.Shards) == 0
	if inline {
		previous.Shards = []Shard{{End: ^uint64(0)}}
	}
	dirty := make([]map[string]codec.Record, len(previous.Shards))
	dirty[0] = previous.Meta.Records
	for batch := range slices.Chunk(names, store.MaxShardReads) {
		segments, err := store.ReadBatch(ctx, len(batch), func(ctx context.Context, i int) (segment.Segment[row.Mutation], error) {
			return reader.Read(ctx, batch[i])
		})
		if err != nil {
			return nil, err
		}
		for _, seg := range segments {
			if err := s.replaySegment(ctx, previous, &next, dirty, seg); err != nil {
				return nil, err
			}
		}
	}
	for i, part := range previous.Shards {
		if dirty[i] == nil {
			next.Shards = append(next.Shards, part)
			continue
		}
		Frame(dirty[i])
		if err := s.WriteShard(ctx, &next, part.End, dirty[i], inline); err != nil {
			return nil, err
		}
	}
	return &next, nil
}

// Load each affected shard once, leaving untouched ranges for reuse.
func (s Store) replaySegment(ctx context.Context, previous Manifest, next *Manifest, dirty []map[string]codec.Record, seg segment.Segment[row.Mutation]) error {
	var err error
	var layouts codec.Layouts
	for _, m := range seg.Mutations {
		i := Index(previous.Shards, m.ID)
		if dirty[i] == nil {
			dirty[i], err = s.ReadShard(ctx, previous, i, row.KeepFrames)
			if err != nil {
				return err
			}
		}
		if err := m.Apply(dirty[i], s.Fields, &layouts); err != nil {
			return fmt.Errorf("table: apply segment %q for checkpoint: %w", seg.ID+".bin", err)
		}
		if m.Stamp.Newer(next.Meta.MaxClock) {
			next.Meta.MaxClock = m.Stamp
		}
	}
	return nil
}

// buildPaged rewrites one dirty shard at a time. It has the same publication
// contract as Build, but rereads segments instead of retaining all dirty rows.
func (s Store) buildPaged(ctx context.Context, previous, next Manifest, names []string, reader segment.Reader) (*Manifest, error) {
	b := pagedBuild{Store: s, reader: reader, previous: previous, next: &next}
	dirty, err := previous.Route(ctx, reader, names)
	if err != nil {
		return nil, err
	}
	for i, parts := range dirty {
		if len(parts) == 0 && len(previous.Shards) > 0 {
			next.Shards = append(next.Shards, previous.Shards[i])
			continue
		}
		if err := b.write(ctx, previous.Span(i), parts); err != nil {
			return nil, err
		}
	}
	return &next, nil
}

type pagedBuild struct {
	Store
	reader   segment.Reader
	previous Manifest
	next     *Manifest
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

func (b *pagedBuild) write(ctx context.Context, span Range, names []string) error {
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
		if err := b.write(ctx, left, names); err != nil {
			return err
		}
		return b.write(ctx, right, names)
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
