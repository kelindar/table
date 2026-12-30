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
	// Load only ranges touched by new durable mutations. An empty table
	// and a legacy checkpoint both start with one full-range partition.
	inline := len(previous.Shards) == 0
	if inline {
		previous.Shards = []Shard{{End: ^uint64(0)}}
	}
	dirty := make([]map[string]codec.Record, len(previous.Shards))
	dirty[0] = previous.Meta.Records
	for batch := range slices.Chunk(previous.pending(names), store.MaxShardReads) {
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

// Keep the full listing intact for publication and cleanup. A fresh
// checkpoint can replay the listing directly without copying any names.
func (m Manifest) pending(names []string) []string {
	if len(m.Meta.Coverage) == 0 {
		return names
	}
	var pending []string
	for _, name := range names {
		if _, covered := slices.BinarySearch(m.Meta.Coverage, name); !covered {
			pending = append(pending, name)
		}
	}
	return pending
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
