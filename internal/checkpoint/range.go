package checkpoint

import (
	"context"
	"fmt"
	"maps"
	"math"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/segment"
	"github.com/zeebo/xxh3"
)

// Range is an inclusive interval of row hashes inside a single shard.
type Range struct {
	Index     int
	Low, High uint64
}

// Split divides an oversized range without overflowing at MaxUint64.
func (r Range) Split() (Range, Range) {
	mid := r.Low + (r.High-r.Low)/2
	return Range{r.Index, r.Low, mid}, Range{r.Index, mid + 1, r.High}
}

// Span returns the full range of shard i, or all hashes for an inline checkpoint.
func (m Manifest) Span(i int) Range {
	if len(m.Shards) == 0 {
		return Range{High: math.MaxUint64}
	}
	return Range{i, Start(m.Shards, i), m.Shards[i].End}
}

// Contains checks whether an ID belongs to this range.
func (r Range) Contains(id string) bool {
	h := xxh3.HashString(id)
	return h >= r.Low && h <= r.High
}

// ReadRange returns private rows for replay. A subrange reopens its original
// shard so the preceding attempt can be discarded before the next one starts.
func (s Store) ReadRange(ctx context.Context, head Pointer, m Manifest, r Range) (map[string]codec.Record, error) {
	records := m.Meta.Records
	var err error
	switch {
	case len(m.Shards) > 0:
		records, err = s.ReadShard(ctx, m, r.Index, row.KeepFrames)
	case records == nil:
		var inline Manifest
		inline, err = s.ReadManifest(ctx, head, row.KeepFrames)
		records = inline.Meta.Records
	}
	if err != nil {
		return nil, err
	}
	if records == nil {
		records = make(map[string]codec.Record)
	}
	if r != m.Span(r.Index) {
		maps.DeleteFunc(records, func(id string, _ codec.Record) bool { return !r.Contains(id) })
	}
	return records, nil
}

// Replay applies uncovered mutations to the supplied range. If the tail
// outgrows a page, discard the partial result and retry smaller ranges.
func (r Range) Replay(ctx context.Context, reader segment.Reader, names []string, records map[string]codec.Record) (codec.Stamp, bool, error) {
	state := replay{Range: r, records: records}
	for _, name := range names {
		seg, err := reader.Read(ctx, name)
		if err != nil {
			return state.clock, false, err
		}
		split, err := state.apply(reader.Fields, seg)
		if err != nil || split {
			return state.clock, split, err
		}
	}
	return state.clock, false, nil
}

type replay struct {
	Range
	records map[string]codec.Record
	layouts codec.Layouts
	clock   codec.Stamp
	growth  int64
}

// Track payload replacement and the map entry for each new row.
func (r *replay) apply(fields map[string]schema.Definition, seg segment.Segment[row.Mutation]) (bool, error) {
	for _, m := range seg.Mutations {
		if !r.Contains(m.ID) {
			continue
		}
		old, ok := r.records[m.ID]
		if err := m.Apply(r.records, fields, &r.layouts); err != nil {
			return false, fmt.Errorf("table: apply segment %q for checkpoint: %w", seg.ID+".bin", err)
		}
		if m.Stamp.Newer(r.clock) {
			r.clock = m.Stamp
		}
		r.growth += int64(len(r.records[m.ID].Payload) - len(old.Payload))
		if !ok {
			r.growth += int64(len(m.ID)) + 128
		}
		if r.growth > Target && r.Low < r.High && len(r.records) > 1 {
			return true, nil
		}
	}
	return false, nil
}
