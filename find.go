package table

import (
	"context"
	"iter"
	"math"

	"github.com/kelindar/floats"
	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/search"
	"github.com/kelindar/table/internal/simd"
)

// Match embeds the matching row. Distance is 1 minus cosine similarity
// for vectors (0 is closest, 2 is opposite), and zero for scalar matches.
type Match struct {
	Row
	Distance float64
}

// Find scans visible rows that contain field. Text uses case-sensitive substring
// matching, or a whole-string pattern when * or ? occurs. Other scalar fields match exactly, including
// BLOB bytes and normalized JSON. Scalar matches stream from a local snapshot.
//
// Vector queries take a nonzero, finite []float32 of the declared dimension.
// Find copies a vector before returning. WithEmbedder also accepts a string,
// embedded once per iteration before capturing the view. Find scans all rows, skips zero vectors,
// then yields by increasing cosine distance and row ID.
// Invalid fields and queries yield ErrInvalidValue. As with Each, use Clone to
// retain a row. Breaking the loop stops iteration.
func (t *Table) Find(ctx context.Context, field string, query any) iter.Seq2[Match, error] {
	d := t.fields[field]
	if text, ok := query.(string); ok && d.Dims > 0 {
		return func(yield func(Match, error) bool) {
			v, err := embedText(ctx, t.store.options.Embedder, text)
			if err != nil {
				yield(Match{}, err)
				return
			}
			t.Find(ctx, field, v)(yield)
		}
	}
	match, vector, ok := prepareFind(d, query)
	return func(yield func(Match, error) bool) {
		switch err := ctx.Err(); {
		case err != nil:
			yield(Match{}, err)
			return
		case !ok:
			yield(Match{}, invalidField(field))
			return
		}
		s, err := t.scan(ctx, 0)
		if err != nil {
			yield(Match{}, err)
			return
		}
		if match == nil {
			hits, err := s.vectorHits(ctx, field, d, vector)
			if err != nil {
				yield(Match{}, err)
				return
			}
			for hit := range s.nearest(hits) {
				if err := ctx.Err(); err != nil {
					yield(Match{}, err)
					return
				}
				ref, payload := s.at(hit.location)
				if !yield(Match{Row: t.recordRow(ref.ID, payload, &ref), Distance: 1 - float64(hit.key)}, nil) {
					return
				}
			}
			return
		}
		var buf row.Buffer
		if d.Kind == column.Boolean {
			f := blocks.Filter{Name: field}
			if match(cell{Type: column.Boolean, Integer: 1}) {
				f.Bit = 1
			}
			s.filters = []blocks.Filter{f}
		}
		row := t.row("", nil)
		for s.advance(&row) {
			if err := ctx.Err(); err != nil {
				yield(Match{}, err)
				return
			}
			if d.Kind == column.Boolean && len(s.pages) > 0 {
				if !yield(Match{Row: row}, nil) {
					return
				}
				continue
			}
			view := row
			value, _, err := view.lookup(field, d, &buf)
			if err != nil {
				yield(Match{}, err)
				return
			}
			if value.Type != 0 && match(value) && !yield(Match{Row: row}, nil) {
				return
			}
		}
		if err := ctx.Err(); err != nil {
			yield(Match{}, err)
		}
	}
}

func (s scan) vectorHits(ctx context.Context, field string, d definition, q simd.Cosine) ([]entry[float32], error) {
	s.vector = field
	count := len(s.delta)
	for _, p := range s.pages {
		if values := p.block.Fields[field]; values != nil {
			count += min(p.visible.Count(), values.Valid.Count())
		}
	}
	hits := make([]entry[float32], 0, count)
	switch d.Kind.VectorWidth() {
	case 4:
		return s.scanVectors(ctx, hits, d, q, floats.NewQ4)
	case 8:
		return s.scanVectors(ctx, hits, d, q, floats.NewQ8)
	default:
		return s.scanVectors(ctx, hits, d, q, floats.NewFP16)
	}
}

func (s *scan) scanVectors[V floats.Vector](ctx context.Context, hits []entry[float32], d definition, q simd.Cosine, newRow func(int, ...[]byte) V) ([]entry[float32], error) {
	const batchSize = 256
	query := q.Query(int(d.Kind.VectorWidth()))
	var rows [batchSize]V
	var scores [batchSize]float32
	var locations [batchSize]location
	// advance consumes the scan slices. Locations refer to the original snapshot.
	pages, tail := len(s.pages), len(s.delta)
	n := 0
	flush := func() {
		floats.CosineBatch(scores[:n], rows[:n], query)
		hits = appendScores(hits, locations[:n], scores[:n])
		n = 0
	}
	var buf row.Buffer
	var src [1][]byte
	row := s.table.row("", nil)
	for s.advance(&row) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var packed []byte
		var loc location
		if s.packed != nil {
			loc = location{uint32(pages - len(s.pages) + 1), row.base.Slot}
			packed, _ = s.packed.At(row.base.Slot)
		} else {
			loc.slot = uint32(tail - len(s.delta) - 1)
			var err error
			view := row
			_, packed, err = view.lookup(s.vector, d, &buf)
			if err != nil {
				return nil, err
			}
		}
		if len(packed) == 0 {
			continue
		}
		src[0] = packed
		rows[n] = newRow(len(query), src[:]...)
		locations[n] = loc
		n++
		// Compressed delta data borrows buf until the next lookup. Column
		// blocks and uncompressed binary payloads are immutable.
		if n == batchSize || row.base.Block == nil && row.payload[0] != codec.BinaryRowTag {
			flush()
		}
	}
	flush()
	return hits, ctx.Err()
}

func appendScores(hits []entry[float32], locations []location, scores []float32) []entry[float32] {
	for i, score := range scores {
		if !math.IsNaN(float64(score)) {
			hits = append(hits, entry[float32]{score, locations[i]})
		}
	}
	return hits
}

// Heapify in place. Only ties and yielded rows need to resolve their IDs.
func (v *snapshotRows) nearest(hits []entry[float32]) iter.Seq[entry[float32]] {
	return heap.Ordered(hits, func(i, j int) bool {
		a, b := hits[i], hits[j]
		// Keep batch scores at their original width. Compare the exact
		// distances exposed to callers, including ties near zero cosine.
		left, right := 1-float64(a.key), 1-float64(b.key)
		if left == right {
			return v.id(a.location) < v.id(b.location)
		}
		return left < right
	})
}

func prepareFind(d definition, query any) (func(cell) bool, simd.Cosine, bool) {
	var zero simd.Cosine
	switch {
	case d.Dims > 0:
		v, ok := query.([]float32)
		if !ok || len(v) != d.Dims {
			return nil, zero, false
		}
		q, ok := simd.NewCosine(v)
		return nil, q, ok
	case d.Kind == column.Text:
		pattern, ok := query.(string)
		if !ok {
			return nil, zero, false
		}
		match, err := search.Text(pattern)
		if err != nil {
			return nil, zero, false
		}
		return func(c cell) bool { return match(c.Text) }, zero, true
	default:
		value, ok := column.CellFrom(query, d)
		return func(c cell) bool { return c == value }, zero, ok
	}
}
