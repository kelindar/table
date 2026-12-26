package table

import (
	"context"
	"iter"
	"math"

	"github.com/kelindar/floats"
	"github.com/kelindar/table/internal/codec"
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
// BLOB bytes and normalized JSON. Scalar matches stream in Each order under the
// same read lock. Do not call table or store operations inside a scalar scan.
//
// Vector queries take a nonzero, finite []float32 of the declared dimension.
// Find copies a vector before returning. WithEmbedder also accepts a string,
// embedded once per iteration before locking. Find scans all rows, skips zero vectors,
// then releases the lock and yields by increasing cosine distance and row ID.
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
		if match == nil {
			hits, err := t.vectorHits(ctx, field, d, vector)
			if err != nil {
				yield(Match{}, err)
				return
			}
			for hit := range search.Nearest(hits) {
				if err := ctx.Err(); err != nil {
					yield(Match{}, err)
					return
				}
				if !yield(Match{Row: t.recordRow(hit.ID, hit.Payload, hit.Base), Distance: hit.Distance}, nil) {
					return
				}
			}
			return
		}
		var buf row.Buffer

		var filter string
		bit := 0
		if d.Kind == column.Boolean {
			filter = field
			if match(cell{Type: column.Boolean, Integer: 1}) {
				bit = 1
			}
		}
		for row, err := range t.each(ctx, filter, bit) {
			if err != nil {
				yield(Match{}, err)
				return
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
	}
}

func (t *Table) vectorHits(ctx context.Context, field string, d definition, q simd.Cosine) ([]search.Hit, error) {
	switch d.Kind.VectorWidth() {
	case 4:
		return t.scanVectors(ctx, field, d, q, floats.NewQ4)
	case 8:
		return t.scanVectors(ctx, field, d, q, floats.NewQ8)
	default:
		return t.scanVectors(ctx, field, d, q, floats.NewFP16)
	}
}

func (t *Table) scanVectors[V floats.Vector](ctx context.Context, field string, d definition, q simd.Cosine, newRow func(int, ...[]byte) V) ([]search.Hit, error) {
	const batchSize = 256
	width := d.Kind.VectorWidth()
	query := q.Query(int(width))
	var rows [batchSize]V
	var scores [batchSize]float32
	var hits []search.Hit
	n := 0
	flush := func() {
		floats.CosineBatch(scores[:n], rows[:n], query)
		hits = scoreHits(hits, scores[:n])
		n = 0
	}
	var buf row.Buffer
	var src [1][]byte
	for row, err := range t.each(ctx, "", 0) {
		if err != nil {
			return nil, err
		}
		view := row
		_, packed, err := view.lookup(field, d, &buf)
		if err != nil {
			return nil, err
		}
		if len(packed) == 0 {
			continue
		}
		if hits == nil && row.base != nil {
			hits = make([]search.Hit, 0, t.columns.count(field))
		}
		src[0] = packed
		rows[n] = newRow(len(query), src[:]...)
		hits = append(hits, search.Hit{ID: row.id, Payload: row.payload, Base: row.base})
		n++
		// Compressed delta data borrows buf until the next lookup. Column
		// blocks and uncompressed binary payloads are immutable.
		if n == batchSize || row.base == nil && row.payload[0] != codec.BinaryRowTag {
			flush()
		}
	}
	flush()
	return hits, nil
}

// scoreHits applies scores to the last batch, dropping zero-norm rows.
func scoreHits(hits []search.Hit, scores []float32) []search.Hit {
	start := len(hits) - len(scores)
	out := hits[:start]
	for i, score := range scores {
		if !math.IsNaN(float64(score)) {
			hit := hits[start+i]
			hit.Distance = 1 - float64(score)
			out = append(out, hit)
		}
	}
	return out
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
