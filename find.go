package table

import (
	"context"
	"iter"

	"github.com/kelindar/table/internal/codec"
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
		var hits []search.Hit
		var buf rowBuffer

		for row, err := range t.Each(ctx) {
			if err != nil {
				yield(Match{}, err)
				return
			}
			if len(row.payload) == 0 {
				continue
			}
			view := row
			raw, err := view.unpack(&buf)
			if err != nil {
				yield(Match{}, err)
				return
			}
			input := codec.Lookup(raw, field)
			if !input.Exists() {
				continue
			}
			if match != nil {
				value, valid := storedCell(input, d, view.data)
				if !valid {
					yield(Match{}, invalidField(field))
					return
				}
				if match(value) && !yield(Match{Row: row}, nil) {
					return
				}
				continue
			}
			packed, valid := binaryField(input, d, view.data)
			if !valid {
				yield(Match{}, invalidField(field))
				return
			}
			if distance, valid := vector.DistancePacked(d.Kind.VectorWidth().Packed(packed)); valid {
				hits = append(hits, search.Hit{ID: row.id, Payload: row.payload, Distance: distance})
			}
		}
		for hit := range search.Nearest(hits) {
			if err := ctx.Err(); err != nil {
				yield(Match{}, err)
				return
			}
			if !yield(Match{Row: t.row(hit.ID, hit.Payload), Distance: hit.Distance}, nil) {
				return
			}
		}
	}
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
		value, ok := cellFrom(query, d)
		return func(c cell) bool { return c == value }, zero, ok
	}
}
