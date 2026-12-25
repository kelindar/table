package sql

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

func (b *binder) vector(ctx context.Context, n *ast.Call) (record.Expression, error) {
	name := strings.ToLower(n.Name.Name)
	unary := strings.HasPrefix(name, "vector_")
	switch {
	case unary && len(n.Args) != 1 || !unary && len(n.Args) != 2:
		return record.Expression{}, fmt.Errorf("invalid arguments to %s", name)
	case n.Filter != nil || n.Over != nil || n.Distinct.IsValid() || n.Schema != nil || n.All.IsValid() || n.Star.IsValid():
		return record.Expression{}, fmt.Errorf("unsupported function %q", n.Name.Name)
	}
	col, ok := n.Args[0].(*ast.Ident)
	switch {
	case !ok || !strings.HasPrefix(b.schema[col.Name], "VECTOR"):
		return record.Expression{}, fmt.Errorf("expected vector column")
	case unary:
		return vectorUnary(name, col.Name), nil
	}
	arg, err := b.Value(n.Args[1])
	if err != nil {
		return record.Expression{}, err
	}
	metricName := name
	if metricName == "cosine_similarity" {
		metricName = "cosine_distance"
	}
	if previous := b.distance; previous != nil && previous.name == metricName && previous.column == col.Name && previous.equal(arg) {
		// An ordered write can see different versions of the same ID in
		// the scan, the locked predicate and RETURNING. Only reuse the query.
		previous.reader.shared = b.mode != writeCandidates
		return previous.reader.metric(name), nil
	}
	v, _ := arg.([]float32)
	if text, ok := arg.(string); ok {
		if b.validate {
			return record.Expression{Kind: "number", Number: func(*table.RowReader) (float64, bool) { return 0, false }}, nil
		}
		v, err = b.engine.Store.EmbedText(ctx, text)
		if err != nil {
			return record.Expression{}, err
		}
	}
	_, size, _ := strings.Cut(b.schema[col.Name], "(")
	if size != strconv.Itoa(len(v))+")" {
		return record.Expression{}, fmt.Errorf("%s: %w", name, table.ErrInvalidValue)
	}
	if name == "dot_product" || name == "l2_distance" {
		if norm := simd.Norm(v); math.IsInf(norm, 0) || math.IsNaN(norm) {
			return record.Expression{}, table.ErrInvalidValue
		}
		metric := simd.Dot
		if name == "l2_distance" {
			metric = simd.L2
		}
		query := slices.Clone(v)
		read := func(r *table.RowReader) (float64, bool) {
			x, ok := r.Get[[]float32](col.Name)
			if !ok {
				return 0, false
			}
			return metric(x, query), true
		}
		if !b.shareDistance {
			return record.Expression{Kind: "number", Number: read}, nil
		}
		reader := &distanceReader{compute: read}
		b.distance = &distanceInput{name: metricName, column: col.Name, arg: arg, reader: reader}
		return reader.metric(name), nil
	}
	q, valid := simd.NewCosine(v)
	switch {
	case !valid:
		return record.Expression{}, fmt.Errorf("%s: %w", name, table.ErrInvalidValue)
	case name == "cosine_similarity" && !b.shareDistance:
		return record.Expression{Kind: "number", Number: func(r *table.RowReader) (float64, bool) {
			d, ok := readDistance(r, col.Name, q)
			if !ok {
				return 0, false
			}
			return 1 - d, true
		}}, nil
	case !b.shareDistance:
		return record.Expression{Name: "cosine_distance", Kind: "number", Number: func(r *table.RowReader) (float64, bool) { return readDistance(r, col.Name, q) }}, nil
	}
	reader := &distanceReader{column: col.Name, query: q}
	b.distance = &distanceInput{name: metricName, column: col.Name, arg: arg, reader: reader}
	return reader.metric(name), nil
}

func vectorUnary(name, column string) record.Expression {
	switch name {
	case "vector_dimensions":
		return record.Expression{Kind: "integer", Integer: func(r *table.RowReader) (int64, bool) {
			p, ok := r.Get[simd.Packed](column)
			if !ok {
				return 0, false
			}
			if p.Width == 8 {
				return int64(len(p.Data) - 4), true
			}
			return int64(len(p.Data) * 8 / p.Width), true
		}}
	case "vector_norm":
		return record.Expression{Kind: "number", Number: func(r *table.RowReader) (float64, bool) {
			v, ok := r.Get[[]float32](column)
			if !ok {
				return 0, false
			}
			return simd.Norm(v), true
		}}
	default:
		return record.Expression{Kind: "vector", Read: func(r *table.RowReader) any {
			v, ok := r.Get[[]float32](column)
			if !ok {
				return nil
			}
			norm := simd.Norm(v)
			if norm == 0 {
				return nil
			}
			out := make([]float32, len(v))
			for i, x := range v {
				out[i] = float32(float64(x) / norm)
			}
			return out
		}}
	}
}

// Keep the borrowed argument only while binding. A shared distance
// reader owns the query vector and memoizes one row across filter and rank.
type distanceInput struct {
	name   string
	column string
	arg    any
	reader *distanceReader
}

func (d *distanceInput) equal(arg any) bool {
	switch v := arg.(type) {
	case string:
		return v == d.arg
	case []float32:
		other, ok := d.arg.([]float32)
		return ok && slices.Equal(v, other)
	}
	return false
}

type distanceReader struct {
	compute func(*table.RowReader) (float64, bool)
	column  string
	query   simd.Cosine
	shared  bool
	id      string
	score   float64
	valid   bool
}

func (d *distanceReader) metric(name string) record.Expression {
	if name == "cosine_similarity" {
		return record.Expression{Kind: "number", Number: func(r *table.RowReader) (float64, bool) {
			v, ok := d.read(r)
			if !ok {
				return 0, false
			}
			return 1 - v, true
		}}
	}
	if d.compute != nil {
		return record.Expression{Kind: "number", Number: d.read}
	}
	return d.field()
}
func (d *distanceReader) field() record.Expression {
	return record.Expression{Name: "cosine_distance", Kind: "number", Number: d.read}
}
func (d *distanceReader) read(r *table.RowReader) (float64, bool) {
	if d.shared && d.id == r.ID() {
		return d.score, d.valid
	}
	var score float64
	var ok bool
	if d.compute != nil {
		score, ok = d.compute(r)
	} else {
		score, ok = readDistance(r, d.column, d.query)
	}
	if d.shared {
		d.id, d.score, d.valid = r.ID(), score, ok
	}
	return score, ok
}

func readDistance(r *table.RowReader, column string, q simd.Cosine) (float64, bool) {
	vec, ok := r.Get[simd.Packed](column)
	if !ok {
		return 0, false
	}
	return q.DistancePacked(vec)
}
