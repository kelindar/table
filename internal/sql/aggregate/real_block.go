package aggregate

import (
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/sql/record"
)

// Reduce both extrema of a stored REAL together. Keep SUM and AVG on
// their scalar paths to preserve their accumulation order.
type extremaBlock struct {
	data [128]float64
	n    int
}

func (p *Plan) canBatch() bool {
	if len(p.keys) != 0 || len(p.inputs) != 1 || len(p.aggregates) != 2 || len(p.filters) != 0 {
		return false
	}
	f := p.inputs[0]
	a, b := p.aggregates[0], p.aggregates[1]
	return f.Number != nil && f.Name != "" && !a.distinct && !b.distinct &&
		(a.op == "min" && b.op == "max" || a.op == "max" && b.op == "min")
}

func (p *Plan) addReal(r *table.RowReader) {
	b := p.block
	if v, ok := p.inputs[0].Number(r); ok {
		b.data[b.n] = v
		b.n++
		if b.n == len(b.data) {
			p.flushReal()
		}
	}
}

func (p *Plan) flushReal() {
	b := p.block
	if b.n == 0 {
		return
	}
	low, high := simd.Extrema(b.data[:b.n])
	for i, a := range p.aggregates {
		v := low
		if a.op == "max" {
			v = high
		}
		s := &p.states[i]
		if s.count == 0 || a.op == "min" && v < s.Real || a.op == "max" && v > s.Real {
			s.Value = record.Value{Valid: true, Real: v}
		}
		s.count += int64(b.n)
	}
	b.n = 0
}
