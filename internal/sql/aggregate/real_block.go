package aggregate

import (
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/sql/record"
)

// Reduce both extrema of a stored REAL together. Keep SUM and AVG on
// their scalar paths to preserve their accumulation order.
type extremaBlock struct {
	data    [128]float64
	n, rows int
}

func (p *Plan) canBatch() bool {
	if len(p.keys) != 0 || len(p.inputs) != 1 || len(p.filters) != 0 || p.inputs[0].Number == nil {
		return false
	}
	var low, high bool
	for _, a := range p.aggregates {
		switch a.op {
		case "min":
			low = true
		case "max":
			high = true
		case countOp:
		default:
			return false
		}
	}
	return low && high
}

func (p *Plan) addReal(r *table.RowReader) {
	b := p.block
	b.rows++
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
	var low, high float64
	if b.n > 0 {
		low, high = simd.Extrema(b.data[:b.n])
	}
	for i, a := range p.aggregates {
		s := &p.states[i]
		if a.input < 0 {
			s.count += int64(b.rows)
			continue
		}
		s.count += int64(b.n)
		if b.n == 0 || a.op == countOp {
			continue
		}
		v := low
		if a.op == "max" {
			v = high
		}
		s.extremum(&a, record.Value{Valid: true, Real: v})
	}
	b.n, b.rows = 0, 0
}
