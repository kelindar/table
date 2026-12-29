package aggregate

import (
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/sql/record"
)

// Reduce both extrema of a stored REAL together. Keep SUM and AVG on
// their scalar paths to preserve their accumulation order.
type extremaBlock struct {
	read    func(*table.RowReader) (float64, bool)
	data    [128]float64
	n, rows int
}

func (p *Plan) addReal(r *table.RowReader) {
	b := p.block
	b.rows++
	if v, ok := b.read(r); ok {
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
	for i := range p.aggregates {
		a := &p.aggregates[i]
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
		s.extremum(a, record.Value{Valid: true, Real: v})
	}
	b.n, b.rows = 0, 0
}
