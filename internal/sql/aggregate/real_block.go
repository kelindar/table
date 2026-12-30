package aggregate

import (
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/sql/record"
)

// Reduce both extrema of a stored column together. Keep SUM and AVG on
// their scalar paths to preserve their accumulation order.
type extremaBlock struct {
	read      func(*table.RowReader) (float64, bool)
	data      [128]float64
	n, rows   int
	low, high []byte
	bounds    *[2]string
}

func (p *Plan) addExtrema(r *table.RowReader) {
	b := p.block
	b.rows++
	if b.read != nil {
		if v, ok := b.read(r); ok {
			b.data[b.n] = v
			b.n++
			if b.n == len(b.data) {
				p.flushExtrema()
			}
		}
		return
	}
	// Text is borrowed only until the next row. Keep the two winning
	// values in reusable buffers and materialize each result once.
	v, ok := r.BorrowText(p.inputs[0].Name)
	if ok {
		b.addText(v)
	}
}

func (b *extremaBlock) addText(v string) {
	if b.n == 0 || v < string(b.low) {
		b.low = append(b.low[:0], v...)
	}
	if b.n == 0 || v > string(b.high) {
		b.high = append(b.high[:0], v...)
	}
	b.n++
}

func (p *Plan) flushExtrema() {
	b := p.block
	low, high := record.Value{Valid: true}, record.Value{Valid: true}
	switch {
	case b.bounds != nil:
		low.Text, high.Text = b.bounds[0], b.bounds[1]
	case b.read == nil:
		low.Text, high.Text = string(b.low), string(b.high)
	case b.n > 0:
		low.Real, high.Real = simd.Extrema(b.data[:b.n])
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
		s.extremum(a, v)
	}
	b.n, b.rows = 0, 0
}
