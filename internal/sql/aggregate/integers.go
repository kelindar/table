package aggregate

import (
	"context"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
)

// A full scan can retain at most 32 MiB of decoded integers per view.
const maxColumns = 4

// Integers reduces plain stored columns without retaining query results.
func (p *Plan) Integers(ctx context.Context, cache *column.IntColumns, row *table.RowReader, next func() bool) (bool, error) {
	if cache == nil || cache.Rows < 512 || cache.Rows > 1<<20 || !p.canReduceIntegers() {
		return false, nil
	}
	var cols [maxColumns][]int64
	if !cache.Mu.TryLock() {
		return false, nil
	}
	var ready bool
	if cache.Fields == nil {
		cache.Fields = make(map[string][]int64)
	} else {
		ready = p.decode(ctx, cache, row, next, &cols)
	}
	cache.Mu.Unlock()
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if !ready {
		return false, nil
	}
	return true, p.reduceIntegers(ctx, cache.Rows, cols[:])
}

func (p *Plan) canReduceIntegers() bool {
	if len(p.keys)+len(p.filters) != 0 || len(p.inputs) == 0 || len(p.inputs) > maxColumns {
		return false
	}
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.direct != sumInput && a.direct != countInput && (!a.distinct || a.op != countOp) {
			return false
		}
	}
	for i := range p.inputs {
		if p.inputs[i].Integer == nil || p.inputs[i].Name == "" {
			return false
		}
	}
	return true
}

func (p *Plan) reduceIntegers(ctx context.Context, rows int, cols [][]int64) error {
	for i := range p.aggregates {
		a, s := &p.aggregates[i], &p.states[i]
		switch {
		case a.input < 0:
			s.count = int64(rows)
		case a.distinct:
			if err := p.distinctColumn(ctx, i, cols[a.input]); err != nil {
				return err
			}
		case a.direct == sumInput:
			s.count = int64(len(cols[a.input]))
			for _, v := range cols[a.input] {
				if err := s.sum(a, v, 0); err != nil {
					return err
				}
			}
		default:
			s.count = int64(len(cols[a.input]))
		}
	}
	return ctx.Err()
}

func (p *Plan) distinctColumn(ctx context.Context, slot int, data []int64) error {
	for j, v := range data {
		if j%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if err := p.countDistinct(&p.distinctInts, slot, v, 0); err != nil {
			return err
		}
	}
	return nil
}

// A new snapshot scans normally on first use. While another reader builds
// the columns, competing queries can continue through the ordinary scan.
func (p *Plan) decode(ctx context.Context, cache *column.IntColumns, row *table.RowReader, next func() bool, cols *[maxColumns][]int64) bool {
	var slots [maxColumns]int
	missing := slots[:0]
	for i := range p.inputs {
		cols[i] = cache.Fields[p.inputs[i].Name]
		if cols[i] == nil {
			missing = append(missing, i)
		}
	}
	if len(missing) == 0 {
		return true
	}
	if len(cache.Fields)+len(missing) > maxColumns {
		return false
	}
	for _, i := range missing {
		cols[i] = make([]int64, 0, cache.Rows)
	}
	for next() {
		if ctx.Err() != nil {
			return false
		}
		for _, i := range missing {
			if v, ok := p.inputs[i].Integer(row); ok {
				cols[i] = append(cols[i], v)
			}
		}
	}
	for _, i := range missing {
		cache.Fields[p.inputs[i].Name] = cols[i]
	}
	return true
}
