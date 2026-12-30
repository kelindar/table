package aggregate

import (
	"context"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/sql/record"
)

// A full scan can retain at most 32 MiB of decoded integers per view.
const maxColumns = 4

// Integers reduces plain stored columns without retaining query results.
func (p *Plan) Integers(ctx context.Context, cache *column.IntColumns, row *table.RowReader, next func() bool) (bool, error) {
	if cache == nil || cache.Rows < 512 || cache.Rows > 1_000_000 || !p.canReduceIntegers() {
		return false, nil
	}
	var cols [maxColumns]column.Ints
	if !cache.Mu.TryLock() {
		return false, nil
	}
	var ready bool
	if cache.Fields == nil {
		cache.Fields = make(map[string]column.Ints)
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
	if len(p.keys) > 0 {
		return true, p.groupIntegers(ctx, cache.Rows, cols[:])
	}
	return true, p.reduceIntegers(ctx, cache.Rows, cols[:])
}

func (p *Plan) canReduceIntegers() bool {
	if len(p.keys) > 1 || len(p.filters) != 0 || len(p.inputs) == 0 || len(p.inputs)+len(p.keys) > maxColumns {
		return false
	}
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.direct != sumInput && a.op != countOp {
			return false
		}
	}
	for i := range len(p.inputs) + len(p.keys) {
		f := p.integerField(i)
		if f.Integer == nil || f.Name == "" {
			return false
		}
	}
	return true
}

// Both the row decoder and snapshot cache read keys before aggregate inputs.
func (p *Plan) integerField(i int) *record.Expression {
	if i < len(p.keys) {
		return &p.keys[i]
	}
	return &p.inputs[i-len(p.keys)].Expression
}

func (p *Plan) groupIntegers(ctx context.Context, rows int, cols []column.Ints) error {
	key := &p.scratch[0]
	for j := range rows {
		if j%256 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		p.rowNumber++
		for i := range p.inputs {
			in := &p.inputs[i]
			in.cached.Int, in.cached.Valid = cols[i+1].Next(j)
			in.rowNumber = p.rowNumber
		}
		key.Int, key.Valid = cols[0].Next(j)
		index, fresh := p.index.number(*key)
		if err := p.addGroup(nil, index, fresh); err != nil {
			return err
		}
	}
	return nil
}

func (p *Plan) reduceIntegers(ctx context.Context, rows int, cols []column.Ints) error {
	for i := range p.aggregates {
		a, s := &p.aggregates[i], &p.states[i]
		switch {
		case a.input < 0:
			s.count = int64(rows)
		case a.distinct:
			if err := p.distinctColumn(ctx, i, cols[a.input].Values); err != nil {
				return err
			}
		case a.direct == sumInput:
			s.count = int64(len(cols[a.input].Values))
			for _, v := range cols[a.input].Values {
				if err := s.sum(a, v, 0); err != nil {
					return err
				}
			}
		default:
			s.count = int64(len(cols[a.input].Values))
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
func (p *Plan) decode(ctx context.Context, cache *column.IntColumns, row *table.RowReader, next func() bool, cols *[maxColumns]column.Ints) bool {
	var slots [maxColumns]int
	missing := slots[:0]
	for i := range len(p.inputs) + len(p.keys) {
		cols[i] = cache.Fields[p.integerField(i).Name]
		if cols[i].Values == nil {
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
		cols[i].Values = make([]int64, 0, cache.Rows)
	}
	for j := 0; next(); j++ {
		if ctx.Err() != nil {
			return false
		}
		for _, i := range missing {
			v, ok := p.integerField(i).Integer(row)
			cols[i].Append(j, cache.Rows, v, ok)
		}
	}
	for _, i := range missing {
		cache.Fields[p.integerField(i).Name] = cols[i]
	}
	return true
}
