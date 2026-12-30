package aggregate

import (
	"context"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// A full scan can retain at most 32 MiB of decoded integers per view.
const maxColumns = 4

// IntegerTest is one exact comparison on a stored integer column.
type IntegerTest struct {
	Name  string
	Node  *ast.BinaryExpr
	Value int64
}

// Count handles COUNT(*) and counts grouped by the tested column.
// NULLs never match a comparison, so both consume the compact value slice.
func (f IntegerTest) Count(ctx context.Context, cache *column.ScanCache, row *table.RowReader, next func() bool, p *Plan) (int64, bool, error) {
	if p != nil && (p.counts == nil || len(p.keys) != 1 || p.keys[0].Name != f.Name) {
		return 0, false, nil
	}
	var cols intScan
	if !cols.load(ctx, cache, row, next, []string{f.Name}) {
		return 0, false, nil
	}
	op := f.Node.Op
	var count int64
	for i, v := range cols[0].Values {
		if i%1024 == 0 && ctx.Err() != nil {
			break
		}
		if !expr.Compare(op, v, f.Value) {
			continue
		}
		if p == nil {
			count++
			continue
		}
		p.scratch[0].Int, p.scratch[0].Valid = v, true
		index, fresh := p.index.number(p.scratch[0])
		if err := p.addGroup(nil, index, fresh); err != nil {
			return 0, true, err
		}
	}
	return count, true, ctx.Err()
}

// Integers reduces plain stored columns without retaining query results.
func (p *Plan) Integers(ctx context.Context, cache *column.ScanCache, row *table.RowReader, next func() bool) (bool, error) {
	var cols intScan
	var fields [maxColumns]string
	if !p.canReduceIntegers(fields[:]) || !cols.load(ctx, cache, row, next, fields[:len(p.keys)+len(p.inputs)]) {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	// Unique across the column implies unique in each group. Metered
	// executions still account for every distinct key. Restore the plan
	// even on error, since another snapshot can contain duplicates.
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.distinct && p.meter == nil && cols[len(p.keys)+a.input].Unique {
			a.direct = countInput
			defer func() { a.direct = anyInput }()
		}
	}
	if len(p.keys) > 0 {
		return true, p.groupIntegers(ctx, cache.Rows, cols[:])
	}
	return true, p.reduceIntegers(ctx, cache.Rows, cols[:])
}

func (p *Plan) canReduceIntegers(fields []string) bool {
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
		fields[i] = f.Name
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
		case a.distinct && a.direct != countInput:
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

type intScan [maxColumns]column.Ints

func (cols *intScan) load(ctx context.Context, cache *column.ScanCache, row *table.RowReader, next func() bool, fields []string) bool {
	if cache == nil || cache.Rows < 512 || cache.Rows > 1_000_000 || !cache.Mu.TryLock() {
		return false
	}
	defer cache.Mu.Unlock()
	if cache.Fields == nil {
		cache.Fields = make(map[string]column.Ints)
		return false
	}
	return cols.decode(ctx, cache, row, next, fields)
}

// A new snapshot scans normally on first use. While another reader builds
// the columns, competing queries can continue through the ordinary scan.
func (cols *intScan) decode(ctx context.Context, cache *column.ScanCache, row *table.RowReader, next func() bool, fields []string) bool {
	var slots [maxColumns]int
	missing := slots[:0]
	for i := range fields {
		cols[i] = cache.Fields[fields[i]]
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
			return true
		}
		for _, i := range missing {
			v, ok := row.Get[codec.BoundInteger](fields[i])
			cols[i].Append(j, cache.Rows, int64(v), ok)
		}
	}
	for _, i := range missing {
		cols[i].Unique = denseUnique(cols[i].Values)
		cache.Fields[fields[i]] = cols[i]
	}
	return true
}

// Prove uniqueness only in a bounded window around the first value.
// Unsigned subtraction preserves distinct offsets even across int64 wrap.
// Sparse or repeated values keep the ordinary DISTINCT set.
func denseUnique(values []int64) bool {
	n := uint64(len(values))
	seen := make(bitmap.Bitmap, (2*n+63)/64)
	for _, v := range values {
		off := uint64(v) - uint64(values[0]) + n
		if off >= 2*n || seen.Contains(uint32(off)) {
			return false
		}
		seen.Set(uint32(off))
	}
	return true
}
