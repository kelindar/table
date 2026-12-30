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
const integerUnits = 8_000_000 // Four-byte slots across all cached fields.

// ColumnTest is one exact comparison on a stored column.
type ColumnTest struct {
	Name  string
	Text  string
	Node  *ast.BinaryExpr
	Value int64
}

// Count handles COUNT(*) and counts grouped by the tested column.
// NULLs never match a comparison, so both consume the compact value slice.
func (f ColumnTest) Count(ctx context.Context, cache *column.ScanCache, row *table.RowReader, next func() bool, p *Plan) (int64, bool, error) {
	if p != nil && (!p.countAll() || len(p.keys) != 1 || p.keys[0].Name != f.Name) {
		return 0, false, nil
	}
	var cols intScan
	if !cols.load(ctx, cache, row, next, []string{f.Name}) {
		return 0, false, nil
	}
	if cols[0].Small != nil {
		return f.count(ctx, p, cols[0].Small)
	}
	return f.count(ctx, p, cols[0].Values)
}

func (f ColumnTest) count[T int32 | int64](ctx context.Context, p *Plan, values []T) (int64, bool, error) {
	op := f.Node.Op
	var count int64
	for i, x := range values {
		v := int64(x)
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
	if len(p.keys) > 0 {
		return true, p.groupIntegers(ctx, cache.Rows, cols[:])
	}
	return true, p.reduceIntegers(ctx, cache.Rows, cols[:])
}

func (p *Plan) canReduceIntegers(fields []string) bool {
	n := len(p.keys) + len(p.inputs)
	if len(p.keys) > 2 || n == 0 || n > maxColumns {
		return false
	}
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.filter != 0 && (len(p.keys) == 0 || !p.filters[a.filter-1].cached) {
			return false
		}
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
	var slots [2048]uint32
	key := p.scratch
	for i := range p.inputs {
		p.inputs[i].rowNumber = p.rowNumber
		p.inputs[i].unique = p.meter == nil && cols[len(key)+i].Unique
	}
	for j := range rows {
		if j%256 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		for i := range p.inputs {
			in := &p.inputs[i]
			in.cached.Int, in.cached.Valid = cols[i+len(key)].Next(j)
		}
		var index int
		var fresh bool
		if len(key) == 2 {
			var k integerPair
			k.left, k.hasLeft = cols[0].Next(j)
			k.right, k.hasRight = cols[1].Next(j)
			index, fresh = p.pair(key, k)
		} else {
			v, ok := cols[0].Next(j)
			index, fresh = p.integerGroup(&slots, v, ok)
		}
		if err := p.addGroup(nil, index, fresh); err != nil {
			return err
		}
	}
	return nil
}

func (p *Plan) integerGroup(slots *[2048]uint32, v int64, valid bool) (int, bool) {
	small := valid && uint64(v) < uint64(len(slots))
	if small && slots[v] != 0 {
		return int(slots[v]) - 1, false
	}
	p.scratch[0].Int, p.scratch[0].Valid = v, valid
	i, fresh := p.index.number(p.scratch[0])
	if small {
		slots[v] = uint32(i + 1)
	}
	return i, fresh
}

func (p *Plan) reduceIntegers(ctx context.Context, rows int, cols []column.Ints) error {
	for i := range p.aggregates {
		a, s := &p.aggregates[i], &p.states[i]
		if a.input < 0 {
			s.count = int64(rows)
			continue
		}
		c := &cols[a.input]
		if a.distinct && (p.meter != nil || !c.Unique) {
			if err := p.distinctColumn(ctx, i, c); err != nil {
				return err
			}
			continue
		}
		s.count = int64(c.Len())
		switch {
		case a.direct != sumInput:
			continue
		case a.kind != kindInteger:
			s.Real = c.Total
		case c.Small != nil && int64(int32(a.shift)) == a.shift:
			// At most four million pairs of int32s, including every prefix.
			s.Int = c.Sum + a.shift*s.count
		default:
			for j := range c.Len() {
				if err := s.sum(a, c.At(j), 0); err != nil {
					return err
				}
			}
		}
		s.Valid = s.count > 0
	}
	return ctx.Err()
}

func (p *Plan) distinctColumn(ctx context.Context, slot int, data *column.Ints) error {
	for j := range data.Len() {
		if j%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if err := p.countDistinct(&p.distinctInts, slot, data.At(j), 0); err != nil {
			return err
		}
	}
	return nil
}

type intScan [maxColumns]column.Ints

func (cols *intScan) load(ctx context.Context, cache *column.ScanCache, row *table.RowReader, next func() bool, fields []string) bool {
	if cache == nil || cache.Rows < 512 || cache.Rows > integerUnits/2 || !cache.Mu.TryLock() {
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
		var ok bool
		cols[i], ok = cache.Fields[fields[i]]
		if !ok {
			missing = append(missing, i)
		}
	}
	if len(missing) == 0 {
		return true
	}
	// Reserve full width for each new field before consuming the cursor.
	units := 2 * (len(cache.Fields) + len(missing))
	for _, c := range cache.Fields {
		if c.Small != nil {
			units--
		}
	}
	if len(cache.Fields)+len(missing) > 8 || units*cache.Rows > integerUnits {
		return false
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
		cols[i].Unique = denseUnique(&cols[i])
		cache.Fields[fields[i]] = cols[i]
	}
	return true
}

// Prove uniqueness only in a bounded window around the first value.
// Unsigned subtraction preserves distinct offsets even across int64 wrap.
// Sparse or repeated values keep the ordinary DISTINCT set.
func denseUnique(values *column.Ints) bool {
	n := uint64(values.Len())
	seen := make(bitmap.Bitmap, (2*n+63)/64)
	for i := range values.Len() {
		off := uint64(values.At(i)) - uint64(values.At(0)) + n
		if off >= 2*n || seen.Contains(uint32(off)) {
			return false
		}
		seen.Set(uint32(off))
	}
	return true
}
