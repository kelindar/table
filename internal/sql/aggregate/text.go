package aggregate

import (
	"context"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/record"
)

// ScanText borrows keys from a sealed snapshot for the duration of the query.
// The normal cursor handles cold columns, expressions and complex filters.
func (p *Plan) ScanText(ctx context.Context, q *column.Seek, row *table.RowReader, next func() bool, f ColumnTest) (bool, error) {
	cache := q.Cache
	col := q.CachedText()
	if col == nil {
		return false, nil
	}
	if len(p.keys) == 0 {
		if f.Node != nil {
			return false, nil
		}
		if p.block == nil && (len(p.aggregates) != 1 || !p.aggregates[0].distinct || p.aggregates[0].op != countOp || p.aggregates[0].nocase) {
			return false, nil
		}
		return true, p.reduceText(ctx, col, cache.Rows)
	}
	field, ok := p.textGroupField(q.AggregateText)
	if !ok {
		return false, nil
	}
	var cols intScan
	if field != "" && !cols.load(ctx, cache, row, next, []string{field}) {
		return false, nil
	}
	return true, p.groupText(ctx, &col.Values, cache.Rows, &cols[0], f)
}

// A text group can have a leading integer key or an integer DISTINCT input.
func (p *Plan) textGroupField(name string) (string, bool) {
	last := len(p.keys) - 1
	switch {
	case last > 1 || p.keys[last].Name != name || p.fold.At(last) == expr.NoCase:
		return "", false
	case last == 1:
		k := p.keys[0]
		return k.Name, p.countAll() && k.Integer != nil && k.Name != ""
	case p.countAll():
		return "", true
	case len(p.aggregates) == 1 && p.aggregates[0].direct == distinctInput && !p.filtered:
		return p.inputs[0].Name, p.inputs[0].Name != ""
	default:
		return "", false
	}
}

func (p *Plan) reduceText(ctx context.Context, col *column.Text, rows int) error {
	b := p.block
	if b != nil {
		b.rows = rows
		if b.bounds = col.Bounds.Load(); b.bounds != nil {
			b.n = len(col.Ends)
			return ctx.Err()
		}
	}
	if err := p.scanStrings(ctx, col); err != nil {
		return err
	}
	// Store only small bounds. A single large value could double the
	// memory retained by the snapshot.
	if b != nil && len(b.low)+len(b.high) <= 4096 {
		b.bounds = &[2]string{string(b.low), string(b.high)}
		col.Bounds.Store(b.bounds)
	}
	return nil
}

// Scan only present values. NULLs have no entry in the packed offsets.
func (p *Plan) scanStrings(ctx context.Context, col *column.Text) error {
	var start uint32
	empty := false
	for i, end := range col.Ends {
		if i%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		v := codec.Borrow(col.Data[start:end])
		start = end
		switch {
		case p.block != nil:
			p.block.addText(v)
		case v == "" && empty:
			continue
		default:
			empty = empty || v == ""
			if err := p.countDistinct(&p.distinctText, 0, v, len(v)); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (p *Plan) groupText(ctx context.Context, col *column.Values, rows int, ints *column.Ints, f ColumnTest) error {
	key := p.scratch
	hasInteger := len(key) == 2 || len(p.inputs) != 0
	for j := range rows {
		if j%256 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		var n int64
		var hasN bool
		if hasInteger {
			n, hasN = ints.Next(j)
		}
		raw, ok := col.At(uint32(j))
		text := codec.Borrow(raw)
		if f.Node != nil && (!ok || !expr.Compare(f.Node.Op, text, f.Text)) {
			continue
		}
		i, fresh := p.textGroup(textPair{n, text, hasN, ok})
		if fresh {
			key[len(key)-1] = record.Value{Text: text, Valid: ok}
			if len(key) == 2 {
				key[0] = record.Value{Int: n, Valid: hasN}
			}
		}
		if err := p.addGroup(nil, i, fresh); err != nil {
			return err
		}
	}
	return nil
}

func (p *Plan) textGroup(k textPair) (int, bool) {
	m := &p.index
	switch {
	case len(p.scratch) == 2:
		// The first group for each integer already stores the full text.
		// Only additional spellings need a composite map entry.
		if k.hasN && !m.fullPairs {
			i, fresh := m.lookup(&m.numeric, uint64(k.n))
			if fresh {
				return i, true
			}
			v := &p.keyData[i*2+1]
			if v.Valid == k.hasText && v.Text == k.text {
				return i, false
			}
		}
		return m.lookup(&m.mixed, k)
	case len(p.inputs) > 0:
		p.inputs[0].rowNumber = p.rowNumber
		p.inputs[0].cached = record.Value{Int: k.n, Valid: k.hasN}
	}
	if !k.hasText {
		return m.null()
	}
	return m.lookup(&m.multi, k.text)
}
