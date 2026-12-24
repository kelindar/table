package sql

import (
	"cmp"
	"container/heap"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
)

func (b *binder) project(ctx context.Context, cols []*ast.ResultColumn, out *Result) ([]expression, error) {
	fields := make([]expression, 0, len(cols))
	width := len(cols)
	for _, col := range cols {
		if col.Star.IsValid() {
			width += len(b.schema)
		}
	}
	meta := make([]string, 2*width)
	out.Columns = meta[:0:width]
	out.Kinds = meta[width:width]
	for _, col := range cols {
		if col.Star.IsValid() {
			names := slices.Sorted(maps.Keys(b.schema))
			if b.catalog == nil {
				names = append([]string{"_id"}, names...)
			}
			for _, name := range names {
				f, err := b.field(name)
				if err != nil {
					return nil, err
				}
				fields = append(fields, f)
				out.Columns = append(out.Columns, name)
				out.Kinds = append(out.Kinds, f.kind)
			}
			continue
		}
		f, err := b.expr(ctx, col.Expr)
		if err != nil {
			return nil, err
		}
		name := f.name
		if col.Alias != nil {
			name = col.Alias.Name
		} else if name == "" {
			name = col.Expr.String()
		}
		out.Columns = append(out.Columns, name)
		fields = append(fields, f)
		out.Kinds = append(out.Kinds, f.kind)
	}
	return fields, nil
}

func (out *Result) appendRow(row *table.RowReader, fields []expression) {
	out.Values = slices.Grow(out.Values, len(fields))
	for _, f := range fields {
		out.Values = append(out.Values, f.value(row))
	}
}

// Direction applies only to non-NULL values. An explicit NULLS clause
// overrides the default independently for every ORDER BY term.
type direction struct {
	desc, nullsLast bool
}

func ordering(term *ast.OrderingTerm) direction {
	desc := term.Desc.IsValid()
	return direction{desc: desc, nullsLast: term.NullsLast.IsValid() || desc && !term.NullsFirst.IsValid()}
}

// missing compares a pair with at least one NULL.
func (d direction) missing(aValid, bValid bool) int {
	if aValid == bValid {
		return 0
	}
	if aValid == d.nullsLast {
		return -1
	}
	return 1
}

// Compare a JSON integer with a real without rounding a large integer.
func compareReal(i int64, f float64) int {
	if f >= 1<<63 {
		return -1
	}
	if f < math.MinInt64 {
		return 1
	}
	if c := cmp.Compare(i, int64(f)); c != 0 {
		return c
	}
	return cmp.Compare(float64(i), f)
}

func (d direction) compare(a, b value) int {
	if !a.valid || !b.valid {
		return d.missing(a.valid, b.valid)
	}
	// JSON scalar expressions can mix types within one column.
	var c int
	switch {
	case a.tag == integerTag && b.tag == realTag:
		c = compareReal(a.i, b.f)
	case b.tag == integerTag && a.tag == realTag:
		c = -compareReal(b.i, a.f)
	default:
		c = cmp.Or(cmp.Compare(a.tag, b.tag), cmp.Compare(a.f, b.f), cmp.Compare(a.i, b.i))
		if c == 0 {
			c = strings.Compare(a.s, b.s)
		}
	}
	if d.desc {
		return -c
	}
	return c
}

type hit struct {
	row        table.Row
	key        any
	number     float64
	numeric    bool
	catalogRow int
	slot       int
}

type sortField struct {
	expression
	direction
}

// A single sort key stays inline. Multiple keys use one flat buffer
// indexed by slot so heap swaps never have to move tuples.
type ranking struct {
	hits  []hit
	first direction
	multi *tupleOrder
}

type tupleOrder struct {
	fields []sortField
	keys   []value
}

func (r *ranking) order(a, b hit) int { return r.compare(&a, &b) }

func (r *ranking) compare(a, b *hit) int {
	if r.multi != nil {
		for i := range r.multi.fields {
			if c := r.multi.fields[i].compare(r.multi.keys[a.slot+i], r.multi.keys[b.slot+i]); c != 0 {
				return c
			}
		}
	} else {
		var c int
		switch {
		case a.numeric && b.numeric:
			c = cmp.Compare(a.number, b.number)
		case a.key == nil || b.key == nil:
			if c := r.first.missing(a.numeric || a.key != nil, b.numeric || b.key != nil); c != 0 {
				return c
			}
		default:
			c = compare(a.key, b.key)
		}
		if c != 0 {
			if r.first.desc {
				return -c
			}
			return c
		}
	}
	return strings.Compare(a.row.ID(), b.row.ID())
}

// Keep one scratch tuple beyond the heap for incoming candidates.
func (m *tupleOrder) read(reader *table.RowReader) int {
	slot := len(m.keys)
	m.keys = slices.Grow(m.keys, len(m.fields))[:slot+len(m.fields)]
	for i := range m.fields {
		m.keys[slot+i] = readValue(m.fields[i].expression, reader)
	}
	return slot
}

// Reuse the evicted slot on replacement and release the scratch space.
func (m *tupleOrder) finish(candidate, root int, keep bool) {
	if keep {
		copy(m.keys[root:], m.keys[candidate:])
	}
	m.keys = m.keys[:candidate]
}

func (r *ranking) Len() int           { return len(r.hits) }
func (r *ranking) Less(i, j int) bool { return r.compare(&r.hits[i], &r.hits[j]) > 0 }
func (r *ranking) Swap(i, j int)      { r.hits[i], r.hits[j] = r.hits[j], r.hits[i] }
func (r *ranking) Push(x any)         { r.hits = append(r.hits, x.(hit)) }
func (r *ranking) Pop() any {
	n := len(r.hits) - 1
	last := r.hits[n]
	r.hits = r.hits[:n]
	return last
}

var countKinds = []string{"integer"}

func (b *binder) selectRows(ctx context.Context, t *table.Table, n *ast.SelectStatement, plan *Statement) (Result, error) {
	var out Result
	var fields []expression
	var count int64
	var err error
	var groups *groupPlan
	grouped := plan.grouped
	counting := !grouped && !n.Distinct.IsValid() && countAll(n)
	if grouped || n.Distinct.IsValid() {
		groups, err = b.groupPlan(ctx, n, grouped, &out)
		if err != nil {
			return out, err
		}
	} else if counting {
		out.Columns = []string{"COUNT(*)"}
		out.Kinds = countKinds
		if alias := n.Columns[0].Alias; alias != nil {
			out.Columns[0] = alias.Name
		}
	} else {
		fields, err = plan.projection.bind(ctx, b, n, &out)
		if err != nil {
			return out, err
		}
	}
	scan, err := plan.access.bind(ctx, b)
	if err != nil {
		return out, err
	}
	match := scan.match
	var order expression
	var ranked *ranking
	if groups != nil {
		if err := groups.bind(ctx, b, n); err != nil {
			return out, err
		}
	} else if len(n.OrderingTerms) > 0 {
		ranked = &ranking{}
		if len(n.OrderingTerms) > 1 {
			ranked.multi = &tupleOrder{fields: make([]sortField, len(n.OrderingTerms))}
		}
		for i, term := range n.OrderingTerms {
			var field expression
			if ident, ok := term.X.(*ast.Ident); ok {
				if idx := slices.Index(out.Columns, ident.Name); idx >= 0 {
					field = fields[idx]
				}
			}
			if field.kind == "" {
				field, err = b.expr(ctx, term.X)
				if err != nil {
					return out, err
				}
			}
			if field.kind == "vector" {
				return out, fmt.Errorf("cannot sort vectors directly")
			}
			if ranked.multi == nil {
				order, ranked.first = field, ordering(term)
			} else {
				ranked.multi.fields[i] = sortField{field, ordering(term)}
			}
		}
	}
	limit, err := b.bound(n.LimitExpr, math.MaxInt)
	if err != nil {
		return out, err
	}
	offset, err := b.bound(n.OffsetExpr, 0)
	if err != nil {
		return out, err
	}
	if n.OffsetComma.IsValid() {
		limit, offset = offset, limit
	}
	if !b.buffer {
		err = b.done()
	}
	if err != nil || limit == 0 {
		return out, err
	}
	if t != nil && !scan.lookup && groups == nil && !counting && ranked == nil && !b.buffer {
		return b.stream(ctx, t, out, fields, match, limit, offset)
	}
	keep := offset + min(limit, math.MaxInt-offset)
	if ranked != nil && keep <= 64 {
		ranked.hits = make([]hit, 0, keep)
		if m := ranked.multi; m != nil {
			m.keys = make([]value, 0, (keep+1)*len(m.fields))
		}
	}
	var reader table.RowReader
	visit := func(row table.Row) bool {
		reader.Reset(row)
		if match != nil && !match(&reader) {
			return b.err() == nil
		}
		switch {
		case groups != nil:
			if err = groups.add(&reader); err != nil || (!grouped && len(groups.order) == 0 && groups.rows >= keep) {
				return false
			}
		case counting:
			count++
		case ranked != nil:
			var h hit
			if b.catalog != nil {
				h.catalogRow = b.catalog.current
			}
			m := ranked.multi
			switch {
			case m != nil:
				h.slot = m.read(&reader)
			case order.number != nil:
				h.number, h.numeric = order.number(&reader)
			default:
				h.key = order.value(&reader)
			}
			h.row = row
			if ranked.Len() < keep {
				h.row = row.Clone()
				ranked.hits = append(ranked.hits, h)
				if ranked.Len() == keep {
					heap.Init(ranked)
				}
			} else {
				better := ranked.compare(&h, &ranked.hits[0]) < 0
				if m != nil {
					m.finish(h.slot, ranked.hits[0].slot, better)
					h.slot = ranked.hits[0].slot
				}
				if better {
					h.row = row.Clone()
					ranked.hits[0] = h
					heap.Fix(ranked, 0)
				}
			}
		case offset > 0:
			offset--
		default:
			out.appendRow(&reader, fields)
			limit--
			return limit > 0 && b.err() == nil
		}
		return b.err() == nil
	}
	if scanErr := scan.each(ctx, t, b.catalog, visit); scanErr != nil {
		return out, scanErr
	}
	if b.err() != nil {
		return Result{}, b.err()
	}
	if err != nil {
		return Result{}, err
	}
	if groups != nil {
		return groups.finish(ctx, out, offset, limit)
	}
	if counting && offset == 0 {
		out.Values = []any{count}
	}
	if ranked != nil && ranked.Len() > offset {
		out.Values = make([]any, 0, (ranked.Len()-offset)*len(fields))
		slices.SortFunc(ranked.hits, ranked.order)
		for i := offset; i < ranked.Len(); i++ {
			if err := ctx.Err(); err != nil {
				return out, err
			}
			if b.catalog != nil {
				b.catalog.current = ranked.hits[i].catalogRow
			}
			reader.Reset(ranked.hits[i].row)
			out.appendRow(&reader, fields)
			if b.err() != nil {
				return Result{}, b.err()
			}
		}
	}
	return out, ctx.Err()
}
