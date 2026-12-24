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
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/aggregate"
	budget "github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

func (b *binder) Project(ctx context.Context, cols []*ast.ResultColumn, out *Result) ([]record.Expression, error) {
	fields := make([]record.Expression, 0, len(cols))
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
			if b.catalog != nil && b.catalog.data != nil {
				names = b.catalog.data.Columns
			} else if b.catalog == nil {
				names = append([]string{"_id"}, names...)
			}
			for _, name := range names {
				f, err := b.field(name)
				if err != nil {
					return nil, err
				}
				fields = append(fields, f)
				out.Columns = append(out.Columns, name)
				out.Kinds = append(out.Kinds, f.Kind)
			}
			continue
		}
		f, err := b.Expr(ctx, col.Expr)
		if err != nil {
			return nil, err
		}
		name := f.Name
		if col.Alias != nil {
			name = col.Alias.Name
		} else if id, ok := col.Expr.(*ast.Ident); ok && name == "" {
			name = id.Name
		} else if name == "" {
			name = col.Expr.String()
		}
		out.Columns = append(out.Columns, name)
		fields = append(fields, f)
		out.Kinds = append(out.Kinds, f.Kind)
	}
	return fields, nil
}

type hit struct {
	row        table.Row
	key        any
	number     float64
	numeric    bool
	catalogRow int
	slot       int
}

// A single sort key stays inline. Multiple keys use one flat buffer
// indexed by slot so heap swaps never have to move tuples.
type ranking struct {
	hits  []hit
	first record.Direction
	multi *tupleOrder
}

type tupleOrder struct {
	fields []record.SortField
	keys   []record.Value
}

func (r *ranking) order(a, b hit) int { return r.compare(&a, &b) }

func (r *ranking) compare(a, b *hit) int {
	if r.multi != nil {
		for i := range r.multi.fields {
			if c := r.multi.fields[i].Compare(r.multi.keys[a.slot+i], r.multi.keys[b.slot+i]); c != 0 {
				return c
			}
		}
	} else {
		var c int
		switch {
		case a.numeric && b.numeric:
			c = cmp.Compare(a.number, b.number)
		case a.key == nil || b.key == nil:
			if c := r.first.Missing(a.numeric || a.key != nil, b.numeric || b.key != nil); c != 0 {
				return c
			}
		default:
			if r.first.NoCase {
				c = strings.Compare(strings.ToLower(a.key.(string)), strings.ToLower(b.key.(string)))
			} else {
				c = compare(a.key, b.key)
			}
		}
		if c != 0 {
			if r.first.Desc {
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
		m.keys[slot+i] = record.ReadValue(m.fields[i].Expression, reader)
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

func (b *binder) selectRows(ctx context.Context, t *table.Table, n *ast.SelectStatement, stmt *Statement) (Result, error) {
	b.shareDistance = n.WhereExpr != nil || len(n.Columns) > 1 || len(n.OrderingTerms) > 1
	var out Result
	var fields []record.Expression
	var count int64
	var err error
	var groups *aggregate.Plan
	grouped := stmt.Grouped
	counting := !grouped && !n.Distinct.IsValid() && plan.CountAll(n)
	reuse := grouped && b.execution != nil && b.catalog == nil && stmt.cacheGroup
	cached := reuse && b.execution.group != nil
	if cached {
		groups = b.execution.group
	} else if grouped || n.Distinct.IsValid() {
		groups, err = aggregate.New(ctx, b, n, grouped)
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
		fields, err = stmt.projection.bind(ctx, b, n, &out)
		if err != nil {
			return out, err
		}
	}
	scan, err := b.bindAccess(ctx, stmt.Access)
	if b.selection != nil {
		scan = *b.selection
	}
	if err != nil {
		return out, err
	}
	match := scan.match
	orderIndex := -1
	var order record.Expression
	var ranked *ranking
	if groups != nil {
		out.Columns, out.Kinds = groups.Columns, groups.Kinds
		if !cached {
			if err := groups.Bind(ctx, b, n); err != nil {
				return out, err
			}
			if reuse {
				b.execution.group = groups
			}
		}
		if err := groups.Init(b.meter); err != nil {
			return out, err
		}
	} else if len(n.OrderingTerms) > 0 {
		ranked = &ranking{}
		if len(n.OrderingTerms) > 1 {
			ranked.multi = &tupleOrder{fields: make([]record.SortField, len(n.OrderingTerms))}
		}
		for i, term := range n.OrderingTerms {
			var field record.Expression
			x, fold, err := record.SortExpr(term.X)
			if err != nil {
				return out, err
			}
			dir := record.Ordering(term)
			dir.NoCase = fold
			idx, err := record.Position(x, len(fields))
			if err != nil {
				return out, err
			}
			if idx >= 0 {
				field = fields[idx]
			} else if ident, ok := x.(*ast.Ident); ok {
				idx = slices.Index(out.Columns, ident.Name)
				if idx >= 0 {
					field = fields[idx]
				}
			}
			if field.Kind == "" {
				field, err = b.Expr(ctx, x)
				if err != nil {
					return out, err
				}
			}
			if fold && field.Kind != "text" {
				return out, fmt.Errorf("NOCASE requires text")
			}
			if field.Kind == "vector" {
				return out, fmt.Errorf("cannot sort vectors directly")
			}
			if ranked.multi == nil {
				order, ranked.first = field, dir
				orderIndex = idx
			} else {
				ranked.multi.fields[i] = record.SortField{Expression: field, Direction: dir}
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
	if err == nil && b.validate && b.buffer {
		return out, nil
	}
	if err == nil && stmt.Validate {
		return stmt.explainPlan(), nil
	}
	if err != nil || limit == 0 {
		return out, err
	}
	if counting && t != nil && !scan.lookup && match == nil {
		total, err := t.Count(ctx)
		if offset == 0 {
			out.Values = []any{int64(total)}
		}
		return out, err
	}
	if t != nil && !scan.lookup && groups == nil && !counting && ranked == nil && !b.buffer {
		return b.stream(ctx, t, out, fields, match, limit, offset, stmt.projection)
	}
	keep := offset + min(limit, math.MaxInt-offset)
	// Avoid heap maintenance for a full sort or when most of a known
	// input will survive. Retain the heap whenever a budget is active.
	if ranked != nil && b.meter == nil && keep > 64 {
		keep, err = ranked.strategy(ctx, b, t, scan.lookup, keep)
		if err != nil {
			return out, err
		}
	}
	if ranked != nil && keep <= 64 {
		ranked.hits = make([]hit, 0, keep)
		if m := ranked.multi; m != nil {
			m.keys = make([]record.Value, 0, (keep+1)*len(m.fields))
		}
	}
	borrow := order.Kind == "text" && order.Name != "" && order.Name != "_id" && b.catalog == nil && ranked != nil && ranked.multi == nil && !ranked.first.NoCase
	var reader table.RowReader
	visit := func(row table.Row) bool {
		if m := b.meter; m != nil {
			err = m.Scan()
			if err != nil {
				return false
			}
		}
		reader.Reset(row)
		if match != nil && !match(&reader) {
			return b.err() == nil
		}
		if b.meter != nil {
			b.meter.Matched++
		}
		switch {
		case groups != nil:
			var start time.Time
			if b.meter != nil && b.meter.Verbose {
				start = time.Now()
			}
			err = groups.Add(&reader)
			if !start.IsZero() {
				b.meter.GroupTime += time.Since(start)
			}
			if err != nil {
				return false
			}
			if b.meter != nil {
				if err = b.meter.Buffer(groups.Rows); err != nil {
					return false
				}
			}
			if !grouped && !groups.Ordered() && groups.Rows >= keep {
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
			case borrow:
				if text, ok := reader.BorrowText(order.Name); ok {
					if ranked.Len() == keep {
						if root, ok := ranked.hits[0].key.(string); ok {
							c := strings.Compare(text, root)
							if ranked.first.Desc {
								c = -c
							}
							if c > 0 || c == 0 && row.ID() >= ranked.hits[0].row.ID() {
								return true
							}
						}
					}
					h.key = strings.Clone(text)
				}
			case order.Number != nil:
				h.number, h.numeric = order.Number(&reader)
			default:
				h.key = order.Value(&reader)
			}
			h.row = row
			if ranked.Len() < keep {
				if b.meter != nil {
					if err = b.meter.Reserve(ranked.cost(h)); err != nil {
						return false
					}
					if err = b.meter.Buffer(ranked.Len() + 1); err != nil {
						return false
					}
				}
				h.row = row.Clone()
				ranked.hits = append(ranked.hits, h)
				if ranked.Len() == keep {
					heap.Init(ranked)
				}
			} else {
				better := ranked.compare(&h, &ranked.hits[0]) < 0
				if better && b.meter != nil {
					if err = b.meter.Reserve(ranked.cost(h) - ranked.cost(ranked.hits[0])); err != nil {
						return false
					}
				}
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
			if b.meter != nil {
				if err = b.meter.Buffer(len(out.Values)/len(fields) + 1); err != nil {
					return false
				}
			}
			out.AppendRow(&reader, fields)
			if b.meter != nil {
				if err = b.meter.Reserve(budget.RowBytes(out.Values[len(out.Values)-len(fields):])); err != nil {
					return false
				}
			}
			limit--
			return limit > 0 && b.err() == nil
		}
		return b.err() == nil
	}
	var started time.Time
	if b.meter != nil && b.meter.Verbose {
		started = time.Now()
	}
	if scanErr := scan.each(ctx, t, b.catalog, visit); scanErr != nil {
		return out, scanErr
	}
	if !started.IsZero() {
		b.meter.ScanTime = time.Since(started)
	}
	if b.err() != nil {
		return Result{}, b.err()
	}
	if err != nil {
		return Result{}, err
	}
	if groups != nil {
		return groups.Finish(ctx, out, offset, limit)
	}
	if counting && offset == 0 {
		out.Values = []any{count}
	}
	if ranked != nil && ranked.Len() > offset {
		out.Values = make([]any, 0, (ranked.Len()-offset)*len(fields))
		if !started.IsZero() {
			started = time.Now()
			b.meter.Sorted = len(ranked.hits)
		}
		slices.SortFunc(ranked.hits, ranked.order)
		if !started.IsZero() {
			b.meter.SortTime += time.Since(started)
		}
		for i := offset; i < ranked.Len() && i-offset < limit; i++ {
			if err := ctx.Err(); err != nil {
				return out, err
			}
			if b.catalog != nil {
				b.catalog.current = ranked.hits[i].catalogRow
			}
			reader.Reset(ranked.hits[i].row)
			for j, field := range fields {
				if j == orderIndex {
					hit := &ranked.hits[i]
					if hit.numeric {
						out.Values = append(out.Values, hit.number)
					} else {
						out.Values = append(out.Values, hit.key)
					}
				} else {
					out.Values = append(out.Values, field.Value(&reader))
				}
			}
			if b.meter != nil {
				if err = b.meter.Reserve(budget.RowBytes(out.Values[len(out.Values)-len(fields):])); err != nil {
					return Result{}, err
				}
			}
			if b.err() != nil {
				return Result{}, b.err()
			}
		}
	}
	return out, ctx.Err()
}

func (r *ranking) strategy(ctx context.Context, b *binder, t *table.Table, lookup bool, keep int) (int, error) {
	size := 0
	var err error
	if b.catalog != nil && b.catalog.data != nil {
		size = len(b.catalog.data.Values) / len(b.catalog.data.Columns)
	} else if t != nil && !lookup {
		size, err = t.Count(ctx)
		if err != nil {
			return 0, err
		}
	}
	if size > 0 && size <= 65536 && keep >= size/2 {
		r.hits = make([]hit, 0, size)
		if r.multi != nil {
			r.multi.keys = make([]record.Value, 0, size*len(r.multi.fields))
		}
		return math.MaxInt, nil
	}

	return keep, nil
}
