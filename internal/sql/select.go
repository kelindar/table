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
	out.Columns = make([]string, 0, len(cols))
	for _, col := range cols {
		if col.Star.IsValid() {
			for _, name := range append([]string{"_id"}, slices.Sorted(maps.Keys(b.schema))...) {
				f, err := b.field(name)
				if err != nil {
					return nil, err
				}
				fields = append(fields, f)
				out.Columns = append(out.Columns, name)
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
	}
	return fields, nil
}

func (out *Result) appendRow(row *table.RowReader, fields []expression) {
	out.Values = slices.Grow(out.Values, len(fields))
	for _, f := range fields {
		out.Values = append(out.Values, f.value(row))
	}
}

type hit struct {
	row     table.Row
	key     any
	number  float64
	numeric bool
}

// Keep the worst retained hit at the root for ORDER BY ... LIMIT.
type ranking struct {
	hits []hit
	desc bool
}

func (r *ranking) order(a, b hit) int { return r.compare(&a, &b) }

func (r *ranking) compare(a, b *hit) int {
	var c int
	switch {
	case a.numeric && b.numeric:
		c = cmp.Compare(a.number, b.number)
	case a.numeric:
		c = 1
	case b.numeric:
		c = -1
	default:
		c = compare(a.key, b.key)
	}
	if c == 0 {
		return strings.Compare(a.row.ID(), b.row.ID())
	}
	if r.desc {
		return -c
	}
	return c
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

func (b *binder) selectRows(ctx context.Context, t *table.Table, n *ast.SelectStatement, grouped bool) (Result, error) {
	var out Result
	var fields []expression
	var count int64
	var err error
	var groups *groupPlan
	call, isCall := n.Columns[0].Expr.(*ast.Call)
	counting := !grouped && !n.Distinct.IsValid() && len(n.Columns) == 1 && isCall && strings.EqualFold(call.Name.Name, "COUNT") && call.Star.IsValid() && call.Filter == nil && call.Over == nil
	if grouped || n.Distinct.IsValid() {
		groups, err = b.groupPlan(ctx, n, grouped, &out)
		if err != nil {
			return out, err
		}
	} else if counting {
		out.Columns = []string{"COUNT(*)"}
		if alias := n.Columns[0].Alias; alias != nil {
			out.Columns[0] = alias.Name
		}
	} else {
		fields, err = b.project(ctx, n.Columns, &out)
		if err != nil {
			return out, err
		}
	}
	var match predicate
	var id string
	if x := idFilter(n.WhereExpr); x != nil {
		v, err := b.value(x)
		if err != nil {
			return out, err
		}
		if v == nil || v == "" {
			match = func(*table.RowReader) bool { return false }
		} else {
			id, _ = v.(string)
			if id == "" {
				return out, table.ErrInvalidID
			}
		}
	} else if n.WhereExpr != nil {
		match, err = b.where(ctx, n.WhereExpr)
		if err != nil {
			return out, err
		}
	}
	var order expression
	var ranked *ranking
	if groups != nil {
		if err := groups.bind(ctx, b, n); err != nil {
			return out, err
		}
	} else if len(n.OrderingTerms) > 0 {
		term := n.OrderingTerms[0]
		if counting || len(n.OrderingTerms) > 1 || term.Nulls.IsValid() {
			return out, fmt.Errorf("expected one scalar ORDER BY expression")
		}
		if ident, ok := term.X.(*ast.Ident); ok {
			if i := slices.Index(out.Columns, ident.Name); i >= 0 {
				order = fields[i]
			}
		}
		if order.kind == "" {
			order, err = b.expr(ctx, term.X)
			if err != nil {
				return out, err
			}
		}
		if order.kind == "vector" {
			return out, fmt.Errorf("cannot sort vectors directly")
		}
		ranked = &ranking{desc: term.Desc.IsValid()}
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
	if err = b.done(); err != nil || limit == 0 {
		return out, err
	}
	keep := offset + min(limit, math.MaxInt-offset)
	if ranked != nil && keep <= 64 {
		ranked.hits = make([]hit, 0, keep)
	}
	var reader table.RowReader
	visit := func(row table.Row) bool {
		reader.Reset(row)
		if match != nil && !match(&reader) {
			return b.err() == nil
		}
		switch {
		case groups != nil:
			if err = groups.add(&reader); err != nil || (!grouped && groups.order.Read == nil && groups.rows >= keep) {
				return false
			}
		case counting:
			count++
		case order.kind != "":
			var h hit
			if order.number != nil {
				h.number, h.numeric = order.number(&reader)
			} else {
				h.key = order.value(&reader)
			}
			// Compare before cloning. Only rows retained for sorting outlive this visit.
			h.row = row
			if ranked.Len() < keep {
				h.row = row.Clone()
				ranked.hits = append(ranked.hits, h)
				if ranked.Len() == keep {
					heap.Init(ranked)
				}
			} else if ranked.compare(&h, &ranked.hits[0]) < 0 {
				h.row = row.Clone()
				ranked.hits[0] = h
				heap.Fix(ranked, 0)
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
	if id != "" {
		row, readErr := t.Read(ctx, id)
		if readErr == nil {
			visit(row)
		} else if !table.IsNotFound(readErr) {
			return out, readErr
		}
	} else {
		for row, err := range t.Each(ctx) {
			if err != nil {
				return out, err
			}
			if !visit(row) {
				break
			}
		}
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
			reader.Reset(ranked.hits[i].row)
			out.appendRow(&reader, fields)
			if b.err() != nil {
				return Result{}, b.err()
			}
		}
	}
	return out, ctx.Err()
}
