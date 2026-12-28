package sql

import (
	"database/sql/driver"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/sql/plan"
	ast "github.com/rqlite/sql"
)

// The cursor borrows both bounds until the execution is released.
type seekRequest struct {
	column.Seek
	low, high column.Bound
}

// Seek only through direct, binary-ordered columns. The ordinary binder
// validates the predicate first. Unsupported shapes keep the heap plan.
func (r *ranking) seek(where ast.Expr, args []driver.NamedValue, b *binder) *column.Seek {
	f := r.terms[0]
	switch f.Name {
	case "", "_id":
		return nil
	}
	if f.NoCase || f.Kind != kindInteger && f.Kind != kindText {
		return nil
	}
	var q *seekRequest
	if b.execution != nil {
		q = &b.execution.request
	} else {
		q = new(seekRequest)
	}
	q.Seek = column.Seek{Probe: true, Field: f.Name, Text: f.Kind == kindText, Desc: f.Desc, ReverseID: f.Desc, NullsHigh: f.NullsLast != f.Desc}
	switch len(r.terms) {
	case 1:
	case 2:
		id := r.terms[1]
		if id.Name != "_id" || id.NoCase {
			return nil
		}
		q.ReverseID = f.Desc != id.Desc
	default:
		return nil
	}
	input := binder{args: args, schema: b.schema}
	if !input.bounds(q, where) {
		return nil
	}
	return &q.Seek
}

func (b *binder) bounds(q *seekRequest, x ast.Expr) bool {
	if x == nil {
		return true
	}
	if p, ok := x.(*ast.ParenExpr); ok {
		return b.bounds(q, p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return false
	}
	var bound *column.Bound
	var slot **column.Bound
	switch {
	case n.Op == ast.EQ:
		return b.prefix(&q.Seek, n)
	case n.Op == ast.AND:
		return b.bounds(q, n.X) && b.bounds(q, n.Y)
	case n.Op == ast.GT, n.Op == ast.GE:
		slot, bound = &q.Low, &q.low
	case n.Op == ast.LT, n.Op == ast.LE:
		slot, bound = &q.High, &q.high
	default:
		return false
	}
	if *slot != nil {
		return false
	}
	*slot = bound
	bound.Inclusive = n.Op == ast.GE || n.Op == ast.LE
	return b.boundKey(&q.Seek, n.X, n.Y, bound)
}

func (b *binder) boundKey(q *column.Seek, left, right ast.Expr, out *column.Bound) bool {
	list, tuple := left.(*ast.ExprList)
	if !tuple {
		return b.boundColumn(q, left, right, out)
	}

	values, ok := right.(*ast.ExprList)
	if !ok || len(list.Exprs) != 2 || len(values.Exprs) != 2 || q.ReverseID {
		return false
	}
	id, ok := list.Exprs[1].(*ast.Ident)
	if !ok || id.Name != "_id" {
		return false
	}
	if !b.boundColumn(q, list.Exprs[0], values.Exprs[0], out) {
		return false
	}
	v, err := b.Value(values.Exprs[1])
	out.ID, out.Tuple = v.(string)
	return err == nil && out.Tuple
}

func (b *binder) boundColumn(q *column.Seek, left, right ast.Expr, out *column.Bound) bool {
	field, ok := left.(*ast.Ident)
	if !ok || field.Name != q.Field || !plan.IsValue(right) {
		return false
	}
	value, err := b.Value(right)
	return err == nil && out.Set(value, q.Text)
}

// One exact equality on another stored column selects a sorted partition.
func (b *binder) prefix(q *column.Seek, n *ast.BinaryExpr) bool {
	field, ok := n.X.(*ast.Ident)
	if !ok || field.Name == q.Field || q.Prefix != "" || !plan.IsValue(n.Y) {
		return false
	}
	value, err := b.Value(n.Y)
	if err != nil {
		return false
	}
	switch b.schema[field.Name] {
	case "INTEGER":
		_, ok = value.(int64)
	case "TEXT":
		_, ok = value.(string)
	default:
		return false
	}
	q.Prefix, q.Equal = field.Name, value
	return ok
}
