package sql

import (
	"database/sql/driver"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/plan"
	ast "github.com/rqlite/sql"
)

// Seek only through direct, binary-ordered columns. The ordinary binder
// validates the predicate first. Unsupported shapes keep the heap plan.
func (r *ranking) seek(where ast.Expr, args []driver.NamedValue, b *binder) *column.Seek {
	f := r.terms[0]
	switch {
	case f.Name == "", f.Name == "_id", f.NoCase, len(r.terms) > 2:
		return nil
	case f.Kind != kindInteger && f.Kind != kindText:
		return nil
	}
	var q *column.Seek
	if b.execution != nil {
		q = &b.execution.stream.request
	} else {
		q = new(column.Seek)
	}
	*q = column.Seek{Probe: true, Order: column.Order{Field: f.Name, Text: f.Kind == kindText, Desc: f.Desc, ReverseID: f.Desc, NullsHigh: f.NullsLast != f.Desc}}
	if len(r.terms) == 2 {
		id := r.terms[1]
		if id.Name != "_id" || id.NoCase {
			return nil
		}
		q.ReverseID = f.Desc != id.Desc
	}
	input := binder{args: args, schema: b.schema}
	if !input.bounds(q, where) {
		return nil
	}
	return q
}

func (b *binder) bounds(q *column.Seek, x ast.Expr) bool {
	if x == nil {
		return true
	}
	n, ok := expr.Unparen(x).(*ast.BinaryExpr)
	if !ok {
		return false
	}
	switch {
	case n.Op == ast.OR:
		return b.keyset(q, n)
	case n.Op == ast.EQ:
		return b.equality(q, n)
	case n.Op == ast.AND:
		return b.bounds(q, n.X) && b.bounds(q, n.Y)
	case n.Op == ast.NE && q.Text:
		// The empty string is the least non-NULL key in binary order.
		return b.boundKey(q, n, &q.Low) && !q.Low.Tuple && q.Low.Value == ""
	case n.Op == ast.GT, n.Op == ast.GE:
		return b.boundKey(q, n, &q.Low)
	case n.Op == ast.LT, n.Op == ast.LE:
		return b.boundKey(q, n, &q.High)
	default:
		return false
	}
}

// A > ? OR (A = ? AND _id > ?) is a tuple bound only when
// both parameters denote the same key and both comparisons agree.
func (b *binder) keyset(q *column.Seek, n *ast.BinaryExpr) bool {
	first, ok := expr.Unparen(n.X).(*ast.BinaryExpr)
	pair, and := expr.Unparen(n.Y).(*ast.BinaryExpr)
	if q.ReverseID || !ok || first.Op != ast.GT && first.Op != ast.LT || !and || pair.Op != ast.AND {
		return false
	}
	eq, equal := expr.Unparen(pair.X).(*ast.BinaryExpr)
	tie, ok := expr.Unparen(pair.Y).(*ast.BinaryExpr)
	if !equal || eq.Op != ast.EQ || !ok || tie.Op != first.Op {
		return false
	}
	bound := &q.Low
	if first.Op == ast.LT {
		bound = &q.High
	}
	if !b.boundKey(q, first, bound) || bound.Tuple || b.seekValue(eq.X, eq.Y, q.Field, q.Text) != bound.Value {
		return false
	}
	return b.boundID(tie.X, tie.Y, bound)
}

func (b *binder) boundKey(q *column.Seek, n *ast.BinaryExpr, out *column.Bound) bool {
	if out.Value != nil {
		return false
	}
	out.Inclusive = n.Op == ast.GE || n.Op == ast.LE
	list, tuple := n.X.(*ast.ExprList)
	if !tuple {
		out.Value = b.seekValue(n.X, n.Y, q.Field, q.Text)
		return out.Value != nil
	}

	values, ok := n.Y.(*ast.ExprList)
	if !ok || len(list.Exprs) != 2 || len(values.Exprs) != 2 || q.ReverseID {
		return false
	}
	out.Value = b.seekValue(list.Exprs[0], values.Exprs[0], q.Field, q.Text)
	return out.Value != nil && b.boundID(list.Exprs[1], values.Exprs[1], out)
}

func (b *binder) boundID(left, right ast.Expr, out *column.Bound) bool {
	out.ID, out.Tuple = b.seekValue(left, right, "_id", true).(string)
	return out.Tuple
}

// Only exact, non-NULL values use the index. Mixed numeric comparisons
// and expressions fall back to the ordinary SQL predicate.
func (b *binder) seekValue(left, right ast.Expr, field string, text bool) any {
	id, ok := left.(*ast.Ident)
	if !ok || id.Name != field || !plan.IsValue(right) {
		return nil
	}
	v, err := b.Value(right)
	_, ok = v.(int64)
	if text {
		_, ok = v.(string)
	}
	if err != nil || !ok {
		return nil
	}
	return v
}

// An equality selects a partition of an ordered index or, without ORDER BY,
// a single key in the column's own index.
func (b *binder) equality(q *column.Seek, n *ast.BinaryExpr) bool {
	field, ok := n.X.(*ast.Ident)
	if !ok || field.Name == q.Field || q.Prefix != "" {
		return false
	}
	kind := b.schema[field.Name]
	if kind != plainText && kind != plainInteger {
		return false
	}
	value := b.seekValue(n.X, n.Y, field.Name, kind == plainText)
	if value == nil {
		return false
	}
	if q.Field == "" {
		q.Field, q.Text = field.Name, kind == plainText
		q.Low = column.Bound{Value: value, Inclusive: true}
		q.High = q.Low
	} else {
		q.Prefix, q.Equal = field.Name, value
	}
	return true
}
