package sql

import (
	"database/sql/driver"

	"github.com/kelindar/table/internal/column"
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
	if p, ok := x.(*ast.ParenExpr); ok {
		return b.bounds(q, p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return false
	}
	switch {
	case n.Op == ast.OR:
		return b.keyset(q, n)
	case n.Op == ast.EQ:
		return b.prefix(q, n)
	case n.Op == ast.AND:
		return b.bounds(q, n.X) && b.bounds(q, n.Y)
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
	first, ok := n.X.(*ast.BinaryExpr)
	if !ok || q.ReverseID || first.Op != ast.GT && first.Op != ast.LT {
		return false
	}
	eq, tie := keysetTie(n.Y, first.Op)
	if eq == nil || !b.bounds(q, first) {
		return false
	}
	bound := &q.Low
	if first.Op == ast.LT {
		bound = &q.High
	}
	if bound.Tuple || b.seekValue(eq.X, eq.Y, q.Field, q.Text) != bound.Value {
		return false
	}
	return b.boundID(tie.X, tie.Y, bound)
}

// Recognize the equality branch before consuming positional arguments.
func keysetTie(rhs ast.Expr, op ast.Token) (*ast.BinaryExpr, *ast.BinaryExpr) {
	if p, ok := rhs.(*ast.ParenExpr); ok {
		rhs = p.X
	}
	pair, ok := rhs.(*ast.BinaryExpr)
	if !ok || pair.Op != ast.AND {
		return nil, nil
	}
	eq, equal := pair.X.(*ast.BinaryExpr)
	tie, ok := pair.Y.(*ast.BinaryExpr)
	if !equal || eq.Op != ast.EQ || !ok || tie.Op != op {
		return nil, nil
	}
	return eq, tie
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
	id, ok := left.(*ast.Ident)
	if !ok || id.Name != "_id" || !plan.IsValue(right) {
		return false
	}
	v, err := b.Value(right)
	out.ID, out.Tuple = v.(string)
	return err == nil && out.Tuple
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

// One exact equality on another stored column selects a sorted partition.
func (b *binder) prefix(q *column.Seek, n *ast.BinaryExpr) bool {
	field, ok := n.X.(*ast.Ident)
	if !ok || field.Name == q.Field || q.Prefix != "" {
		return false
	}
	kind := b.schema[field.Name]
	if kind != plainText && kind != plainInteger {
		return false
	}
	q.Prefix, q.Equal = field.Name, b.seekValue(n.X, n.Y, field.Name, kind == plainText)
	return q.Equal != nil
}
