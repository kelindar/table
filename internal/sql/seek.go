package sql

import (
	"database/sql/driver"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/sql/plan"
	ast "github.com/rqlite/sql"
)

// Seek only through direct, binary-ordered columns. The ordinary binder
// validates the predicate first. Unsupported shapes keep the heap plan.
func (r *ranking) seek(where ast.Expr, args []driver.NamedValue, schema table.Schema) *column.Seek {
	f := r.terms[0]
	switch f.Name {
	case "", "_id":
		return nil
	}
	if f.NoCase || f.Kind != kindInteger && f.Kind != kindText {
		return nil
	}
	q := &column.Seek{Probe: true, Field: f.Name, Text: f.Kind == kindText, Desc: f.Desc, ReverseID: f.Desc, NullsHigh: f.NullsLast != f.Desc}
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
	input := binder{args: args, schema: schema}
	if where != nil && !input.bounds(q, where) {
		return nil
	}
	return q
}

func (b *binder) bounds(q *column.Seek, x ast.Expr) bool {
	if p, ok := x.(*ast.ParenExpr); ok {
		return b.bounds(q, p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	var slot **column.Bound
	switch {
	case !ok:
		return false
	case n.Op == ast.EQ:
		return b.prefix(q, n)
	case n.Op == ast.AND:
		return b.bounds(q, n.X) && b.bounds(q, n.Y)
	case n.Op == ast.GT || n.Op == ast.GE:
		slot = &q.Low
	case n.Op == ast.LT || n.Op == ast.LE:
		slot = &q.High
	default:
		return false
	}
	if *slot != nil {
		return false
	}
	*slot = &column.Bound{Inclusive: n.Op == ast.GE || n.Op == ast.LE}
	return b.boundKey(q, n.X, n.Y, *slot)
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
