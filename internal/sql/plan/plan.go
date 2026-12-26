package plan

import (
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/sql/aggregate"
	ast "github.com/rqlite/sql"
)

// Split one ID constraint out of a conjunction. Keep both sides in source
// order so positional bindings and embedded vectors are consumed exactly once.
type Access struct {
	Before, After ast.Expr
	IDs           []ast.Expr
	Intersect     [][]ast.Expr
}

// AccessFor separates ID lookups from residual filters.
func AccessFor(x ast.Expr) Access {
	if p, ok := x.(*ast.ParenExpr); ok {
		return AccessFor(p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return Access{Before: x}
	}
	if n.Op != ast.AND {
		if ids := collectIDs(nil, n); ids != nil {
			return Access{IDs: ids}
		}
		return Access{Before: x}
	}
	left := AccessFor(n.X)
	if left.After != nil {
		// A residual predicate separates this lookup from any further IDs.
		left.After = &ast.BinaryExpr{X: left.After, Op: ast.AND, Y: n.Y}
		return left
	}
	right := AccessFor(n.Y)
	switch {
	case left.IDs == nil && right.IDs == nil:
		return Access{Before: x}
	case left.IDs == nil:
		if right.Before == nil {
			right.Before = n.X
		} else {
			right.Before = &ast.BinaryExpr{X: n.X, Op: ast.AND, Y: right.Before}
		}
		return right
	case right.Before != nil:
		left.After = n.Y
	default:
		left.Intersect = append(left.Intersect, right.IDs)
		left.Intersect = append(left.Intersect, right.Intersect...)
		left.After = right.After
	}
	return left
}

// A union can use point lookups only if every arm is an ID constraint.
// Append in source order, including nested ORs, without copying each prefix.
func collectIDs(ids []ast.Expr, x ast.Expr) []ast.Expr {
	if p, ok := x.(*ast.ParenExpr); ok {
		return collectIDs(ids, p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return nil
	}
	switch n.Op {
	case ast.OR:
		if ids = collectIDs(ids, n.X); ids != nil {
			return collectIDs(ids, n.Y)
		}
	case ast.EQ:
		column, key := n.X, n.Y
		if isID(key) {
			column, key = key, column
		}
		if !isID(column) || !IsValue(key) {
			return nil
		}
		if ids == nil {
			return []ast.Expr{key}
		}
		return append(ids, key)
	case ast.IN:
		return appendIDList(ids, n)
	}
	return nil
}

func isID(x ast.Expr) bool {
	v, ok := x.(*ast.Ident)
	return ok && v.Name == "_id"
}

func appendIDList(ids []ast.Expr, n *ast.BinaryExpr) []ast.Expr {
	list, ok := n.Y.(*ast.ExprList)
	if !isID(n.X) || !ok || len(list.Exprs) == 0 {
		return nil
	}
	for _, v := range list.Exprs {
		if !IsValue(v) {
			return nil
		}
	}
	if ids == nil {
		return slices.Clip(list.Exprs) // A later append must not write into the AST.
	}
	return append(ids, list.Exprs...)
}

func (s Statement) Description() string {
	if query, ok := s.Node.(*ast.SelectStatement); ok && s.Complex {
		return describeQuery(query)
	}
	steps := []string{}
	switch {
	case countPlan(s):
		steps = append(steps, "VISIBLE COUNT "+s.Name)
	case s.Catalog:
		steps = append(steps, "CATALOG "+s.Name)
	case s.Name == "":
		steps = append(steps, "CONSTANT ROW")
	case s.Access.IDs != nil:
		steps = append(steps, fmt.Sprintf("SEARCH %s USING _id (%d keys)", s.Name, len(s.Access.IDs)))
	default:
		steps = append(steps, "SCAN "+s.Name)
	}
	if len(s.Access.Intersect) > 0 {
		steps = append(steps, "INTERSECT _id")
	}
	if s.Access.Before != nil || s.Access.After != nil {
		steps = append(steps, "FILTER")
	}
	if s.Window != nil {
		if len(s.Window.OrderingTerms) > 0 {
			steps = append(steps, "TOP N")
		}
		steps = append(steps, "LIMIT")
	}
	switch n := s.Node.(type) {
	case *ast.SelectStatement:
		if len(n.GroupByExprs) > 0 {
			steps = append(steps, "HASH GROUP BY")
		} else if s.Grouped || CountAll(n) {
			steps = append(steps, "AGGREGATE")
		}
		if n.HavingExpr != nil {
			steps = append(steps, "HAVING")
		}
		if n.Distinct.IsValid() {
			steps = append(steps, "DISTINCT")
		}
		switch {
		case len(n.OrderingTerms) > 0 && n.LimitExpr != nil:
			steps = append(steps, "TOP N")
		case len(n.OrderingTerms) > 0:
			steps = append(steps, "SORT")
		case !s.Grouped && !n.Distinct.IsValid() && !CountAll(n) && s.Access.IDs == nil && s.Name != "" && !s.Catalog:
			steps = append(steps, "STREAM")
		}
		if n.LimitExpr != nil {
			steps = append(steps, "LIMIT")
		}
	case *ast.InsertStatement:
		steps = nil
		if s.Source != nil {
			steps = append(steps, s.Source.Description())
		}
		steps = append(steps, "INSERT "+s.Name)
	case *ast.UpdateStatement:
		steps = append(steps, "UPDATE")
	case *ast.DeleteStatement:
		steps = append(steps, "DELETE")
	}
	return strings.Join(steps, " -> ")
}

func countPlan(s Statement) bool {
	n, ok := s.Node.(*ast.SelectStatement)
	return ok && s.Name != "" && !s.Catalog && n.WhereExpr == nil && !s.Grouped && !n.Distinct.IsValid() && CountAll(n)
}
func CountAll(n *ast.SelectStatement) bool {
	if len(n.Columns) != 1 {
		return false
	}
	c, ok := n.Columns[0].Expr.(*ast.Call)
	return ok && strings.EqualFold(c.Name.Name, "count") && c.Star.IsValid() && c.Schema == nil && c.Filter == nil && c.Over == nil && !c.Distinct.IsValid()
}

func qualify(node ast.Statement, name string) error {
	_, err := ast.Walk(qualifier(name), node)
	return err
}

type qualifier string

func (name qualifier) Visit(node ast.Node) (ast.Visitor, ast.Node, error) {
	switch c := node.(type) {
	case ast.SelectExpr, *ast.Exists:
		return nil, node, nil // Nested sources resolve their own names.
	case *ast.ResultColumn:
		if ref, ok := c.Expr.(*ast.QualifiedRef); ok && ref.Star.IsValid() && ref.Schema == nil && ref.Table.Name == string(name) {
			c.Star = ref.Star
			c.Expr = nil
		}
	case *ast.QualifiedRef:
		if c.Schema != nil || c.Table.Name != string(name) || c.Column == nil {
			return nil, nil, fmt.Errorf("unknown table reference %s", c)
		}
		return nil, c.Column, nil
	}
	return name, node, nil
}
func (qualifier) VisitEnd(n ast.Node) (ast.Node, error) { return n, nil }

type Assignments struct {
	Cols   []*ast.Ident
	Values []ast.Expr
}

func IsValue(x ast.Expr) bool {
	switch right := x.(type) {
	case *ast.UnaryExpr:
		_, ok := right.X.(*ast.NumberLit)
		return ok && (right.Op == ast.PLUS || right.Op == ast.MINUS)
	case *ast.NumberLit, *ast.StringLit, *ast.BoolLit, *ast.BlobLit, *ast.NullLit, *ast.BindExpr:
		return true
	}
	return false
}

// Nullable follows the source expression, including an aliased row ID.
// For arbitrary expressions the driver leaves nullability unknown.
func (s *Statement) Nullable(index, width int) (bool, bool) {
	if s == nil || s.Explain || s.Validate || s.Analyze || s.Catalog || s.Complex {
		return false, false
	}
	n, ok := s.Node.(*ast.SelectStatement)
	if !ok {
		return false, false
	}
	stars := 0
	for _, col := range n.Columns {
		if col.Star.IsValid() {
			stars++
		}
	}
	for _, col := range n.Columns {
		if col.Star.IsValid() {
			size := 1 + (width-len(n.Columns))/stars
			if index < size {
				return index != 0, true
			}
			index -= size
			continue
		}
		if index == 0 {
			switch v := col.Expr.(type) {
			case *ast.Ident:
				return v.Name != "_id", true
			case *ast.NumberLit, *ast.StringLit, *ast.BoolLit, *ast.BlobLit:
				return false, true
			case *ast.NullLit:
				return true, true
			case *ast.Call:
				return aggregate.Nullable(v.Name.Name)
			}
			return false, false
		}
		index--
	}
	return false, false
}
