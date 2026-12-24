package plan

import (
	"fmt"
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

func and(x, y ast.Expr) ast.Expr {
	if x == nil {
		return y
	}
	if y == nil {
		return x
	}
	return &ast.BinaryExpr{X: x, Op: ast.AND, Y: y}
}

func planAccess(x ast.Expr) Access {
	if p, ok := x.(*ast.ParenExpr); ok {
		return planAccess(p.X)
	}
	n, ok := x.(*ast.BinaryExpr)
	if !ok {
		return Access{Before: x}
	}
	id := func(x ast.Expr) bool { v, ok := x.(*ast.Ident); return ok && v.Name == "_id" }
	switch n.Op {
	case ast.OR:
		left, right := planAccess(n.X), planAccess(n.Y)
		if left.Intersect == nil && right.Intersect == nil && left.IDs != nil && right.IDs != nil && left.Before == nil && left.After == nil && right.Before == nil && right.After == nil {
			return Access{IDs: append(append([]ast.Expr(nil), left.IDs...), right.IDs...)}
		}
	case ast.AND:
		if p := planAccess(n.X); p.IDs != nil {
			if p.After == nil {
				if right := planAccess(n.Y); right.IDs != nil && right.Before == nil {
					p.Intersect = append(p.Intersect, right.IDs)
					p.Intersect = append(p.Intersect, right.Intersect...)
					p.After = right.After
					return p
				}
			}
			p.After = and(p.After, n.Y)
			return p
		}
		if p := planAccess(n.Y); p.IDs != nil {
			p.Before = and(n.X, p.Before)
			return p
		}
	case ast.EQ:
		if id(n.X) && IsValue(n.Y) {
			return Access{IDs: []ast.Expr{n.Y}}
		}
		if id(n.Y) && IsValue(n.X) {
			return Access{IDs: []ast.Expr{n.X}}
		}
	case ast.IN:
		if list, ok := n.Y.(*ast.ExprList); id(n.X) && ok && len(list.Exprs) > 0 {
			for _, v := range list.Exprs {
				if !IsValue(v) {
					return Access{Before: x}
				}
			}
			return Access{IDs: list.Exprs}
		}
	}
	return Access{Before: x}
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
		if len(n.OrderingTerms) > 0 {
			if n.LimitExpr != nil {
				steps = append(steps, "TOP N")
			} else {
				steps = append(steps, "SORT")
			}
		} else if !s.Grouped && !n.Distinct.IsValid() && !CountAll(n) && s.Access.IDs == nil && s.Name != "" && !s.Catalog {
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

func qualify(node ast.Statement) error {
	var source *ast.QualifiedTableName
	switch n := node.(type) {
	case *ast.SelectStatement:
		source, _ = n.Source.(*ast.QualifiedTableName)
	case *ast.UpdateStatement:
		source = n.Table
	case *ast.DeleteStatement:
		source = n.Table
	case *ast.InsertStatement:
		if n.Select != nil {
			return qualify(n.Select)
		}
		source = &ast.QualifiedTableName{Name: n.Table}
	}
	if source == nil {
		return nil
	}
	name := source.Name.Name
	if source.Alias != nil {
		name = source.Alias.Name
	}
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if c, ok := node.(*ast.ResultColumn); ok {
			if ref, ok := c.Expr.(*ast.QualifiedRef); ok && ref.Star.IsValid() && ref.Schema == nil && ref.Table.Name == name {
				c.Star = ref.Star
				c.Expr = nil
			}
		}
		if ref, ok := node.(*ast.QualifiedRef); ok {
			if ref.Schema != nil || ref.Table.Name != name || ref.Column == nil {
				return nil, fmt.Errorf("unknown table reference %s", ref)
			}
			return ref.Column, nil
		}
		return node, nil
	}), node)
	return err
}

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

// Inspect once during parsing. Walk writes children back into the AST,
// so it must not run while prepared statements are being executed.
func grouped(n *ast.SelectStatement) bool {
	if len(n.GroupByExprs) > 0 || n.HavingExpr != nil {
		return true
	}
	if len(n.Columns) == 1 && !n.Distinct.IsValid() && len(n.OrderingTerms) == 0 {
		if c, ok := n.Columns[0].Expr.(*ast.Call); ok && strings.EqualFold(c.Name.Name, "count") && c.Star.IsValid() && c.Schema == nil && c.Filter == nil && c.Over == nil && !c.Distinct.IsValid() {
			return false
		}
	}
	found := false
	visit := ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if c, ok := node.(*ast.Call); ok && aggregate.Name(c.Name.Name) != "" {
			found = true
		}
		return node, nil
	})
	for _, col := range n.Columns {
		ast.Walk(visit, col)
	}
	for _, order := range n.OrderingTerms {
		ast.Walk(visit, order.X)
	}
	return found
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
