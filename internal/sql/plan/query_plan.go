package plan

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/aggregate"
	ast "github.com/rqlite/sql"
)

// Stages can execute in a different order from the SQL text. Index the
// original placeholders before publishing the tree, once per statement.
func indexParams(inputs int, parts ...ast.Node) error {
	if inputs == 0 {
		return nil
	}
	binds := make([]*ast.BindExpr, 0, inputs)
	visit := ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if b, ok := node.(*ast.BindExpr); ok {
			if b.Name != "?" {
				return nil, fmt.Errorf("expected positional ?")
			}
			binds = append(binds, b)
		}
		return node, nil
	})
	for _, part := range parts {
		start := len(binds)
		if _, err := ast.Walk(visit, part); err != nil {
			return err
		}
		slices.SortFunc(binds[start:], func(a, b *ast.BindExpr) int { return cmp.Compare(a.NamePos.Offset, b.NamePos.Offset) })
	}
	if len(binds) != inputs {
		return fmt.Errorf("expected %d parameters", inputs)
	}
	// Use the same negative slots as generated subquery values. Keep the
	// original line and column for error reporting.
	for i, b := range binds {
		b.NamePos.Offset = -i - 1
	}
	return nil
}

type depth int

func (d depth) Visit(n ast.Node) (ast.Visitor, ast.Node, error) {
	if _, ok := n.(ast.Expr); ok {
		if d <= 0 {
			return nil, nil, fmt.Errorf("expression depth exceeded")
		}
		d--
	}
	return d, n, nil
}

func (depth) VisitEnd(n ast.Node) (ast.Node, error) { return n, nil }

// CheckDepth bounds expression nesting before publishing the statement.
func (s Statement) CheckDepth(maximum int) error {
	if maximum <= 0 || s.Node == nil {
		return nil
	}
	_, err := ast.Walk(depth(maximum), s.Node)
	if err == nil && s.Window != nil {
		_, err = ast.Walk(depth(maximum), s.Window)
	}
	return err
}

// Only projected and ordered expressions introduce implicit aggregation.
// Walk writes child pointers back into the AST, so inspect before publication.
type selectShape struct {
	root            *ast.SelectStatement
	rebound         ast.Node
	dynamic         bool
	staged, reducer bool
	outputs         int
}

func (s *selectShape) Visit(node ast.Node) (ast.Visitor, ast.Node, error) {
	// Filters and bounds are rebound on each execution. Their parameters
	// do not prevent reusing the projection, grouping and ordering.
	switch node {
	case s.root.WhereExpr, s.root.LimitExpr, s.root.OffsetExpr:
		s.rebound = node
	}
	switch v := node.(type) {
	case *ast.ResultColumn, *ast.OrderingTerm:
		s.outputs++
	case ast.SelectExpr, *ast.Exists:
		s.staged = true
		if s.outputs == 0 {
			return nil, node, nil
		}
	case *ast.Call:
		if v.Over != nil && v.Name.Name != "__table_order" || v.Name.Name == "__qualify" {
			s.staged = true
		}
		if s.outputs > 0 && !s.reducer && aggregate.Name(v.Name.Name) != "" {
			s.reducer = true
		}
	}
	return s, node, nil
}

func (s *selectShape) VisitEnd(node ast.Node) (ast.Node, error) {
	switch v := node.(type) {
	case *ast.ResultColumn, *ast.OrderingTerm:
		s.outputs--
	case *ast.BindExpr, *ast.TimestampLit:
		s.dynamic = s.dynamic || s.rebound == nil
	case *ast.StringLit:
		s.dynamic = s.dynamic || s.rebound == nil && strings.EqualFold(v.Value, "now")
	case *ast.Call:
		s.dynamic = s.dynamic || s.rebound == nil && expr.VectorFunction(v.Name.Name)
	}
	if node == s.rebound {
		s.rebound = nil
	}
	return node, nil
}

func inspect(n *ast.SelectStatement) (staged, grouped, reusable bool) {
	_, derived := n.Source.(*ast.ParenSource)
	if derived || n.WithClause != nil || n.Compound != nil || n.Values.IsValid() || len(n.Windows) > 0 {
		return true, false, false
	}
	shape := selectShape{root: n}
	_, err := ast.Walk(&shape, n)
	grouped = len(n.GroupByExprs) > 0 || n.HavingExpr != nil || shape.reducer && (n.Distinct.IsValid() || len(n.OrderingTerms) > 0 || !CountAll(n))
	return err == nil && shape.staged, grouped, !shape.dynamic
}

func describeQuery(n *ast.SelectStatement) string {
	var steps []string
	if n.WithClause != nil {
		steps = append(steps, "CTE")
	}
	switch v := n.Source.(type) {
	case *ast.QualifiedTableName:
		steps = append(steps, "SCAN "+v.Name.Name)
	case *ast.ParenSource:
		steps = append(steps, "DERIVED")
	}
	if n.Values.IsValid() {
		steps = append(steps, "VALUES")
	}
	if n.Compound != nil {
		steps = append(steps, "COMPOUND")
	}
	steps = append(steps, "MATERIALIZE")
	return strings.Join(steps, " -> ")
}

// Select plans an execution-local stage after nested sources have been resolved.
// At this point the only remaining complex operations are windows.
func Select(n *ast.SelectStatement, derived bool) (Statement, error) {
	s := Statement{Node: n}
	s.Complex, s.Grouped, _ = inspect(n)
	if err := s.plan(true); err != nil {
		return s, err
	}
	if derived {
		s.Access = Access{Before: n.WhereExpr}
	}
	return s, nil
}

// Keep QUALIFY as an expression until the window stage, before ORDER BY.
func qualifyClause(text string) string {
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	depth, start := 0, -1
	for p.next(); ; p.next() {
		switch {
		case depth == 0 && start >= 0 && slices.Contains([]ast.Token{ast.ORDER, ast.LIMIT, ast.EOF, ast.SEMI}, p.kind):
			return p.rewriteQualify(text, start)
		case p.kind == ast.EOF || p.kind == ast.ILLEGAL:
			return text
		case p.kind == ast.LP:
			depth++
		case p.kind == ast.RP:
			depth--
		}
		if depth == 0 && p.kind == ast.IDENT && strings.EqualFold(p.lit, "qualify") {
			start = p.pos.Offset
		}
	}
}

func (p *tokens) rewriteQualify(text string, start int) string {
	r := []rune(text)
	end := p.pos.Offset
	if p.kind == ast.EOF {
		end = len(r)
	}
	tail := ") "
	if p.kind == ast.ORDER {
		p.next()
		if !p.take("BY") {
			return text
		}
		tail = "), " + string(r[p.pos.Offset:])
	} else {
		tail += string(r[end:])
	}
	return string(r[:start]) + " ORDER BY __qualify(" + string(r[start+7:end]) + tail
}
