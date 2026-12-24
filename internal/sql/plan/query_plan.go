package plan

import (
	"fmt"
	"slices"
	"strings"

	ast "github.com/rqlite/sql"
)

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

func composed(n *ast.SelectStatement) bool {
	if n.WithClause != nil || n.Compound != nil || n.Values.IsValid() || len(n.Windows) > 0 {
		return true
	}
	if _, ok := n.Source.(*ast.ParenSource); ok {
		return true
	}
	found := false
	_, err := ast.Walk(ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		switch v := node.(type) {
		case ast.SelectExpr, *ast.Exists:
			found = true
		case *ast.Call:
			if v.Over != nil && v.Name.Name != "__table_order" || v.Name.Name == "__qualify" {
				found = true
			}
		}
		return node, nil
	}), n)
	return err == nil && found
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

// Qualify resolves references within one SELECT.
func Qualify(n *ast.SelectStatement) error { return qualify(n) }

// Select plans an execution-local query after nested sources have been resolved.
func Select(n *ast.SelectStatement, derived bool) (Statement, error) {
	s := Statement{Node: n}
	if err := qualify(n); err != nil {
		return s, err
	}
	if err := s.plan(); err != nil {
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
