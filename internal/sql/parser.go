// Package sql binds a single SQL statement to native table operations.
package sql

import (
	"fmt"
	"strings"
	"sync"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
)

// Statement is immutable and reusable across executions.
type Statement struct {
	name       string
	names      []string
	window     *ast.SelectStatement
	edits      *assignments
	schema     table.Schema
	node       ast.Statement
	query      bool
	showCreate bool
	catalog    bool
	grouped    bool
	explain    bool
	analyze    bool
	show       string
	access     access
	source     *Statement
	projection *projection
	pool       *sync.Pool
}

// Parse accepts one statement. Metadata commands and native type declarations
// share the rqlite scanner with the regular SQL grammar.
func Parse(text string) (Statement, error) {
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	p.next()
	var s Statement
	switch {
	case p.take("SHOW"):
		s.query = true
		if p.take("FUNCTIONS") {
			s.show = "functions"
		} else if p.take("TABLE") {
			if !p.take("STATUS") {
				return s, fmt.Errorf("expected SHOW TABLE STATUS")
			}
			s.show = "status"
		} else if p.take("CREATE") {
			if !p.take("TABLE") {
				return s, fmt.Errorf("expected SHOW CREATE TABLE")
			}
			s.showCreate = true
			s.name = p.ident()
		} else if !p.take("TABLES") {
			return s, fmt.Errorf("expected SHOW TABLES")
		}
	case p.take("DESCRIBE") || p.take("DESC"):
		s.query = true
		s.name = p.ident()
	case p.take("CREATE"):
		if !p.take("TABLE") {
			return s, fmt.Errorf("expected CREATE TABLE")
		}
		if p.take("IF") && !(p.take("NOT") && p.take("EXISTS")) {
			return s, fmt.Errorf("expected IF NOT EXISTS")
		}
		s.name = p.ident()
		var err error
		s.schema, err = p.columns([]rune(text))
		if err != nil {
			return s, err
		}
	default:
		if p.take("EXPLAIN") && p.take("ANALYZE") {
			if p.kind != ast.SELECT {
				return s, fmt.Errorf("EXPLAIN ANALYZE requires SELECT")
			}
			s.analyze = true
			text = string([]rune(text)[p.pos.Offset:])
		}
		text, err := s.extensions(text)
		if err != nil {
			return s, err
		}
		list, err := ast.NewParser(strings.NewReader(text)).ParseStatements()
		if err != nil && containsFold(text, "order") {
			if extended := extendedCalls(text); extended != text {
				list, err = ast.NewParser(strings.NewReader(extended)).ParseStatements()
			}
		}
		if err != nil {
			return s, err
		}
		if len(list) != 1 {
			return s, fmt.Errorf("expected one SQL statement")
		}
		s.node = list[0]
		if ex, ok := s.node.(*ast.ExplainStatement); ok {
			s.explain = true
			s.node = ex.Stmt
		}
		if strings.Contains(text, ".") {
			// Resolve qualified names once, before sharing a prepared AST.
			if err = qualify(s.node); err != nil {
				return s, err
			}
		}
		err = s.plan()
		if s.explain {
			s.query = true
		}
		return s, err
	}

	if p.invalid {
		return s, fmt.Errorf("expected identifier")
	}
	if p.kind == ast.SEMI {
		p.next()
	}
	if p.kind != ast.EOF {
		return s, fmt.Errorf("unexpected token %q", p.lit)
	}
	return s, nil
}

func (s *Statement) plan() error {
	var source *ast.QualifiedTableName
	var where ast.Expr
	switch n := s.node.(type) {
	case *ast.SelectStatement:
		source, _ = n.Source.(*ast.QualifiedTableName)
		s.query = true
		if len(n.Columns) == 0 || n.WithClause != nil || n.Compound != nil || len(n.Windows) > 0 || n.Values.IsValid() {
			return fmt.Errorf("unsupported SELECT clause")
		}
		if n.Source == nil {
			for _, c := range n.Columns {
				if c.Star.IsValid() {
					return fmt.Errorf("SELECT * requires a table")
				}
			}
		} else if source == nil {
			return fmt.Errorf("expected a single table")
		}
		where = n.WhereExpr
	case *ast.InsertStatement:
		if n.WithClause != nil || n.Replace.IsValid() || n.InsertOr.IsValid() || n.Alias != nil || n.Schema != nil || len(n.Columns) == 0 || len(n.UpsertClauses) > 0 || len(n.ValueLists) == 0 && n.Select == nil {
			return fmt.Errorf("expected INSERT INTO table (columns) VALUES or SELECT")
		}
		if n.Select != nil {
			s.source = &Statement{node: n.Select}
			if err := s.source.plan(); err != nil {
				return err
			}
		}
		s.name = n.Table.Name
		if s.name == "" {
			return fmt.Errorf("empty table name")
		}
		s.query = n.ReturningClause != nil
		return nil
	case *ast.UpdateStatement:
		source = n.Table
		if len(n.Assignments) == 0 || n.WithClause != nil || n.UpdateOr.IsValid() || n.Source != nil {
			return fmt.Errorf("unsupported UPDATE clause")
		}
		if n.WhereExpr == nil {
			return fmt.Errorf("UPDATE requires WHERE (use WHERE TRUE for all rows)")
		}
		s.edits = &assignments{cols: make([]*ast.Ident, len(n.Assignments)), values: make([]ast.Expr, len(n.Assignments))}
		for i, a := range n.Assignments {
			if len(a.Columns) != 1 {
				return fmt.Errorf("expected single column assignment")
			}
			s.edits.cols[i], s.edits.values[i] = a.Columns[0], a.Expr
		}
		where = n.WhereExpr
		s.query = n.ReturningClause != nil
	case *ast.DeleteStatement:
		source = n.Table
		if n.LimitExpr != nil {
			s.window = &ast.SelectStatement{Columns: []*ast.ResultColumn{{Expr: &ast.Ident{Name: "_id"}}}, OrderingTerms: n.OrderingTerms, LimitExpr: n.LimitExpr, OffsetExpr: n.OffsetExpr, OffsetComma: n.OffsetComma}
		}
		if n.WithClause != nil || len(n.OrderingTerms) > 0 && n.LimitExpr == nil {
			return fmt.Errorf("unsupported DELETE clause")
		}
		if n.WhereExpr == nil {
			return fmt.Errorf("DELETE requires WHERE (use WHERE TRUE for all rows)")
		}
		where = n.WhereExpr
		s.query = n.ReturningClause != nil
	default:
		return fmt.Errorf("unsupported SQL statement %T", s.node)
	}
	if source != nil {
		if source.Schema != nil && s.query && strings.EqualFold(source.Schema.Name, "information_schema") {
			if _, ok := s.node.(*ast.SelectStatement); !ok {
				return fmt.Errorf("read-only catalog")
			}
			s.catalog = true
		}
		if source.Schema != nil && !s.catalog || source.Index != nil || source.NotIndexed.IsValid() {
			return fmt.Errorf("expected one table")
		}
		s.name = source.Name.Name
		if s.name == "" {
			return fmt.Errorf("empty table name")
		}
		if s.catalog {
			s.name = strings.ToLower(s.name)
			if s.name != "tables" && s.name != "columns" {
				return fmt.Errorf("unknown catalog table %q", s.name)
			}
		}
	}
	if n, ok := s.node.(*ast.SelectStatement); ok {
		s.grouped = grouped(n)
	}
	s.access = planAccess(where)
	if s.catalog && s.access.ids != nil {
		return fmt.Errorf("unknown catalog column _id")
	}
	return nil
}

type tokens struct {
	scanner *ast.Scanner
	pos     ast.Pos
	kind    ast.Token
	lit     string
	invalid bool
}

func (p *tokens) next() {
	for {
		p.pos, p.kind, p.lit = p.scanner.Scan()
		if p.kind != ast.COMMENT {
			return
		}
	}
}

func (p *tokens) take(word string) bool {
	if p.kind == ast.STRING || p.kind == ast.QIDENT || p.kind == ast.BIDENT || !strings.EqualFold(p.lit, word) {
		return false
	}
	p.next()
	return true
}

func (p *tokens) ident() string {
	name := p.lit
	if name == "" || (p.kind != ast.IDENT && p.kind != ast.QIDENT && p.kind != ast.BIDENT && p.kind < ast.ABORT) {
		p.invalid = true
		return ""
	}
	p.next()
	return name
}

func (p *tokens) columns(source []rune) (table.Schema, error) {
	if !p.take("(") {
		return nil, fmt.Errorf("expected column list")
	}
	schema := table.Schema{}
	for {
		name := p.ident()
		if p.invalid || name == "_id" || schema[name] != "" {
			return nil, fmt.Errorf("invalid or duplicate column %q", name)
		}
		typ := p.ident()
		if p.take("(") {
			if p.kind != ast.INTEGER {
				return nil, fmt.Errorf("expected dimension for %q", name)
			}
			typ += "(" + p.lit + ")"
			p.next()
			if !p.take(")") {
				return nil, fmt.Errorf("expected ) after dimension")
			}
		}
		// Preserve literals and quoted names. The native schema compiler binds
		// the expression. Scanner offsets count runes, including inside strings.
		if p.take("CHECK") {
			start := p.pos.Offset
			if !p.take("(") {
				return nil, fmt.Errorf("expected ( after CHECK")
			}
			for depth := 1; depth > 0; p.next() {
				switch p.kind {
				case ast.LP:
					depth++
				case ast.RP:
					depth--
					if depth == 0 {
						typ += " CHECK " + string(source[start:p.pos.Offset+1])
					}
				case ast.EOF, ast.ILLEGAL, ast.SEMI:
					return nil, fmt.Errorf("invalid CHECK for %q", name)
				}
			}
		}
		schema[name] = typ
		if !p.take(",") {
			break
		}
	}
	if !p.take(")") {
		return nil, fmt.Errorf("expected ) after columns")
	}
	return schema, nil
}
