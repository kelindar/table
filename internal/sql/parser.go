// Package sql binds a single SQL statement to native table operations.
package sql

import (
	"fmt"
	"strings"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
)

// Statement is immutable and reusable across executions.
type Statement struct {
	name       string
	schema     table.Schema
	node       ast.Statement
	query      bool
	showCreate bool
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
		if p.take("CREATE") {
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
		s.schema, err = p.columns()
		if err != nil {
			return s, err
		}
	default:
		list, err := ast.NewParser(strings.NewReader(text)).ParseStatements()
		if err != nil {
			return s, err
		}
		if len(list) != 1 {
			return s, fmt.Errorf("expected one SQL statement")
		}
		s.node = list[0]
		var source *ast.QualifiedTableName
		switch n := s.node.(type) {
		case *ast.SelectStatement:
			source, _ = n.Source.(*ast.QualifiedTableName)
			s.query = true
			if len(n.Columns) == 0 || n.WithClause != nil || n.Distinct.IsValid() || n.Compound != nil || len(n.GroupByExprs) > 0 || n.HavingExpr != nil || len(n.Windows) > 0 || n.Values.IsValid() {
				return s, fmt.Errorf("unsupported SELECT clause")
			}
		case *ast.InsertStatement:
			if n.WithClause != nil || n.Replace.IsValid() || n.InsertOr.IsValid() || n.Alias != nil || n.Schema != nil || len(n.ValueLists) != 1 || len(n.Columns) == 0 || len(n.UpsertClauses) > 0 {
				return s, fmt.Errorf("expected INSERT INTO table (columns) VALUES (values)")
			}
			s.name = n.Table.Name
			s.query = n.ReturningClause != nil
			return s, nil
		case *ast.UpdateStatement:
			source = n.Table
			if len(n.Assignments) == 0 || n.WithClause != nil || n.UpdateOr.IsValid() || n.Source != nil || n.ReturningClause != nil {
				return s, fmt.Errorf("unsupported UPDATE clause")
			}
		case *ast.DeleteStatement:
			source = n.Table
			if n.WithClause != nil || len(n.OrderingTerms) > 0 || n.LimitExpr != nil || n.ReturningClause != nil {
				return s, fmt.Errorf("unsupported DELETE clause")
			}
		default:
			return s, fmt.Errorf("unsupported SQL statement %T", n)
		}
		if source == nil || source.Schema != nil || source.Alias != nil || source.Index != nil || source.NotIndexed.IsValid() {
			return s, fmt.Errorf("expected one unaliased table")
		}
		s.name = source.Name.Name
		return s, nil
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

type tokens struct {
	scanner *ast.Scanner
	kind    ast.Token
	lit     string
	invalid bool
}

func (p *tokens) next() {
	for {
		_, p.kind, p.lit = p.scanner.Scan()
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

func (p *tokens) columns() (table.Schema, error) {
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
			var args []string
			for {
				switch p.kind {
				case ast.STRING:
					args = append(args, "'"+strings.ReplaceAll(p.lit, "'", "''")+"'")
				case ast.INTEGER:
					args = append(args, p.lit)
				default:
					return nil, fmt.Errorf("invalid type argument for %q", name)
				}
				p.next()
				if !p.take(",") {
					break
				}
			}
			if !p.take(")") {
				return nil, fmt.Errorf("expected ) after type arguments")
			}
			typ += "(" + strings.Join(args, ",") + ")"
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
