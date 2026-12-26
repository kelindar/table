// Package plan parses and plans a single SQL statement to native table operations.
package plan

import (
	"fmt"
	"strings"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
)

// Statement is immutable and reusable across executions.
type Statement struct {
	Name            string
	names           []string
	first           map[string]int // first placeholder for each named input
	inputs          int
	Window          *ast.SelectStatement
	Predicate       ast.Expr // Write predicate containing subqueries.
	Edits           *Assignments
	Schema          table.Schema
	Node            ast.Statement
	Query           bool
	ShowCreate      bool
	JSON, Complex   bool
	Catalog         bool
	Grouped         bool
	CacheProjection bool // Projection and grouping are independent of execution-specific values.

	Explain           bool
	Analyze           bool
	Verbose, Validate bool
	Show              string
	Access            Access
	Source            *Statement
}

// Parse accepts one statement. Metadata commands and native type declarations
// share the rqlite scanner with the regular SQL grammar.
func Parse(text string) (Statement, error) {
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	p.next()
	var s Statement
	switch {
	case p.take("SHOW"):
		s.Query = true
		switch {
		case p.take("FUNCTIONS"):
			s.Show = "functions"
			if p.take("FULL") {
				s.Show = "signatures"
			}
		case p.take("CAPABILITIES"):
			s.Show = "capabilities"
		case p.take("STATS"):
			if !p.take("FROM") {
				return s, fmt.Errorf("expected SHOW STATS FROM table")
			}
			s.Name = p.ident()
			s.Show = "stats"
		case p.take("TABLE"):
			if !p.take("STATUS") {
				return s, fmt.Errorf("expected SHOW TABLE STATUS")
			}
			s.Show = "status"
		case p.take("CREATE"):
			if !p.take("TABLE") {
				return s, fmt.Errorf("expected SHOW CREATE TABLE")
			}
			s.ShowCreate = true
			s.Name = p.ident()
		case !p.take("TABLES"):
			return s, fmt.Errorf("expected SHOW TABLES")
		}
	case p.take("DESCRIBE") || p.take("DESC"):
		s.Query = true
		s.Name = p.ident()
	case p.take("CREATE"):
		if !p.take("TABLE") {
			return s, fmt.Errorf("expected CREATE TABLE")
		}
		if p.take("IF") && !(p.take("NOT") && p.take("EXISTS")) {
			return s, fmt.Errorf("expected IF NOT EXISTS")
		}
		s.Name = p.ident()
		var err error
		s.Schema, err = p.columns([]rune(text))
		if err != nil {
			return s, err
		}
	default:
		explain := p.take("EXPLAIN")
		if explain && p.take("FORMAT") {
			if !p.take("JSON") {
				return s, fmt.Errorf("expected FORMAT JSON")
			}
			s.JSON, s.Explain = true, true
			text = string([]rune(text)[p.pos.Offset:])
		}
		s.Validate = explain && !s.JSON && p.take("VALIDATE")
		if s.Validate || explain && !s.JSON && p.take("ANALYZE") {
			s.Verbose = !s.Validate && p.take("VERBOSE")
			if p.kind != ast.SELECT && p.kind != ast.WITH && p.kind != ast.VALUES && (!s.Validate || p.kind != ast.UPDATE && p.kind != ast.INSERT && p.kind != ast.DELETE) {
				return s, fmt.Errorf("EXPLAIN ANALYZE requires SELECT")
			}
			s.Analyze = !s.Validate
			text = string([]rune(text)[p.pos.Offset:])
		}
		text, err := s.extensions(text)
		if err != nil {
			return s, err
		}
		list, err := ast.NewParser(strings.NewReader(text)).ParseStatements()
		// Allow qualify as a column or alias when the ordinary grammar accepts it.
		if err != nil && containsFold(text, "qualify") {
			text = qualifyClause(text)
			list, err = ast.NewParser(strings.NewReader(text)).ParseStatements()
		}
		if err != nil && (containsFold(text, "try_cast") || containsFold(text, "order")) {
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
		s.Node = list[0]
		if ex, ok := s.Node.(*ast.ExplainStatement); ok {
			s.Explain = true
			s.Node = ex.Stmt
		}
		if n, ok := s.Node.(*ast.SelectStatement); ok {
			staged, grouped, reusable := inspect(n)
			if staged {
				s.Query, s.Complex = true, true
				err = indexParams(max(s.inputs, len(s.names)), n)
				return s, err
			}
			s.Grouped, s.CacheProjection = grouped, reusable
		}
		err = s.plan(strings.Contains(text, "."))
		if s.Explain || s.Validate {
			s.Query = true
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

func (s *Statement) plan(qualified bool) error {
	source, single := ast.StatementSource(s.Node).(*ast.QualifiedTableName)
	// Resolve names before saving any expression pointers in the plan.
	if qualified && single {
		if err := qualify(s.Node, source.TableName()); err != nil {
			return err
		}
	}
	var where ast.Expr
	var err error
	switch n := s.Node.(type) {
	case *ast.SelectStatement:
		s.Query = true
		where, err = n.WhereExpr, s.planSelect(n, single)
	case *ast.InsertStatement:
		return s.planInsert(n, qualified)
	case *ast.UpdateStatement:
		where, err = n.WhereExpr, s.planUpdate(n)
	case *ast.DeleteStatement:
		where, err = n.WhereExpr, s.planDelete(n)
	default:
		return fmt.Errorf("unsupported SQL statement %T", s.Node)
	}
	if err != nil {
		return err
	}
	if _, read := s.Node.(*ast.SelectStatement); !read && where != nil {
		if err := s.planPredicate(where); err != nil {
			return err
		}
	}
	s.Access = AccessFor(where)
	if single {
		return s.planTable(source)
	}
	return nil
}

func (s *Statement) planPredicate(where ast.Expr) error {
	if staged, _, _ := inspect(&ast.SelectStatement{WhereExpr: where}); !staged {
		return nil
	}
	s.Predicate = where
	inputs := max(s.inputs, len(s.names))
	if update, ok := s.Node.(*ast.UpdateStatement); ok && s.Window != nil {
		// UPDATE's ordering and limit are parsed separately, before RETURNING.
		head := *update
		head.ReturningClause = nil
		if update.ReturningClause != nil {
			return indexParams(inputs, &head, s.Window, update.ReturningClause)
		}
		return indexParams(inputs, &head, s.Window)
	}
	return indexParams(inputs, s.Node)
}

func (s *Statement) planSelect(n *ast.SelectStatement, single bool) error {
	if len(n.Columns) == 0 || n.WithClause != nil || n.Compound != nil || len(n.Windows) > 0 && !s.Complex || n.Values.IsValid() {
		return fmt.Errorf("unsupported SELECT clause")
	}
	if n.Source == nil {
		for _, c := range n.Columns {
			if c.Star.IsValid() {
				return fmt.Errorf("SELECT * requires a table")
			}
		}
	} else if !single {
		return fmt.Errorf("expected a single table")
	}
	return nil
}

func (s *Statement) planInsert(n *ast.InsertStatement, qualified bool) error {
	if n.WithClause != nil || n.Replace.IsValid() || n.InsertOr.IsValid() || n.Alias != nil || n.Schema != nil || len(n.Columns) == 0 || len(n.UpsertClauses) > 0 || n.DefaultValues.IsValid() {
		return fmt.Errorf("expected INSERT INTO table (columns) VALUES or SELECT")
	}
	s.Name = n.Table.Name
	s.Query = n.ReturningClause != nil
	if s.Name == "" {
		return fmt.Errorf("empty table name")
	}
	if n.Select != nil {
		s.Source = &Statement{Node: n.Select}
		_, s.Source.Grouped, _ = inspect(n.Select)
		return s.Source.plan(qualified)
	}
	if qualified {
		return qualify(n, s.Name)
	}
	return nil
}

func (s *Statement) planUpdate(n *ast.UpdateStatement) error {
	if len(n.Assignments) == 0 || n.WithClause != nil || n.UpdateOr.IsValid() || n.Source != nil {
		return fmt.Errorf("unsupported UPDATE clause")
	}
	if n.WhereExpr == nil {
		return fmt.Errorf("UPDATE requires WHERE (use WHERE TRUE for all rows)")
	}
	s.Edits = &Assignments{Cols: make([]*ast.Ident, len(n.Assignments)), Values: make([]ast.Expr, len(n.Assignments))}
	for i, a := range n.Assignments {
		if len(a.Columns) != 1 {
			return fmt.Errorf("expected single column assignment")
		}
		s.Edits.Cols[i], s.Edits.Values[i] = a.Columns[0], a.Expr
	}

	s.Query = n.ReturningClause != nil
	return nil
}

func (s *Statement) planDelete(n *ast.DeleteStatement) error {
	if n.LimitExpr != nil {
		s.Window = &ast.SelectStatement{Columns: []*ast.ResultColumn{{Expr: &ast.Ident{Name: "_id"}}}, OrderingTerms: n.OrderingTerms, LimitExpr: n.LimitExpr, OffsetExpr: n.OffsetExpr, OffsetComma: n.OffsetComma}
	}
	if n.WithClause != nil || len(n.OrderingTerms) > 0 && n.LimitExpr == nil {
		return fmt.Errorf("unsupported DELETE clause")
	}
	if n.WhereExpr == nil {
		return fmt.Errorf("DELETE requires WHERE (use WHERE TRUE for all rows)")
	}

	s.Query = n.ReturningClause != nil
	return nil
}

func (s *Statement) planTable(source *ast.QualifiedTableName) error {
	s.Name = source.Name.Name
	if s.Name == "" {
		return fmt.Errorf("empty table name")
	}
	if source.Index != nil || source.NotIndexed.IsValid() {
		return fmt.Errorf("expected one table")
	}
	if source.Schema == nil {
		return nil
	}
	if !s.Query || !strings.EqualFold(source.Schema.Name, "information_schema") {
		return fmt.Errorf("expected one table")
	}
	if _, ok := s.Node.(*ast.SelectStatement); !ok {
		return fmt.Errorf("read-only catalog")
	}
	s.Catalog = true
	s.Name = strings.ToLower(s.Name)
	switch s.Name {
	case "tables", "columns", "functions":
		if s.Access.IDs != nil {
			return fmt.Errorf("unknown catalog column _id")
		}
		return nil
	default:
		return fmt.Errorf("unknown catalog table %q", s.Name)
	}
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
