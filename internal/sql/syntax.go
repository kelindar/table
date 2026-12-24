package sql

import (
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	ast "github.com/rqlite/sql"
)

// Only scan extensions outside the SQLite grammar. Offsets count runes.
// Preserve string literals, quoted identifiers and comments verbatim.
func (s *Statement) extensions(text string) (string, error) {
	if !strings.ContainsAny(text, ":@$") && !containsFold(text, "ilike") && !containsFold(text, "update") {
		return text, nil
	}
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	var buf strings.Builder
	var src []rune
	start, tail, end, depth := 0, -1, -1, 0
	var prior ast.Token
	var at int
	update, named := false, false
	for p.next(); p.kind != ast.EOF && p.kind != ast.ILLEGAL; p.next() {
		pos := p.pos.Offset
		switch p.kind {
		case ast.LP:
			depth++
		case ast.RP:
			depth--
		case ast.UPDATE:
			update = true
		case ast.ORDER, ast.LIMIT:
			if update && depth == 0 && tail < 0 {
				tail = pos
			}
		case ast.RETURNING:
			if tail >= 0 {
				end = pos
			}
		case ast.BIND:
			if p.lit == "?" {
				s.names = append(s.names, "")
			} else if p.lit[0] != '?' {
				named = true
				s.names = append(s.names, p.lit[1:])
				if src == nil {
					src = []rune(text)
				}
				buf.WriteString(string(src[start:pos]))
				buf.WriteByte('?')
				start = pos + utf8.RuneCountInString(p.lit)
			}
		case ast.IDENT:
			if strings.EqualFold(p.lit, "ilike") {
				if src == nil {
					src = []rune(text)
				}
				if prior == ast.NOT {
					pos = at
				}
				buf.WriteString(string(src[start:pos]))
				buf.WriteString(" COLLATE NOCASE ")
				if prior == ast.NOT {
					buf.WriteString("NOT ")
				}
				buf.WriteString("LIKE ")
				start = p.pos.Offset + 5
			}
		}
		prior, at = p.kind, pos
	}
	if !named {
		s.names = nil
	}
	if src != nil {
		buf.WriteString(string(src[start:]))
		text = buf.String()
		if tail >= 0 {
			// Recompute clause offsets after replacing named parameters.
			names := s.names
			s.names = nil
			text, err := s.extensions(text)
			s.names = names
			return text, err
		}
	}
	if tail >= 0 {
		src = []rune(text)
		if end < 0 {
			end = len(src)
		}
		list, err := ast.NewParser(strings.NewReader("SELECT _id " + string(src[tail:end]))).ParseStatements()
		if err != nil {
			return "", err
		}
		if len(list) != 1 {
			return "", fmt.Errorf("expected a single UPDATE")
		}
		s.window = list[0].(*ast.SelectStatement)
		if s.window.LimitExpr == nil || s.window.Compound != nil {
			return "", fmt.Errorf("UPDATE ORDER BY requires LIMIT")
		}
		text = string(src[:tail]) + " " + string(src[end:])
	}
	return text, nil
}

func (s *Statement) arguments(args []driver.NamedValue) ([]driver.NamedValue, error) {
	if len(s.names) == 0 {
		for _, a := range args {
			if a.Name != "" {
				return nil, fmt.Errorf("unexpected named argument %q", a.Name)
			}
		}
		return args, nil
	}
	named := make(map[string]driver.NamedValue)
	var positional []driver.NamedValue
	for _, arg := range args {
		if arg.Name == "" {
			positional = append(positional, arg)
			continue
		}
		if _, ok := named[arg.Name]; ok {
			return nil, fmt.Errorf("duplicate argument %q", arg.Name)
		}
		named[arg.Name] = arg
	}
	ordered := make([]driver.NamedValue, len(s.names))
	for i, name := range s.names {
		if name == "" {
			if len(positional) == 0 {
				return nil, fmt.Errorf("missing positional argument")
			}
			ordered[i], positional = positional[0], positional[1:]
			continue
		}
		arg, ok := named[name]
		if !ok {
			return nil, fmt.Errorf("missing argument %q", name)
		}
		ordered[i] = arg
		arg.Name = ""
		named[name] = arg
	}
	if len(positional) > 0 {
		return nil, fmt.Errorf("too many arguments")
	}
	for _, arg := range named {
		if arg.Name != "" {
			return nil, fmt.Errorf("unused argument %q", arg.Name)
		}
	}
	return ordered, nil
}

func position(x ast.Expr, width int) (int, error) {
	if unary, ok := x.(*ast.UnaryExpr); ok {
		if _, literal := unary.X.(*ast.NumberLit); literal {
			switch unary.Op {
			case ast.PLUS:
				x = unary.X
			case ast.MINUS:
				return -1, fmt.Errorf("negative column position")
			}
		}
	}
	n, ok := x.(*ast.NumberLit)
	if !ok || strings.ContainsAny(n.Value, ".eE") {
		return -1, nil
	}
	v, err := strconv.Atoi(n.Value)
	if err != nil || v < 1 || v > width {
		return -1, fmt.Errorf("column position %s outside 1..%d", n.Value, width)
	}
	return v - 1, nil
}

func sortExpr(x ast.Expr) (ast.Expr, bool, error) {
	if c, ok := x.(*ast.CollateExpr); ok {
		switch strings.ToLower(c.Collation.Name.Name) {
		case "nocase":
			return c.X, true, nil
		case "binary":
			return c.X, false, nil
		default:
			return nil, false, fmt.Errorf("unsupported collation %q", c.Collation.Name.Name)
		}
	}
	return x, false, nil
}

func containsFold(text, word string) bool {
	for len(text) >= len(word) {
		if strings.EqualFold(text[:len(word)], word) {
			return true
		}
		text = text[1:]
	}
	return false
}

// NumInput counts distinct named arguments and positional slots. EXPLAIN
// describes parameterized statements without requiring actual bindings.
func (s *Statement) NumInput(query string) int {
	if s.explain {
		return -1
	}
	if s.node == nil {
		return 0
	}
	count := 0
	if len(s.names) > 0 {
		seen := map[string]bool{}
		for _, name := range s.names {
			if name == "" || !seen[name] {
				count++
				seen[name] = true
			}
		}
		return count
	}
	p := tokens{scanner: ast.NewScanner(strings.NewReader(query))}
	for p.next(); p.kind != ast.EOF && p.kind != ast.ILLEGAL; p.next() {
		if p.kind == ast.BIND {
			count++
		}
	}
	return count
}

// Keep aggregate order terms in an OVER node so rqlite handles
// expression syntax, collation, direction and NULL placement itself.
func extendedCalls(text string) string {
	var buf strings.Builder
	src := []rune(text)
	start, depth, ordered := 0, 0, 0
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	for p.next(); p.kind != ast.EOF && p.kind != ast.ILLEGAL; p.next() {
		pos := p.pos.Offset
		switch p.kind {
		case ast.LP:
			depth++
		case ast.ORDER:
			if depth > 0 && ordered == 0 {
				buf.WriteString(string(src[start:pos]))
				buf.WriteString(", __table_order() OVER (")
				start, ordered = pos, depth
			}
		case ast.RP:
			if depth == ordered && ordered > 0 {
				buf.WriteString(string(src[start:pos]))
				buf.WriteByte(')')
				start, ordered = pos, 0
			}
			depth--
		}
	}
	if buf.Len() == 0 {
		return text
	}
	buf.WriteString(string(src[start:]))
	return buf.String()
}
