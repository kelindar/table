package plan

import (
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/aggregate"
	ast "github.com/rqlite/sql"
)

// The SQL scanner reports rune offsets. Each replacement consumes its
// prefix, so only the unprocessed suffix needs offset conversion.
type rewrite struct {
	text  string
	buf   strings.Builder
	start int
}

func (r *rewrite) replace(from, to int, with string) {
	if r.buf.Len() == 0 {
		// Reserve space for a closing parenthesis and separator on expansion.
		size := len(r.text)
		if extra := len(with) - (to - from); extra > 0 {
			size += extra + 2
		}
		r.buf.Grow(size)
	}
	r.buf.WriteString(r.take(from))
	r.buf.WriteString(with)
	r.take(to)
}

func (r *rewrite) take(pos int) string {
	n := expr.PrefixBytes(r.text, int64(pos-r.start))
	prefix := r.text[:n]
	r.text, r.start = r.text[n:], pos
	return prefix
}

// cut finishes a clause and starts the next at the same token.
func (r *rewrite) cut(pos int) string {
	r.replace(pos, pos, "")
	clause := r.buf.String()
	r.buf.Reset()
	return clause
}

func (r *rewrite) result() string {
	if r.buf.Len() == 0 {
		return r.text
	}
	r.buf.WriteString(r.text)
	return r.buf.String()
}

func (s *Statement) extensions(text string) (string, error) {
	if !strings.ContainsAny(text, ":@$") && !containsFold(text, "ilike") && !containsFold(text, "update") {
		// Without quoted tokens or comments, every question mark is a bind.
		if !strings.Contains(text, "?") || !strings.ContainsAny(text, "'\"[`/-") {
			s.inputs = strings.Count(text, "?")
			return text, nil
		}
	}
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	out := rewrite{text: text}
	var prefix, window string
	var prior ast.Token
	var at, depth int
	update := false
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
			if update && depth == 0 && prefix == "" {
				prefix = out.cut(pos)
			}
		case ast.RETURNING:
			if prefix != "" && depth == 0 && window == "" {
				window = out.cut(pos)
			}
		case ast.BIND:
			if p.lit[0] == '?' {
				s.inputs++
				if s.names != nil {
					s.names = append(s.names, "")
				}
				break
			}
			if s.names == nil {
				s.names = make([]string, s.inputs)
				s.first = make(map[string]int)
			}
			name := p.lit[1:]
			if _, exists := s.first[name]; !exists {
				s.inputs++
				s.first[name] = len(s.names)
			}
			s.names = append(s.names, name)
			out.replace(pos, pos+utf8.RuneCountInString(p.lit), "?")
		case ast.IDENT:
			if strings.EqualFold(p.lit, "ilike") {
				if prior == ast.NOT {
					out.replace(at, pos+5, " COLLATE NOCASE NOT LIKE ")
				} else {
					out.replace(pos, pos+5, " COLLATE NOCASE LIKE ")
				}
			}
		}
		prior, at = p.kind, pos
	}
	text = out.result()
	if prefix == "" {
		return text, nil
	}
	if window == "" {
		window, text = text, ""
	}
	list, err := ast.NewParser(strings.NewReader("SELECT _id " + window)).ParseStatements()
	if err != nil {
		return "", err
	}
	if len(list) != 1 {
		return "", fmt.Errorf("expected a single UPDATE")
	}
	order, ok := list[0].(*ast.SelectStatement)
	if !ok || order.LimitExpr == nil || order.Compound != nil {
		return "", fmt.Errorf("UPDATE ORDER BY requires LIMIT")
	}
	s.Window = order
	return prefix + " " + text, nil
}

// Arguments validates bindings before opening a table or evaluating any
// expressions. Named arguments can supply several placeholders.
func (s *Statement) Arguments(args []driver.NamedValue) ([]driver.NamedValue, error) {
	if s.names != nil {
		// Unique placeholders already in SQL order can borrow the input slice.
		if len(args) == s.inputs && slices.EqualFunc(args, s.names, func(a driver.NamedValue, name string) bool {
			return a.Name == name
		}) {
			return args, nil
		}
		return s.bindNamed(args)
	}
	for _, a := range args {
		if a.Name != "" {
			return nil, fmt.Errorf("unexpected named argument %q", a.Name)
		}
	}
	switch {
	case len(args) > s.inputs:
		return nil, fmt.Errorf("too many SQL arguments")
	case len(args) < s.inputs:
		return nil, fmt.Errorf("expected %d parameters", s.inputs)
	}
	return args, nil
}

func (s *Statement) bindNamed(args []driver.NamedValue) ([]driver.NamedValue, error) {
	// Bind each input once, then populate repeated placeholders. Only the
	// result belongs to this execution. The statement's index is read-only.
	ordered := make([]driver.NamedValue, len(s.names))
	next := 0
	for _, arg := range args {
		i, ok := s.first[arg.Name]
		switch {
		case arg.Name == "":
			offset := slices.Index(s.names[next:], "")
			if offset < 0 {
				return nil, fmt.Errorf("too many arguments")
			}
			i = next + offset
			next = i + 1
		case !ok:
			return nil, fmt.Errorf("unused argument %q", arg.Name)
		case ordered[i].Name != "":
			return nil, fmt.Errorf("duplicate argument %q", arg.Name)
		}
		ordered[i] = arg
	}
	for i, name := range s.names {
		switch {
		case name == "" && i >= next:
			return nil, fmt.Errorf("missing positional argument")
		case name != "" && ordered[i].Name == "":
			ordered[i] = ordered[s.first[name]]
			if ordered[i].Name == "" {
				return nil, fmt.Errorf("missing argument %q", name)
			}
		}
	}
	return ordered, nil
}

// All keywords passed here are lowercase ASCII.
func containsFold(text, word string) bool {
	for len(text) >= len(word) {
		if text[0]|0x20 == word[0] && strings.EqualFold(text[:len(word)], word) {
			return true
		}
		text = text[1:]
	}
	return false
}

// NumInput counts distinct named arguments and positional slots. EXPLAIN
// describes parameterized statements without requiring actual bindings.
func (s *Statement) NumInput() int {
	if s.Explain {
		return -1
	}
	return s.inputs
}

// Try extended calls first so qualify can still be a column or alias.
func extendedSQL(text string) string {
	out := rewrite{text: text}
	stack := make([]callScope, 0, 8)
	start := -1
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	for {
		prev := p
		p.next()
		top := len(stack) == 0 && out.buf.Len() == 0
		switch {
		case top && start >= 0 && slices.Contains([]ast.Token{ast.ORDER, ast.LIMIT, ast.EOF, ast.SEMI}, p.kind):
			return p.rewriteQualify(text, start)
		case p.kind == ast.EOF || p.kind == ast.ILLEGAL:
			return out.result()
		case top && p.kind == ast.IDENT && strings.EqualFold(p.lit, "qualify"):
			start = p.pos.Offset
		default:
			stack = out.call(stack, &prev, &p)
		}
	}
}

// An ORDER BY belongs to the innermost parentheses. Leave windows and
// subqueries intact. Both extended forms need one extra closing parenthesis.
type callScope struct{ aggregate, close bool }

func (r *rewrite) call(stack []callScope, prev, p *tokens) []callScope {
	i := len(stack) - 1
	switch {
	case p.kind == ast.LP:
		c := callScope{aggregate: prev.kind != ast.OVER && aggregate.Name(prev.lit) != ""}
		if prev.kind == ast.IDENT && strings.EqualFold(prev.lit, "try_cast") {
			r.replace(prev.pos.Offset, prev.pos.Offset+8, "__try_cast(CAST")
			c.close = true
		}
		return append(stack, c)
	case p.kind == ast.ORDER && i >= 0 && stack[i].aggregate:
		r.replace(p.pos.Offset, p.pos.Offset, ", __table_order() OVER (")
		stack[i] = callScope{close: true}
	case p.kind == ast.RP && i >= 0:
		if stack[i].close {
			r.replace(p.pos.Offset, p.pos.Offset, ")")
		}
		return stack[:i]
	}
	return stack
}

// Preserve the window predicate as the first ordering expression for splitWindow.
func (p *tokens) rewriteQualify(text string, start int) string {
	out := rewrite{text: text}
	out.replace(start, start+7, " ORDER BY __qualify(")
	end := p.pos.Offset
	if p.kind == ast.ORDER {
		p.next()
		if !p.take("BY") {
			return text
		}
		out.replace(end, p.pos.Offset, "), ")
	} else {
		if p.kind == ast.EOF {
			end = utf8.RuneCountInString(text)
		}
		out.replace(end, end, ") ")
	}
	return out.result()
}
