package plan

import (
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/kelindar/table/internal/expr"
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
		r.buf.Grow(len(r.text))
	}
	n := expr.PrefixBytes(r.text, int64(from-r.start))
	r.buf.WriteString(r.text[:n])
	r.buf.WriteString(with)
	r.text = r.text[n:]
	r.text = r.text[expr.PrefixBytes(r.text, int64(to-from)):]
	r.start = to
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

// Arguments orders inputs by placeholder and validates the parameter count
// for staged queries, whose subqueries may consume values out of order.
func (s *Statement) Arguments(args []driver.NamedValue) ([]driver.NamedValue, error) {
	if len(s.names) == 0 {
		for _, a := range args {
			if a.Name != "" {
				return nil, fmt.Errorf("unexpected named argument %q", a.Name)
			}
		}
	} else {
		var err error
		args, err = s.bindNamed(args)
		if err != nil {
			return nil, err
		}
	}
	if s.Complex && len(s.Offsets) != len(args) {
		return nil, fmt.Errorf("expected %d parameters", len(s.Offsets))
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
		case name != "":
			ordered[i] = ordered[s.first[name]]
			if ordered[i].Name == "" {
				return nil, fmt.Errorf("missing argument %q", name)
			}
		}
	}
	return ordered, nil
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
func (s *Statement) NumInput() int {
	if s.Explain {
		return -1
	}
	return s.inputs
}

// Keep aggregate order terms in an OVER node so rqlite handles
// expression syntax, collation, direction and NULL placement itself.
func extendedCalls(text string) string {
	out := rewrite{text: text}
	depth, ordered := 0, 0
	var casts []int
	p := tokens{scanner: ast.NewScanner(strings.NewReader(text))}
	for p.next(); p.kind != ast.EOF && p.kind != ast.ILLEGAL; p.next() {
		pos := p.pos.Offset
		switch p.kind {
		case ast.IDENT:
			if strings.EqualFold(p.lit, "try_cast") {
				out.replace(pos, pos+8, "__try_cast(CAST")
				casts = append(casts, depth+1)
			}
		case ast.LP:
			depth++
		case ast.ORDER:
			if depth > 0 && ordered == 0 {
				out.replace(pos, pos, ", __table_order() OVER (")
				ordered = depth
			}
		case ast.RP:
			if n := len(casts); n > 0 && depth == casts[n-1] {
				out.replace(pos, pos, ")")
				casts = casts[:n-1]
			}
			if depth == ordered && ordered > 0 {
				out.replace(pos, pos, ")")
				ordered = 0
			}
			depth--
		}
	}
	return out.result()
}
