package table

import (
	"fmt"
	"math"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/search"
	"github.com/kelindar/table/internal/simd"
	sql "github.com/rqlite/sql"
)

type predicate func(cell) bool

func (d definition) accepts(c cell) bool { return d.check == nil || d.check(c) }

// Only a standalone TEXT IN covers every possible value with a dictionary.
type condition struct {
	sql  string
	test predicate
	ids  map[string]int
}

var (
	identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)
	token      = regexp.MustCompile(`^(?:'(?:''|[^'])*'|"(?:""|[^"])*"|[a-zA-Z_][a-zA-Z_0-9]*|[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|<=|>=|!=|[(),=<>])`)
)

type checkParser struct {
	rest, column string
	kind         Type
	terms        int
}

func (p *checkParser) next() string {
	t := token.FindString(p.rest)
	p.rest = strings.TrimSpace(p.rest[len(t):])
	return t
}

func (p *checkParser) take(word string) bool {
	if len(p.rest) < len(word) || !strings.EqualFold(p.rest[:len(word)], word) {
		return false
	}
	// Only keywords need a boundary. OR must not match ORDER.
	rest := p.rest[len(word):]
	if len(word) > 1 && len(rest) > 0 && syntax.IsWordChar(rune(rest[0])) {
		return false
	}
	p.rest = strings.TrimSpace(rest)
	return true
}

func parseColumn(id, decl string) (string, definition) {
	decl = strings.TrimSpace(decl)
	if scalar, ok := scalarTypes[decl]; ok {
		return decl, definition{kind: scalar.kind}
	}
	if name, d := parseType(decl); name != "" {
		return name, d
	}
	p := checkParser{rest: decl, column: id}
	name, d := parseType(p.next())
	if name == "" || p.rest == "" || !utf8.ValidString(decl) {
		return "", definition{}
	}
	if !identifier.MatchString(id) {
		p.column = `"` + strings.ReplaceAll(id, `"`, `""`) + `"`
	}
	p.kind = d.kind
	var c condition
	if p.take("CHECK") {
		source := p.rest
		if !p.take("(") {
			return "", definition{}
		}
		c = p.expression(0, 0)
		if c.test == nil || !p.take(")") || p.rest != "" {
			return compiledCheck(id, name, d, source)
		}
	} else if c = p.comparison(d.kind, p.column); c.test == nil || p.rest != "" {
		return "", definition{}
	}
	if c.ids != nil {
		d.kind, d.ids, d.labels = dictionaryText, c.ids, make([]string, len(c.ids))
		for label, i := range d.ids {
			d.labels[i] = label
		}
	} else {
		d.check = c.test
	}
	return name + " CHECK (" + c.sql + ")", d
}

// AND binds more tightly than OR. BETWEEN consumes its own AND.
func (p *checkParser) expression(prec, depth int) condition {
	if depth > 64 {
		return condition{}
	}
	var left condition
	if p.take("(") {
		left = p.expression(0, depth+1)
		if !p.take(")") {
			return condition{}
		}
		left.sql = "(" + left.sql + ")"
	} else {
		left = p.term()
	}
	for left.test != nil && prec < 2 && p.take("AND") {
		left = combine(left, p.expression(2, depth), true)
	}
	for left.test != nil && prec == 0 && p.take("OR") {
		left = combine(left, p.expression(1, depth), false)
	}
	return left
}

func combine(a, b condition, and bool) condition {
	if b.test == nil {
		return condition{}
	}
	left, right := a.test, b.test
	if and {
		return condition{sql: a.sql + " AND " + b.sql, test: func(c cell) bool { return left(c) && right(c) }}
	}
	return condition{sql: a.sql + " OR " + b.sql, test: func(c cell) bool { return left(c) || right(c) }}
}

func (p *checkParser) term() condition {
	// Bound the depth of the compiled predicate chain.
	p.terms++
	if p.terms > 256 {
		return condition{}
	}
	first := p.next()
	length := strings.EqualFold(first, "length") && p.take("(")
	if length {
		first = p.next()
	}
	if first != p.column && first != `"`+p.column+`"` {
		return condition{}
	}
	if !length {
		return p.comparison(p.kind, p.column)
	}
	if !p.take(")") || (p.kind != TypeText && p.kind != TypeBlob) {
		return condition{}
	}
	result := p.comparison(TypeInteger, "length("+p.column+")")
	if test := result.test; test != nil {
		result.test = func(c cell) bool {
			n := len(c.Text)
			if c.Type == TypeText {
				n = simd.RuneCount(c.Text)
			}
			return test(cell{Type: TypeInteger, Integer: int64(n)})
		}
	}
	return result
}

var comparisons = map[string]sql.Token{
	"=": sql.EQ, "!=": sql.NE, "<": sql.LT, "<=": sql.LE, ">": sql.GT, ">=": sql.GE,
}

func (p *checkParser) comparison(kind Type, lhs string) condition {
	switch kind {
	case TypeText:
		return compareColumn(p, kind, lhs, func(c cell) string { return c.Text })
	case TypeReal:
		return compareColumn(p, kind, lhs, func(c cell) float64 { return c.Number })
	case TypeInteger, TypeBoolean, TypeDateTime:
		return compareColumn(p, kind, lhs, func(c cell) int64 { return c.Integer })
	case TypeJSON, TypeBlob, TypeVector8, TypeVector16, TypeVector32, dictionaryText, legacyVector:
		return condition{}
	}
	return condition{}
}

func compareColumn[T int64 | float64 | string](p *checkParser, kind Type, lhs string, key func(cell) T) condition {
	op := strings.ToUpper(p.next())
	prefix := lhs + " " + op + " "
	if op == "IN" {
		return parseSet(p, kind, prefix, key)
	}
	s := p.next()
	v, ok := literal(kind, s)
	if !ok {
		return condition{}
	}
	result := condition{sql: prefix + s}
	target := key(v)
	switch op {
	case "LIKE":
		if kind != TypeText {
			return condition{}
		}
		match, err := search.Like(v.Text)
		if err != nil {
			return condition{}
		}
		result.test = func(c cell) bool { return match(c.Text) }
	case "BETWEEN":
		if !p.take("AND") {
			return condition{}
		}
		end := p.next()
		hi, ok := literal(kind, end)
		if !ok {
			return condition{}
		}
		result.sql += " AND " + end
		upper := key(hi)
		result.test = func(c cell) bool { x := key(c); return x >= target && x <= upper }
	default:
		if cmp, ok := comparisons[op]; ok {
			result.test = func(c cell) bool { return expr.Compare(cmp, key(c), target) }
		}
	}
	return result
}

// A standalone text IN reuses the lookup table as a dictionary.
// Assign codes in declaration order so stored values remain stable.
func parseSet[T comparable](p *checkParser, kind Type, prefix string, key func(cell) T) condition {
	if !p.take("(") {
		return condition{}
	}
	set := make(map[T]int)
	var literals []string
	for {
		s := p.next()
		v, ok := literal(kind, s)
		k := key(v)
		if _, duplicate := set[k]; !ok || duplicate {
			return condition{}
		}
		set[k] = len(set)
		literals = append(literals, s)
		if !p.take(",") {
			break
		}
	}
	if !p.take(")") {
		return condition{}
	}
	c := condition{sql: prefix + "(" + strings.Join(literals, ",") + ")"}
	c.test = func(c cell) bool {
		_, ok := set[key(c)]
		return ok
	}
	if ids, ok := any(set).(map[string]int); ok {
		c.ids = ids
	}
	return c
}

func literal(kind Type, s string) (cell, bool) {
	c := cell{Type: kind}
	switch kind {
	case TypeText, TypeDateTime:
		if len(s) < 2 || s[0] != '\'' {
			return cell{}, false
		}
		text := strings.ReplaceAll(s[1:len(s)-1], "''", "'")
		if kind == TypeDateTime {
			date, err := time.Parse(time.RFC3339Nano, text)
			if err != nil {
				return cell{}, false
			}
			return dateCell(date)
		}
		c.Text = text
		return c, true
	case TypeInteger:
		n, err := strconv.ParseInt(s, 10, 64)
		c.Integer = n
		return c, err == nil
	case TypeReal:
		n, err := strconv.ParseFloat(s, 64)
		c.Number = n
		return c, err == nil && !math.IsNaN(n) && !math.IsInf(n, 0)
	case TypeBoolean:
		if strings.EqualFold(s, "true") {
			c.Integer = 1
			return c, true
		}
		return c, strings.EqualFold(s, "false")
	}
	return cell{}, false
}

// compiledCheck extends the native predicate fast paths without changing
// their canonical declarations, schema hashes, or compact TEXT IN encoding.
func compiledCheck(id, name string, d definition, source string) (string, definition) {
	kind := scalarTypes[name].checkKind
	if kind == "" || !validCheck(source) {
		return "", definition{}
	}
	tree, err := sql.ParseExprString(source)
	outer, ok := tree.(*sql.ParenExpr)
	if err != nil || !ok {
		return "", definition{}
	}
	// A direct IN list must have passed native validation, including the
	// duplicate-label check. Do not downgrade malformed dictionaries.
	if bin, ok := outer.X.(*sql.BinaryExpr); ok && bin.Op == sql.IN {
		if _, direct := bin.X.(*sql.Ident); direct {
			return "", definition{}
		}
	}
	referenced := false
	program, err := expr.Compile(outer.X, func(x sql.Expr) (expr.Input, error) {
		field, ok := x.(*sql.Ident)
		if !ok || field.Name != id {
			return expr.Input{}, fmt.Errorf("CHECK may reference only %q", id)
		}
		referenced = true
		return expr.Input{Kind: kind, Env: true}, nil
	})
	if err != nil || !referenced || program.Kind != "boolean" {
		return "", definition{}
	}
	// Definitions are shared by writers and replay. Each evaluation needs
	// independent scratch space for the shared expression.
	runners := sync.Pool{New: func() any { return program.Runner() }}
	d.check = func(c cell) bool {
		run := runners.Get().(func(any) (any, error))
		v, err := run(dynamicValue(c))
		runners.Put(run)
		return err == nil && v == true
	}
	return name + " CHECK " + source, d
}

// ParseExprString accepts a prefix. Require one balanced parenthesized
// expression and bound nesting before passing it to the parser.
func validCheck(source string) bool {
	scanner := sql.NewScanner(strings.NewReader(source))
	var prev sql.Token
	depth, terms := 0, 1
	for {
		_, tok, _ := scanner.Scan()
		switch tok {
		case sql.EOF:
			return depth == 0 && prev == sql.RP
		case sql.ILLEGAL, sql.SEMI, sql.COMMENT, sql.BIND:
			return false
		}
		if prev != 0 && depth == 0 {
			return false
		}
		switch tok {
		case sql.LP:
			depth++
			if depth > 65 {
				return false
			}
		case sql.RP:
			if prev == sql.COMMA || depth == 0 {
				return false
			}
			depth--
		case sql.AND, sql.OR:
			terms++
			if terms > 256 {
				return false
			}
		}
		prev = tok
	}
}
