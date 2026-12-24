package table

import (
	"cmp"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/kelindar/table/internal/expr"
	sql "github.com/rqlite/sql"
)

type predicate func(cell) bool

func (d definition) accepts(c cell) bool { return d.check == nil || d.check(c) }

// Only a standalone TEXT IN covers every possible value with a dictionary.
type condition struct {
	sql    string
	test   predicate
	labels []string
}

var (
	identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)
	token      = regexp.MustCompile(`^(?:'(?:''|[^'])*'|"(?:""|[^"])*"|[a-zA-Z_][a-zA-Z_0-9]*|[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|<=|>=|!=|[(),=<>])`)
)

type checkParser struct {
	rest, field, column string
	kind                Type
	terms               int
}

func (p *checkParser) next() string {
	t := token.FindString(p.rest)
	p.rest = strings.TrimSpace(p.rest[len(t):])
	return t
}

func (p *checkParser) take(word string) bool {
	before := p.rest
	if strings.EqualFold(p.next(), word) {
		return true
	}
	p.rest = before
	return false
}

func parseColumn(id, decl string) (string, definition) {
	if name, d := parseType(decl); name != "" {
		return name, d
	}
	p := checkParser{rest: decl, field: id, column: id}
	name, d := parseType(p.next())
	if name == "" || p.rest == "" || !utf8.ValidString(decl) {
		return "", definition{}
	}
	if !identifier.MatchString(id) {
		p.column = `"` + strings.ReplaceAll(id, `"`, `""`) + `"`
	}
	p.kind = d.kind
	var c condition
	var source string
	if p.take("CHECK") {
		source = p.rest
		if !p.take("(") {
			return "", definition{}
		}
		c = p.expression(0, 0)
		if c.test == nil || !p.take(")") || p.rest != "" {
			return compiledCheck(id, name, d, source)
		}
	} else {
		c = p.comparison(d.kind, p.column)
	}
	if c.test == nil || p.rest != "" {
		return "", definition{}
	}
	if c.labels != nil {
		d.kind, d.labels, d.ids = dictionaryText, c.labels, make(map[string]int, len(c.labels))
		for i, label := range c.labels {
			d.ids[label] = i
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
	for left.test != nil {
		switch {
		case prec < 2 && p.take("AND"):
			left = combine(left, p.expression(2, depth), true)
		case prec < 1 && p.take("OR"):
			left = combine(left, p.expression(1, depth), false)
		default:
			return left
		}
	}
	return condition{}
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
	if first != p.column && first != `"`+strings.ReplaceAll(p.field, `"`, `""`)+`"` {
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
				n = utf8.RuneCountInString(c.Text)
			}
			return test(cell{Type: TypeInteger, Integer: int64(n)})
		}
	}
	return result
}

func (p *checkParser) comparison(kind Type, lhs string) condition {
	op := strings.ToUpper(p.next())
	prefix := lhs + " " + op + " "
	if op == "IN" {
		if !p.take("(") {
			return condition{}
		}
		set := make(map[cell]bool)
		var literals, labels []string
		for {
			s := p.next()
			v, ok := literal(kind, s)
			if !ok || set[v] {
				return condition{}
			}
			set[v] = true
			literals = append(literals, s)
			if kind == TypeText {
				labels = append(labels, v.Text)
			}
			if !p.take(",") {
				break
			}
		}
		if !p.take(")") {
			return condition{}
		}
		return condition{sql: prefix + "(" + strings.Join(literals, ",") + ")", test: func(c cell) bool { return set[c] }, labels: labels}
	}
	s := p.next()
	v, ok := literal(kind, s)
	if !ok {
		return condition{}
	}
	result := condition{sql: prefix + s}
	switch op {
	case "LIKE":
		if kind != TypeText {
			return condition{}
		}
		pattern := strings.NewReplacer("%", ".*", "_", ".").Replace(regexp.QuoteMeta(v.Text))
		re, err := regexp.Compile("(?s)^" + pattern + "$")
		if err != nil {
			return condition{}
		}
		result.test = func(c cell) bool { return re.MatchString(c.Text) }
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
		result.test = func(c cell) bool { return compare(c, v) >= 0 && compare(c, hi) <= 0 }
	case "=":
		result.test = func(c cell) bool { return c == v }
	case "!=":
		result.test = func(c cell) bool { return c != v }
	case "<":
		result.test = func(c cell) bool { return compare(c, v) < 0 }
	case "<=":
		result.test = func(c cell) bool { return compare(c, v) <= 0 }
	case ">":
		result.test = func(c cell) bool { return compare(c, v) > 0 }
	case ">=":
		result.test = func(c cell) bool { return compare(c, v) >= 0 }
	}
	return result
}

func compare(a, b cell) int {
	switch a.Type {
	case TypeReal:
		return cmp.Compare(a.Number, b.Number)
	case TypeText:
		return strings.Compare(a.Text, b.Text)
	default:
		return cmp.Compare(a.Integer, b.Integer)
	}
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
			return cellFrom(date, definition{kind: kind})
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
	kind := map[Type]string{TypeInteger: "integer", TypeReal: "number", TypeBoolean: "boolean", TypeDateTime: "date", TypeText: "text", TypeBlob: "blob"}[d.kind]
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
	// independent VM scratch space, but the bytecode is immutable.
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
