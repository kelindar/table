// Package search implements text matching and nearest-first result ordering.
package search

import (
	"iter"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/heap"
)

// Text compiles a case-sensitive substring or a whole-string wildcard pattern.
// Only * and ? have special meaning, including across line breaks.
func Text(pattern string) (func(string) bool, error) {
	if !strings.ContainsAny(pattern, "*?") {
		return func(s string) bool { return strings.Contains(s, pattern) }, nil
	}
	return wildcard(pattern, "*", "?")
}

// Like compiles a whole-string SQL LIKE pattern. Percent matches any
// number of runes and underscore matches exactly one, including newlines.
func Like(pattern string) (func(string) bool, error) {
	return wildcard(pattern, "%", "_")
}

func wildcard(pattern, many, one string) (func(string) bool, error) {
	// The regexp engine also matches invalid UTF-8 bytes as RuneError.
	if !strings.Contains(pattern, one) && !strings.ContainsRune(pattern, utf8.RuneError) {
		switch strings.Count(pattern, many) {
		case 0:
			return func(s string) bool { return s == pattern }, nil
		case 1:
			left, right, _ := strings.Cut(pattern, many)
			if left == "" {
				return func(s string) bool { return strings.HasSuffix(s, right) }, nil
			}
			if right == "" {
				return func(s string) bool { return strings.HasPrefix(s, left) }, nil
			}
			return func(s string) bool {
				return len(s) >= len(left)+len(right) && strings.HasPrefix(s, left) && strings.HasSuffix(s, right)
			}, nil
		case 2:
			if strings.HasPrefix(pattern, many) && strings.HasSuffix(pattern, many) {
				needle := pattern[len(many) : len(pattern)-len(many)]
				return func(s string) bool { return strings.Contains(s, needle) }, nil
			}
		}
	}
	quoted := regexp.QuoteMeta(pattern)
	quoted = strings.ReplaceAll(quoted, regexp.QuoteMeta(many), ".*")
	quoted = strings.ReplaceAll(quoted, regexp.QuoteMeta(one), ".")
	return matcher("(?s)^" + quoted + "$")
}

// Hit keeps the immutable block reference or delta payload, never the decoded vector.
type Hit struct {
	Base     *column.Ref
	ID       string
	Payload  []byte
	Distance float64
}

// Nearest consumes hits in place. Heap construction is linear, and each
// requested result costs log(n). An early break leaves the rest unordered.
func Nearest(hits []Hit) iter.Seq[Hit] {
	return heap.Ordered(hits, func(i, j int) bool {
		if hits[i].Distance == hits[j].Distance {
			return hits[i].ID < hits[j].ID
		}
		return hits[i].Distance < hits[j].Distance
	})
}

// Pattern compiles LIKE with an optional escape character and case folding.
func Pattern(pattern, escape string, fold bool) (func(string) bool, error) {
	if !fold && escape == "" {
		return Like(pattern)
	}
	var b strings.Builder
	b.WriteString("(?s)^")
	if fold {
		b.WriteString("(?i)")
	}
	escaped := false
	for _, r := range pattern {
		switch {
		case escaped:
			b.WriteString(regexp.QuoteMeta(string(r)))
			escaped = false
		case string(r) == escape:
			escaped = true
		case r == '%':
			b.WriteString(".*")
		case r == '_':
			b.WriteByte('.')
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	if escaped {
		return func(string) bool { return false }, nil
	}
	b.WriteByte('$')
	return matcher(b.String())
}

// Glob matches an entire string with SQLite wildcards and character ranges.
func Glob(pattern string) (func(string) bool, error) {
	if !strings.Contains(pattern, "[") {
		return wildcard(pattern, "*", "?")
	}
	var buf strings.Builder
	buf.WriteString("(?s)^")
	for len(pattern) > 0 {
		r, n := utf8.DecodeRuneInString(pattern)
		pattern = pattern[n:]
		switch r {
		case '*':
			buf.WriteString(".*")
		case '?':
			buf.WriteByte('.')
		case '[':
			buf.WriteByte('[')
			if strings.HasPrefix(pattern, "^") {
				buf.WriteByte('^')
				pattern = pattern[1:]
			}
			if strings.HasPrefix(pattern, "]") {
				buf.WriteString(`\]`)
				pattern = pattern[1:]
			}
			part, rest, ok := strings.Cut(pattern, "]")
			if !ok {
				return func(string) bool { return false }, nil
			}
			buf.WriteString(regexp.QuoteMeta(part))
			buf.WriteByte(']')
			pattern = rest
		default:
			buf.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	buf.WriteByte('$')
	return matcher(buf.String())
}

func matcher(pattern string) (func(string) bool, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	return re.MatchString, nil
}
