// Package search implements text matching.
package search

import (
	"regexp"
	"strings"
	"unicode/utf8"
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
	return Regexp("(?s)^" + quoted + "$")
}

// Pattern compiles LIKE with an optional escape character and case folding.
func Pattern(pattern, escape string, fold bool) (func(string) bool, error) {
	if !fold && (escape == "" || !strings.Contains(pattern, escape) && utf8.ValidString(pattern)) {
		return Like(pattern)
	}
	return compile(pattern, escape, fold, '%', '_')
}

// Glob matches an entire string with SQLite wildcards and character ranges.
func Glob(pattern string) (func(string) bool, error) {
	if !strings.Contains(pattern, "[") {
		return wildcard(pattern, "*", "?")
	}
	return compile(pattern, "", false, '*', '?')
}

// LIKE supports escaped literals. Only GLOB recognizes character classes.
func compile(pattern, escape string, fold bool, many, one rune) (func(string) bool, error) {
	var b strings.Builder
	b.Grow(len(pattern) + 10)
	b.WriteString("(?s)^")
	if fold {
		b.WriteString("(?i)")
	}
	for len(pattern) > 0 {
		r, n := utf8.DecodeRuneInString(pattern)
		pattern = pattern[n:]
		switch {
		case escape != "" && string(r) == escape:
			if pattern == "" {
				return func(string) bool { return false }, nil
			}
			r, n = utf8.DecodeRuneInString(pattern)
			pattern = pattern[n:]
		case r == many:
			b.WriteString(".*")
			continue
		case r == one:
			b.WriteByte('.')
			continue
		case many == '*' && r == '[':
			var ok bool
			if pattern, ok = writeClass(&b, pattern); !ok {
				return func(string) bool { return false }, nil
			}
			continue
		}
		b.WriteString(regexp.QuoteMeta(string(r)))
	}
	b.WriteByte('$')
	return Regexp(b.String())
}

// A leading ^ negates the class. A ] immediately after it or the
// opening bracket is a literal member, not the closing delimiter.
func writeClass(b *strings.Builder, pattern string) (string, bool) {
	b.WriteByte('[')
	if strings.HasPrefix(pattern, "^") {
		b.WriteByte('^')
		pattern = pattern[1:]
	}
	if strings.HasPrefix(pattern, "]") {
		b.WriteString(`\]`)
		pattern = pattern[1:]
	}
	part, rest, ok := strings.Cut(pattern, "]")
	b.WriteString(regexp.QuoteMeta(part))
	b.WriteByte(']')
	return rest, ok
}

// Regexp compiles a regular expression for repeated matching.
func Regexp(pattern string) (func(string) bool, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	return re.MatchString, nil
}
