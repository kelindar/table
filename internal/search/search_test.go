package search

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestText(t *testing.T) {
	for _, tc := range []struct {
		query, input string
		want         bool
	}{
		{"", "", true}, {"tea", "green tea", true}, {"Tea", "tea", false}, {"a?c", "a界c", true},
		{"a?c", "abcde", false}, {"a*c", "a\nc", true}, {"*.txt", "xatxt", false}, {"*.[a]", "x.[a]", true},
		{"*tea*", "green tea!", true}, {"ab*bc", "abc", false}, {"a*b*c", "abbc", true}, {"*", "", true},
	} {
		match, err := Text(tc.query)
		require.NoError(t, err)
		assert.Equal(t, tc.want, match(tc.input), tc)
	}
}

func TestLike(t *testing.T) {
	for _, tc := range []struct {
		pattern, input string
		want           bool
	}{
		{"%", "", true}, {"", "a", false}, {"a", "ba", false}, {"a%", "ab", true}, {"%b", "ab", true},
		{"ab%bc", "abc", false}, {"ab%bc", "abbc", true}, {"%a.b%", "xa.by", true},
		{"%a.b%", "xabby", false}, {"%a%b%", "a\nb", true}, {"a_b", "a界b", true},
		{"_", "\n", true}, {"%%", "ab", true}, {"%�", "\xff", true}, {"*?", "*?", true},
	} {
		match, err := Like(tc.pattern)
		require.NoError(t, err)
		assert.Equal(t, tc.want, match(tc.input), tc)
	}
}

func BenchmarkText(b *testing.B) {
	s := "prefix" + strings.Repeat("a", 4096) + "suffix"
	for _, pattern := range []string{"prefix*", "*suffix", "*suffix*", "prefix*suffix", "prefix?*suffix"} {
		match, err := Text(pattern)
		require.NoError(b, err)
		b.Run(pattern, func(b *testing.B) {
			for b.Loop() {
				match(s)
			}
		})
	}
}

func TestPattern(t *testing.T) {
	for _, tc := range []struct {
		pattern, escape, input string
		fold, want             bool
	}{
		{"a_%", "", "a\n", false, true},
		{"a!_%", "!", "A_2", true, true},
		{"a!_%", "!", "ab", true, false},
		{"_!%", "!", "界%", false, true},
		{"abc!", "!", "abc", false, false},
		{"abc%", "!", "abc界", false, true},
		{"a%%", "%", "a%", false, true},
		{"界_界%", "界", "_%", false, true},
		{"[a]*?", "!", "a", false, false},
		{"a!!%", "!", "a!z", false, true},
		{"a\xff%", "!", "a�z", false, true},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			match, err := Pattern(tc.pattern, tc.escape, tc.fold)
			require.NoError(t, err)
			assert.Equal(t, tc.want, match(tc.input))
		})
	}
}

func TestGlob(t *testing.T) {
	for pattern, want := range map[string]bool{
		"a?*": true, "a[0-9]?": true, "a[^0-9]*": false, "a[3][]]": true, "a[3": false,
		"a3[^]]": false, "a[3][]": false, "a[3]_%": false,
	} {
		t.Run(pattern, func(t *testing.T) {
			match, err := Glob(pattern)
			require.NoError(t, err)
			assert.Equal(t, want, match("a3]"))
		})
	}
	_, err := Glob("[z-a]")
	assert.Error(t, err)
}
