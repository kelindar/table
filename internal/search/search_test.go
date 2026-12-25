package search

import (
	"slices"
	"strconv"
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

func TestNearest(t *testing.T) {
	hits := []Hit{{ID: "b", Distance: 1}, {ID: "z", Distance: 2}, {ID: "a", Distance: 1}, {ID: "f"}}
	assert.Equal(t, []Hit{{ID: "f"}, {ID: "a", Distance: 1}, {ID: "b", Distance: 1}, {ID: "z", Distance: 2}}, slices.Collect(Nearest(hits)))
	assert.Empty(t, slices.Collect(Nearest(nil)))
	for hit := range Nearest(hits) {
		assert.Equal(t, "f", hit.ID)
		break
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

func BenchmarkNearest(b *testing.B) {
	const count = 1024
	input := make([]Hit, count)
	for i := range input {
		input[i] = Hit{ID: strconv.Itoa(i), Distance: float64(i * 157 % count)}
	}
	for _, n := range []int{1, 10, count} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			hits := make([]Hit, count)
			b.ReportAllocs()
			for b.Loop() {
				copy(hits, input)
				for hit := range Nearest(hits) {
					if hit.Distance == float64(n-1) {
						break
					}
				}
			}
		})
	}
}
