package search

import (
	"slices"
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
