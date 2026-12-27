package codec

import (
	"fmt"
	"maps"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFields(t *testing.T) {
	for _, n := range []int{0, 1, smallLimit, smallLimit + 1, 64} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			fields := NewFields(n)
			expected := map[string]Stamp{}
			for i := range 2*smallLimit + 1 {
				name := fmt.Sprint(i)
				_, ok := fields.Get(name)
				require.False(t, ok)
				for j := range 2 {
					s := Stamp{Physical: int64(i), Logical: uint32(j), Actor: name}
					require.True(t, fields.Accepts(name, s))
					fields.Advance(name, s)
					require.False(t, fields.Accepts(name, s))
					fields.Advance(name, Stamp{})
					expected[name] = s
					require.Equal(t, len(expected), fields.Len())
					require.Equal(t, expected, maps.Collect(fields.All))
					got, found := fields.Get(name)
					require.True(t, found)
					require.Equal(t, s, got)
				}
				for range fields.All {
					break
				}
			}
		})
	}
}
