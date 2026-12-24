package expr

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRegistry(t *testing.T) {
	for s := range ScalarFunctions() {
		f := scalars.Lookup(strings.ToUpper(s.Name))
		require.NotNil(t, f, s.Name)
		require.NotEmpty(t, s.Returns, s.Name)

		handlers := 0
		for _, ok := range []bool{f.eval != nil, f.bind != nil, f.special != nil, f.vector} {
			if ok {
				handlers++
			}
		}
		require.Equal(t, 1, handlers, s.Name)
		require.True(t, f.max == -1 || f.max >= f.min, s.Name)
	}
}
