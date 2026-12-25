package aggregate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRegistry(t *testing.T) {
	_, ok := Nullable("not_a_reducer")
	require.False(t, ok)
	for s := range Functions() {
		f := reducers.Lookup(strings.ToUpper(s.Name))
		require.NotNil(t, f, s.Name)
		require.NotEmpty(t, s.Returns, s.Name)

		require.Equal(t, f.op, Name(s.Name))
		require.True(t, f.input == pairInput || f.finish != nil || f.step != nil, s.Name)
	}
}
