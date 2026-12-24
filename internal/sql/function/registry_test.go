package function

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistry(t *testing.T) {
	var r Registry[func(int) int]
	r.Add("double", "integer", "integer", func(v int) int { return 2 * v })
	f := r.Lookup("DOUBLE")
	require.NotNil(t, f)
	assert.Equal(t, 6, (*f)(3))
	assert.Nil(t, r.Lookup("unknown"))
	assert.Equal(t, []Signature{{"double", "integer", "integer"}}, slices.Collect(r.All()))
	assert.Panics(t, func() { r.Add("double", "", "", nil) })
}
