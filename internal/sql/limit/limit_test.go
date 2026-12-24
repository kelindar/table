package limit

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLimits(t *testing.T) {
	m := Meter{Options: Options{MaxGroups: 2, MaxBufferedBytes: 16}}
	require.NoError(t, m.Group(1, 16))
	assert.Error(t, m.Group(3, 0))
	assert.Error(t, m.Reserve(1))
}
