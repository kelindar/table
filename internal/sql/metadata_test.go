package sql

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCapabilities(t *testing.T) {
	for _, q := range []string{"SHOW CAPABILITIES", "SHOW FUNCTIONS FULL", "EXPLAIN VALIDATE SELECT 2+2", "EXPLAIN ANALYZE VERBOSE SELECT 1"} {
		s, err := Parse(q)
		require.NoError(t, err)
		out, err := s.Run(t.Context(), &Engine{}, nil, true)
		require.NoError(t, err)
		assert.NotEmpty(t, out.Values)
		assert.Zero(t, len(out.Values)%len(out.Columns))
	}
}
