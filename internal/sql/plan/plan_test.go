package plan

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupPlan(t *testing.T) {
	for q, want := range map[string]bool{
		"SELECT COUNT(*) FROM items":                   false,
		"SELECT DISTINCT price FROM items":             false,
		"SELECT SUM(price) FROM items":                 true,
		"SELECT coalesce(MAX(price),0) FROM items":     true,
		"SELECT price FROM items GROUP BY price":       true,
		"SELECT COUNT(*) FROM items HAVING COUNT(*)>0": true,
	} {
		s, err := Parse(q)
		require.NoError(t, err)
		assert.Equal(t, want, s.Grouped, q)
	}
}
