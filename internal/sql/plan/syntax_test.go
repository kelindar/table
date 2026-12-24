package plan

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyntax(t *testing.T) {
	for _, q := range []string{"SELECT 'ilike :x'", "SELECT ':p' NOT ILIKE :pattern", "UPDATE items SET n=:v WHERE TRUE ORDER BY n LIMIT :max", "DELETE FROM items WHERE TRUE LIMIT 2"} {
		_, err := Parse(q)
		require.NoError(t, err, q)
	}
}

func TestParameterCount(t *testing.T) {
	for q, want := range map[string]int{
		"SELECT ':x', :x, :x, ?, @y /* ? */":     3,
		"SELECT ?,'??',?":                        2,
		"UPDATE items SET a=? WHERE n>? LIMIT ?": 3,
		"SELECT 1":                               0,
	} {
		stmt, err := Parse(q)
		require.NoError(t, err, q)
		require.Equal(t, want, stmt.NumInput(q), q)
	}
}
