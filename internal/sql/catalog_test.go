package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogAccess(t *testing.T) {
	for _, q := range []string{"DELETE FROM information_schema.tables WHERE TRUE", "SELECT * FROM information_schema.users", "UPDATE information_schema.columns SET x=1 WHERE TRUE RETURNING *"} {
		_, err := Parse(q)
		require.Error(t, err, q)
	}
}
