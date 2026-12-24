package sql

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnalyzeWrites(t *testing.T) {
	for _, q := range []string{"DELETE FROM items WHERE TRUE", "UPDATE items SET n=0 WHERE TRUE", "INSERT INTO items(n) VALUES(1)"} {
		_, err := Parse("EXPLAIN ANALYZE " + q)
		require.ErrorContains(t, err, "requires SELECT")
	}
	_, err := Parse("SHOW TABLE")
	assert.Error(t, err)
}
