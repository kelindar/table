package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWriteGuard(t *testing.T) {
	for _, q := range []string{"UPDATE t SET x=1", "DELETE FROM t"} {
		_, err := Parse(q)
		require.ErrorContains(t, err, "requires WHERE")
		_, err = Parse(q + " WHERE TRUE")
		require.NoError(t, err)
	}
}
