package sql

import (
	"testing"
	"time"

	"github.com/kelindar/table/internal/sql/limit"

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

func TestStageTiming(t *testing.T) {
	stmt, err := Parse("SELECT 1 UNION ALL SELECT 2")
	require.NoError(t, err)
	// A later stage must preserve time already measured in earlier scans.
	m := &limit.Meter{Verbose: true, ScanTime: time.Hour}
	_, err = stmt.run(t.Context(), &Engine{}, nil, true, m)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, m.ScanTime, time.Hour)
}
