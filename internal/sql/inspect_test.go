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

func TestInspectScan(t *testing.T) {
	engine, _ := testEngine(t)
	for _, q := range []string{"CREATE TABLE readings(n INTEGER)", "INSERT INTO readings(n) VALUES(1),(2),(3)"} {
		_, err := runSQL(t, engine, q)
		require.NoError(t, err)
	}
	engine.Options.ReadOnly = true
	_, err := runSQL(t, engine, "DELETE FROM readings WHERE TRUE")
	require.ErrorContains(t, err, "read-only")
	status, err := runSQL(t, engine, "SHOW TABLE STATUS")
	require.NoError(t, err)
	require.Len(t, status.Values, 5)
	assert.Equal(t, "readings", status.Values[0])
	assert.Equal(t, int64(3), status.Values[1])
	const analyze = "EXPLAIN ANALYZE VERBOSE SELECT n FROM readings WHERE n>1"
	report, err := runSQL(t, engine, analyze)
	require.NoError(t, err)
	require.Len(t, report.Values, len(report.Columns))
	assert.Equal(t, []any{int64(3), int64(2), int64(2)}, report.Values[1:4])
	engine.Options.MaxScannedRows = 2
	_, err = runSQL(t, engine, analyze)
	assert.ErrorContains(t, err, "scan exceeds")
}
