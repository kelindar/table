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
	stmt := mustParse(t, "SELECT 1 UNION ALL SELECT 2")
	// A later stage must preserve time already measured in earlier scans.
	m := &limit.Meter{Verbose: true, ScanTime: time.Hour}
	_, err := stmt.run(t.Context(), &Engine{}, nil, true, m)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, m.ScanTime, time.Hour)
}

func TestInspectScan(t *testing.T) {
	engine, _ := testEngine(t)
	for _, q := range []string{"CREATE TABLE readings(n INTEGER)", "INSERT INTO readings(n) VALUES(1),(2),(3)"} {
		mustRun(t, engine, q)
	}
	engine.Options.ReadOnly = true
	_, err := runSQL(t, engine, "DELETE FROM readings WHERE TRUE")
	require.ErrorContains(t, err, "read-only")
	status := mustRun(t, engine, "SHOW TABLE STATUS")
	require.Len(t, status.Values, 5)
	assert.Equal(t, "readings", status.Values[0])
	assert.Equal(t, int64(3), status.Values[1])
	const analyze = "EXPLAIN ANALYZE VERBOSE SELECT n FROM readings WHERE n>1"
	report := mustRun(t, engine, analyze)
	require.Len(t, report.Values, len(report.Columns))
	assert.Equal(t, []any{int64(3), int64(2), int64(2)}, report.Values[1:4])
	engine.Options.MaxScannedRows = 2
	_, err = runSQL(t, engine, analyze)
	assert.ErrorContains(t, err, "scan exceeds")
}

func TestAnalyzeIndex(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE readings(n INTEGER)")
	mustRun(t, e, "INSERT INTO readings(n) VALUES(1),(2),(3),(4)")
	const query = "EXPLAIN ANALYZE VERBOSE SELECT n FROM readings WHERE n>=2 ORDER BY n LIMIT 2"
	cold := mustRun(t, e, query)
	require.Contains(t, cold.Values[0], "TOP N")
	require.Equal(t, int64(4), cold.Values[1])
	e.Options = Options{MaxExpressionDepth: 8, MaxStatementBytes: 256, MaxAffectedRows: 1, MaxReturningRows: 1}
	warm := mustRun(t, e, query)
	assert.Equal(t, "SEARCH readings USING ORDERED INDEX (n)", warm.Values[0])
	assert.Equal(t, []any{int64(2), int64(2), int64(2)}, warm.Values[1:4])
	assert.Equal(t, int64(0), warm.Values[6])
	page := mustRun(t, e, "SELECT n FROM readings WHERE n>=2 ORDER BY n LIMIT 2")
	require.NotNil(t, page.Scanner)
	require.Equal(t, []any{int64(2), int64(3)}, pageValues(t, page))
	e.Options.MaxScannedRows = 1
	_, err := runSQL(t, e, query)
	require.ErrorContains(t, err, "scan exceeds")
}
