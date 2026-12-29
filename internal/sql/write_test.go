package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/kelindar/table"
	"github.com/stretchr/testify/require"
)

func TestWriteSubqueries(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE ledger(n INTEGER)")
	mustRun(t, e, "INSERT INTO ledger(n) VALUES(1),(2),(3)")
	_, err := runSQL(t, e, "DELETE FROM ledger WHERE n=(SELECT 1,2)")
	require.ErrorContains(t, err, "single column")
	e.Options.MaxScannedRows = 1
	_, err = runSQL(t, e, "DELETE FROM ledger WHERE n=(SELECT max(n) FROM ledger)")
	require.ErrorContains(t, err, "scan exceeds")
	e.Options.MaxScannedRows = 0
	stmt := mustPrepare(t, "DELETE FROM ledger WHERE n>? AND n=(SELECT max(n) FROM ledger WHERE n<=?) RETURNING n")
	for _, want := range []int64{3, 2} {
		out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: int64(0)}, {Value: int64(3)}}, true)
		require.NoError(t, err)
		require.Equal(t, []any{want}, out.Values)
	}
	out := mustRun(t, e, "UPDATE ledger SET n=4 WHERE n IN (SELECT n FROM ledger) RETURNING n")
	require.Equal(t, []any{int64(4)}, out.Values)
	stmt = mustPrepare(t, "UPDATE ledger SET n=? WHERE n=(SELECT max(l.n) FROM ledger AS l WHERE l.n<?) ORDER BY n LIMIT ? RETURNING n+? AS adjusted")
	out, err = stmt.Run(t.Context(), e, []driver.NamedValue{{Value: int64(6)}, {Value: int64(5)}, {Value: int64(1)}, {Value: int64(7)}}, true)
	require.NoError(t, err)
	require.Equal(t, []any{int64(13)}, out.Values)
	mustRun(t, e, "UPDATE ledger SET n=7 WHERE EXISTS (SELECT n FROM ledger WHERE n=6) LIMIT 1")
	require.Equal(t, []any{int64(7)}, mustRun(t, e, "SELECT max(n) FROM ledger").Values)
}

func TestWriteGuard(t *testing.T) {
	for _, q := range []string{"UPDATE t SET x=1", "DELETE FROM t"} {
		_, err := Parse(q)
		require.ErrorContains(t, err, "requires WHERE")
		mustParse(t, q+" WHERE TRUE")
	}
}

func TestAssignments(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE edits (a INTEGER,b INTEGER,doc JSON)")
	for _, q := range []string{
		"INSERT INTO edits(a,b) VALUES(1,2),(3)",
		"INSERT INTO edits(a,b) VALUES(1,2),(NULL,4)",
		"INSERT INTO edits(a,b) VALUES(1,2),(3,b)",
		"INSERT INTO edits(a,a) VALUES(1,2)",
		"INSERT INTO edits(b,b) SELECT 1,2",
		"UPDATE edits SET a=1,a=2 WHERE TRUE",
	} {
		_, err := runSQL(t, e, q)
		require.Error(t, err, q)
	}
	mustRun(t, e, "EXPLAIN VALIDATE INSERT INTO edits(a,b) VALUES(1,2) RETURNING *")
	count := mustRun(t, e, "SELECT count(*) FROM edits")
	require.Equal(t, []any{int64(0)}, count.Values)
	rows, err := runSQL(t, e, `INSERT INTO edits(a,b,doc) VALUES
 (1,2,'{"k":1}'), (2+1,4,json_object('k',3)), (5,3+3,'{"k":5}') RETURNING a,b`)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(2), int64(3), int64(4), int64(5), int64(6)}, rows.Values)
	mustRun(t, e, "UPDATE edits SET a=b,b=a WHERE TRUE")
	mustRun(t, e, "INSERT INTO edits(a,b,doc) SELECT a+6,b+6,'{}' FROM edits")
	result := mustRun(t, e, "SELECT a,b,json_extract(doc,'$.k') FROM edits ORDER BY a")
	require.Equal(t, []any{
		int64(2), int64(1), int64(1), int64(4), int64(3), int64(3), int64(6), int64(5), int64(5),
		int64(8), int64(7), nil, int64(10), int64(9), nil, int64(12), int64(11), nil,
	}, result.Values)
}

func TestOrderedChanges(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE jobs (priority INTEGER, done BOOLEAN)")
	mustRun(t, e, "INSERT INTO jobs(priority,done) VALUES (3,false),(1,false),(2,false),(4,true)")
	result := mustRun(t, e, "UPDATE jobs SET done=true WHERE done=false ORDER BY priority DESC LIMIT 2 OFFSET 1 RETURNING priority")
	require.Equal(t, []any{int64(2), int64(1)}, result.Values)
	for _, q := range []string{
		"DELETE FROM jobs WHERE done ORDER BY missing LIMIT 1",
		"UPDATE jobs SET priority=NULLIF(priority,3) WHERE done=false",
		"UPDATE jobs SET priority=priority+9223372036854775807 WHERE done=false",
		"UPDATE jobs SET priority=1 WHERE done=false ORDER BY priority LIMIT -1",
	} {
		_, err := runSQL(t, e, q)
		require.Error(t, err, q)
	}
	deleted := mustRun(t, e, "DELETE FROM jobs WHERE done=false ORDER BY priority LIMIT 1 RETURNING priority")
	require.Equal(t, []any{int64(3)}, deleted.Values)
}

func TestBatchFailure(t *testing.T) {
	for _, size := range []int{127, 128, 129} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			e, _ := testEngine(t)
			mustRun(t, e, "CREATE TABLE jobs (n INTEGER CHECK(n>0))")
			stmt := mustPrepare(t, "INSERT INTO jobs(n) VALUES "+strings.Repeat("(1),", size)+"(?),(3) RETURNING n")
			run := func(n int64) (Result, error) {
				return stmt.Run(t.Context(), e, []driver.NamedValue{{Value: n}}, true)
			}
			out, err := run(-1)
			require.ErrorIs(t, err, table.ErrInvalidValue)
			require.ErrorContains(t, err, fmt.Sprintf("confirmed rows: %d", size))
			require.Empty(t, out.Values)
			out, err = run(2)
			require.NoError(t, err)
			require.Equal(t, int64(size+2), out.Affected)
			require.Len(t, out.Values, size+2)
			require.Equal(t, []any{int64(2), int64(3)}, out.Values[size:])
			left := mustRun(t, e, "DELETE FROM jobs WHERE TRUE RETURNING n")
			require.Equal(t, int64(2*size+2), left.Affected)
			require.Len(t, left.Values, 2*size+2)
		})
	}
}

// Simulate an edit between the ordered candidate scan and the locked recheck.
func TestVectorRecheck(t *testing.T) {
	ctx := t.Context()
	e, _ := testEngine(t)
	items, err := e.Store.Open(ctx, "items", table.Schema{"vec": vectorPair})
	require.NoError(t, err)
	query := []float32{1, 0}
	first, r := items.Insert(ctx, func(row *table.Row) error { return row.Set("vec", query) })
	require.NoError(t, r.Wait())
	stmt := mustParse(t, "DELETE FROM items WHERE cosine_distance(vec,?) < 0.5 ORDER BY cosine_distance(vec,?),CURRENT_TIMESTAMP LIMIT 1")
	b := binder{schema: items.Schema(), engine: e, args: []driver.NamedValue{{Value: query}, {Value: query}}}
	ids, err := b.writeIDs(ctx, items, stmt.Access, stmt.Window, nil)
	require.NoError(t, err)
	require.Equal(t, []string{first.ID()}, ids)
	require.False(t, b.now.IsZero())
	_, r = items.Write(ctx, first.ID(), func(row *table.Row) error { return row.Set("vec", []float32{0, 1}) })
	require.NoError(t, r.Wait())
	w := batch{b: &b, reader: new(table.RowReader)}
	out, err := w.write(ctx, items, ids, len(ids))
	require.NoError(t, err)
	require.Zero(t, out.Affected)
	_, err = items.Read(ctx, first.ID())
	require.NoError(t, err)

	stmt = mustPrepare(t, "UPDATE items SET vec=? WHERE cosine_distance(vec,?) < 0.5 ORDER BY cosine_distance(vec,?) LIMIT 1 RETURNING cosine_distance(vec,?)")
	other := driver.NamedValue{Value: []float32{0, 1}}
	out, err = stmt.Run(ctx, e, []driver.NamedValue{{Value: query}, other, other, other}, true)
	require.NoError(t, err)
	require.Equal(t, []any{float64(1)}, out.Values)
}

func TestCanceledWriteScan(t *testing.T) {
	e, _ := testEngine(t)
	jobs, err := e.Store.Open(t.Context(), "jobs", table.Schema{"n": integerType})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b := binder{engine: e, schema: jobs.Schema()}
	stmt := mustParse(t, "DELETE FROM jobs WHERE TRUE")
	_, err = b.writeIDs(ctx, jobs, stmt.Access, stmt.Window, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestWriteBudgets(t *testing.T) {
	engine, _ := testEngine(t)
	mustRun(t, engine, "CREATE TABLE jobs(n INTEGER)")
	mustRun(t, engine, "INSERT INTO jobs(n) VALUES (1),(2),(3)")
	for _, tc := range []struct {
		sql     string
		opts    Options
		message string
	}{
		{"INSERT INTO jobs(n) VALUES (4),(5)", Options{MaxAffectedRows: 1}, "candidate rows"},
		{"DELETE FROM jobs WHERE _id IN ('a','a','b')", Options{MaxAffectedRows: 1}, "candidate rows"},
		{"UPDATE jobs SET n=0 WHERE TRUE", Options{MaxAffectedRows: 2}, "candidate rows"},
		{"DELETE FROM jobs WHERE TRUE ORDER BY n LIMIT 3 RETURNING n", Options{MaxReturningRows: 2}, "RETURNING exceeds"},
		{"DELETE FROM jobs WHERE TRUE RETURNING n", Options{MaxReturningRows: 1}, "RETURNING exceeds"},
	} {
		engine.Options = tc.opts
		_, err := runSQL(t, engine, tc.sql)
		require.ErrorContains(t, err, tc.message)
		rows := mustRun(t, engine, "SELECT n FROM jobs ORDER BY n")
		require.Equal(t, []any{int64(1), int64(2), int64(3)}, pageValues(t, rows))
	}
}

func TestCandidateBindings(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE picks(n INTEGER)")
	ids := mustRun(t, e, "INSERT INTO picks(n) VALUES(1),(2),(3) RETURNING _id").Values
	stmt := mustPrepare(t, "UPDATE picks SET n=n+? WHERE n>? AND (_id=? OR _id=?) AND _id IN (?,?) AND n<? ORDER BY n DESC LIMIT ? RETURNING n+?")
	var args []driver.NamedValue
	for _, v := range []any{int64(10), int64(0), ids[0], ids[2], ids[1], ids[2], int64(4), int64(1), int64(100)} {
		args = append(args, driver.NamedValue{Value: v})
	}
	out, err := stmt.Run(t.Context(), e, args, true)
	require.NoError(t, err)
	require.Equal(t, []any{int64(113)}, out.Values)
	// The second execution has an empty intersection. It must still bind
	// the trailing predicate and must never fall back to a full scan.
	args[5].Value = ids[1]
	out, err = stmt.Run(t.Context(), e, args, true)
	require.NoError(t, err)
	require.Zero(t, out.Affected)
	args[6].Value = "bad"
	_, err = stmt.Run(t.Context(), e, args, true)
	require.Error(t, err)
	require.Equal(t, []any{int64(1), int64(2), int64(13)}, mustRun(t, e, "SELECT n FROM picks ORDER BY n").Values)
	// A repeated ID counts once against the limit. Recheck the residual
	// filter even on the direct path, without ORDER BY or LIMIT.
	e.Options = Options{MaxAffectedRows: 1}
	point := mustPrepare(t, "DELETE FROM picks WHERE _id IN (?,?) AND n=? RETURNING n")
	args = []driver.NamedValue{{Value: ids[2]}, {Value: ids[2]}, {Value: int64(3)}}
	out, err = point.Run(t.Context(), e, args, true)
	require.NoError(t, err)
	require.Zero(t, out.Affected)
	args[2].Value = int64(13)
	out, err = point.Run(t.Context(), e, args, true)
	require.NoError(t, err)
	require.Equal(t, []any{int64(13)}, out.Values)
}

func TestUpdateID(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE products (price INTEGER)")
	out := mustRun(t, e, "UPDATE products SET price=7 WHERE _id='missing' RETURNING _id")
	require.Zero(t, out.Affected)
	require.Empty(t, out.Values)
	require.Empty(t, mustRun(t, e, "SELECT _id FROM products").Values)

	_, err := runSQL(t, e, "UPDATE products SET price=7 WHERE _id='bad/id'")
	require.ErrorIs(t, err, table.ErrInvalidID)
}
