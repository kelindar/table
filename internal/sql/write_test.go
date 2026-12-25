package sql

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/kelindar/table"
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

func TestAssignments(t *testing.T) {
	e, _ := testEngine(t)
	_, err := runSQL(t, e, "CREATE TABLE edits (a INTEGER,b INTEGER,doc JSON)")
	require.NoError(t, err)
	for _, q := range []string{
		"INSERT INTO edits(a,b) VALUES(1,2),(3)",
		"INSERT INTO edits(a,b) VALUES(1,2),(NULL,4)",
		"INSERT INTO edits(a,b) VALUES(1,2),(3,b)",
		"INSERT INTO edits(a,a) VALUES(1,2)",
		"INSERT INTO edits(b,b) SELECT 1,2",
		"UPDATE edits SET a=1,a=2 WHERE TRUE",
	} {
		_, err = runSQL(t, e, q)
		require.Error(t, err, q)
	}
	_, err = runSQL(t, e, "EXPLAIN VALIDATE INSERT INTO edits(a,b) VALUES(1,2) RETURNING *")
	require.NoError(t, err)
	count, err := runSQL(t, e, "SELECT count(*) FROM edits")
	require.NoError(t, err)
	require.Equal(t, []any{int64(0)}, count.Values)
	rows, err := runSQL(t, e, `INSERT INTO edits(a,b,doc) VALUES
 (1,2,'{"k":1}'), (2+1,4,json_object('k',3)), (5,3+3,'{"k":5}') RETURNING a,b`)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(2), int64(3), int64(4), int64(5), int64(6)}, rows.Values)
	_, err = runSQL(t, e, "UPDATE edits SET a=b,b=a WHERE TRUE")
	require.NoError(t, err)
	_, err = runSQL(t, e, "INSERT INTO edits(a,b,doc) SELECT a+6,b+6,'{}' FROM edits")
	require.NoError(t, err)
	result, err := runSQL(t, e, "SELECT a,b,json_extract(doc,'$.k') FROM edits ORDER BY a")
	require.NoError(t, err)
	require.Equal(t, []any{
		int64(2), int64(1), int64(1), int64(4), int64(3), int64(3), int64(6), int64(5), int64(5),
		int64(8), int64(7), nil, int64(10), int64(9), nil, int64(12), int64(11), nil,
	}, result.Values)
}

func TestOrderedChanges(t *testing.T) {
	e, _ := testEngine(t)
	_, err := runSQL(t, e, "CREATE TABLE jobs (priority INTEGER, done BOOLEAN)")
	require.NoError(t, err)
	_, err = runSQL(t, e, "INSERT INTO jobs(priority,done) VALUES (3,false),(1,false),(2,false),(4,true)")
	require.NoError(t, err)
	result, err := runSQL(t, e, "UPDATE jobs SET done=true WHERE done=false ORDER BY priority DESC LIMIT 2 OFFSET 1 RETURNING priority")
	require.NoError(t, err)
	require.Equal(t, []any{int64(2), int64(1)}, result.Values)
	for _, q := range []string{
		"DELETE FROM jobs WHERE done ORDER BY missing LIMIT 1",
		"UPDATE jobs SET priority=NULLIF(priority,3) WHERE done=false",
		"UPDATE jobs SET priority=priority+9223372036854775807 WHERE done=false",
		"UPDATE jobs SET priority=1 WHERE done=false ORDER BY priority LIMIT -1",
	} {
		_, err = runSQL(t, e, q)
		require.Error(t, err, q)
	}
	deleted, err := runSQL(t, e, "DELETE FROM jobs WHERE done=false ORDER BY priority LIMIT 1 RETURNING priority")
	require.NoError(t, err)
	require.Equal(t, []any{int64(3)}, deleted.Values)
}

func TestBatchFailure(t *testing.T) {
	for _, size := range []int{127, 128, 129} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			e, _ := testEngine(t)
			_, err := runSQL(t, e, "CREATE TABLE jobs (n INTEGER CHECK(n>0))")
			require.NoError(t, err)
			stmt, err := Parse("INSERT INTO jobs(n) VALUES " + strings.Repeat("(1),", size) + "(?),(3) RETURNING n")
			require.NoError(t, err)
			stmt.Prepare()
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
			left, err := runSQL(t, e, "DELETE FROM jobs WHERE TRUE RETURNING n")
			require.NoError(t, err)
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
	stmt, err := Parse("DELETE FROM items WHERE cosine_distance(vec,?) < 0.5 ORDER BY cosine_distance(vec,?),CURRENT_TIMESTAMP LIMIT 1")
	require.NoError(t, err)
	b := binder{schema: items.Schema(), engine: e, args: []driver.NamedValue{{Value: query}, {Value: query}}}
	ids, err := b.writeIDs(ctx, items, stmt.Access, stmt.Window, new([1]string))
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

	stmt, err = Parse("UPDATE items SET vec=? WHERE cosine_distance(vec,?) < 0.5 ORDER BY cosine_distance(vec,?) LIMIT 1 RETURNING cosine_distance(vec,?)")
	require.NoError(t, err)
	stmt.Prepare()
	other := driver.NamedValue{Value: []float32{0, 1}}
	out, err = stmt.Run(ctx, e, []driver.NamedValue{{Value: query}, other, other, other}, true)
	require.NoError(t, err)
	require.Equal(t, []any{float64(1)}, out.Values)
}

func TestWriteBudgets(t *testing.T) {
	engine, _ := testEngine(t)
	_, err := runSQL(t, engine, "CREATE TABLE jobs(n INTEGER)")
	require.NoError(t, err)
	_, err = runSQL(t, engine, "INSERT INTO jobs(n) VALUES (1),(2),(3)")
	require.NoError(t, err)
	for _, tc := range []struct {
		sql     string
		opts    Options
		message string
	}{
		{"INSERT INTO jobs(n) VALUES (4),(5)", Options{MaxAffectedRows: 1}, "candidate rows"},
		{"UPDATE jobs SET n=0 WHERE TRUE", Options{MaxAffectedRows: 2}, "candidate rows"},
		{"DELETE FROM jobs WHERE TRUE ORDER BY n LIMIT 3 RETURNING n", Options{MaxReturningRows: 2}, "RETURNING exceeds"},
		{"DELETE FROM jobs WHERE TRUE RETURNING n", Options{MaxReturningRows: 1}, "RETURNING exceeds"},
	} {
		engine.Options = tc.opts
		_, err = runSQL(t, engine, tc.sql)
		require.ErrorContains(t, err, tc.message)
		rows, err := runSQL(t, engine, "SELECT n FROM jobs ORDER BY n")
		require.NoError(t, err)
		require.Equal(t, []any{int64(1), int64(2), int64(3)}, rows.Values)
	}
}
