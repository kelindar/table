package sql_test

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	tablesql "github.com/kelindar/table/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteLimits(t *testing.T) {
	db, store := database(t)
	_, err := db.Exec("CREATE TABLE items(n INTEGER)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO items(n) VALUES(1),(2),(3)")
	require.NoError(t, err)
	limited := tablesql.OpenWithOptions(store, tablesql.Options{MaxAffectedRows: 2, MaxReturningRows: 1, MaxExpressionDepth: 5, MaxStatementBytes: 96})
	defer func() { assert.NoError(t, limited.Close()) }()
	for _, q := range []string{
		"UPDATE items SET n=0 WHERE TRUE", "DELETE FROM items WHERE TRUE",
		"INSERT INTO items(n) VALUES (4),(5),(6)",
		"INSERT INTO items(n) SELECT n FROM items",
		"DELETE FROM items WHERE TRUE ORDER BY n LIMIT 2 RETURNING n",
		"SELECT ((((((1+2))))))",
		"SELECT n FROM items WHERE n > 1 /* This is a deliberately long query to check the size limit on statements. */",
	} {
		t.Run(q, func(t *testing.T) {
			var err error
			if q[0] == 'S' || q[len(q)-1] == 'n' {
				err = limited.QueryRow(q).Scan(new(int))
			} else {
				_, err = limited.Exec(q)
			}
			var e *tablesql.Error
			require.ErrorAs(t, err, &e)
			assert.Equal(t, "limit", e.Code)
		})
	}
	ro := tablesql.OpenWithOptions(store, tablesql.Options{ReadOnly: true})
	defer func() { assert.NoError(t, ro.Close()) }()
	for _, q := range []string{"UPDATE items SET n=n+? WHERE TRUE", "INSERT INTO items(n) VALUES (?)", "DELETE FROM items WHERE n>?", "INSERT INTO items(n) SELECT n FROM items WHERE n>?"} {
		var plan string
		require.NoError(t, ro.QueryRow("EXPLAIN VALIDATE "+q, 1).Scan(&plan), q)
		assert.NotEmpty(t, plan)
	}
	require.Error(t, ro.QueryRow("EXPLAIN VALIDATE UPDATE items SET missing=1 WHERE TRUE").Scan(new(string)))
	var sum int
	require.NoError(t, db.QueryRow("SELECT sum(n) FROM items").Scan(&sum))
	assert.Equal(t, 6, sum)
}

func TestQueryTools(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE items(n INTEGER, label TEXT CHECK(label IN ('z','a')),doc JSON)")
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO items(n,label,doc) VALUES(1,'z','{"x":1,"y":2}'),(2,'a','{"x":3,"y":4}'),(3,'z','{"x":5,"y":6}')`)
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO items(n) VALUES (4)")
	require.NoError(t, err)
	var data string
	require.NoError(t, db.QueryRow("EXPLAIN FORMAT JSON SELECT n FROM items WHERE _id=?").Scan(&data))
	assert.JSONEq(t, `{"table":"items","steps":["SEARCH items USING _id (1 keys)"],"id_keys":1}`, data)
	require.NoError(t, db.QueryRow("SELECT kind FROM information_schema.functions WHERE name='rank'").Scan(&data))
	assert.Equal(t, "window", data)
	rows, err := db.Query("SHOW STATS FROM items")
	require.NoError(t, err)
	stats := collectRows(t, rows)
	assert.Equal(t, 1.0, stats[2]["min_value"])
	assert.Equal(t, 4.0, stats[2]["max_value"])
	assert.Equal(t, 2.5, stats[2]["avg_value"])
	rows, err = db.Query("SELECT label,count(*) AS k FROM items GROUP BY label ORDER BY label")
	require.NoError(t, err)
	const label = "label"
	assert.Equal(t, []map[string]any{{label: nil, "k": 1.0}, {label: "a", "k": 1.0}, {label: "z", "k": 2.0}}, collectRows(t, rows))
	var sum int
	require.NoError(t, db.QueryRow("SELECT sum(CAST(doc ->> 'x' AS INTEGER)+CAST(json_extract(doc,'$.y') AS INTEGER)) FROM items WHERE label='z'").Scan(&sum))
	assert.Equal(t, 14, sum)
}

func TestInvalidStages(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE nums(n INTEGER)")
	require.NoError(t, err)
	for _, q := range []string{
		"WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x",
		"WITH x AS (SELECT 1), x AS (SELECT 2) SELECT * FROM x",
		"WITH x AS (SELECT n FROM nums) SELECT * FROM x JOIN nums",
		"SELECT n FROM nums UNION SELECT 1,2",
		"SELECT (SELECT 1,2)",
		"SELECT n FROM nums WHERE n IN (SELECT 1,2)",
		"SELECT rank(1) OVER() FROM nums",
		"SELECT sum(n) OVER(ORDER BY n ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM nums",
		"SELECT sum(n) OVER(ORDER BY n RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM nums",
	} {
		t.Run(q, func(t *testing.T) {
			rows, err := db.Query(q)
			if rows != nil {
				assert.NoError(t, rows.Close())
			}
			require.Error(t, err)
		})
	}
}

func TestConcurrentStages(t *testing.T) {
	db, _ := database(t)
	_, err := db.Exec("CREATE TABLE nums(n INTEGER)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO nums(n) VALUES(1),(2),(3),(4)")
	require.NoError(t, err)
	for _, q := range []string{
		"WITH x AS (SELECT n FROM nums WHERE n>=?) SELECT row_number() OVER(ORDER BY n) AS rn FROM x ORDER BY n DESC LIMIT 1",
		"SELECT sum(n) FROM nums WHERE n>=? GROUP BY n ORDER BY n LIMIT 1",
	} {
		stmt, err := db.Prepare(q)
		require.NoError(t, err)
		concurrent(t, stmt, q[0] == 'W')
		require.NoError(t, stmt.Close())
	}
}

func concurrent(t *testing.T, stmt *sql.Stmt, rank bool) {
	t.Helper()
	results := make(chan error, 12)
	for i := range 12 {
		go func() {
			n := i%4 + 1
			var got int
			err := stmt.QueryRow(n).Scan(&got)
			if rank {
				n = 5 - n
			}
			if err == nil && got != n {
				err = fmt.Errorf("got %d want %d", got, n)
			}
			results <- err
		}()
	}
	for range 12 {
		assert.NoError(t, <-results)
	}
}

func TestBoundPlanSchemas(t *testing.T) {
	for _, tc := range []struct {
		definition, lit string
		want            any
	}{
		{"val INTEGER", "9007199254740993", int64(9007199254740993)},
		{"val TEXT", "'second'", "second"},
	} {
		db, store := database(t)
		execSQL(t, db, "CREATE TABLE source("+tc.definition+")")
		execSQL(t, db, "INSERT INTO source(val) VALUES ("+tc.lit+")")
		items, err := store.Open(t.Context(), "source", nil)
		require.NoError(t, err)
		pool := tablesql.OpenTable(items)
		var got any
		for _, conn := range []*sql.DB{db, pool} {
			require.NoError(t, conn.QueryRow("SELECT val FROM source WHERE val=?", tc.want).Scan(&got))
			assert.Equal(t, tc.want, got)
		}
		require.NoError(t, pool.Close())
	}
}

func TestDepthPools(t *testing.T) {
	db, store := database(t)
	const query = "SELECT abs(abs(?))"
	var got int
	require.NoError(t, db.QueryRow(query, -7).Scan(&got))
	require.Equal(t, 7, got)
	// Statements too large to cache still need validation before execution.
	long := query + strings.Repeat(" ", 4096)
	require.NoError(t, db.QueryRow(long, -8).Scan(&got))
	require.Equal(t, 8, got)
	// All pools see the same SQL, but each must enforce its own depth limit.
	for i := range 12 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			depth := 2 + i%2
			pool := tablesql.OpenWithOptions(store, tablesql.Options{MaxExpressionDepth: depth})
			defer func() { assert.NoError(t, pool.Close()) }()
			var n int
			err := pool.QueryRow(query, -i).Scan(&n)
			if depth == 2 {
				require.ErrorContains(t, err, "depth exceeded")
				require.ErrorContains(t, pool.QueryRow(long, -i).Scan(&n), "depth exceeded")
				return
			}
			require.NoError(t, err)
			require.Equal(t, i, n)
		})
	}
}
