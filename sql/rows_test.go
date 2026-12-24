package sql_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sqlite3 is only a reference engine. It never enters the driver's dependency graph.
func TestSQLiteParity(t *testing.T) {
	path, err := exec.LookPath("sqlite3")
	if err != nil {
		t.Skip("install the sqlite3 CLI to run the differential suite")
	}
	db, _ := database(t)
	setup := []string{
		"CREATE TABLE samples (n INTEGER, word TEXT, cost REAL)",
		"INSERT INTO samples(n,word,cost) VALUES (1,'a',1.5),(2,'B',2.0),(3,'a',2.5),(4,'é',4.5),(5,'a%',5.0)",
		"INSERT INTO samples(n) VALUES(6)",
	}
	for _, q := range setup {
		_, err := db.Exec(q)
		require.NoError(t, err)
	}
	for _, q := range []string{
		"SELECT n AS a,word AS b FROM samples ORDER BY 2 NULLS LAST,1 DESC LIMIT 4 OFFSET 1",
		"SELECT word AS a,count(*) AS b,sum(n) AS c FROM samples GROUP BY 1 HAVING count(*)>=1 ORDER BY 2 DESC,1 NULLS FIRST LIMIT 3",
		"SELECT DISTINCT word AS a FROM samples ORDER BY 1 DESC NULLS FIRST LIMIT 2 OFFSET 1",
		"SELECT n AS a, CASE word WHEN 'a' THEN 1 WHEN 'B' THEN 2 ELSE 0 END AS b FROM samples ORDER BY n",
		"SELECT n AS a,ifnull(word,'?') AS b,nullif(word,'a') AS c FROM samples ORDER BY n",
		"SELECT word AS a,count(*) FILTER (WHERE n>2) AS b,sum(cost) FILTER (WHERE n<4) AS c FROM samples GROUP BY word ORDER BY 1",
		"SELECT COUNT(DISTINCT word) FILTER (WHERE n<5) AS a,group_concat(word,':') FILTER (WHERE n=1) AS b FROM samples",
		"SELECT n AS a FROM samples WHERE word LIKE 'a!%' ESCAPE '!' ORDER BY n",
		"SELECT n AS a FROM samples WHERE word COLLATE NOCASE = 'b' ORDER BY n",
		"SELECT n AS a FROM samples ORDER BY word COLLATE NOCASE,n",
		"SELECT n AS a,substr(word,1,1) AS b, length(word) AS c FROM samples WHERE n BETWEEN 2 AND 6 ORDER BY n",
		"SELECT n AS a FROM samples WHERE n NOT IN (1,2,NULL) ORDER BY 1",
		"SELECT n AS a, n*2+1 AS b FROM samples WHERE n%2=0 ORDER BY 2 DESC LIMIT 2",
		"SELECT json_extract(json_set('{}','$.a',42),'$.a') AS a, json_array_length(json_array(1,2,NULL)) AS b",
		"SELECT date('2024-02-28','+1 day') AS a,unixepoch('1970-01-01') AS b",
	} {
		t.Run(q, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), path, "-batch", "-bail", "-json", ":memory:", strings.Join(setup, ";")+";"+q)
			data, err := cmd.CombinedOutput()
			require.NoError(t, err, string(data))
			var want []map[string]any
			if len(data) > 0 {
				require.NoError(t, json.Unmarshal(data, &want))
			}
			rows, err := db.Query(q)
			require.NoError(t, err)
			got := collectRows(t, rows)
			assert.Equal(t, want, got)
		})
	}
}
func collectRows(t *testing.T, rows *sql.Rows) []map[string]any {
	t.Helper()
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	var got []map[string]any
	for rows.Next() {
		vals := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range vals {
			dest[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(dest...))
		row := map[string]any{}
		for i, key := range columns {
			v := vals[i]
			if n, ok := v.(int64); ok {
				v = float64(n)
			}
			row[key] = v
		}
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	return got
}

func TestSQLiteGroups(t *testing.T) {
	path, err := exec.LookPath("sqlite3")
	if err != nil {
		t.Skip("install the sqlite3 CLI to run the differential suite")
	}
	db, _ := database(t)
	create := "CREATE TABLE points (n INTEGER, bucket INTEGER)"
	var values []string
	for i := range 240 {
		values = append(values, fmt.Sprintf("(%d,%d)", i, (i*37)%89))
	}
	insert := "INSERT INTO points(n,bucket) VALUES " + strings.Join(values, ",")
	_, err = db.Exec(create)
	require.NoError(t, err)
	_, err = db.Exec(insert)
	require.NoError(t, err)
	for _, limit := range []int{1, 7, 64, 90} {
		query := fmt.Sprintf("SELECT bucket AS b, COUNT(*) AS k, SUM(n) FILTER (WHERE n%%3=0) AS total FROM points GROUP BY 1 HAVING COUNT(*)>=2 ORDER BY 3 DESC NULLS FIRST, 2, 1 LIMIT %d OFFSET 3", limit)
		cmd := exec.CommandContext(t.Context(), path, "-batch", "-bail", "-json", ":memory:", create+";"+insert+";"+query)
		data, err := cmd.CombinedOutput()
		require.NoError(t, err, string(data))
		var want []map[string]any
		require.NoError(t, json.Unmarshal(data, &want))
		rows, err := db.Query(query)
		require.NoError(t, err)
		assert.Equal(t, want, collectRows(t, rows), query)
	}
}
