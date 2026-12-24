package test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	tablesql "github.com/kelindar/table/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func database(t *testing.T, options ...table.Option) (*sql.DB, *table.Store) {
	t.Helper()
	server := mock.New("example", "us-east-1")
	t.Cleanup(server.Close)
	bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "example")
	store, err := table.New("s3://example/inventory", append(options, table.WithBucket(bucket))...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	db := tablesql.Open(store)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	return db, store
}

func TestSQLiteParity(t *testing.T) {
	db, ref := databases(t)

	setup := []string{
		"CREATE TABLE samples (n INTEGER, word TEXT, cost REAL)",
		"INSERT INTO samples(n,word,cost) VALUES (1,'a',1.5),(2,'B',2.0),(3,'a',2.5),(4,'é',4.5),(5,'a%',5.0)",
		"INSERT INTO samples(n) VALUES(6)",
	}
	for _, q := range setup {
		execBoth(t, db, ref, q)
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
			compare(t, db, ref, q)
		})
	}
}
func TestSQLiteGroups(t *testing.T) {
	db, ref := databases(t)
	create := "CREATE TABLE points (n INTEGER, bucket INTEGER)"
	var values []string
	for i := range 240 {
		values = append(values, fmt.Sprintf("(%d,%d)", i, (i*37)%89))
	}
	insert := "INSERT INTO points(n,bucket) VALUES " + strings.Join(values, ",")
	execBoth(t, db, ref, create)
	execBoth(t, db, ref, insert)
	for _, limit := range []int{1, 7, 64, 90} {
		query := fmt.Sprintf("SELECT bucket AS b, COUNT(*) AS k, SUM(n) FILTER (WHERE n%%3=0) AS total FROM points GROUP BY 1 HAVING COUNT(*)>=2 ORDER BY 3 DESC NULLS FIRST, 2, 1 LIMIT %d OFFSET 3", limit)
		compare(t, db, ref, query)
	}
}

func TestSQLiteRandom(t *testing.T) {
	db, ref := databases(t)
	rng := rand.New(rand.NewPCG(42, 88))
	setup := []string{"CREATE TABLE samples(n INTEGER,word TEXT,cost REAL)"}
	var values []string
	for i := range 96 {
		if i%7 == 0 {
			setup = append(setup, fmt.Sprintf("INSERT INTO samples(n) VALUES(%d)", i))
			continue
		}
		word := []string{"A", "a", "b", "B", "cat", "bat", "aa", ""}[rng.IntN(8)]
		values = append(values, fmt.Sprintf("(%d,'%s',%.1f)", i, word, float64(rng.IntN(15)-7)/2))
	}
	setup = append(setup, "INSERT INTO samples(n,word,cost) VALUES"+strings.Join(values, ","))
	for _, q := range setup {
		execBoth(t, db, ref, q)
	}
	queries := []string{
		"SELECT count(distinct word COLLATE NOCASE) AS a FROM samples",
		"SELECT n AS a FROM samples WHERE word COLLATE NOCASE IN ('A','b') ORDER BY n",
		"SELECT n AS a FROM samples WHERE word GLOB '[a-c]?*' ORDER BY n",
		"SELECT n AS a FROM samples WHERE word IS DISTINCT FROM 'A' ORDER BY n",
		"SELECT n AS a FROM samples WHERE n IS TRUE AND cost IS NOT FALSE ORDER BY n",
		"SELECT n AS a, json_extract(json_object('n',n),'$.n') * 3 + 1 AS b FROM samples ORDER BY n",
		"SELECT n AS a FROM samples WHERE (cost,word) = (NULL,'b') ORDER BY n",
		"SELECT n AS a FROM samples WHERE cost IS NOT DISTINCT FROM NULL ORDER BY n",
		"SELECT n AS a FROM samples WHERE n IN (1+1,3,n%7+5,NULL) ORDER BY n",
		"SELECT n AS a FROM samples WHERE n NOT IN (1,2,3,4,5,6,7,8,9,NULL) ORDER BY n",
		"SELECT n%3 AS a, group_concat(word,':' ORDER BY cost DESC NULLS FIRST,n) AS b FROM samples GROUP BY n%3 ORDER BY 1",
	}
	for range 60 {
		op := []string{"<", ">", "<=", ">=", "=", "!="}[rng.IntN(6)]
		n := rng.IntN(96)
		switch rng.IntN(4) {
		case 0:
			queries = append(queries, fmt.Sprintf("SELECT n AS a FROM samples WHERE (cost,n) %s (%d,%d) ORDER BY cost,n LIMIT 12", op, rng.IntN(7)-3, n))
		case 1:
			queries = append(queries, fmt.Sprintf("SELECT n AS a FROM samples WHERE n %s %d.0 AND word IS NOT 'A' ORDER BY n", op, n))
		case 2:
			queries = append(queries, fmt.Sprintf("SELECT n AS a FROM samples WHERE (n %s %d) IS TRUE AND cost IN (-1,0,1,2,3,4,5,6) ORDER BY n", op, n))
		default:
			queries = append(queries, fmt.Sprintf("SELECT word AS a,count(*) AS b,sum(n) AS c FROM samples WHERE n %s %d GROUP BY word ORDER BY 2 DESC,1 LIMIT 5", op, n))
		}
	}
	// Generate bounded recursive integer trees, mixing nullable text and
	// JSON numbers. Keep integer operations below the overflow boundary.
	var tree func(int) string
	tree = func(depth int) string {
		if depth == 0 {
			return []string{"n", "length(word)", "instr(word,'a')", "CAST(cost AS INTEGER)", "json_extract(json_object('n',n),'$.n')", fmt.Sprint(rng.IntN(10))}[rng.IntN(6)]
		}
		switch rng.IntN(5) {
		case 0:
			return "coalesce(" + tree(depth-1) + ", 4)"
		case 1:
			return "CASE WHEN word IS NULL THEN " + tree(depth-1) + " ELSE " + tree(depth-1) + " END"
		default:
			return "(" + tree(depth-1) + []string{" + ", " - ", " * "}[rng.IntN(3)] + tree(depth-1) + ")"
		}
	}
	for range 48 {
		x, y := tree(2), tree(1)
		queries = append(queries, fmt.Sprintf("SELECT n AS a,%s AS b FROM samples WHERE %s IS NOT NULL ORDER BY n LIMIT 8 OFFSET %d", x, y, rng.IntN(10)))
	}
	queries = append(queries,
		"SELECT n AS a FROM samples WHERE (word,n%3) IN (('A',1),('b',2),(NULL,0)) ORDER BY n",
		"SELECT n AS a FROM samples WHERE json_extract(json_object('k',word),'$.k') COLLATE NOCASE IN ('a') ORDER BY n",
		"SELECT n AS a, ~n AS b, ((n<<2) | (n & 7)) AS c FROM samples ORDER BY n",
		"SELECT NULL || 'abc' AS a, NULL GLOB '*' AS b, 'a' LIKE NULL AS c",
		"SELECT n AS a FROM samples WHERE n IN () ORDER BY n")
	const prepared = "SELECT n AS a,word AS b FROM samples WHERE n>=? AND word GLOB ? ORDER BY n LIMIT 8"
	stmt, err := db.Prepare(prepared)
	require.NoError(t, err)
	defer stmt.Close()
	other, err := ref.Prepare(prepared)
	require.NoError(t, err)
	defer other.Close()
	for range 24 {
		pattern := []string{"[ab]*", "*A", "?", "*", "c*"}[rng.IntN(5)]
		bound := rng.IntN(96)
		comparePrepared(t, stmt, other, prepared, bound, pattern)
	}
	for _, q := range queries {
		compare(t, db, ref, q)
	}
}

func databases(t *testing.T) (*sql.DB, *sql.DB) {
	t.Helper()
	db, _ := database(t)
	ref, err := reference()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ref.Close()) })
	return db, ref
}

func execBoth(t *testing.T, db, ref *sql.DB, q string, args ...any) {
	t.Helper()
	for _, d := range []*sql.DB{ref, db} {
		_, err := d.ExecContext(t.Context(), q, args...)
		require.NoError(t, err, q)
	}
}

func compare(t *testing.T, db, ref *sql.DB, q string, args ...any) {
	t.Helper()
	expected, err := ref.QueryContext(t.Context(), q, args...)
	require.NoError(t, err, q)
	actual, err := db.QueryContext(t.Context(), q, args...)
	require.NoError(t, err, q)
	compareRows(t, actual, expected, q)
}
func comparePrepared(t *testing.T, db, ref *sql.Stmt, q string, args ...any) {
	t.Helper()
	expected, err := ref.QueryContext(t.Context(), args...)
	require.NoError(t, err, q)
	actual, err := db.QueryContext(t.Context(), args...)
	require.NoError(t, err, q)
	compareRows(t, actual, expected, q)
}

func compareRows(t *testing.T, actual, expected *sql.Rows, q string) {
	t.Helper()
	defer actual.Close()
	defer expected.Close()
	names, err := expected.Columns()
	require.NoError(t, err)
	got, err := actual.Columns()
	require.NoError(t, err)
	require.Equal(t, names, got, q)
	read := func(rows *sql.Rows) []any {
		cells := make([]any, len(names))
		dest := make([]any, len(names))
		for i := range cells {
			dest[i] = &cells[i]
		}
		require.NoError(t, rows.Scan(dest...), q)
		for i, v := range cells {
			switch x := v.(type) {
			case bool:
				cells[i] = int64(0)
				if x {
					cells[i] = int64(1)
				}
			case []byte:
				cells[i] = string(x)
			}
		}
		return cells
	}
	for n := 0; ; n++ {
		a, b := actual.Next(), expected.Next()
		require.Equal(t, b, a, "%s row %d", q, n)
		if !a {
			break
		}
		x, y := read(actual), read(expected)
		for i := range x {
			if f, ok := y[i].(float64); ok {
				require.InDelta(t, f, x[i], 1e-9, "%s row %d col %s", q, n, names[i])
			} else {
				require.Equal(t, y[i], x[i], "%s row %d col %s", q, n, names[i])
			}
		}
	}
	require.NoError(t, expected.Err(), q)
	require.NoError(t, actual.Err(), q)
}

func TestSQLiteCatalog(t *testing.T) {
	db, ref := databases(t)
	for _, q := range []string{
		"CREATE TABLE items (n INTEGER, word TEXT, amount REAL, active BOOLEAN, doc JSON)",
		`INSERT INTO items(n,word,amount,active,doc) VALUES (1,'alpha',1.5,true,'{"k":2}'),(2,'bravo',-3.5,false,'{"k":3}'),(3,'alpha',2.25,true,'{}')`,
		"INSERT INTO items(n) VALUES (4)",
	} {
		execBoth(t, db, ref, q)
	}
	for _, q := range []string{
		"SELECT i.n,i.word FROM items AS i WHERE i.active OR i.amount IS NULL ORDER BY i.n",
		"SELECT n, CASE WHEN active THEN upper(word) ELSE 'other' END AS label FROM items ORDER BY n",
		"SELECT n, coalesce(nullif(word,'alpha'),'missing') AS label FROM items ORDER BY n",
		"SELECT n, word || ':' || lower(word) AS label FROM items ORDER BY n",
		"SELECT n, replace(substr(word,2),'a','_') AS label, instr(word,'a') AS pos FROM items ORDER BY n",
		"SELECT n, round(abs(amount),1) AS rounded, CAST(amount AS INTEGER) AS whole FROM items ORDER BY n",
		"SELECT n, (n << 2) | 1 AS bits FROM items WHERE (n & 1)=0 ORDER BY n",
		"SELECT n FROM items WHERE (n,word) IN ((1,'alpha'),(2,'alpha')) ORDER BY n",
		"SELECT n FROM items WHERE NOT (word LIKE 'al%' OR amount BETWEEN 1.0 AND 3.0) ORDER BY n",
		"SELECT n,json_extract(doc,'$.k') AS k FROM items ORDER BY n",
		"SELECT n FROM items WHERE json_extract(doc,'$.k') >= 2 ORDER BY n",
		"SELECT DISTINCT active,word FROM items ORDER BY active DESC NULLS LAST,word",
		"SELECT word,count(*) AS cnt,sum(amount) AS cost FROM items GROUP BY word HAVING count(*)>1 ORDER BY cost DESC",
		"SELECT count(DISTINCT word) AS words, avg(amount) FILTER(WHERE active) AS mean, min(n) AS lo, max(n) AS hi FROM items",
		"SELECT count(*) AS cnt, sum(amount) AS cost, total(amount) AS tot FROM items WHERE n<0",
		"SELECT group_concat(word, ':' ORDER BY n DESC) AS words FROM items",
		"SELECT n,amount FROM items ORDER BY amount DESC NULLS FIRST,n LIMIT 2 OFFSET 1",
		"SELECT strftime('%Y-%m', '2023-12-31', '+1 day') AS month, time('12:00:00','+1 hour') AS clock",
	} {
		t.Run(q, func(t *testing.T) { compare(t, db, ref, q) })
	}
}

func TestSQLiteWrites(t *testing.T) {
	db, ref := databases(t)
	execBoth(t, db, ref, "CREATE TABLE items (n INTEGER, word TEXT)")
	execBoth(t, db, ref, "INSERT INTO items(n,word) VALUES (?,?),(?,?)", 1, "one", 2, "two")
	for _, q := range []string{
		"INSERT INTO items(n,word) VALUES (3,'three') RETURNING n,word",
		"UPDATE items SET word=upper(word) WHERE n=2 RETURNING n,word",
		"DELETE FROM items WHERE n=1 RETURNING n,word",
	} {
		compare(t, db, ref, q)
		compare(t, db, ref, "SELECT n,word FROM items ORDER BY n")
	}
	for _, q := range []string{"UPDATE items SET n=n+10 WHERE n>=2", "DELETE FROM items WHERE n>20", "DELETE FROM items WHERE TRUE"} {
		var counts [2]int64
		for i, d := range []*sql.DB{db, ref} {
			r, err := d.ExecContext(t.Context(), q)
			require.NoError(t, err, q)
			counts[i], err = r.RowsAffected()
			require.NoError(t, err, q)
		}
		require.Equal(t, counts[1], counts[0], q)
		compare(t, db, ref, "SELECT n,word FROM items ORDER BY n")
	}
}
