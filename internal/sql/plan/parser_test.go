package plan

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQualifyIdentifier(t *testing.T) {
	for _, q := range []string{"SELECT qualify FROM t", "SELECT n AS qualify FROM t ORDER BY qualify"} {
		s, err := Parse(q)
		require.NoError(t, err, q)
		assert.False(t, s.Complex, q)
	}
}

func TestParse(t *testing.T) {
	s, err := Parse(`/* schema */ create table if not exists "my table" ("group" TEXT CHECK ("group" IN ('é,b','it''s',';')), vec VECTOR16(4));`)
	require.NoError(t, err)
	assert.Equal(t, "my table", s.Name)
	assert.Equal(t, `TEXT CHECK ("group" IN ('é,b','it''s',';'))`, s.Schema["group"])
	assert.Equal(t, "VECTOR16(4)", s.Schema["vec"])
	for _, q := range []string{"", "SHOW TABLES; DROP TABLE x", "SHOW TABLES extra", "DESCRIBE", "DESC ''", "CREATE TABLE t(a TEXT,a REAL)", "CREATE TABLE t(_id TEXT)", "CREATE TABLE t(a ENUM('a',))", "CREATE TABLE t(a TEXT NOT NULL)", "CREATE TABLE t(a INTEGER CHECK a > 0)", "CREATE TABLE t(a INTEGER CHECK (a > 0", "CREATE TABLE t(a VECTOR8(2,3))", "SELECT * FROM a JOIN b", "REPLACE INTO t(a) VALUES (1)", "DELETE FROM t LIMIT 1"} {
		_, err := Parse(q)
		assert.Error(t, err, q)
	}
}

func TestRejectedSQL(t *testing.T) {
	for q, message := range map[string]string{
		"SHOW STATS items":                 "expected SHOW STATS",
		"SHOW CREATE t":                    "expected SHOW CREATE",
		"SHOW invalid":                     "expected SHOW TABLES",
		"CREATE INDEX t":                   "expected CREATE TABLE",
		"CREATE TABLE IF EXISTS t(a TEXT)": "expected IF NOT EXISTS",
		"CREATE TABLE t":                   "expected column list",
		"EXPLAIN FORMAT XML SELECT 1":      "expected FORMAT JSON",
		"SELECT *":                         "requires a table",
		"SELECT wrong.n FROM items":        "unknown table reference",
		"SELECT * FROM information_schema.tables WHERE _id=?": "unknown catalog column",
		"INSERT INTO t(n) SELECT *":                           "requires a table",
		"UPDATE t SET n=1 WHERE TRUE ORDER BY n":              "requires LIMIT",
		"DELETE FROM t WHERE TRUE ORDER BY n":                 "expected LIMIT",
		"DROP TABLE t":                                        "unsupported SQL statement",
	} {
		t.Run(q, func(t *testing.T) {
			_, err := Parse(q)
			assert.ErrorContains(t, err, message)
		})
	}
}

func TestGroupCache(t *testing.T) {
	for _, tc := range []struct {
		query    string
		reusable bool
	}{
		{"SELECT DISTINCT n FROM t WHERE n > ? ORDER BY 1 LIMIT ? OFFSET ?", true},
		{"SELECT sum(n) FROM t WHERE n > ? AND n < ? GROUP BY x HAVING sum(n)>2", true},
		{"SELECT DISTINCT ? FROM t WHERE n = ?", false},
		{"SELECT DISTINCT datetime('now') FROM t", false},
		{"SELECT DISTINCT CURRENT_TIMESTAMP FROM t", false},
		{"SELECT DISTINCT cosine_distance(vec, ?) FROM t", false},
		{"SELECT count(*) FROM t WHERE n = ? GROUP BY ?", false},
		{"SELECT count(*) FROM t WHERE n = ? GROUP BY x HAVING sum(n)>?", false},
		{"SELECT sum(n) FROM t WHERE n = ? GROUP BY x ORDER BY sum(n)+?", false},
		{"SELECT DISTINCT x FROM t WHERE EXISTS (SELECT 1 FROM u)", false},
		{"SELECT n FROM t", false},
	} {
		stmt, err := Parse(tc.query)
		require.NoError(t, err, tc.query)
		assert.Equal(t, tc.reusable, stmt.CacheGroup, tc.query)
	}
}
