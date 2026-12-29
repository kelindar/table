package plan

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestQualifyIdentifier(t *testing.T) {
	for _, q := range []string{"SELECT qualify FROM t", "SELECT n AS qualify FROM t ORDER BY qualify"} {
		s := mustParse(t, q)
		assert.False(t, s.Complex, q)
	}
}

func TestParse(t *testing.T) {
	s := mustParse(t, `/* schema */ create table if not exists "my table" ("group" TEXT CHECK ("group" IN ('é,b','it''s',';')), vec VECTOR16(4));`)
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
		"SHOW TABLE": "expected SHOW TABLE STATUS",
		"EXPLAIN ANALYZE UPDATE t SET n=1 WHERE TRUE": "requires SELECT",
		"UPDATE t SET n=1":                                    "requires WHERE",
		"UPDATE t SET (n,m)=(1,2) WHERE TRUE":                 "single column",
		"SELECT * FROM information_schema.missing":            "unknown catalog",
		"SELECT * FROM db.items":                              "expected one table",
		"SELECT * FROM items NOT INDEXED":                     "expected one table",
		"SHOW STATS items":                                    "expected SHOW STATS",
		"SHOW CREATE t":                                       "expected SHOW CREATE",
		"SHOW invalid":                                        "expected SHOW TABLES",
		"CREATE INDEX t":                                      "expected CREATE TABLE",
		"CREATE TABLE IF EXISTS t(a TEXT)":                    "expected IF NOT EXISTS",
		"CREATE TABLE t":                                      "expected column list",
		"EXPLAIN FORMAT XML SELECT 1":                         "expected FORMAT JSON",
		"SELECT *":                                            "requires a table",
		"SELECT wrong.n FROM items":                           "unknown table reference",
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
		{"SELECT n FROM t", true},
		{"SELECT n+? FROM t", false},
		{"SELECT n+1 FROM t WHERE n>?", true},
	} {
		stmt := mustParse(t, tc.query)
		assert.Equal(t, tc.reusable, stmt.CacheProjection, tc.query)
	}
}

func TestMetadataSyntax(t *testing.T) {
	for q, show := range map[string]string{
		"SHOW FUNCTIONS": "functions", "SHOW FUNCTIONS FULL": "signatures",
		"SHOW CAPABILITIES": "capabilities", "SHOW STATS FROM t": "stats", "SHOW TABLE STATUS": "status",
	} {
		s := mustParse(t, q)
		assert.Equal(t, show, s.Show)
		assert.True(t, s.Query)
	}
	s := mustParse(t, "SHOW CREATE TABLE t")
	assert.True(t, s.ShowCreate)
	assert.Equal(t, "t", s.Name)
}

func TestExplainModes(t *testing.T) {
	for _, tc := range []struct {
		q                       string
		json, verbose, validate bool
	}{
		{"EXPLAIN FORMAT JSON SELECT 1", true, false, false},
		{"EXPLAIN ANALYZE VERBOSE SELECT 1", false, true, false},
		{"EXPLAIN VALIDATE INSERT INTO t(n) VALUES(1)", false, false, true},
	} {
		s := mustParse(t, tc.q)
		assert.Equal(t, tc.json, s.JSON)
		assert.Equal(t, tc.verbose, s.Verbose)
		assert.Equal(t, tc.validate, s.Validate)
		assert.Equal(t, tc.verbose, s.Analyze)
	}
}

func TestUnicodeOffsets(t *testing.T) {
	stmt := mustParse(t, "/* 雪 */ CREATE TABLE t (a TEXT CHECK (a <> '雪'), b TEXT CHECK (length(b) > 0 AND b <> 'é'))")
	assert.Equal(t, "TEXT CHECK (a <> '雪')", stmt.Schema["a"])
	assert.Equal(t, "TEXT CHECK (length(b) > 0 AND b <> 'é')", stmt.Schema["b"])
	for _, prefix := range []string{"FORMAT JSON", "ANALYZE VERBOSE", "VALIDATE"} {
		s := mustParse(t, "EXPLAIN /* 雪 */ "+prefix+" SELECT 'é' FROM t")
		assert.Equal(t, "t", s.Name)
	}
}
