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
