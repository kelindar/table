package sql

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	textType    = "TEXT"
	integerType = "INTEGER"
)

func TestCapabilities(t *testing.T) {
	for _, q := range []string{"SHOW CAPABILITIES", "SHOW FUNCTIONS FULL", "EXPLAIN VALIDATE SELECT 2+2", "EXPLAIN ANALYZE VERBOSE SELECT 1"} {
		s, err := Parse(q)
		require.NoError(t, err)
		out, err := s.Run(t.Context(), &Engine{}, nil, true)
		require.NoError(t, err)
		assert.NotEmpty(t, out.Values)
		assert.Zero(t, len(out.Values)%len(out.Columns))
	}
}

func TestColumnStats(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t)
	_, err := columnStats(ctx, engine, "missing")
	require.Error(t, err)

	for _, query := range []string{
		"CREATE TABLE samples (n INTEGER, tag TEXT, doc JSON)",
		`INSERT INTO samples(n, tag, doc) VALUES (2,'b','{"a":1}'), (4,'b','{"a":1}')`,
		`INSERT INTO samples(tag) VALUES ('a')`,
	} {
		_, err := runSQL(t, engine, query)
		require.NoError(t, err)
	}

	out, err := runSQL(t, engine, "SHOW STATS FROM samples")
	require.NoError(t, err)
	assert.Equal(t, []any{
		"doc", "JSON", int64(3), int64(1), int64(1), nil, nil, nil,
		"n", integerType, int64(3), int64(1), int64(2), int64(2), int64(4), 3.0,
		"tag", textType, int64(3), int64(0), int64(2), "a", "b", nil,
	}, out.Values)

	for _, opts := range []Options{{MaxScannedRows: 2}, {MaxBufferedRows: 4}, {MaxGroups: 1}} {
		engine.Options = opts
		out, err := runSQL(t, engine, "SHOW STATS FROM samples")
		assert.ErrorContains(t, err, "exceeds")
		assert.Empty(t, out.Values)
	}
}

func TestTableDescription(t *testing.T) {
	engine, _ := testEngine(t)
	_, err := runSQL(t, engine, "CREATE TABLE docs (z TEXT, a INTEGER)")
	require.NoError(t, err)
	desc, err := runSQL(t, engine, "DESC docs")
	require.NoError(t, err)
	assert.Equal(t, []any{"_id", textType, "a", integerType, "z", textType}, desc.Values)
	create, err := runSQL(t, engine, "SHOW CREATE TABLE docs")
	require.NoError(t, err)
	assert.Equal(t, []any{"docs", `CREATE TABLE "docs" ("a" INTEGER, "z" TEXT)`}, create.Values)
	plan, err := runSQL(t, engine, "EXPLAIN FORMAT JSON SELECT * FROM docs WHERE _id=?")
	require.NoError(t, err)
	require.Len(t, plan.Values, 1)
	data, ok := plan.Values[0].([]byte)
	require.True(t, ok)
	assert.JSONEq(t, `{"table":"docs","steps":["SEARCH docs USING _id (1 keys)"],"id_keys":1}`, string(data))
}

func TestExtremeMean(t *testing.T) {
	engine, _ := testEngine(t)
	_, err := runSQL(t, engine, "CREATE TABLE extremes (x REAL)")
	require.NoError(t, err)
	_, err = runSQL(t, engine, "INSERT INTO extremes(x) VALUES (1.7976931348623157e308),(-1.7976931348623157e308)")
	require.NoError(t, err)
	out, err := runSQL(t, engine, "SHOW STATS FROM extremes")
	require.NoError(t, err)
	require.Len(t, out.Values, 8)
	assert.Equal(t, []any{-math.MaxFloat64, math.MaxFloat64, 0.0}, out.Values[5:])
}
