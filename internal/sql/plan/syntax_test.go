package plan

import (
	"database/sql/driver"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSyntax(t *testing.T) {
	for _, q := range []string{
		"SELECT try_cast(abs(n) AS INTEGER) FROM t",
		"SELECT group_concat(n ORDER BY n) FROM t",
		"SELECT name FROM t WHERE name ILIKE 'a%'",
		"SELECT 'ilike :x'",
		"SELECT ':p' NOT ILIKE :pattern",
		"UPDATE items SET n=:v WHERE TRUE ORDER BY n LIMIT :max",
		"DELETE FROM items WHERE TRUE LIMIT 2",
	} {
		_, err := Parse(q)
		require.NoError(t, err, q)
	}
}

func TestParameterCount(t *testing.T) {
	for q, want := range map[string]int{
		"SELECT ':x', :x, :x, ?, @y /* ? */":     3,
		"SELECT ?,'??',?":                        2,
		"UPDATE items SET a=? WHERE n>? LIMIT ?": 3,
		"SELECT ?, :n, ?, @n, ?":                 4,
		`SELECT '?', "?"`:                        0,
		"SELECT '?' AS [??], ? /* ? */ -- ?":     1,
		"SELECT `?`, ?":                          1,
		"EXPLAIN SELECT ?":                       -1,
		"UPDATE items SET n=? WHERE name NOT ILIKE :p ORDER BY n LIMIT :n RETURNING n+:n": 3,
		"SELECT 1": 0,
	} {
		stmt, err := Parse(q)
		require.NoError(t, err, q)
		require.Equal(t, want, stmt.NumInput(), q)
	}
}

func TestArguments(t *testing.T) {
	n := driver.NamedValue{Name: "n", Value: int64(1)}
	p := driver.NamedValue{Value: int64(2)}
	unused := driver.NamedValue{Name: "x"}
	s, err := Parse("SELECT :n, ?, :n")
	require.NoError(t, err)
	got, err := s.Arguments([]driver.NamedValue{p, n})
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.Equal(t, []any{n.Value, p.Value, n.Value}, []any{got[0].Value, got[1].Value, got[2].Value})
	for message, args := range map[string][]driver.NamedValue{
		"duplicate argument": {n, n},
		"missing positional": {n},
		"missing argument":   {p},
		"unused argument":    {p, n, unused},
		"too many arguments": {n, p, p},
	} {
		t.Run(message, func(t *testing.T) {
			_, err := s.Arguments(args)
			assert.ErrorContains(t, err, message)
		})
	}
	_, err = (&Statement{}).Arguments([]driver.NamedValue{n})
	assert.ErrorContains(t, err, "unexpected named argument")
}

func TestUpdateBindings(t *testing.T) {
	stmt, err := Parse("UPDATE items SET n=? WHERE name NOT ILIKE :p AND tag='東京' ORDER BY n LIMIT :n RETURNING n+:n")
	require.NoError(t, err)
	require.NotNil(t, stmt.Window)
	assert.Equal(t, "?", stmt.Window.LimitExpr.String())
	assert.Equal(t, []string{"", "p", "n", "n"}, stmt.names)
	assert.Contains(t, stmt.Node.String(), "NOT LIKE")
	assert.Contains(t, stmt.Node.String(), "東京")
	assert.Contains(t, stmt.Node.String(), "RETURNING")
}

func TestBindingOrder(t *testing.T) {
	stmt, err := Parse("SELECT ?, :n, '雪 :n', @m, :n, ?, $m /* :other */")
	require.NoError(t, err)
	require.Equal(t, 4, stmt.NumInput())
	n := driver.NamedValue{Name: "n", Value: int64(1)}
	m := driver.NamedValue{Name: "m", Value: int64(2)}
	a := driver.NamedValue{Value: int64(3)}
	b := driver.NamedValue{Value: int64(4)}
	for _, args := range [][]driver.NamedValue{{m, a, n, b}, {a, b, n, m}, {n, m, a, b}} {
		got, err := stmt.Arguments(args)
		require.NoError(t, err)
		assert.Equal(t, []driver.NamedValue{a, n, m, n, b, m}, got)
		clear(got)
	}
	_, err = stmt.Arguments([]driver.NamedValue{n, m, a})
	assert.ErrorContains(t, err, "missing positional argument")
}
