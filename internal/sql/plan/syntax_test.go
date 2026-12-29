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
		"SELECT try_cast(try_cast(n AS TEXT) AS INTEGER) FROM t",
		"SELECT try_cast(n AS INTEGER),sum(n) OVER w FROM t WINDOW w AS (ORDER BY n)",
		"SELECT group_concat(try_cast(n AS TEXT) ORDER BY n),try_cast FROM t GROUP BY try_cast",
		"SELECT group_concat(n ORDER BY n) FROM t",
		"SELECT name FROM t WHERE name ILIKE 'a%'",
		"SELECT 'ilike :x'",
		"SELECT ':p' NOT ILIKE :pattern",
		"UPDATE items SET n=:v WHERE TRUE ORDER BY n LIMIT :max",
		"DELETE FROM items WHERE TRUE LIMIT 2",
	} {
		mustParse(t, q)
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
		stmt := mustParse(t, q)
		require.Equal(t, want, stmt.NumInput(), q)
	}
}

func TestArguments(t *testing.T) {
	n := driver.NamedValue{Name: "n", Value: int64(1)}
	p := driver.NamedValue{Value: int64(2)}
	unused := driver.NamedValue{Name: "x"}
	s := mustParse(t, "SELECT :n, ?, :n")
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
	positional := mustParse(t, "SELECT ?")
	got, err = positional.Arguments([]driver.NamedValue{p})
	require.NoError(t, err)
	assert.Equal(t, []driver.NamedValue{p}, got)
	for message, args := range map[string][]driver.NamedValue{
		"unexpected named argument": {n},
		"too many SQL arguments":    {p, p},
		"expected 1 parameters":     nil,
	} {
		t.Run(message, func(t *testing.T) {
			_, err := positional.Arguments(args)
			assert.ErrorContains(t, err, message)
		})
	}
}

func TestUpdateBindings(t *testing.T) {
	stmt := mustParse(t, "UPDATE items SET n=? WHERE name NOT ILIKE :p AND tag='東京' ORDER BY n LIMIT :n RETURNING n+:n")
	require.NotNil(t, stmt.Window)
	assert.Equal(t, "?", stmt.Window.LimitExpr.String())
	assert.Equal(t, []string{"", "p", "n", "n"}, stmt.names)
	assert.Contains(t, stmt.Node.String(), "NOT LIKE")
	assert.Contains(t, stmt.Node.String(), "東京")
	assert.Contains(t, stmt.Node.String(), "RETURNING")
}

func TestBindingOrder(t *testing.T) {
	stmt := mustParse(t, "SELECT ?, :n, '雪 :n', @m, :n, ?, $m /* :other */")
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
	_, err := stmt.Arguments([]driver.NamedValue{n, m, a})
	assert.ErrorContains(t, err, "missing positional argument")
}

func TestOrderedArguments(t *testing.T) {
	stmt := mustParse(t, "SELECT :n, ?, @m")
	args := []driver.NamedValue{{Name: "n"}, {Value: int64(2)}, {Name: "m"}}
	got, err := stmt.Arguments(args)
	require.NoError(t, err)
	assert.Same(t, &args[0], &got[0])
	stmt = mustParse(t, "SELECT :n, ?, @n")
	_, err = stmt.Arguments([]driver.NamedValue{args[0], args[1], args[0]})
	assert.ErrorContains(t, err, "duplicate argument")
}
