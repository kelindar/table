package schema

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckSchema(t *testing.T) {
	for _, decl := range []string{
		"ENUM('a','b')", "TEXT IN ()", "TEXT IN ('a',)", "TEXT IN ('a','a')", "TEXT IN ('x' 'y')", "TEXT IN ('a)", "TEXT IN ('\xff')", "TEXT IN 'a'", "TEXT IN ('a') trailing",
		"INTEGER CHECK (y > 0)", "INTEGER CHECK x > 0", "INTEGER CHECK (x > 0", "INTEGER CHECK ()", "INTEGER CHECK (x > 0 OR)", "INTEGER CHECK ((x > 0)", "INTEGER CHECK (length(x) = 1)",
		"INTEGER BETWEEN 2 OR 3", "INTEGER BETWEEN 2 AND 'x'", "INTEGER > 1.5", "INTEGER LIKE 1", "REAL = NaN", "REAL > 1e1000", "BOOLEAN = 1", "DATETIME > 'no'", "JSON = 1", "BLOB IN (1)", "TEXT CHECK (length(x > 0)", "INTEGER CHECK (" + strings.Repeat("(", 66) + "x > 0" + strings.Repeat(")", 67), "INTEGER CHECK (" + strings.Repeat("x > 0 AND ", 256) + "x > 0)",
	} {
		_, _, err := Compile(map[string]string{"x": decl})
		assert.ErrorIs(t, err, ErrInvalid, decl)
	}
	s, _, err := Compile(map[string]string{"a.b": "text in ('yes','it''s ok')"})
	require.NoError(t, err)
	assert.Equal(t, `TEXT CHECK ("a.b" IN ('yes','it''s ok'))`, s["a.b"])
	again, _, err := Compile(s)
	assert.NoError(t, err)
	assert.Equal(t, s, again)
}

func TestExpressionBounds(t *testing.T) {
	for _, decl := range []string{"INTEGER CHECK (x+1>0) OR TRUE", "INTEGER CHECK (x * ? > 0)", "INTEGER CHECK (x+y>1)", "INTEGER CHECK (x + 1)", "INTEGER CHECK (x + 1>0);", "TEXT CHECK (lower(name)=x)"} {
		_, _, err := Compile(map[string]string{"x": decl})
		assert.ErrorIs(t, err, ErrInvalid, decl)
	}
}

// Persisted schemas are compiled again when a table is opened. Both the
// declaration and dictionary codes must survive that round trip.
func FuzzColumnCheck(f *testing.F) {
	for _, seed := range [][2]string{
		{"order", "text in ('z','a','it''s','')"},
		{"name", "TEXT CHECK (name IN ('A','B') OR length(name) = 4)"},
		{"n", "INTEGER CHECK (n > -1 AND n != 4)"},
		{"x", "REAL BETWEEN -.1 AND +3e2"},
		{"start", "DATETIME >= '2025-01-01T00:00:00Z'"},
		{"enabled", "BOOLEAN = true"},
		{"amount", "INTEGER CHECK (amount % 2 = 0)"},
		{"v", "vector32(3)"},
		{"a\"b", "text IN ('one','two')"},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, id, decl string) {
		if id == "" || !utf8.ValidString(id) || len(id)+len(decl) > 4096 {
			t.Skip()
		}
		name, def := parseColumn(id, decl)
		if name == "" {
			return
		}
		again, stored := storedColumn(id, name)
		require.Equal(t, name, again)
		assert.Equal(t, def.Kind, stored.Kind)
		assert.Equal(t, def.Labels, stored.Labels)
		assert.Equal(t, def.IDs, stored.IDs)
		for i, label := range stored.Labels {
			require.Contains(t, stored.IDs, label)
			assert.Equal(t, i, stored.IDs[label])
		}
	})
}

func TestPredicates(t *testing.T) {
	for _, tc := range []struct {
		decl    string
		yes, no Cell
	}{
		{"INTEGER CHECK (x % 2 = 0)", Cell{Type: Integer, Integer: 2}, Cell{Type: Integer, Integer: 1}},
		{"REAL BETWEEN 1 AND 2", Cell{Type: Real, Number: 1.5}, Cell{Type: Real, Number: 3}},
		{"INTEGER IN (1,3)", Cell{Type: Integer, Integer: 3}, Cell{Type: Integer, Integer: 2}},
		{"TEXT CHECK (length(x) = 1 OR x LIKE 'abc%')", Cell{Type: Text, Text: "\u754c"}, Cell{Type: Text, Text: "ab"}},
		{"BLOB CHECK (length(x) = 2)", Cell{Type: Blob, Text: "ab"}, Cell{Type: Blob, Text: "abc"}},
	} {
		t.Run(tc.decl, func(t *testing.T) {
			_, d := parseColumn("x", tc.decl)
			require.NotZero(t, d.Kind)
			assert.True(t, d.Accepts(tc.yes))
			assert.False(t, d.Accepts(tc.no))
		})
	}
}
