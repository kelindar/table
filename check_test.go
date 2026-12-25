package table

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestColumnChecks(t *testing.T) {
	for _, tc := range []struct {
		decl    string
		yes, no any
	}{
		{"INTEGER BETWEEN -1 AND 5", 5, 6},
		{"INTEGER CHECK (10 / x > 1)", 2, 0},
		{"INTEGER CHECK (x + 1 > 0)", 2, int64(9223372036854775807)},
		{"BLOB CHECK (length(x) % 2 = 0)", []byte{1, 2}, []byte{1}},
		{"TEXT CHECK (lower(x) IN ('one','two'))", "ONE", "three"},
		{"INTEGER CHECK (x > 9007199254740992)", int64(9007199254740993), int64(9007199254740992)},
		{"INTEGER IN (-2,4,6)", -2, 5},
		{"REAL >= -1.5e1", -15, -15.1},
		{"BOOLEAN = TRUE", true, false},
		{"BOOLEAN != false", true, false},
		{"DATETIME < '1970-01-01T00:00:00Z'", time.Unix(-1, 0), time.Unix(0, 0)},
		{"TEXT LIKE 'a._%'", "a.界\n", "abX"},
		{"TEXT BETWEEN 'a' AND 'z'", "m", "Z"},
		{"TEXT CHECK (length(x) <= 2)", "é界", "abc"},
		{"BLOB CHECK (length(x) IN (0,2))", []byte{0, 255}, []byte{1}},
		{"TEXT CHECK (x IN ('a','b') OR x LIKE 'c%')", "cc", "d"},
		{"INTEGER CHECK (x = 0 OR x BETWEEN 3 AND 5 AND x != 4)", 0, 4},
		{"INTEGER CHECK ((x = 0 OR x BETWEEN 3 AND 5) AND x != 0)", 3, 0},
	} {
		t.Run(tc.decl, func(t *testing.T) {
			schema, defs, err := Schema{"x": tc.decl}.compile()
			require.NoError(t, err)
			again, _, err := schema.compile()
			require.NoError(t, err)
			assert.Equal(t, schema, again)
			r := Row{schema: defs}
			require.NoError(t, r.Set("x", tc.yes))
			assert.ErrorIs(t, r.Set("x", tc.no), ErrInvalidValue)
			tbl := Table{fields: defs}
			v, ok := cellFrom(tc.no, defs["x"])
			require.True(t, ok)
			assert.ErrorIs(t, tbl.validateValue("x", v), ErrInvalidSegment)
			raw, err := r.MarshalJSON()
			require.NoError(t, err)
			copy := Row{schema: defs}
			assert.NoError(t, copy.UnmarshalJSON(raw))
		})
	}
}

func TestCheckSchema(t *testing.T) {
	for _, decl := range []string{
		"ENUM('a','b')", "TEXT IN ()", "TEXT IN ('a',)", "TEXT IN ('a','a')", "TEXT IN ('x' 'y')", "TEXT IN ('a)", "TEXT IN ('\xff')", "TEXT IN 'a'", "TEXT IN ('a') trailing",
		"INTEGER CHECK (y > 0)", "INTEGER CHECK x > 0", "INTEGER CHECK (x > 0", "INTEGER CHECK ()", "INTEGER CHECK (x > 0 OR)", "INTEGER CHECK ((x > 0)", "INTEGER CHECK (length(x) = 1)",
		"INTEGER BETWEEN 2 OR 3", "INTEGER BETWEEN 2 AND 'x'", "INTEGER > 1.5", "INTEGER LIKE 1", "REAL = NaN", "REAL > 1e1000", "BOOLEAN = 1", "DATETIME > 'no'", "JSON = 1", "BLOB IN (1)", "TEXT CHECK (length(x > 0)", "INTEGER CHECK (" + strings.Repeat("(", 66) + "x > 0" + strings.Repeat(")", 67), "INTEGER CHECK (" + strings.Repeat("x > 0 AND ", 256) + "x > 0)",
	} {
		_, _, err := Schema{"x": decl}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema, decl)
	}
	s, _, err := Schema{"a.b": "text in ('yes','it''s ok')"}.compile()
	require.NoError(t, err)
	assert.Equal(t, `TEXT CHECK ("a.b" IN ('yes','it''s ok'))`, s["a.b"])
	again, _, err := s.compile()
	assert.NoError(t, err)
	assert.Equal(t, s, again)
}

func TestCheckEdits(t *testing.T) {
	r := Row{schema: mustFields(Schema{"x": "INTEGER >= 1", "y": "TEXT"})}
	require.NoError(t, r.Set("x", 2))
	assert.ErrorIs(t, r.UnmarshalJSON([]byte(`{"y":"new","x":0}`)), ErrInvalidValue)
	raw, err := r.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":2}`, string(raw))
}

func TestEnumUpgrade(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	legacy := Schema{"status": "ENUM('new','done')"}
	server.PutObject("upgrade/tables/items/schema.bin", mustPackSchema(t, legacy))
	m := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "old"}, Existence: existenceVisible, Field: "status", Value: cell{Type: 4, Number: 1}}
	data, err := codec.Pack(objectSegment, segment{ID: "old", SchemaHash: schemaHash(legacy), Mutations: []mutation{m}})
	require.NoError(t, err)
	server.PutObject("upgrade/tables/items/segments/old.bin", data)
	s, err := New("s3://table-test/upgrade", WithBucket(bucket))
	require.NoError(t, err)
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	tbl, err := s.Open(ctx, "items", Schema{"status": "TEXT IN ('new','done')"})
	require.NoError(t, err)
	assert.Equal(t, "TEXT CHECK (status IN ('new','done'))", tbl.Schema()["status"])
	row, err := tbl.Read(ctx, "row")
	require.NoError(t, err)
	label, ok := row.Get[string]("status")
	assert.True(t, ok)
	assert.Equal(t, "done", label)
	_, receipt := writeValues(t, tbl, ctx, "row", map[string]any{"status": "new"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, tbl.writeCheckpoint(ctx))
}

func TestExpressionCheck(t *testing.T) {
	schema := Schema{"x": "INTEGER CHECK (x % 2 = 0 AND x * 2 < 100)", "name": "TEXT CHECK (lower(name) = name AND length(name) > 0)"}
	canonical, defs, err := schema.compile()
	require.NoError(t, err)
	again, _, err := canonical.compile()
	require.NoError(t, err)
	assert.Equal(t, canonical, again)
	for i := range 4 {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			t.Parallel()
			row := Row{schema: defs}
			for range 50 {
				assert.NoError(t, row.Set("x", 42))
				assert.ErrorIs(t, row.Set("x", 43), ErrInvalidValue)
				assert.NoError(t, row.Set("name", "abc"))
				assert.ErrorIs(t, row.Set("name", "Abc"), ErrInvalidValue)
			}
		})
	}
}

func TestExpressionBounds(t *testing.T) {
	for _, decl := range []string{"INTEGER CHECK (x+1>0) OR TRUE", "INTEGER CHECK (x * ? > 0)", "INTEGER CHECK (x+y>1)", "INTEGER CHECK (x + 1)", "INTEGER CHECK (x + 1>0);", "TEXT CHECK (lower(name)=x)"} {
		_, _, err := Schema{"x": decl}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema, decl)
	}
}

func BenchmarkColumnCheck(b *testing.B) {
	for _, tc := range []struct {
		name, decl string
		input      any
	}{
		{"range", "INTEGER BETWEEN 1 AND 100", int64(42)},
		{"compound", "INTEGER CHECK (x = -1 OR x BETWEEN 1 AND 100 AND x != 50)", int64(42)},
		{"text", "TEXT CHECK (length(x) BETWEEN 1 AND 12 AND x LIKE 'A%')", "Ada"},
		{"expr-range", "INTEGER CHECK (x + 0 BETWEEN 1 AND 100)", int64(42)},
		{"expr-text", "TEXT CHECK (lower(x) LIKE 'a%')", "Ada"},
		{"dictionary", "TEXT IN ('Ada','Bob')", "Ada"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, defs, err := Schema{"x": tc.decl}.compile()
			if err != nil {
				b.Fatal(err)
			}
			row := Row{schema: defs}
			b.ReportAllocs()
			for b.Loop() {
				if err := row.Set("x", tc.input); err != nil {
					b.Fatal(err)
				}
			}
		})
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
		assert.Equal(t, def.kind, stored.kind)
		assert.Equal(t, def.labels, stored.labels)
		assert.Equal(t, def.ids, stored.ids)
		for i, label := range stored.labels {
			require.Contains(t, stored.ids, label)
			assert.Equal(t, i, stored.ids[label])
		}
	})
}
