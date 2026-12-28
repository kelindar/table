package table

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStableFieldTypes(t *testing.T) {
	const path = "github.com/kelindar/table"
	assert.Equal(t, path, reflect.TypeFor[Type]().PkgPath())
	assert.Equal(t, path, reflect.TypeFor[Schema]().PkgPath())
	assert.Equal(t, []Type{1, 2, 3, 6, 7, 8, 133, 129, 132, 131}, []Type{
		TypeText, TypeReal, TypeDateTime, TypeInteger, TypeBoolean, TypeJSON,
		TypeVector8, TypeVector16, TypeVector4, TypeBlob,
	})
	assert.Equal(t, Type(4), Type(column.Dictionary))
}

func mustFields(s Schema) fields {
	_, defs, err := s.compile()
	if err != nil {
		panic(err)
	}
	return defs
}

const (
	textType         = "TEXT"
	legacyVectorType = "VECTOR(2)"

	vec16Single = "VECTOR16(1)"
	statusField = "status"
)

func TestSchemaTypes(t *testing.T) {
	for _, decl := range []string{"ENUM", "enum()", "ENUM('a',)", "ENUM('a','a')", "ENUM('x' 'y')", "ENUM('a)", "ENUM(a)", "ENUM('a')x", "enum('a','\xff')", "vector", legacyVectorType, "VECTOR64(2)", "vector16(0)", "vector(0)", "VECTOR(-1)", "vector(1.5)", "vector(1,2)", "TEXT()", "select"} {
		t.Run(decl, func(t *testing.T) {
			_, _, err := Schema{"x": decl}.compile()
			assert.ErrorIs(t, err, ErrInvalidSchema)
		})
	}
	for _, k := range []Type{TypeText, TypeReal, TypeDateTime, 4} {
		data, err := codec.Pack(1, map[string]Type{"a": k})
		require.NoError(t, err)
		s, _, err := decodeSchemaObject(data)
		if k == 4 {
			assert.ErrorIs(t, err, ErrInvalidSchema)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, []string{"", textType, realType, dateTimeType}[k], s["a"])
		data[10]++
		_, _, err = decodeSchemaObject(data)
		assert.Error(t, err)
	}
}

func TestTypedRows(t *testing.T) {
	ctx := context.Background()
	_, bucket := testBucket(t)
	open := func() *Store {
		s := mustStore(t, "s3://table-test/typed", WithBucket(bucket))
		return s
	}
	store := open()
	schema := Schema{"v": " vector16 ( 02 ) ", "s": " text check (s in ('it''s, ok', 'Done')) "}
	tbl, err := store.Open(ctx, "items", schema)
	require.NoError(t, err)
	canonical := Schema{"v": vec16Pair, "s": "TEXT CHECK (s IN ('it''s, ok','Done'))"}
	assert.Equal(t, canonical, tbl.Schema())
	mustOpen(ctx, t, store, "items", canonical)
	for _, other := range []Schema{{"s": "TEXT IN ('Done','it''s, ok')", "v": vec16Pair}, {"s": canonical["s"], "v": "VECTOR16(3)"}} {
		_, err = store.Open(ctx, "items", other)
		assert.ErrorIs(t, err, ErrInvalidSchema)
		assert.NotEqual(t, schemaHash(canonical), schemaHash(other))
	}
	input := []float32{1, -2}
	created, receipt := tbl.Insert(ctx, func(r *Row) error {
		if err := r.Set("s", "Done"); err != nil {
			return err
		}
		return r.Set("v", input)
	})
	require.NoError(t, receipt.Wait())
	input[0] = 3
	assertTypedRow(t, created)
	snapshot := mustRead(ctx, t, tbl, created.ID())
	raw, err := snapshot.unpack(new(row.Buffer))
	require.NoError(t, err)
	assert.JSONEq(t, `{"s":1,"v":0}`, string(raw))
	assertTypedRow(t, snapshot)
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, store.Close(ctx))
	store = open()
	tbl = mustOpen(ctx, t, store, "items", nil)
	snapshot = mustRead(ctx, t, tbl, created.ID())
	assertTypedRow(t, snapshot)
	require.NoError(t, store.Close(ctx))
}

func assertTypedRow(t *testing.T, r Row) {
	t.Helper()
	label, ok := r.Get[string]("s")
	assert.True(t, ok)
	assert.Equal(t, "Done", label)
	v, ok := r.Get[[]float32]("v")
	require.True(t, ok)
	assert.Equal(t, []float32{1, -2}, v)
	v[0] = 9
	a, ok := r.Get[any]("v")
	assert.True(t, ok)
	assert.Equal(t, []float32{1, -2}, a)
	b, ok := r.Get[jsontext.Value]("v")
	assert.True(t, ok)
	assert.JSONEq(t, `"ADwAwA=="`, string(b))
	raw, err := r.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"s":"Done","v":"ADwAwA=="}`, string(raw))
	require.NoError(t, r.UnmarshalJSON(raw))
}

func TestTypedValidation(t *testing.T) {
	defs := mustFields(Schema{"s": "TEXT IN ('a','A')", "v": vec16Single})
	r := Row{schema: defs}
	for _, v := range []any{1, "b", jsontext.Value("0")} {
		assert.ErrorIs(t, r.Set("s", v), ErrInvalidValue)
	}
	for _, v := range []any{1, []float32{}, []float32{1, 2}, []float32{float32(math.Inf(1))}, []float32{float32(math.NaN())}, jsontext.Value(`"123"`), jsontext.Value(`"!!!!!!!!"`), jsontext.Value(`"AACAfw=="`)} {
		assert.ErrorIs(t, r.Set("v", v), ErrInvalidValue)
	}
	require.NoError(t, r.UnmarshalJSON([]byte(`{"s":"A","v":"ADw="}`)))
	r.maxValueBytes = 1
	assert.ErrorIs(t, r.Set("v", []float32{1}), ErrTooLarge)
	assert.False(t, column.ValidValue(defs["v"], cell{Type: column.Vector16, Text: "bad"}, 0))
	for _, n := range []float64{-1, 0.5, 2, math.NaN()} {
		assert.False(t, column.ValidValue(defs["s"], cell{Type: column.Dictionary, Number: n}, 0))
	}
	r = Row{schema: defs, payload: []byte(`{"s":-1}`)}
	_, err := r.MarshalJSON()
	assert.ErrorIs(t, err, ErrInvalidValue)
}

func TestStoredSchema(t *testing.T) {
	stored := Schema{"s": "ENUM('on','off')"}
	canonical, defs, err := decodeSchemaObject(mustPackSchema(t, stored))
	require.NoError(t, err)
	assert.Equal(t, Schema{"s": "TEXT CHECK (s IN ('on','off'))"}, canonical)

	wire := Schema{"s": stored["s"]}
	assert.Equal(t, schemaHash(wire), defs.hash(canonical))
	for _, name := range stored {
		_, _, err := Schema{"x": name}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema, name)
	}
	for _, bad := range []string{"ENUM('a','a')", "VECTOR(0)"} {
		_, _, err := decodeSchemaObject(mustPackSchema(t, Schema{"x": bad}))
		assert.ErrorIs(t, err, ErrInvalidSchema, bad)
	}
}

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

			v, ok := column.CellFrom(tc.no, defs["x"])
			require.True(t, ok)
			assert.False(t, column.ValidValue(defs["x"], v, 0))
			raw, err := r.MarshalJSON()
			require.NoError(t, err)
			decoded := Row{schema: defs}
			assert.NoError(t, decoded.UnmarshalJSON(raw))
		})
	}
}

func TestCheckEdits(t *testing.T) {
	r := Row{schema: mustFields(Schema{"x": "INTEGER >= 1", "y": textType})}
	require.NoError(t, r.Set("x", 2))
	assert.ErrorIs(t, r.UnmarshalJSON([]byte(`{"y":"new","x":0}`)), ErrInvalidValue)
	raw, err := r.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":2}`, string(raw))
}

func TestEnumUpgrade(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	legacy := Schema{statusField: "ENUM('new','done')"}
	server.PutObject("upgrade/tables/items/schema.bin", mustPackSchema(t, legacy))
	m := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "old"}, Existence: existenceVisible, Field: statusField, Value: cell{Type: 4, Number: 1}}
	data, err := codec.Pack(objectSegment, segment{ID: "old", SchemaHash: schemaHash(legacy), Mutations: []mutation{m}})
	require.NoError(t, err)
	server.PutObject("upgrade/tables/items/segments/old.bin", data)
	s := mustStore(t, "s3://table-test/upgrade", WithBucket(bucket))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	tbl := mustOpen(ctx, t, s, "items", Schema{statusField: "TEXT IN ('new','done')"})
	assert.Equal(t, "TEXT CHECK (status IN ('new','done'))", tbl.Schema()[statusField])
	row := mustRead(ctx, t, tbl, "row")
	label, ok := row.Get[string](statusField)
	assert.True(t, ok)
	assert.Equal(t, "done", label)
	_, receipt := writeValues(t, tbl, ctx, "row", map[string]any{statusField: "new"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, tbl.writeCheckpoint(ctx))

	peer := mustStore(t, "s3://table-test/upgrade", WithBucket(bucket))
	defer func() { assert.NoError(t, peer.Close(ctx)) }()
	reopened := mustOpen(ctx, t, peer, "items", nil)
	require.Equal(t, tbl.hash, reopened.hash)
	require.Empty(t, reopened.fields[statusField].Stored)
	got := mustRead(ctx, t, reopened, "row")
	label, ok = got.Get[string](statusField)
	require.True(t, ok)
	require.Equal(t, "new", label)
}

func TestExpressionCheck(t *testing.T) {
	schema := Schema{"x": "INTEGER CHECK (x % 2 = 0 AND x * 2 < 100)", nameField: "TEXT CHECK (lower(name) = name AND length(name) > 0)"}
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
				assert.NoError(t, row.Set(nameField, "abc"))
				assert.ErrorIs(t, row.Set(nameField, "Abc"), ErrInvalidValue)
			}
		})
	}
}

func BenchmarkColumnCheck(b *testing.B) {
	for _, tc := range []struct {
		name, decl string
		input      any
	}{
		{"range", "INTEGER BETWEEN 1 AND 100", int64(42)},
		{"compound", "INTEGER CHECK (x = -1 OR x BETWEEN 1 AND 100 AND x != 50)", int64(42)},
		{"pattern", "TEXT CHECK (length(x) BETWEEN 1 AND 12 AND x LIKE 'A%')", "Ada"},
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

func schemaHash(s Schema) uint64                             { return column.Hash(s, nil) }
func decodeSchemaObject(data []byte) (Schema, fields, error) { return column.Decode(data) }

func TestSchemaHash(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
		hash   uint64
	}{
		{name: "no fields", hash: 0xc44bdff4074eecdb},
		{name: "scalar", schema: Schema{"a": textType}, hash: 0x7a513a99e57d087e},
		{name: "mixed", schema: Schema{"z": realType, "a": dateTimeType}, hash: 0x82bf67602b1d2cd},
		{name: "long", schema: Schema{strings.Repeat("field", 512): "ENUM('a')"}, hash: 0x30f1510dae66bc9a},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.Equal(t, tc.hash, schemaHash(tc.schema)) })
	}
}

func TestSchemaRoundTrip(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	store := mustStore(t, "s3://table-test/schema-round-trip", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", schema)
	object, found := server.GetObject("schema-round-trip/tables/items/schema.bin")
	require.True(t, found)
	var disk diskSchema
	require.NoError(t, codec.Unpack(schemaTag, object.Content, &disk))
	persisted := disk.Columns
	require.Equal(t, table.hash, disk.Hash)
	assert.Equal(t, schema, persisted)
	assert.Equal(t, schemaHash(persisted), table.hash)
	delete(schema, nameField)
	assert.Contains(t, table.Schema(), nameField)
	require.NoError(t, store.Close(ctx))
	store = mustStore(t, "s3://table-test/schema-round-trip", WithBucket(bucket))
	table = mustOpen(ctx, t, store, "items", nil)
	assert.Equal(t, persisted, table.Schema())
	require.NoError(t, store.Close(ctx))
}

func TestSchemaVersion(t *testing.T) {
	data, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	data[4] = 8
	_, _, err = decodeSchemaObject(data)
	assert.Error(t, err, "obsolete schemas must be rejected")
}

func BenchmarkSchemaHash(b *testing.B) {
	for _, width := range []int{2, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", width), func(b *testing.B) {
			schema := make(Schema, width)
			for i := range width {
				id := fmt.Sprintf("field-%d", i)
				schema[id] = textType
			}
			b.ReportAllocs()
			for b.Loop() {
				schemaHash(schema)
			}
		})
	}
}

func TestSchemaValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
	}{
		{name: "no columns", schema: Schema{}},
		{name: "empty ID", schema: Schema{"": textType}},
		{name: "unknown type", schema: Schema{"x": ""}},
		{name: "unsupported type", schema: Schema{"x": "SELECT"}},
	} {
		t.Run(tc.name, func(t *testing.T) { _, _, err := tc.schema.compile(); assert.Error(t, err) })
	}
	_, _, compileErr := testSchema().compile()
	assert.NoError(t, compileErr)
}

func TestSchemaCorruption(t *testing.T) {
	badVersion, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	badVersion[4]++
	_, _, err = decodeSchemaObject(badVersion)
	assert.Error(t, err)

	badHash, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	badHash[10]++
	_, _, err = decodeSchemaObject(badHash)
	assert.Error(t, err)

	invalidSchema, err := codec.Pack(objectSchema, Schema{})
	require.NoError(t, err)
	_, _, err = decodeSchemaObject(invalidSchema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
}
