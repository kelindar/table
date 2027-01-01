package integration

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	api "github.com/kelindar/table"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStableFieldTypes(t *testing.T) {
	const path = "github.com/kelindar/table"
	assert.Equal(t, path, reflect.TypeFor[api.Type]().PkgPath())
	assert.Equal(t, path, reflect.TypeFor[api.Schema]().PkgPath())
	assert.Equal(t, []api.Type{1, 2, 3, 6, 7, 8, 133, 129, 132, 131, 130}, []api.Type{
		api.TypeText, api.TypeReal, api.TypeDateTime, api.TypeInteger, api.TypeBoolean, api.TypeJSON,
		api.TypeVector8, api.TypeVector16, api.TypeVector4, api.TypeBlob, api.TypeVector32,
	})
	assert.Equal(t, api.Type(4), api.Type(column.Dictionary))
}

func TestSchemaTypes(t *testing.T) {
	for _, decl := range []string{"ENUM", "enum()", "ENUM('a',)", "ENUM('a','a')", "ENUM('x' 'y')", "ENUM('a)", "ENUM(a)", "ENUM('a')x", "enum('a','\xff')", "vector", "VECTOR(2)", "VECTOR64(2)", "vector16(0)", "vector(0)", "VECTOR(-1)", "vector(1.5)", "vector(1,2)", "TEXT()", "select"} {
		t.Run(decl, func(t *testing.T) {
			_, _, err := column.Compile(api.Schema{"x": decl})
			assert.ErrorIs(t, err, api.ErrInvalidSchema)
		})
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
			schema, defs, err := column.Compile(api.Schema{"x": tc.decl})
			require.NoError(t, err)
			again, _, err := column.Compile(schema)
			require.NoError(t, err)
			assert.Equal(t, schema, again)
			r := editableRow(t, schema)
			require.NoError(t, r.Set("x", tc.yes))
			assert.ErrorIs(t, r.Set("x", tc.no), api.ErrInvalidValue)

			v, ok := column.CellFrom(tc.no, defs["x"])
			require.True(t, ok)
			assert.False(t, column.ValidValue(defs["x"], v, 0))
			raw, err := r.MarshalJSON()
			require.NoError(t, err)
			decoded := editableRow(t, schema)
			assert.NoError(t, decoded.UnmarshalJSON(raw))
		})
	}
}

func TestCheckEdits(t *testing.T) {
	r := editableRow(t, api.Schema{"x": "INTEGER >= 1", "y": textType})
	require.NoError(t, r.Set("x", 2))
	assert.ErrorIs(t, r.UnmarshalJSON([]byte(`{"y":"new","x":0}`)), api.ErrInvalidValue)
	raw, err := r.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":2}`, string(raw))
}

func TestExpressionCheck(t *testing.T) {
	schema := api.Schema{"x": "INTEGER CHECK (x % 2 = 0 AND x * 2 < 100)", nameField: "TEXT CHECK (lower(name) = name AND length(name) > 0)"}
	canonical, _, err := column.Compile(schema)
	require.NoError(t, err)
	again, _, err := column.Compile(canonical)
	require.NoError(t, err)
	assert.Equal(t, canonical, again)
	base := editableRow(t, canonical)
	for i := range 4 {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			t.Parallel()
			row := base.Clone()
			for range 50 {
				assert.NoError(t, row.Set("x", 42))
				assert.ErrorIs(t, row.Set("x", 43), api.ErrInvalidValue)
				assert.NoError(t, row.Set(nameField, "abc"))
				assert.ErrorIs(t, row.Set(nameField, "Abc"), api.ErrInvalidValue)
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
			row := editableRow(b, api.Schema{"x": tc.decl})
			b.ReportAllocs()
			for b.Loop() {
				if err := row.Set("x", tc.input); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSchemaHash(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema api.Schema
		hash   uint64
	}{
		{name: "no fields", hash: 0xc44bdff4074eecdb},
		{name: "scalar", schema: api.Schema{"a": textType}, hash: 0x7a513a99e57d087e},
		{name: "mixed", schema: api.Schema{"z": realType, "a": dateTimeType}, hash: 0x82bf67602b1d2cd},
		{name: "long", schema: api.Schema{strings.Repeat("field", 512): "ENUM('a')"}, hash: 0x30f1510dae66bc9a},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.Equal(t, tc.hash, column.Hash(tc.schema)) })
	}
}

func BenchmarkSchemaHash(b *testing.B) {
	for _, width := range []int{2, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", width), func(b *testing.B) {
			schema := make(api.Schema, width)
			for i := range width {
				id := fmt.Sprintf("field-%d", i)
				schema[id] = textType
			}
			b.ReportAllocs()
			for b.Loop() {
				column.Hash(schema)
			}
		})
	}
}

func TestSchemaValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema api.Schema
	}{
		{name: "no columns", schema: api.Schema{}},
		{name: "empty ID", schema: api.Schema{"": textType}},
		{name: "unknown type", schema: api.Schema{"x": ""}},
		{name: "unsupported type", schema: api.Schema{"x": "SELECT"}},
	} {
		t.Run(tc.name, func(t *testing.T) { _, _, err := column.Compile(tc.schema); assert.Error(t, err) })
	}
	_, _, compileErr := column.Compile(testSchema())
	assert.NoError(t, compileErr)
}

func TestParallelOpen(t *testing.T) {
	const shared = "items"
	barrier := storetest.NewBarrier(2)
	_, bucket := storetest.Bucket(t, barrier.Handle)
	s := mustStore(t, "s3://table-test/parallel-open", api.WithBucket(bucket), api.WithWAL(t.TempDir()))
	defer func() { assert.NoError(t, s.Close(t.Context())) }()
	release := sync.OnceFunc(func() { close(barrier.Release) })
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	var opened *api.Table
	for _, id := range []string{"users", shared} {
		go func() {
			tbl, err := s.Open(ctx, id, testSchema())
			if id == shared {
				opened = tbl
			}
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-barrier.Arrived:
		case err := <-results:
			t.Fatalf("Open ended before both creates started: %v", err)
		case <-ctx.Done():
			t.Fatal("unrelated table opens blocked each other")
		}
	}
	wait, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	_, err := s.Open(wait, shared, nil)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	release()
	for range 2 {
		require.NoError(t, <-results)
	}
	again := mustOpen(ctx, t, s, shared, nil)
	tables, err := s.Tables(ctx)
	require.NoError(t, err)
	require.Len(t, tables, 2)
	assert.Same(t, opened, again)
}
