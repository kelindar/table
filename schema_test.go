package table

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/storetest"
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

func TestPreservedHash(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	legacy := Schema{statusField: "ENUM('new','done')"}
	canonical := Schema{statusField: "TEXT CHECK (status IN ('new','done'))"}
	raw, err := codec.Pack(schemaTag, diskSchema{canonical, schemaHash(legacy)})
	require.NoError(t, err)
	server.PutObject("upgrade/tables/items/schema.bin", raw)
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
	require.Equal(t, schemaHash(legacy), reopened.hash)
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
	badVersion := mustPackSchema(t, testSchema())
	badVersion[4]++
	_, _, err := decodeSchemaObject(badVersion)
	assert.Error(t, err)

	badHash := mustPackSchema(t, testSchema())
	badHash[10]++
	_, _, err = decodeSchemaObject(badHash)
	assert.Error(t, err)

	invalidSchema := mustPackSchema(t, Schema{})
	_, _, err = decodeSchemaObject(invalidSchema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
}

const otherField = "other"

func TestStoreOpen(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T)
	}{
		{name: "existing", test: testStoreOpen},
		{name: "branches", test: testStoreOpenBranches},
	} {
		t.Run(tc.name, tc.test)
	}
}

func testStoreOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/open", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	_, err := store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	assert.Empty(t, store.tables)

	schema := testSchema()
	created := mustOpen(ctx, t, store, "items", schema)
	schema[nameField] = realType
	assert.Equal(t, testSchema(), created.Schema())
	again := mustOpen(ctx, t, store, "items", testSchema())
	assert.Same(t, created, again)
	opened := mustOpen(ctx, t, store, "items", nil)
	assert.Same(t, created, opened)

	reader := mustStore(t, "s3://table-test/open", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, reader.Close(ctx)) })
	_, err = reader.Open(ctx, "items", Schema{otherField: textType})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = reader.Open(ctx, "items", schema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, reader.tables)
	loaded := mustOpen(ctx, t, reader, "items", testSchema())
	assert.Equal(t, created.Schema(), loaded.Schema())
}

func TestStoreValidation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	_, err := New("invalid")
	assert.Error(t, err)
	store := mustStore(t, "s3://table-test/prefix", WithBucket(bucket))

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = store.Open(canceled, "items", testSchema())
	assert.ErrorIs(t, err, context.Canceled)
	_, err = store.Open(canceled, "items", nil)
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, store.Flush(canceled), context.Canceled)

	for _, id := range []string{"", ".", "..", "a/b"} {
		_, err = store.Open(ctx, id, testSchema())
		assert.ErrorIs(t, err, ErrInvalidID)
	}
	_, err = store.Open(ctx, "items", Schema{})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = store.Open(ctx, "items", Schema{nameField: ""})
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Empty(t, store.tables)
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	created := mustOpen(ctx, t, store, "items", testSchema())
	opened := mustOpen(ctx, t, store, "items", nil)
	assert.Same(t, created, opened)

	store.state.Store(storeClosing)
	_, err = store.Open(ctx, "other", testSchema())
	assert.ErrorIs(t, err, ErrClosed)
	_, err = store.Open(ctx, "other", nil)
	assert.ErrorIs(t, err, ErrClosed)
	store.state.Store(storeOpen)
	require.NoError(t, store.Close(ctx))
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.ErrorIs(t, store.Flush(ctx), ErrClosed)
	assert.NoError(t, store.Close(ctx))
}

func testStoreOpenBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/open-branches", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	otherSchema := Schema{otherField: textType}
	server.PutObject(store.key("items", "schema.bin"), mustPackSchema(t, otherSchema))
	_, err := store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrInvalidSchema)

	closing := mustStore(t, "s3://table-test/closing", WithBucket(bucket))
	closing.state.Store(storeClosing)
	_, err = closing.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrClosed)
	assert.NoError(t, closing.Close(ctx))

	assert.NoError(t, store.Close(ctx))
	assert.NotNil(t, table)
}

func TestCloseDuringOpen(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	writer := mustStore(t, "s3://table-test/close-during-open", WithBucket(bucket))
	mustOpen(ctx, t, writer, "items", testSchema())
	require.NoError(t, writer.Close(ctx))

	store := mustStore(t, "s3://table-test/close-during-open", WithBucket(bucket), WithRefreshInterval(time.Millisecond))
	barrier := storetest.NewListBarrier(store.storage)
	store.storage = barrier
	opened := make(chan error, 1)
	go func() {
		_, err := store.Open(ctx, "items", nil)
		opened <- err
	}()
	select {
	case <-barrier.Entered:
	case <-ctx.Done():
		t.Fatal("Open did not reach refresh")
	}
	closed := make(chan error, 1)
	go func() { closed <- store.Close(ctx) }()
	assert.Eventually(t, func() bool { return store.state.Load() == storeClosing }, time.Second, time.Millisecond)
	select {
	case err := <-closed:
		t.Fatalf("Close returned before initialization finished: %v", err)
	default:
	}
	close(barrier.Release)
	require.NoError(t, <-opened)
	require.NoError(t, <-closed)
	assert.Contains(t, store.tables, "items")
	assert.Equal(t, storeClosed, store.state.Load())
}

func TestParallelOpen(t *testing.T) {
	const shared = "items"
	barrier := storetest.NewBarrier(2)
	_, bucket := storetest.Bucket(t, barrier.Handle)
	s := mustStore(t, "s3://table-test/parallel-open", WithBucket(bucket), WithWAL(t.TempDir()))
	defer func() { assert.NoError(t, s.Close(t.Context())) }()
	release := sync.OnceFunc(func() { close(barrier.Release) })
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for _, id := range []string{"users", shared} {
		go func() { _, err := s.Open(ctx, id, testSchema()); results <- err }()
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
	tables, err := s.snapshot(ctx)
	require.NoError(t, err)
	require.Len(t, tables, 2)
	assert.True(t, tables[0] == again || tables[1] == again)
}

type schemaReads struct {
	objectStore
	release chan struct{}
	data    []byte
	calls   atomic.Int32
}

func (r *schemaReads) ReadVersion(ctx context.Context, _ string) ([]byte, string, error) {
	r.calls.Add(1)
	select {
	case <-ctx.Done():
		return nil, "", ctx.Err()
	case <-r.release:
		return r.data, "", nil
	}
}

func TestSharedOpen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
		cancel bool
		want   error
		reads  int32
	}{
		{"matching", testSchema(), false, nil, 1},
		{"different", Schema{otherField: textType}, false, ErrInvalidSchema, 1},
		{"retry", nil, true, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const id = "cached"
				schema := testSchema()
				defs := mustFields(schema)
				table := &Table{schema: schema, fields: defs, hash: schemaHash(schema)}
				reads := &schemaReads{release: make(chan struct{}), data: mustPackSchema(t, schema)}
				s := &Store{storage: reads, tables: map[string]*Table{id: table}, opening: make(map[string]*openWait)}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				first := make(chan error, 1)
				go func() { _, err := s.Open(ctx, id, nil); first <- err }()
				synctest.Wait()
				second := make(chan error, 1)
				go func() {
					got, err := s.Open(t.Context(), id, tc.schema)
					if err == nil {
						assert.Same(t, table, got)
					}
					second <- err
				}()
				synctest.Wait()
				if tc.cancel {
					cancel()
					assert.ErrorIs(t, <-first, context.Canceled)
				}
				close(reads.release)
				if !tc.cancel {
					assert.NoError(t, <-first)
				}
				assert.ErrorIs(t, <-second, tc.want)
				assert.Equal(t, tc.reads, reads.calls.Load())
				assert.Empty(t, s.opening)
			})
		})
	}
}

func TestValidateID(t *testing.T) {
	for _, id := range []string{"", ".", "..", "a/b", `a\b`} {
		assert.ErrorIs(t, validateID(id), ErrInvalidID)
	}
	assert.NoError(t, validateID("row-1"))
}

type openResult struct {
	table *Table
	err   error
}

func raceOpen(t *testing.T, other Schema) ([]*Store, <-chan openResult) {
	t.Helper()
	barrier := storetest.NewBarrier(0)
	_, bucket := storetest.Bucket(t, barrier.Handle)
	stores := make([]*Store, 2)
	for i := range stores {
		var err error
		stores[i], err = New("s3://table-test/atomic", WithBucket(bucket))
		require.NoError(t, err)
	}

	results := make(chan openResult, 2)
	for i, store := range stores {
		schema := testSchema()
		if i == 1 {
			schema = other
		}
		go func(store *Store, schema Schema) {
			table, err := store.Open(context.Background(), "items", schema)
			results <- openResult{table: table, err: err}
		}(store, schema)
	}

	for range 2 {
		select {
		case <-barrier.Arrived:
		case <-time.After(5 * time.Second):
			t.Fatal("both creators did not reach conditional write")
		}
	}
	close(barrier.Release)

	return stores, results
}

func TestOpenAtomic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
		opened int
	}{
		{name: "matching", schema: testSchema(), opened: 2},
		{name: "conflicting", schema: Schema{"other": textType}, opened: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stores, results := raceOpen(t, tc.schema)
			var opened, mismatched int
			for range 2 {
				got := <-results
				switch {
				case got.err == nil:
					opened++
					assert.NotNil(t, got.table)
				case errors.Is(got.err, ErrInvalidSchema):
					mismatched++
					assert.Nil(t, got.table)
				default:
					t.Errorf("Open returned %v", got.err)
				}
			}
			assert.Equal(t, tc.opened, opened)
			assert.Equal(t, 2-tc.opened, mismatched)
			stored, _, err := stores[0].readSchema(context.Background(), "items")
			require.NoError(t, err)
			for _, store := range stores {
				for _, table := range store.tables {
					assert.Equal(t, stored, table.Schema())
					assert.Equal(t, schemaHash(stored), table.hash)
				}
				assert.NoError(t, store.Close(context.Background()))
			}
		})
	}
}

func mustPackSchema(t *testing.T, schema Schema) []byte {
	t.Helper()
	data, err := codec.Pack(schemaTag, diskSchema{schema, schemaHash(schema)})
	require.NoError(t, err)
	return data
}

type countContext struct {
	calls    int
	cancelAt int
}

func (c *countContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *countContext) Done() <-chan struct{}       { return nil }
func (c *countContext) Value(any) any               { return nil }
func (c *countContext) Err() error {
	c.calls++
	if c.calls >= c.cancelAt {
		return context.Canceled
	}
	return nil
}

func TestStorageDirectBranches(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/direct", WithBucket(bucket))
	require.NoError(t, err)
	table := mustOpen(ctx, t, store, "items", testSchema())

	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	assert.ErrorIs(t, table.loadSchema(&countContext{cancelAt: 1}), context.Canceled)
	_, _, err = store.readSchema(&countContext{cancelAt: 1}, "items")
	assert.ErrorIs(t, err, context.Canceled)

	otherSchema := Schema{otherField: textType}
	otherData := mustPackSchema(t, otherSchema)
	server.PutObject("direct/tables/items/schema.bin", otherData)
	assert.ErrorIs(t, table.loadSchema(ctx), ErrInvalidSchema)

	server.PutObject("empty/tables/items/schemas/nested/file.bin", []byte("ignored"))
	emptyStore := mustStore(t, "s3://table-test/empty", WithBucket(bucket))
	_, err = emptyStore.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)

	assert.ErrorIs(t, store.Flush(&countContext{cancelAt: 3}), context.Canceled)

	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, err = store.Open(ctx, "other", testSchema())
	assert.Error(t, err)
	server.DisableErrorSimulation()
	assert.NoError(t, store.Close(ctx))
}

func TestSegmentAtomic(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/segment-atomic", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	first := mutation{
		ID: "valid-row", Stamp: stamp{Physical: 1, Actor: "a"}, Existence: existenceVisible,
		Field: nameField, Value: cell{Type: column.Text, Text: validName},
	}
	second := mutation{
		ID: "bad/row", Stamp: stamp{Physical: 2, Actor: "b"}, Existence: existenceVisible,
		Field: scoreField, Value: cell{Type: column.Real, Number: 2},
	}
	key := "segment-atomic/tables/items/segments/atomic.bin"
	data, err := codec.Pack(objectSegment, segment{ID: "atomic", SchemaHash: table.hash, Mutations: []mutation{first, second}})
	require.NoError(t, err)
	server.PutObject(key, data)

	assert.Error(t, table.Refresh(ctx))
	_, err = table.Read(ctx, "valid-row")
	assert.ErrorIs(t, err, ErrNotFound)
	assert.NotContains(t, table.known, "atomic.bin")

	second.ID = "valid-row"
	data, err = codec.Pack(objectSegment, segment{ID: "atomic", SchemaHash: table.hash, Mutations: []mutation{first, second}})
	require.NoError(t, err)
	server.PutObject(key, data)
	require.NoError(t, table.Refresh(ctx))
	mustRead(ctx, t, table, "valid-row")
	assert.Contains(t, table.known, "atomic.bin")
	require.NoError(t, store.Close(ctx))
}

func TestResourceLimits(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{
		WithBucket(bucket), WithFlushInterval(time.Hour), WithMaxBatchBytes(200),
		WithPending(16, 8192), WithStorePending(20, 16384),
		WithMaxValueBytes(4), WithMaxObjectBytes(512),
	}
	store := mustStore(t, "s3://table-test/resource-limits", opts...)
	table := mustOpen(ctx, t, store, "items", Schema{nameField: textType})
	_, rejected := table.Write(ctx, "", func(row *Row) error { return row.Set(nameField, "12345") })
	assert.ErrorIs(t, rejected.Wait(), ErrTooLarge)
	assert.Empty(t, table.records)

	var receipts []Receipt
	for i := range 8 {
		_, receipt := table.Write(ctx, "", func(row *Row) error {
			return row.Set(nameField, fmt.Sprintf("r%d", i))
		})
		require.NoError(t, receipt.err)
		receipts = append(receipts, receipt)
	}
	require.NoError(t, store.Flush(ctx))
	for _, receipt := range receipts {
		require.NoError(t, receipt.Wait())
	}
	segments := server.ListObjects("resource-limits/tables/items/segments/")
	assert.Greater(t, len(segments), 1)
	for _, key := range segments {
		object, ok := server.GetObject(key)
		require.True(t, ok)
		assert.LessOrEqual(t, int64(len(object.Content)), store.options.MaxBatchBytes)
	}

	server.PutObject("resource-limits/tables/items/segments/oversized.bin", make([]byte, store.options.MaxObjectBytes+1))
	_, err := store.storage.Read(ctx, "resource-limits/tables/items/segments/oversized.bin")
	assert.ErrorIs(t, err, ErrTooLarge)
	require.NoError(t, store.Close(ctx))
}

// Only the mutation belongs on disk. Queue metadata is local to this process.
func TestQueuedSegment(t *testing.T) {
	const segmentID = "wire-compatibility"
	writes := []mutation{
		{ID: "row1", Stamp: stamp{Physical: 123, Logical: 2, Actor: "peer"}, Existence: existenceVisible, Field: nameField, Value: cell{Type: column.Text, Text: "Ada"}},
		{ID: "row2", Values: map[string]cell{scoreField: {Type: column.Integer, Integer: -1}}},
		{ID: "row3", Existence: existenceDeleted},
	}
	items := make([]queued, len(writes))
	for i, m := range writes {
		items[i] = queued{Mutation: m, size: 123, done: make(chan struct{})}
		items[i].pos.Index = uint64(i + 1)
	}
	want, err := codec.Pack(objectSegment, segment{ID: segmentID, SchemaHash: 123, Mutations: writes})
	require.NoError(t, err)
	seg := segmentOf[queued]{ID: segmentID, SchemaHash: 123, Mutations: items}
	for name, estimate := range map[string]int64{"undersized": 0, "reserved": int64(len(writes)) * 123} {
		t.Run(name, func(t *testing.T) {
			got, err := seg.Encode(estimate)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}
