package table

import (
	"context"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"
)

func TestRowLimits(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{WithBucket(bucket), WithMaxObjectBytes(512), WithMaxValueBytes(100), WithFlushInterval(time.Hour)}
	schema := Schema{}
	for _, field := range []string{"a", "b", "c", "d", "e", "f"} {
		schema[field] = "TEXT"
	}
	writer, err := New("s3://table-test/row-limits", opts...)
	require.NoError(t, err)
	table, err := writer.Open(ctx, "items", schema)
	require.NoError(t, err)
	created, receipt := table.Write(ctx, "", func(row *Row) error { return nil })
	require.NoError(t, receipt.err)
	require.NoError(t, writer.Flush(ctx))
	other, err := New("s3://table-test/row-limits", opts...)
	require.NoError(t, err)
	concurrent, err := other.Open(ctx, "items", nil)
	require.NoError(t, err)

	// Each writer starts from the same row and adds disjoint, individually valid fields.
	value := strings.Repeat("x", writer.options.MaxValueBytes)
	for i, field := range []string{"a", "b", "c", "d", "e", "f"} {
		target := table
		if i >= 3 {
			target = concurrent
		}
		_, receipt := target.Write(ctx, created.ID(), func(row *Row) error { return row.Set(field, value) })
		require.NoError(t, receipt.err)
	}
	require.NoError(t, writer.Flush(ctx))
	require.NoError(t, other.Flush(ctx))
	for _, target := range []*Table{table, concurrent} {
		require.NoError(t, target.Refresh(ctx))
		row, err := target.Read(ctx, created.ID())
		require.NoError(t, err)
		for field := range schema {
			actual, ok := row.Get[string](field)
			assert.True(t, ok, field)
			assert.Equal(t, value, actual, field)
		}
		raw, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.Greater(t, int64(len(raw)), writer.options.MaxObjectBytes)
		assert.NoError(t, row.UnmarshalJSON(raw))
	}
	require.NoError(t, table.prune(ctx))
	require.NoError(t, writer.Close(ctx))
	require.NoError(t, other.Close(ctx))
	reopened, err := New("s3://table-test/row-limits", opts...)
	require.NoError(t, err)
	loaded, err := reopened.Open(ctx, "items", nil)
	require.NoError(t, err)
	row, err := loaded.Read(ctx, created.ID())
	require.NoError(t, err)
	actual, ok := row.Get[string]("f")
	assert.True(t, ok)
	assert.Equal(t, value, actual)
	require.NoError(t, reopened.Close(ctx))
}

func TestRowExpansion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  string
		value any
	}{
		{"text", "TEXT", strings.Repeat("\x00", 100)},
		{"number", "REAL", -math.SmallestNonzeroFloat64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store, err := New("s3://table-test/expansion", WithBucket(bucket), WithMaxObjectBytes(256), WithMaxValueBytes(100))
			require.NoError(t, err)
			table, err := store.Open(ctx, "items", Schema{"value": tc.kind})
			require.NoError(t, err)
			created, _ := writeValues(t, table, ctx, "", map[string]any{"value": tc.value})
			row, err := table.Read(ctx, created.ID())
			require.NoError(t, err)
			actual, ok := row.Get[any]("value")
			assert.True(t, ok)
			assert.Equal(t, tc.value, actual)
			raw, err := row.MarshalJSON()
			require.NoError(t, err)
			assert.Greater(t, len(raw), 256)
			require.NoError(t, store.Close(ctx))
		})
	}
}

func TestDecompressionLimit(t *testing.T) {
	payload := codec.Compress([]byte(`{"value":"` + strings.Repeat("x", 512) + `"}`))
	// An oversized advertised size is rejected before decoding even a truncated body.
	_, err := decompressRowPayload(payload[:len(payload)-1], 16)
	assert.ErrorIs(t, err, ErrTooLarge)
}

func TestPatchText(t *testing.T) {
	for _, doc := range []string{"{}", "{ }", `{"x":1}`, `{"x":1,"name":null}`, `{"name":"old","x":1}`, `{"n\u0061me":"old","x":1}`, `{"name":{"x":1},"z":"tail"}`, `{"name":"` + strings.Repeat("x", 1024) + `","x":1}`} {
		for _, field := range []string{"name", "x.y", "*", "0", ":key", "@id", `x"y`, "界"} {
			for _, text := range []string{"", "a<&>\x7f", strings.Repeat("a", 255), strings.Repeat("b", 256), strings.Repeat("c", 512), "\n\t\"\\界", "\xff"} {
				want, err := sjson.SetBytesOptions([]byte(doc), jsonPath(field), text, &sjson.Options{Optimistic: true, ReplaceInPlace: true})
				require.NoError(t, err)
				got, err := patchRowJSON([]byte(doc), field, cell{Type: TypeText, Text: text})
				require.NoError(t, err)
				assert.Equal(t, string(want), string(got), field)
			}
		}
	}
}

func BenchmarkPatchText(b *testing.B) {
	for _, n := range []int{16, 256, 4096} {
		v := cell{Type: TypeText, Text: strings.Repeat("a", n)}
		for _, doc := range []string{"{}", `{"x":1}`} {
			b.Run(doc+"/"+strconv.Itoa(n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := patchRowJSON([]byte(doc), "name", v); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
