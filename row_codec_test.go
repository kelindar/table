package table

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRowLimits(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{Bucket(bucket), MaxObjectBytes(512), MaxValueBytes(100), FlushInterval(time.Hour)}
	schema := Schema{}
	for _, field := range []string{"a", "b", "c", "d", "e", "f"} {
		schema[field] = TypeText
	}
	writer, err := New("s3://table-test/row-limits", opts...)
	require.NoError(t, err)
	table, err := writer.Create(ctx, "items", schema)
	require.NoError(t, err)
	created, _, err := table.Write(ctx, "", func(row *Row) error { return nil })
	require.NoError(t, err)
	require.NoError(t, writer.Sync(ctx))
	other, err := New("s3://table-test/row-limits", opts...)
	require.NoError(t, err)
	concurrent, err := other.Open(ctx, "items")
	require.NoError(t, err)

	// Each writer starts from the same row and adds disjoint, individually valid fields.
	value := strings.Repeat("x", writer.options.MaxValueBytes)
	for i, field := range []string{"a", "b", "c", "d", "e", "f"} {
		target := table
		if i >= 3 {
			target = concurrent
		}
		_, _, err := target.Write(ctx, created.ID(), func(row *Row) error { return row.Set(field, value) })
		require.NoError(t, err)
	}
	require.NoError(t, writer.Sync(ctx))
	require.NoError(t, other.Sync(ctx))
	for _, target := range []*Table{table, concurrent} {
		require.NoError(t, target.Refresh(ctx))
		row, ok, err := target.Read(ctx, created.ID())
		require.NoError(t, err)
		require.True(t, ok)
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
	require.NoError(t, table.Prune(ctx))
	require.NoError(t, writer.Close(ctx))
	require.NoError(t, other.Close(ctx))
	reopened, err := New("s3://table-test/row-limits", opts...)
	require.NoError(t, err)
	loaded, err := reopened.Open(ctx, "items")
	require.NoError(t, err)
	row, ok, err := loaded.Read(ctx, created.ID())
	require.NoError(t, err)
	require.True(t, ok)
	actual, ok := row.Get[string]("f")
	assert.True(t, ok)
	assert.Equal(t, value, actual)
	require.NoError(t, reopened.Close(ctx))
}

func TestRowExpansion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kind  Type
		value any
	}{
		{"text", TypeText, strings.Repeat("\x00", 100)},
		{"number", TypeNumber, -math.SmallestNonzeroFloat64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store, err := New("s3://table-test/expansion", Bucket(bucket), MaxObjectBytes(256), MaxValueBytes(100))
			require.NoError(t, err)
			table, err := store.Create(ctx, "items", Schema{"value": tc.kind})
			require.NoError(t, err)
			created, _ := writeValues(t, table, ctx, "", map[string]any{"value": tc.value})
			row, ok, err := table.Read(ctx, created.ID())
			require.NoError(t, err)
			require.True(t, ok)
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
