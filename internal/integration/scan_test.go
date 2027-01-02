package integration

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"math"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableEach(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/query", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", api.Schema{
		nameField:  textType,
		scoreField: realType,
	})
	created, receipt := writeValues(ctx, t, table, "", map[string]any{nameField: "one", scoreField: 3.5})
	require.NoError(t, receipt.Wait())
	id := created.ID()

	var seen int
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
		assert.Equal(t, id, row.ID())
		name, ok := row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "one", name)
		require.NoError(t, row.Set(nameField, "changed"))
		name, ok = row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "changed", name)
	}
	assert.Equal(t, 1, seen)

	unchanged := mustRead(ctx, t, table, id)
	name, ok := unchanged.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	checkCanceledScan(ctx, t, table)

	receipt = table.Delete(ctx, id)
	require.NoError(t, receipt.Wait())
	seen = 0
	for _, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Zero(t, seen)
	require.NoError(t, store.Close(ctx))
}

func TestFind(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	schema := api.Schema{"v.8": "VECTOR8(2)", "v16": vec16Pair, "v4": "VECTOR4(2)", nameField: textType, scoreField: realType, statusField: "TEXT IN ('active','done')", legacyDate: dateTimeType}
	open := func() (*api.Store, *api.Table) {
		s := mustStore(t, "s3://table-test/find", api.WithBucket(bucket))
		tbl := mustOpen(ctx, t, s, "items", schema)
		return s, tbl
	}
	s, items := open()
	date := time.Unix(1, 2)
	var ids []string
	for i, v := range [][]float32{{1, 0}, {0, 1}, {0, 5}, {-1, 0}, {0, 0}, {1, 0}} {
		name := []string{"Green tea", "green TEA", "tea", "cocoa", "water", "tea"}[i]
		values := map[string]any{nameField: name, scoreField: i, legacyDate: date.Add(time.Duration(i)), statusField: "active", "v.8": v, "v16": v, "v4": v}
		if i == 0 {
			values[statusField] = "done"
		}
		row, _ := writeValues(ctx, t, items, "", values)
		ids = append(ids, row.ID())
	}
	require.NoError(t, items.Delete(ctx, ids[5]).Wait())
	_, receipt := items.Insert(ctx, func(*api.Row) error { return nil })
	require.NoError(t, receipt.Wait())
	t.Run("scalar", func(t *testing.T) { checkScalarFind(t, items, ids, date) })
	check := func(t *testing.T) { checkVectorFind(t, items, ids) }
	t.Run("ranking", check)
	t.Run("invalid", func(t *testing.T) { checkInvalidFind(t, items) })
	t.Run("stop", func(t *testing.T) { checkFindStop(t, items) })
	// Close flushes and checkpoints the durable view.
	require.NoError(t, s.Close(ctx))
	s, items = open()
	t.Run("reopened", check)
	require.NoError(t, s.Close(ctx))
	s = mustStore(t, "s3://table-test/find", api.WithBucket(bucket), api.WithMaxMemory(1024))
	items = mustOpen(ctx, t, s, "items", nil)
	t.Run("paged", check)
	t.Run("paged stop", func(t *testing.T) { checkFindStop(t, items) })
	require.NoError(t, s.Close(ctx))
}

type testEmbedder func(context.Context, string) ([]float32, error)

func (f testEmbedder) EmbedText(ctx context.Context, s string) ([]float32, error) { return f(ctx, s) }

const warmQuery = "warm"

func recordingEmbedder(ctx context.Context, t *testing.T, calls *[]string, failed error) testEmbedder {
	return func(got context.Context, text string) ([]float32, error) {
		assert.Equal(t, ctx, got)
		*calls = append(*calls, text)
		switch text {
		case "error":
			return nil, failed
		case "short":
			return []float32{1}, nil
		case "nan":
			return []float32{1, float32(math.NaN())}, nil
		case "tea", warmQuery:
			return []float32{1, 0}, nil
		default:
			return []float32{0, 1}, nil
		}
	}
}

func TestEmbedder(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, bucket := testBucket(t)
	var calls []string
	failed := errors.New("model offline")
	model := recordingEmbedder(ctx, t, &calls, failed)
	s := mustStore(t, "s3://table-test/embed", api.WithBucket(bucket), api.WithEmbedder(model))
	defer func() { assert.NoError(t, s.Close(context.Background())) }()
	tbl := mustOpen(ctx, t, s, "items", api.Schema{"e": "VECTOR8(2)", nameField: textType})
	var clone api.Row
	tea, receipt := tbl.Insert(ctx, func(r *api.Row) error {
		require.NoError(t, r.Set(nameField, "tea"))
		require.NoError(t, r.Set[string]("e", "tea"))
		clone = r.Clone()
		v, ok := r.Get[[]float32]("e")
		assert.True(t, ok)
		assert.InDeltaSlice(t, []float32{1, 0}, v, 1e-4)
		return nil
	})
	require.NoError(t, receipt.Wait())
	// The embedding callback must not escape through the returned row or its clone.
	assert.ErrorIs(t, tea.Set("e", "tea"), api.ErrInvalidValue)
	assert.ErrorIs(t, clone.Set("e", "tea"), api.ErrInvalidValue)
	cold, receipt := writeValues(ctx, t, tbl, "", map[string]any{"e": []float32{0, 1}, nameField: "ice"})
	require.NoError(t, receipt.Wait())
	seq := tbl.Find(ctx, "e", warmQuery)
	assert.Equal(t, []string{"tea"}, calls)
	for range 2 {
		var ids []string
		for match, err := range seq {
			require.NoError(t, err)
			ids = append(ids, match.ID())
		}
		assert.Equal(t, []string{tea.ID(), cold.ID()}, ids)
	}
	for _, err := range tbl.Find(ctx, "e", []float32{1, 0}) {
		require.NoError(t, err)
	}
	for _, err := range tbl.Find(ctx, nameField, "te") {
		require.NoError(t, err)
	}
	_, receipt = tbl.Write(ctx, cold.ID(), func(r *api.Row) error {
		raw, ok := r.Get[jsontext.Value]("e")
		require.True(t, ok)
		return r.Set("e", raw)
	})
	require.NoError(t, receipt.Wait())
	assert.Equal(t, []string{"tea", warmQuery, warmQuery}, calls)
	checkEmbedderErrors(ctx, t, tbl, tea.ID(), failed)
	_, receipt = writeValues(ctx, t, tbl, tea.ID(), map[string]any{"e": "ice"})
	require.NoError(t, receipt.Wait())
	n := len(calls)
	cancel()
	for _, err := range seq {
		assert.ErrorIs(t, err, context.Canceled)
	}
	assert.Len(t, calls, n)
}

func checkEmbedderErrors(ctx context.Context, t *testing.T, tbl *api.Table, id string, failed error) {
	for _, tc := range []struct {
		query string
		want  error
	}{{"error", failed}, {"short", api.ErrInvalidValue}, {"nan", api.ErrInvalidValue}} {
		t.Run(tc.query, func(t *testing.T) {
			n := 0
			for _, err := range tbl.Find(ctx, "e", tc.query) {
				assert.ErrorIs(t, err, tc.want)
				n++
			}
			assert.Equal(t, 1, n)
			_, receipt := tbl.Write(ctx, id, func(r *api.Row) error {
				if err := r.Set(nameField, "changed"); err != nil {
					return err
				}
				return r.Set("e", tc.query)
			})
			assert.ErrorIs(t, receipt.Wait(), tc.want)
			original := mustRead(ctx, t, tbl, id)
			name, _ := original.Get[string](nameField)
			assert.Equal(t, "tea", name)
		})
	}
}

func TestEmbedderDisabled(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/no-model", api.WithBucket(bucket), api.WithEmbedder(testEmbedder(nil)), api.WithEmbedder(nil))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	tbl := mustOpen(ctx, t, s, "items", api.Schema{"e": vec16Pair})
	_, receipt := tbl.Insert(ctx, func(row *api.Row) error { return row.Set("e", "text") })
	assert.ErrorIs(t, receipt.Wait(), api.ErrInvalidValue)
	for _, err := range tbl.Find(ctx, "e", "text") {
		assert.ErrorIs(t, err, api.ErrInvalidValue)
	}
}
