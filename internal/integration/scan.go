package integration

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const vec16Pair = "VECTOR16(2)"

func checkCanceledScan(ctx context.Context, t *testing.T, table *api.Table) {
	t.Helper()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	seen := 0
	for row, err := range table.Each(canceled) {
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, context.Canceled)
		seen++
	}
	assert.Equal(t, 1, seen)
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	canceled, cancel = context.WithCancel(ctx)
	for _, err := range table.Each(canceled) {
		if err != nil {
			assert.ErrorIs(t, err, context.Canceled)
			break
		}
		cancel()
	}
	cancel()
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

}

func checkScalarFind(t *testing.T, items *api.Table, ids []string, date time.Time) {
	ctx := t.Context()
	for _, tc := range []struct {
		field string
		query any
		want  []string
	}{
		{nameField, "tea", []string{ids[0], ids[2]}}, {nameField, "*TE?", ids[1:2]},
		{scoreField, int16(3), ids[3:4]}, {legacyDate, date, ids[:1]}, {statusField, "done", ids[:1]},
		{scoreField, 42, nil}, {nameField, "xyz", nil},
	} {
		var got []string
		for match, err := range items.Find(ctx, tc.field, tc.query) {
			require.NoError(t, err)
			assert.Zero(t, match.Distance)
			_, ok := match.Get[string](nameField)
			assert.True(t, ok)
			got = append(got, match.ID())
		}
		assert.ElementsMatch(t, tc.want, got, tc.field)
	}
}

func checkVectorFind(t *testing.T, items *api.Table, ids []string) {
	ctx := t.Context()
	want := slices.Clone(ids[:4])
	slices.Sort(want[1:3])
	for _, field := range []string{"v.8", "v16", "v4"} {
		query := []float32{1, 0}
		seq := items.Find(ctx, field, query)
		query[0] = 0
		for range 2 {
			var got []string
			var distances []float64
			for match, err := range seq {
				require.NoError(t, err)
				got = append(got, match.ID())
				distances = append(distances, match.Distance)
				_, ok := match.Get[[]float32](field)
				assert.True(t, ok)
			}
			assert.Equal(t, want, got)
			assert.Equal(t, []float64{0, 1, 1, 2}, distances)
		}
	}
}

func checkInvalidFind(t *testing.T, items *api.Table) {
	ctx := t.Context()
	for _, tc := range []struct {
		field string
		query any
	}{
		{"unknownField", "x"}, {scoreField, "1"}, {nameField, 2}, {statusField, "not-a-status"}, {"v16", []float32{0, 0}}, {"v16", []float32{1}}, {"v4", []float32{float32(math.NaN()), 0}}, {"v.8", "not-a-vector"},
	} {
		n := 0
		for _, err := range items.Find(ctx, tc.field, tc.query) {
			assert.ErrorIs(t, err, api.ErrInvalidValue)
			n++
		}
		assert.Equal(t, 1, n)
	}
}

func checkFindStop(t *testing.T, items *api.Table) {
	ctx := t.Context()
	for _, field := range []string{nameField, "v4"} {
		var query any = "*"
		if field == "v4" {
			query = []float32{1, 0}
		}
		n := 0
		for _, err := range items.Find(ctx, field, query) {
			require.NoError(t, err)
			n++
			break
		}
		assert.Equal(t, 1, n)
		stopped, cancel := context.WithCancel(ctx)
		n = 0
		for _, err := range items.Find(stopped, field, query) {
			n++
			if n == 1 {
				require.NoError(t, err)
				cancel()
			} else {
				assert.ErrorIs(t, err, context.Canceled)
			}
		}
		cancel()
		assert.Equal(t, 2, n)
		for _, err := range items.Find(stopped, field, query) {
			assert.ErrorIs(t, err, context.Canceled)
		}
	}
}
