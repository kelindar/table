package table

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFind(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	schema := Schema{"v.8": vec8Pair, "v16": vec16Pair, "v4": vec4Pair, nameField: textType, scoreField: realType, statusField: "TEXT IN ('active','done')", legacyDate: dateTimeType}
	open := func() (*Store, *Table) {
		s := mustStore(t, "s3://table-test/find", WithBucket(bucket))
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
		row, _ := writeValues(t, items, ctx, "", values)
		ids = append(ids, row.ID())
	}
	require.NoError(t, items.Delete(ctx, ids[5]).err)
	_, receipt := items.Insert(ctx, func(row *Row) error { return nil })
	require.NoError(t, receipt.Wait())
	t.Run("scalar", func(t *testing.T) {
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
	})
	check := func(t *testing.T) {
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
	t.Run("ranking", check)
	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			field string
			query any
		}{
			{"unknownField", "x"}, {scoreField, "1"}, {nameField, 2}, {statusField, "not-a-status"}, {"v16", []float32{0, 0}}, {"v16", []float32{1}}, {"v4", []float32{float32(math.NaN()), 0}}, {"v.8", "not-a-vector"},
		} {
			n := 0
			for _, err := range items.Find(ctx, tc.field, tc.query) {
				assert.ErrorIs(t, err, ErrInvalidValue)
				n++
			}
			assert.Equal(t, 1, n)
		}
	})
	t.Run("stop", func(t *testing.T) {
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
	})
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s, items = open()
	t.Run("reopened", check)
	require.NoError(t, s.Close(ctx))
}

func TestFindErrors(t *testing.T) {
	for _, tc := range []struct {
		field, decl, payload string
		query                any
		err                  error
	}{
		{"x", textType, "broken", "", nil},
		{"x", textType, `{"x":123}`, "", ErrInvalidValue},
		{"x", "VECTOR4(1)", `{"x":0}`, []float32{1}, ErrInvalidValue},
	} {
		payload := []byte(tc.payload)
		if payload[0] == '{' {
			payload = codec.Compress(payload)
		}
		tbl := &Table{store: &Store{started: time.Now()}, fields: mustFields(Schema{tc.field: tc.decl}), records: map[string]recordState{"r": {Exists: true, Payload: payload}}}
		n := 0
		for _, err := range tbl.Find(t.Context(), tc.field, tc.query) {
			assert.Error(t, err)
			if tc.err != nil {
				assert.ErrorIs(t, err, tc.err)
			}
			n++
		}
		assert.Equal(t, 1, n)
	}
}

type testEmbedder func(context.Context, string) ([]float32, error)

func (f testEmbedder) EmbedText(ctx context.Context, s string) ([]float32, error) { return f(ctx, s) }

func TestEmbedder(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, bucket := testBucket(t)
	var calls []string
	failed := errors.New("model offline")
	model := testEmbedder(func(got context.Context, text string) ([]float32, error) {
		assert.Equal(t, ctx, got)
		calls = append(calls, text)
		switch text {
		case "error":
			return nil, failed
		case "short":
			return []float32{1}, nil
		case "nan":
			return []float32{1, float32(math.NaN())}, nil
		case "tea", "warm":
			return []float32{1, 0}, nil
		default:
			return []float32{0, 1}, nil
		}
	})
	s := mustStore(t, "s3://table-test/embed", WithBucket(bucket), WithEmbedder(model))
	defer func() { assert.NoError(t, s.Close(context.Background())) }()
	tbl := mustOpen(ctx, t, s, "items", Schema{"e": vec8Pair, nameField: textType})
	var clone Row
	tea, receipt := tbl.Insert(ctx, func(r *Row) error {
		if err := r.Set(nameField, "tea"); err != nil {
			return err
		}
		if err := r.Set[string]("e", "tea"); err != nil {
			return err
		}
		clone = r.Clone()
		v, ok := r.Get[[]float32]("e")
		assert.True(t, ok)
		assert.InDeltaSlice(t, []float32{1, 0}, v, 1e-4)
		return nil
	})
	require.NoError(t, receipt.Wait())
	assert.Nil(t, tea.embed)
	assert.Nil(t, clone.embed)
	cold, receipt := writeValues(t, tbl, ctx, "", map[string]any{"e": []float32{0, 1}, nameField: "ice"})
	require.NoError(t, receipt.Wait())
	seq := tbl.Find(ctx, "e", "warm")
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
	_, receipt = tbl.Write(ctx, cold.ID(), func(r *Row) error {
		raw, ok := r.Get[jsontext.Value]("e")
		require.True(t, ok)
		return r.Set("e", raw)
	})
	require.NoError(t, receipt.Wait())
	assert.Equal(t, []string{"tea", "warm", "warm"}, calls)
	for _, tc := range []struct {
		query string
		want  error
	}{{"error", failed}, {"short", ErrInvalidValue}, {"nan", ErrInvalidValue}} {
		t.Run(tc.query, func(t *testing.T) {
			n := 0
			for _, err := range tbl.Find(ctx, "e", tc.query) {
				assert.ErrorIs(t, err, tc.want)
				n++
			}
			assert.Equal(t, 1, n)
			_, receipt := tbl.Write(ctx, tea.ID(), func(r *Row) error {
				if err := r.Set(nameField, "changed"); err != nil {
					return err
				}
				return r.Set("e", tc.query)
			})
			assert.ErrorIs(t, receipt.Wait(), tc.want)
			original := mustRead(ctx, t, tbl, tea.ID())
			name, _ := original.Get[string](nameField)
			assert.Equal(t, "tea", name)
		})
	}
	_, receipt = writeValues(t, tbl, ctx, tea.ID(), map[string]any{"e": "ice"})
	require.NoError(t, receipt.Wait())
	n := len(calls)
	cancel()
	for _, err := range seq {
		assert.ErrorIs(t, err, context.Canceled)
	}
	assert.Len(t, calls, n)
}

func TestEmbedderDisabled(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/no-model", WithBucket(bucket), WithEmbedder(testEmbedder(nil)), WithEmbedder(nil))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	tbl := mustOpen(ctx, t, s, "items", Schema{"e": vec16Pair})
	_, receipt := tbl.Insert(ctx, func(row *Row) error { return row.Set("e", "text") })
	assert.ErrorIs(t, receipt.Wait(), ErrInvalidValue)
	for _, err := range tbl.Find(ctx, "e", "text") {
		assert.ErrorIs(t, err, ErrInvalidValue)
	}
}

func TestNearest(t *testing.T) {
	v := snapshotRows{delta: []viewRow{{id: "b"}, {id: "z"}, {id: "a"}, {id: "f"}}}
	hits := []entry[float32]{{math.SmallestNonzeroFloat32, location{}}, {-1, location{slot: 1}}, {0, location{slot: 2}}, {1, location{slot: 3}}}
	want := []entry[float32]{hits[3], hits[2], hits[0], hits[1]}
	assert.Equal(t, want, slices.Collect(v.nearest(hits)))
	assert.Empty(t, slices.Collect(v.nearest(nil)))
	for hit := range v.nearest(hits) {
		assert.Equal(t, "f", v.id(hit.location))
		break
	}
}

func BenchmarkNearest(b *testing.B) {
	const count = 1024
	v := snapshotRows{delta: make([]viewRow, count)}
	input := make([]entry[float32], count)
	for i := range input {
		input[i] = entry[float32]{-float32(i * 157 % count), location{slot: uint32(i)}}
	}
	for _, n := range []int{1, 10, count} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			hits := make([]entry[float32], count)
			b.ReportAllocs()
			for b.Loop() {
				copy(hits, input)
				for hit := range v.nearest(hits) {
					if hit.key == -float32(n-1) {
						break
					}
				}
			}
		})
	}
}
