package integration

import (
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"math"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestRowNumberJSON(t *testing.T) {
	for _, number := range []float64{0, math.Copysign(0, -1), 1.25, -17, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		row := storedRow(t, api.Schema{nameField: textType, numberField: realType}, `{"name":"kept","number":1}`)
		require.NoError(t, row.Set(numberField, number))
		raw, err := row.MarshalJSON()
		require.NoError(t, err)
		var decoded struct {
			Name   string  `json:"name"`
			Number float64 `json:"number"`
		}
		require.NoError(t, json.Unmarshal(raw, &decoded))
		assert.Equal(t, "kept", decoded.Name)
		assert.Equal(t, number, decoded.Number)
		assert.Equal(t, math.Signbit(number), math.Signbit(decoded.Number))
	}
}

func TestJSONRollback(t *testing.T) {
	for _, staged := range []string{"inline", "map"} {
		for _, tc := range []struct {
			name  string
			input string
			err   error
		}{
			{"unknown field", `{"score":2,"missing":3}`, api.ErrInvalidValue},
			{"size limit", `{"score":2,"name":"too-long"}`, api.ErrTooLarge},
			{"wrong type", `{"score":2,"name":false}`, api.ErrInvalidValue},
		} {
			t.Run(staged+"/"+tc.name, func(t *testing.T) {
				row := limitedRow(t, testSchema(), 7)
				require.NoError(t, row.Set(nameField, "before"))
				if staged == "map" {
					require.NoError(t, row.Set(scoreField, 1))
				}
				before := row.Clone()
				assert.ErrorIs(t, row.UnmarshalJSON([]byte(tc.input)), tc.err)
				assert.Equal(t, before, row)
			})
		}
	}
}

func TestDocumentOwnership(t *testing.T) {
	defs := api.Schema{"doc": jsonType}
	var r api.RowReader
	load := func(payload string) {
		r.Reset(storedRow(t, defs, payload))
	}
	load(`{"doc":{"key":"first"}}`)
	parsed, ok := r.Get[gjson.Result]("doc")
	require.True(t, ok)
	raw, ok := r.Get[jsontext.Value]("doc")
	require.True(t, ok)
	values, ok := r.Get[map[string]string]("doc")
	require.True(t, ok)

	load(`{"doc":{"key":"other"}}`)
	next, ok := r.Get[gjson.Result]("doc")
	require.True(t, ok)
	assert.Equal(t, "other", next.Get("key").String())
	assert.Equal(t, "first", parsed.Get("key").String())
	assert.Equal(t, "first", values["key"])
	assert.JSONEq(t, `{"key":"first"}`, string(raw))
}

func TestRowFieldNames(t *testing.T) {
	const original = "original"
	for _, field := range []string{"plain", "a.b", "a\\b", ":name", "@this", "a|b", "#", "*", "?", "[name]"} {
		t.Run(field, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := t.Context()
			open := func() *api.Store { return mustStore(t, "s3://table-test/field-names", api.WithBucket(bucket)) }
			s := open()
			items := mustOpen(ctx, t, s, "items", api.Schema{field: textType})
			created, receipt := writeValues(ctx, t, items, "", map[string]any{field: original})
			require.NoError(t, s.Flush(ctx))
			require.NoError(t, receipt.Wait())
			check := func(tbl *api.Table) {
				r := mustRead(ctx, t, tbl, created.ID())
				value, ok := r.Get[string](field)
				require.True(t, ok)
				assert.Equal(t, original, value)
			}
			check(items)
			require.NoError(t, s.Close(ctx))
			s = open()
			check(mustOpen(ctx, t, s, "items", nil))
			require.NoError(t, s.Close(ctx))
		})
	}
}
