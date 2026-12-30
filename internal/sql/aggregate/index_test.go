package aggregate

import (
	"math"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupIndex(t *testing.T) {
	var a, b any
	p := Plan{keys: []record.Expression{
		{Read: func(*table.RowReader) any { return a }},
		{Read: func(*table.RowReader) any { return b }},
	}}
	key := make([]record.Value, 2)
	for i, pair := range [][2]any{{"ab", "c"}, {"a", "bc"}, {"a", ""}, {"a", nil}} {
		a, b = pair[0], pair[1]
		index, fresh := p.lookupFields(nil, key)
		assert.True(t, fresh)
		assert.Equal(t, i, index)
		index, fresh = p.lookupFields(nil, key)
		assert.False(t, fresh)
		assert.Equal(t, i, index)
	}
}

func TestNumericKeys(t *testing.T) {
	var m groupIndex
	for i, x := range []any{0.0, nil, 1.5, math.Copysign(0, -1), nil, 1.5} {
		index, fresh := m.number(record.ScalarValue(x))
		assert.Equal(t, i%3, index)
		assert.Equal(t, i < 3, fresh)
	}
}

func TestGroupKeyStorage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fold  record.Collations
		text  string
		extra int
	}{
		{"binary", nil, "a\x00b", 0},
		{"unchanged", record.Collations{0, expr.NoCase}, "abc", 0},
		{"folded", record.Collations{0, expr.NoCase}, "AbC", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte(tc.text)
			p := Plan{
				keys: []record.Expression{
					{Read: func(*table.RowReader) any { return "owned" }},
					{Kind: textKind, Name: "tag"},
				},
				fold:   tc.fold,
				Shared: &record.ScanKey{Name: "tag", Value: record.Value{Valid: true, Text: codec.Borrow(data)}},
			}
			key := make([]record.Value, 2)
			_, fresh := p.lookupFields(nil, key)
			require.True(t, fresh)
			assert.Equal(t, len(p.index.buf)+tc.extra, p.index.stored.Len())
			clear(data)
			clear(p.index.buf)
			assert.Equal(t, "owned", key[0].Text)
			assert.Equal(t, tc.text, key[1].Text)
		})
	}
}
