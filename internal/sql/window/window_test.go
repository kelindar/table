package window

import (
	"testing"

	"github.com/kelindar/table/internal/sql/limit"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRank(t *testing.T) {
	current := 0
	w := Engine{Current: &current, Size: 4}
	for name, want := range map[string][]any{
		"row_number": {int64(1), int64(2), int64(3), int64(4)},
		"rank":       {int64(1), int64(1), int64(1), int64(1)},
		"dense_rank": {int64(1), int64(1), int64(1), int64(1)},
	} {
		t.Run(name, func(t *testing.T) {
			d, err := w.Eval(t.Context(), &ast.Call{Name: &ast.Ident{Name: name}}, &ast.WindowDefinition{})
			require.NoError(t, err)
			assert.Equal(t, want, d.Values)
		})
	}
	w.Meter = &limit.Meter{Options: limit.Options{MaxBufferedBytes: 1}}
	_, err := w.Eval(t.Context(), &ast.Call{Name: &ast.Ident{Name: "rank"}}, &ast.WindowDefinition{})
	assert.ErrorContains(t, err, "buffer")
}
