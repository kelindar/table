package integration

import (
	"context"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checkSharedWrite(ctx context.Context, t *testing.T, items *api.Table, id string) {
	t.Helper()
	assert.Equal(t, 1, items.Stats().Rows)
	row, err := items.Read(ctx, id)
	require.NoError(t, err)
	name, ok := row.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "book", name)
	score, ok := row.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 42, score)
}
