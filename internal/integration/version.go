package integration

import (
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/require"
)

func pin(t *testing.T, items *api.Table) api.Version {
	t.Helper()
	v, err := items.Pin(t.Context())
	require.NoError(t, err)
	return v
}

func historical(t *testing.T, items *api.Table, v api.Version) *api.Table {
	t.Helper()
	view, err := items.Version(t.Context(), v)
	require.NoError(t, err)
	return view
}
