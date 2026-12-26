package table

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVersionMultipart(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	for i := range 20 {
		writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.EqualValues(t, i+1, pin(t, items))
	}
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	require.Greater(t, root.Index.Parts, uint32(1))
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	for i := range 20 {
		n, err := historical(t, peer, Version(i+1)).Count(ctx)
		require.NoError(t, err)
		require.Equal(t, i+1, n)
	}
}
