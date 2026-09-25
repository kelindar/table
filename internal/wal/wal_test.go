package wal

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplay(t *testing.T) {
	root := t.TempDir()
	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	payload := []byte("record")
	require.NoError(t, log.Append(payload))
	require.NoError(t, log.Close())
	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	records, err := log.Replay()
	require.NoError(t, err)
	assert.Equal(t, [][]byte{payload}, records)
	require.NoError(t, log.Reset())
	require.NoError(t, log.Close())
}
