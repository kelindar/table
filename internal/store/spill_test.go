package store

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSpill(t *testing.T) {
	t.Run("map", func(t *testing.T) {
		s, err := NewSpill()
		require.NoError(t, err)
		defer s.Close()
		path := s.file.Name()
		data := bytes.Repeat([]byte("abcde"), 20000)
		var out io.Writer = s
		for _, part := range [][]byte{data[:37], data[37:]} {
			n, err := out.Write(part)
			require.NoError(t, err)
			require.Len(t, part, n)
		}
		view, err := s.Map()
		require.NoError(t, err)
		assert.Equal(t, data, view)
		_, err = out.Write(data)
		assert.ErrorIs(t, err, os.ErrClosed)
		_, err = s.Map()
		assert.ErrorIs(t, err, os.ErrClosed)
		s.Close()
		_, err = os.Stat(path)
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("empty", func(t *testing.T) {
		s, err := NewSpill()
		require.NoError(t, err)
		path := s.file.Name()
		_, err = s.Map()
		assert.ErrorIs(t, err, os.ErrInvalid)
		s.Close()
		s.Close()
		_, err = os.Stat(path)
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("interrupted", func(t *testing.T) {
		s, err := NewSpill()
		require.NoError(t, err)
		_, err = s.Write([]byte("partial"))
		require.NoError(t, err)
		require.NoError(t, s.file.Close())
		view, err := s.Map()
		assert.Error(t, err)
		assert.Nil(t, view)
		s.Close()
	})
	t.Run("missing directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "missing")
		t.Setenv("TMPDIR", dir)
		t.Setenv("TMP", dir)
		if os.TempDir() == dir {
			_, err := NewSpill()
			assert.ErrorIs(t, err, os.ErrNotExist)
		}
	})
}
