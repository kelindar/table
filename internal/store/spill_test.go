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
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				require.ErrorIs(t, err, os.ErrClosed)
			}
		})
		path := s.Name()
		data := bytes.Repeat([]byte("abcde"), 20000)
		var out io.Writer = s
		for _, part := range [][]byte{data[:37], data[37:]} {
			n, err := out.Write(part)
			require.NoError(t, err)
			require.Len(t, part, n)
		}
		view, err := MapSpill(s)
		require.NoError(t, err)
		defer view.Close()
		assert.Equal(t, data, view.Data)
		_, err = out.Write(data)
		assert.ErrorIs(t, err, os.ErrClosed)
		_, err = MapSpill(s)
		assert.ErrorIs(t, err, os.ErrClosed)
		view.Close()
		assert.Nil(t, view.Data)
		_, err = os.Stat(path)
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("empty", func(t *testing.T) {
		s, err := NewSpill()
		require.NoError(t, err)
		path := s.Name()
		_, err = MapSpill(s)
		assert.ErrorIs(t, err, os.ErrInvalid)
		require.NoError(t, s.Close())
		_, err = os.Stat(path)
		assert.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("interrupted", func(t *testing.T) {
		s, err := NewSpill()
		require.NoError(t, err)
		_, err = s.Write([]byte("partial"))
		require.NoError(t, err)
		require.NoError(t, s.Close())
		view, err := MapSpill(s)
		assert.Error(t, err)
		assert.Nil(t, view)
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
