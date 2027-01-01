package store

import (
	"context"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/table/internal/wait"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db #1")
	location := (&url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(dir), "/")}).String()
	for _, name := range []string{":memory:", location} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c, err := Connect(name, nil, 4, false)
			require.NoError(t, err)
			s := c.Objects
			const key = "tables/CON/data"
			data := []byte("book")
			tag, ok, err := s.Create(ctx, key, data)
			require.NoError(t, err)
			require.True(t, ok)
			data[0] = 'x'
			got, version, err := s.ReadVersion(ctx, key)
			require.NoError(t, err)
			require.Equal(t, "book", string(got))
			assert.Equal(t, tag, version)
			got[0] = 'y'
			_, ok, err = s.Replace(ctx, key, tag, []byte("new"))
			require.NoError(t, err)
			assert.True(t, ok)
			_, ok, err = s.Replace(ctx, key, tag, nil)
			require.NoError(t, err)
			assert.False(t, ok)
			require.NoError(t, s.Write(ctx, "tables/con/data", nil))
			entries, err := s.List(ctx, "tables")
			require.NoError(t, err)
			require.Len(t, entries, 2)
			assert.ElementsMatch(t, []string{"CON", "con"}, []string{entries[0].Name(), entries[1].Name()})
			assert.ErrorIs(t, s.Write(ctx, key, make([]byte, 5)), ErrTooLarge)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			assert.ErrorIs(t, s.Delete(canceled, key), context.Canceled)
			require.NoError(t, s.Delete(ctx, key))
			require.NoError(t, s.Delete(ctx, key))
			_, err = s.Read(ctx, key)
			assert.ErrorIs(t, err, fs.ErrNotExist)
		})
	}
}

func TestLocalOptions(t *testing.T) {
	for _, name := range []string{"file:relative", "file://host/share", "file:///db?query", "file:///db#frag", "file:///%ZZ", ":memory:"} {
		_, err := Connect(name, nil, 16, true)
		assert.Error(t, err, name)
	}
	_, err := Connect(":memory:", new(s3.Bucket), 16, false)
	assert.Error(t, err)
}

func TestFileContention(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	const key = "a/b"
	start := make(chan struct{})
	var writers sync.WaitGroup
	var created, replaced atomic.Int32
	for i := range 16 {
		writers.Go(func() {
			s := &local{gate: wait.NewGate(), dir: dir, limit: 32}
			<-start
			_, ok, err := s.Create(ctx, key, []byte("first"))
			assert.NoError(t, err)
			if ok {
				created.Add(1)
			}
			_, ok, err = s.Replace(ctx, key, tag([]byte("first")), []byte(strconv.Itoa(i)))
			assert.NoError(t, err)
			if ok {
				replaced.Add(1)
			}
		})
	}
	close(start)
	writers.Wait()
	assert.EqualValues(t, 1, created.Load())
	assert.EqualValues(t, 1, replaced.Load())
}

func TestFileStaging(t *testing.T) {
	const key = "a/b"
	const crash = 19
	if dir := os.Getenv("TABLE_STAGING_DIR"); dir != "" {
		writer := &local{gate: wait.NewGate(), dir: dir, limit: 16}
		require.NoError(t, writer.lock(t.Context()))
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".table.pending"), []byte("interrupted"), 0600))
		runtime.KeepAlive(writer)
		os.Exit(crash)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s := &local{gate: wait.NewGate(), dir: t.TempDir(), limit: 16}
	require.NoError(t, s.Write(ctx, key, []byte("old")))
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFileStaging$")
	cmd.Env = append(os.Environ(), "TABLE_STAGING_DIR="+s.dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", output)
	require.Equal(t, crash, exit.ExitCode(), "%s", output)

	data, err := s.Read(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "old", string(data))
	require.NoError(t, s.Write(ctx, key, []byte("new")))
	data, err = s.Read(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "new", string(data))
	s.limit = 2
	_, err = s.Read(ctx, key)
	assert.ErrorIs(t, err, ErrTooLarge)
}
