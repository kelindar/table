package wal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/kelindar/table/internal/codec"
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
	var records [][]byte
	require.NoError(t, log.Replay(context.Background(), func(payload []byte) error {
		records = append(records, payload)
		return nil
	}))
	assert.Equal(t, [][]byte{payload}, records)
	require.NoError(t, log.Reset())
	require.NoError(t, log.Close())
}

func TestExclusive(t *testing.T) {
	root := t.TempDir()
	first, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	second, err := Open(root, "prefix", "items")
	if err == nil {
		require.NoError(t, second.Close())
	}
	assert.Error(t, err)

	other, err := Open(root, "prefix", "other")
	require.NoError(t, err)
	require.NoError(t, other.Close())
	otherPrefix, err := Open(root, "other", "items")
	require.NoError(t, err)
	require.NoError(t, otherPrefix.Close())
	require.NoError(t, first.Close())
	require.NoError(t, first.Close())

	reopened, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
}

func TestProcess(t *testing.T) {
	root := t.TempDir()
	runWALProcess(t, "append", root)

	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	require.NoError(t, log.Replay(context.Background(), func(data []byte) error {
		return assertFrame(t, data, "first")
	}))
	runWALProcess(t, "contend", root)
	require.NoError(t, log.Close())

	runWALProcess(t, "partial", root)
	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	var records []string
	require.NoError(t, log.Replay(context.Background(), func(data []byte) error {
		var value string
		if err := codec.Unpack(5, data, &value); err != nil {
			return err
		}
		records = append(records, value)
		return nil
	}))
	assert.Equal(t, []string{"first", "second"}, records)
	require.NoError(t, log.Close())
}

func TestRecovery(t *testing.T) {
	t.Run("incomplete final record", func(t *testing.T) {
		root := t.TempDir()
		payload := mutationFrame(t, "first")
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Append(payload))
		require.NoError(t, log.Close())
		appendPartialFrame(t, root, mutationFrame(t, "second"))

		log, err = Open(root, "prefix", "items")
		require.NoError(t, err)
		var records []string
		require.NoError(t, log.Replay(context.Background(), func(data []byte) error {
			var value string
			if err := codec.Unpack(5, data, &value); err != nil {
				return err
			}
			records = append(records, value)
			return nil
		}))
		assert.Equal(t, []string{"first"}, records)
		require.NoError(t, log.Close())
	})

	t.Run("incomplete length", func(t *testing.T) {
		root := t.TempDir()
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Append(mutationFrame(t, "first")))
		require.NoError(t, log.Close())
		appendRaw(t, segmentPath(root, 1), []byte{0x80})

		log, err = Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Replay(context.Background(), func(data []byte) error {
			return assertFrame(t, data, "first")
		}))
		require.NoError(t, log.Close())
	})

	t.Run("outer length mismatch", func(t *testing.T) {
		root := t.TempDir()
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Append(mutationFrame(t, "first")))
		require.NoError(t, log.Close())

		segment := segmentPath(root, 1)
		before, err := os.ReadFile(segment)
		require.NoError(t, err)
		length, n := binary.Uvarint(before)
		require.Positive(t, n)
		require.Equal(t, uint64(len(before)-n), length)
		var prefix [binary.MaxVarintLen64]byte
		prefixLen := binary.PutUvarint(prefix[:], length+1)
		after := append(append([]byte(nil), prefix[:prefixLen]...), before[n:]...)
		require.NoError(t, os.WriteFile(segment, after, 0o600))

		_, err = Open(root, "prefix", "items")
		require.Error(t, err)
		assert.ErrorContains(t, err, "corrupt")
		contents, readErr := os.ReadFile(segment)
		require.NoError(t, readErr)
		assert.Equal(t, after, contents)
		require.NoError(t, os.WriteFile(segment, before, 0o600))
		reopened, err := Open(root, "prefix", "items")
		require.NoError(t, err, "failed Open must release ownership")
		require.NoError(t, reopened.Close())
	})

	t.Run("invalid varint", func(t *testing.T) {
		root := t.TempDir()
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Append(mutationFrame(t, "first")))
		require.NoError(t, log.Close())

		segment := segmentPath(root, 1)
		before, err := os.ReadFile(segment)
		require.NoError(t, err)
		corrupt := append(append([]byte(nil), before...), bytes.Repeat([]byte{0x80}, 9)...)
		corrupt = append(corrupt, 0x02)
		require.NoError(t, os.WriteFile(segment, corrupt, 0o600))

		_, err = Open(root, "prefix", "items")
		require.ErrorContains(t, err, "corrupt")
		contents, readErr := os.ReadFile(segment)
		require.NoError(t, readErr)
		assert.Equal(t, corrupt, contents)
		require.NoError(t, os.WriteFile(segment, before, 0o600))
		reopened, err := Open(root, "prefix", "items")
		require.NoError(t, err, "failed Open must release ownership")
		require.NoError(t, reopened.Close())
	})

	t.Run("complete checksum corruption", func(t *testing.T) {
		root := t.TempDir()
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Append(mutationFrame(t, "first")))
		require.NoError(t, log.Close())

		segment := segmentPath(root, 1)
		contents, err := os.ReadFile(segment)
		require.NoError(t, err)
		contents[len(contents)-1] ^= 1
		require.NoError(t, os.WriteFile(segment, contents, 0o600))

		log, err = Open(root, "prefix", "items")
		require.NoError(t, err)
		err = log.Replay(context.Background(), func(data []byte) error {
			var value string
			return codec.Unpack(5, data, &value)
		})
		assert.ErrorContains(t, err, "checksum mismatch")
		require.NoError(t, log.Close())
	})

	for _, suffix := range []string{".START", ".END"} {
		t.Run("valid "+suffix, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
			first := packedEntry(t, mutationFrame(t, "first"))
			marker := segmentPath(root, 1) + suffix
			require.NoError(t, os.WriteFile(marker, first, 0o600))

			log, err := Open(root, "prefix", "items")
			require.NoError(t, err)
			require.NoError(t, log.Replay(context.Background(), func(data []byte) error {
				return assertFrame(t, data, "first")
			}))
			require.NoError(t, log.Close())
			actual, err := os.ReadFile(segmentPath(root, 1))
			require.NoError(t, err)
			assert.Equal(t, first, actual)
			_, err = os.Stat(marker)
			assert.ErrorIs(t, err, os.ErrNotExist)
		})

		t.Run("partial "+suffix, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
			marker := segmentPath(root, 1) + suffix
			first := packedEntry(t, mutationFrame(t, "first"))
			partial := append(append([]byte(nil), first...), partialEntry(mutationFrame(t, "second"))...)
			require.NoError(t, os.WriteFile(marker, partial, 0o600))

			_, err := Open(root, "prefix", "items")
			require.ErrorContains(t, err, "corrupt")
			actual, readErr := os.ReadFile(marker)
			require.NoError(t, readErr)
			assert.Equal(t, partial, actual)
			require.NoError(t, os.WriteFile(marker, first, 0o600))

			log, err := Open(root, "prefix", "items")
			require.NoError(t, err, "failed Open must release ownership")
			require.NoError(t, log.Close())
		})
	}

	t.Run("both markers", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
		start := segmentPath(root, 1) + ".START"
		end := segmentPath(root, 2) + ".END"
		startData := packedEntry(t, mutationFrame(t, "start"))
		endData := packedEntry(t, mutationFrame(t, "end"))
		require.NoError(t, os.WriteFile(start, startData, 0o600))
		require.NoError(t, os.WriteFile(end, endData, 0o600))

		_, err := Open(root, "prefix", "items")
		require.ErrorContains(t, err, "corrupt")
		actualStart, err := os.ReadFile(start)
		require.NoError(t, err)
		assert.Equal(t, startData, actualStart)
		actualEnd, err := os.ReadFile(end)
		require.NoError(t, err)
		assert.Equal(t, endData, actualEnd)

		require.NoError(t, os.Remove(end))
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err, "failed Open must release ownership")
		require.NoError(t, log.Close())
	})
}

func TestEarlierSegment(t *testing.T) {
	root := t.TempDir()
	dir := testWALDir(root)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	corrupt := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}
	require.NoError(t, os.WriteFile(segmentPath(root, 1), corrupt, 0o600))
	require.NoError(t, os.WriteFile(segmentPath(root, 2), packedEntry(t, mutationFrame(t, "second")), 0o600))
	appendRaw(t, segmentPath(root, 2), partialEntry(mutationFrame(t, "third")))

	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	err = log.Replay(context.Background(), func([]byte) error { return nil })
	assert.ErrorContains(t, err, "corrupt")
	contents, err := os.ReadFile(segmentPath(root, 1))
	require.NoError(t, err)
	assert.Equal(t, corrupt, contents)
	require.NoError(t, log.Close())
}

func TestWALProcess(t *testing.T) {
	mode := os.Getenv("TABLE_WAL_PROCESS")
	if mode == "" {
		return
	}
	root := os.Getenv("TABLE_WAL_ROOT")
	switch mode {
	case "append", "partial":
		log, err := Open(root, "prefix", "items")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		value := "first"
		if mode == "partial" {
			value = "second"
		}
		data, err := codec.Pack(5, value)
		if err == nil {
			err = log.Append(data)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		if mode == "partial" {
			appendRawProcess(root, partialEntry(data))
		}
		os.Exit(0)
	case "contend":
		if _, err := Open(root, "prefix", "items"); err == nil {
			os.Exit(4)
		}
		os.Exit(0)
	default:
		os.Exit(5)
	}
}

func mutationFrame(t *testing.T, value string) []byte {
	t.Helper()
	data, err := codec.Pack(5, value)
	require.NoError(t, err)
	return data
}

func assertFrame(t *testing.T, data []byte, value string) error {
	t.Helper()
	var got string
	if err := codec.Unpack(5, data, &got); err != nil {
		return err
	}
	assert.Equal(t, value, got)
	return nil
}

func appendPartialFrame(t *testing.T, root string, data []byte) {
	t.Helper()
	appendRaw(t, segmentPath(root, 1), partialEntry(data))
}

func partialEntry(data []byte) []byte {
	var prefix [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(prefix[:], uint64(len(data)))
	return append(append([]byte(nil), prefix[:n]...), data[:min(len(data), 12)]...)
}

func packedEntry(t *testing.T, data []byte) []byte {
	t.Helper()
	var prefix [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(prefix[:], uint64(len(data)))
	return append(append([]byte(nil), prefix[:n]...), data...)
}

func appendRaw(t *testing.T, path string, data []byte) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, writeErr := file.Write(data)
	require.NoError(t, writeErr)
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
}

func appendRawProcess(root string, data []byte) {
	file, err := os.OpenFile(segmentPath(root, 1), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(6)
	}
	if _, err := file.Write(data); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(7)
	}
	if err := file.Sync(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(8)
	}
	if err := file.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(9)
	}
}

func runWALProcess(t *testing.T, mode, root string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestWALProcess$")
	cmd.Env = append(os.Environ(), "TABLE_WAL_PROCESS="+mode, "TABLE_WAL_ROOT="+root)
	output, err := cmd.CombinedOutput()
	require.NoErrorf(t, err, "subprocess failed: %s", output)
}

func testWALDir(root string) string {
	key := sha256.Sum256([]byte("prefix\x00items"))
	return filepath.Join(root, hex.EncodeToString(key[:]))
}

func segmentPath(root string, index int) string {
	return filepath.Join(testWALDir(root), fmt.Sprintf("%020d", index))
}
