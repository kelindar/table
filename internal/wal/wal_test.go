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
	tidwallwal "github.com/tidwall/wal"
)

// BenchmarkTrim appends 8 MiB per iteration with real syncs. Complete the
// oldest upload as each window fills, then drain the remaining uploads.
func BenchmarkTrim(b *testing.B) {
	const size = 8 << 20
	record := bytes.Repeat([]byte("w"), 8<<10)
	for _, tc := range []struct{ kib, window int }{{64, 1}, {64, 4}, {64, 16}, {1024, 4}} {
		for _, threshold := range []int64{0, 4 << 20} {
			name := fmt.Sprintf("%dKiB/window%d/trim%dMiB", tc.kib, tc.window, threshold>>20)
			b.Run(name, func(b *testing.B) {
				log, err := Open(b.TempDir(), "bench", "items")
				require.NoError(b, err)
				defer func() { assert.NoError(b, log.Close()) }()
				b.SetBytes(size)
				batch := tc.kib << 10
				positions := make([]Position, size/batch)
				trims := 0
				var rewritten int64
				for b.Loop() {
					sent := 0
					for done := range positions {
						for sent < min(done+tc.window, len(positions)) {
							for j := range batch / len(record) {
								pos, err := log.Append(record)
								if err != nil {
									b.Fatal(err)
								}
								if j == 0 {
									positions[sent] = pos
								}
							}
							sent++
						}
						var keep Position
						if done+1 < sent {
							keep = positions[done+1]
						}
						before := log.Bytes()
						if err := log.Trim(keep, threshold); err != nil {
							b.Fatal(err)
						}
						if log.Bytes() < before {
							trims++
							// This workload fits one segment. Every retained payload
							// byte is copied to START, excluding framing and metadata.
							rewritten += log.Bytes()
						}
					}
					require.Zero(b, log.Bytes())
				}
				b.ReportMetric(float64(trims)/float64(b.N), "trims/op")
				b.ReportMetric(1+float64(rewritten)/float64(b.N*size), "payload-write-amp")
			})
		}
	}
}

func TestReplay(t *testing.T) {
	root := t.TempDir()
	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	payload := []byte("record")
	_, err = log.Append(payload)
	require.NoError(t, err)
	assert.Equal(t, int64(len(payload)), log.Bytes())
	require.NoError(t, log.Close())
	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	var records [][]byte
	require.NoError(t, log.Replay(context.Background(), func(_ Position, payload []byte) error {
		records = append(records, bytes.Clone(payload))
		return nil
	}))
	assert.Equal(t, [][]byte{payload}, records)
	assert.Equal(t, int64(len(payload)), log.Bytes())
	require.NoError(t, log.Trim(Position{}, 1024))
	assert.Zero(t, log.Bytes())
	require.NoError(t, log.Close())
}

func TestTrimPrefix(t *testing.T) {
	root := t.TempDir()
	log, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	_, err = log.Append([]byte("durable"))
	require.NoError(t, err)
	second, err := log.Append([]byte("second"))
	require.NoError(t, err)
	keep, err := log.Append([]byte("pending"))
	require.NoError(t, err)
	const threshold = int64(len("durablesecond"))
	require.NoError(t, log.Trim(second, threshold))
	assert.Equal(t, threshold+int64(len("pending")), log.Bytes())

	// Block the atomic rename. A failed trim must not release any budget.
	marker := segmentPath(root, int(keep.Index)) + ".START"
	require.NoError(t, os.Mkdir(marker, 0o700))
	require.Error(t, log.Trim(keep, threshold))
	assert.Equal(t, threshold+int64(len("pending")), log.Bytes())
	require.NoError(t, os.Remove(marker))
	require.NoError(t, log.Trim(keep, threshold))
	assert.Equal(t, int64(len("pending")), log.Bytes())
	require.NoError(t, log.Close())

	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	defer func() { assert.NoError(t, log.Close()) }()
	var records []string
	require.NoError(t, log.Replay(t.Context(), func(pos Position, data []byte) error {
		assert.Equal(t, keep.Index, pos.Index)
		records = append(records, string(data))
		return nil
	}))
	assert.Equal(t, []string{"pending"}, records)
	assert.Equal(t, int64(len("pending")), log.Bytes())
}

func TestTrimRecovery(t *testing.T) {
	first := packedEntry(t, mutationFrame(t, "uploaded"))
	second := packedEntry(t, mutationFrame(t, "pending"))
	third := packedEntry(t, mutationFrame(t, "newest"))
	retained := bytes.Join([][]byte{second, third}, nil)
	for _, scenario := range []string{"empty marker", "missing last", "missing first", "gap before next segment"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
			original := segmentPath(root, 1)
			data := append(first, retained...)
			marker := segmentPath(root, 2) + ".START"
			var damaged []byte
			switch scenario {
			case "missing last":
				damaged = second
			case "missing first":
				damaged = third
			case "gap before next segment":
				original = segmentPath(root, 4)
				data = packedEntry(t, mutationFrame(t, "next"))
				damaged = second
			}
			require.NoError(t, os.WriteFile(original, data, 0o600))
			require.NoError(t, os.WriteFile(marker, damaged, 0o600))
			for range 2 {
				log, err := Open(root, "prefix", "items")
				require.NoError(t, log.Close())
				require.ErrorContains(t, err, "corrupt")
				actual, err := os.ReadFile(original)
				require.NoError(t, err)
				assert.Equal(t, data, actual)
			}
			require.NoError(t, os.WriteFile(marker, retained, 0o600))
			log, err := Open(root, "prefix", "items")
			require.NoError(t, err, "a complete replacement must remain recoverable")
			require.NoError(t, log.Close())
			actual, err := os.ReadFile(segmentPath(root, 2))
			require.NoError(t, err)
			assert.Equal(t, retained, actual)
		})
	}
}

func TestTrimFailure(t *testing.T) {
	for _, step := range []string{"delete", "rename"} {
		t.Run(step, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
			first, second := segmentPath(root, 1), segmentPath(root, 2)
			uploaded := packedEntry(t, mutationFrame(t, "uploaded"))
			pending := packedEntry(t, mutationFrame(t, "pending"))
			require.NoError(t, os.WriteFile(first, uploaded, 0o600))
			if step == "delete" {
				require.NoError(t, os.WriteFile(second, pending, 0o600))
			} else {
				appendRaw(t, first, pending)
			}
			log, err := Open(root, "prefix", "items")
			require.NoError(t, err)
			var keep Position
			require.NoError(t, log.Replay(t.Context(), func(pos Position, _ []byte) error {
				keep = pos
				return nil
			}))

			// A nonempty directory blocks the chosen operation after START is synced.
			block := second
			if step == "delete" {
				block = first
				require.NoError(t, os.Remove(first))
			}
			require.NoError(t, os.Mkdir(block, 0o700))
			child := filepath.Join(block, "block")
			require.NoError(t, os.WriteFile(child, nil, 0o600))
			before := log.Bytes()
			require.Error(t, log.Trim(keep, 0))
			assert.Equal(t, before, log.Bytes())
			require.FileExists(t, second+".START")
			_, err = log.Append(mutationFrame(t, "rejected"))
			assert.Error(t, err)
			assert.Error(t, log.Close())

			if step == "rename" {
				for range 2 {
					_, err := Open(root, "prefix", "items")
					require.Error(t, err)
					require.FileExists(t, second+".START")
				}
			}
			require.NoError(t, os.Remove(child))
			require.NoError(t, os.Remove(block))
			for range 2 {
				log, err := Open(root, "prefix", "items")
				require.NoError(t, err)
				var indexes []uint64
				require.NoError(t, log.Replay(t.Context(), func(pos Position, data []byte) error {
					indexes = append(indexes, pos.Index)
					return assertFrame(t, data, "pending")
				}))
				assert.Equal(t, []uint64{2}, indexes)
				require.NoError(t, log.Close())
			}
		})
	}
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
	require.NoError(t, log.Replay(context.Background(), func(_ Position, data []byte) error {
		return assertFrame(t, data, "first")
	}))
	runWALProcess(t, "contend", root)
	require.NoError(t, log.Close())

	runWALProcess(t, "partial", root)
	log, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	var records []string
	require.NoError(t, log.Replay(context.Background(), func(_ Position, data []byte) error {
		var value string
		if err := codec.Unpack(5, data, &value); err != nil {
			return err
		}
		records = append(records, value)
		return nil
	}))
	assert.Equal(t, []string{"first", "second", "third"}, records)
	require.NoError(t, log.Close())
}

func TestRecovery(t *testing.T) {
	t.Run("incomplete final record", func(t *testing.T) {
		root := t.TempDir()
		payload := mutationFrame(t, "first")
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		_, err = log.Append(payload)
		require.NoError(t, err)
		require.NoError(t, log.Close())
		appendPartialFrame(t, root, mutationFrame(t, "second"))

		log, err = Open(root, "prefix", "items")
		require.NoError(t, err)
		var records []string
		require.NoError(t, log.Replay(context.Background(), func(_ Position, data []byte) error {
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
		_, err = log.Append(mutationFrame(t, "first"))
		require.NoError(t, err)
		require.NoError(t, log.Close())
		appendRaw(t, segmentPath(root, 1), []byte{0x80})

		log, err = Open(root, "prefix", "items")
		require.NoError(t, err)
		require.NoError(t, log.Replay(context.Background(), func(_ Position, data []byte) error {
			return assertFrame(t, data, "first")
		}))
		require.NoError(t, log.Close())
	})

	t.Run("outer length mismatch", func(t *testing.T) {
		root := t.TempDir()
		log, err := Open(root, "prefix", "items")
		require.NoError(t, err)
		_, err = log.Append(mutationFrame(t, "first"))
		require.NoError(t, err)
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
		_, err = log.Append(mutationFrame(t, "first"))
		require.NoError(t, err)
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
		_, err = log.Append(mutationFrame(t, "first"))
		require.NoError(t, err)
		require.NoError(t, log.Close())

		segment := segmentPath(root, 1)
		contents, err := os.ReadFile(segment)
		require.NoError(t, err)
		contents[len(contents)-1] ^= 1
		require.NoError(t, os.WriteFile(segment, contents, 0o600))

		log, err = Open(root, "prefix", "items")
		require.NoError(t, err)
		err = log.Replay(context.Background(), func(_ Position, data []byte) error {
			var value string
			return codec.Unpack(5, data, &value)
		})
		assert.ErrorContains(t, err, "checksum mismatch")
		require.NoError(t, log.Close())
	})

	for _, suffix := range []string{".START", ".END"} {
		t.Run("bad checksum "+suffix, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
			path := segmentPath(root, 1)
			original := packedEntry(t, mutationFrame(t, "retained"))
			require.NoError(t, os.WriteFile(path, original, 0o600))
			damaged := bytes.Clone(original)
			damaged[len(damaged)-1] ^= 1
			require.NoError(t, os.WriteFile(path+suffix, damaged, 0o600))

			log, err := Open(root, "prefix", "items")
			if log != nil {
				require.NoError(t, log.Close())
			}
			assert.ErrorContains(t, err, "checksum mismatch")
			actual, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, original, actual)
		})

		t.Run("valid "+suffix, func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(testWALDir(root), 0o750))
			first := packedEntry(t, mutationFrame(t, "first"))
			marker := segmentPath(root, 1) + suffix
			require.NoError(t, os.WriteFile(marker, first, 0o600))

			log, err := Open(root, "prefix", "items")
			require.NoError(t, err)
			require.NoError(t, log.Replay(context.Background(), func(_ Position, data []byte) error {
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
	err = log.Replay(context.Background(), func(Position, []byte) error { return nil })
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
		if err == nil && mode == "partial" {
			_, err = log.Stage(data)
			if err == nil {
				_, err = log.Stage(mutationFrame(t, "third"))
			}
			if err == nil {
				err = log.Commit()
			}
		} else if err == nil {
			_, err = log.Append(data)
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

func TestReplayCancellation(t *testing.T) {
	log, err := Open(t.TempDir(), "prefix", "items")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, log.Close()) })
	for _, v := range []string{"first", "second"} {
		_, err = log.Append([]byte(v))
		require.NoError(t, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var seen []string
	apply := func(_ Position, data []byte) error {
		seen = append(seen, string(data))
		cancel()
		return nil
	}
	assert.ErrorIs(t, log.Replay(ctx, apply), context.Canceled)
	assert.ErrorIs(t, log.Replay(ctx, apply), context.Canceled)
	assert.Equal(t, []string{"first"}, seen)
	require.NoError(t, log.Replay(t.Context(), apply))
	assert.Equal(t, []string{"first", "first", "second"}, seen)
}

func TestFailedCommit(t *testing.T) {
	log, err := Open(t.TempDir(), "prefix", "items")
	require.NoError(t, err)
	_, err = log.Append([]byte("ok"))
	require.NoError(t, err)

	// Simulate losing the backing log after a successful commit.
	require.NoError(t, log.log.Close())
	require.ErrorContains(t, log.Replay(t.Context(), nil), "first index")
	require.ErrorContains(t, log.Trim(Position{}, 0), "last index")
	_, failure := log.Append([]byte("pending"))
	require.ErrorContains(t, failure, "append WAL")
	_, err = log.Stage([]byte("retry"))
	assert.ErrorIs(t, err, failure)
	assert.ErrorIs(t, log.Trim(Position{}, 0), failure)
	assert.Equal(t, int64(2), log.Bytes())
	require.NoError(t, log.Close())
	assert.Error(t, log.Replay(t.Context(), nil))
}

func TestOpenFailures(t *testing.T) {
	for _, tc := range []struct{ fault, want string }{
		{"root", "create WAL directory"}, {"table", "create WAL directory"}, {"lock", "open WAL lock"},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			root := t.TempDir()
			switch tc.fault {
			case "root":
				root = filepath.Join(root, "file")
				require.NoError(t, os.WriteFile(root, nil, 0o600))
			case "table":
				require.NoError(t, os.WriteFile(testWALDir(root), nil, 0o600))
			case "lock":
				require.NoError(t, os.MkdirAll(filepath.Join(testWALDir(root), ".lock"), 0o700))
			}
			_, err := Open(root, "prefix", "items")
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestLogLifecycle(t *testing.T) {
	disabled, err := Open("", "prefix", "disabled")
	require.NoError(t, err)
	assert.Nil(t, disabled)
	pos, err := disabled.Append([]byte("x"))
	require.NoError(t, err)
	assert.Zero(t, pos)
	assert.NoError(t, disabled.Replay(t.Context(), nil))
	assert.NoError(t, disabled.Trim(Position{}, 0))
	assert.NoError(t, disabled.Close())

	log, err := Open(t.TempDir(), "prefix", "enabled")
	require.NoError(t, err)
	require.NoError(t, log.Replay(t.Context(), func(Position, []byte) error {
		t.Error("empty log replayed a record")
		return nil
	}))
	require.NoError(t, log.Close())
	assert.NoError(t, log.Close())
	_, err = log.Append([]byte("x"))
	assert.ErrorIs(t, err, tidwallwal.ErrClosed)
	assert.ErrorIs(t, log.Trim(Position{}, 0), tidwallwal.ErrClosed)
	assert.ErrorIs(t, log.Replay(t.Context(), nil), tidwallwal.ErrClosed)
}

func TestLegacyOwnership(t *testing.T) {
	root := t.TempDir()
	old, err := Open(root, "prefix", "items")
	require.NoError(t, err)
	_, err = old.Append([]byte("pending"))
	require.NoError(t, err)
	scoped := func() (*Log, error) { return OpenFor(root, "bucket", "prefix", "items") }
	_, err = scoped()
	require.ErrorIs(t, err, errWALLocked)
	require.NoError(t, old.Close())
	_, err = scoped()
	require.ErrorContains(t, err, "legacy WAL")
	old, err = Open(root, "prefix", "items")
	require.NoError(t, err)
	var got string
	require.NoError(t, old.Replay(t.Context(), func(_ Position, b []byte) error { got = string(b); return nil }))
	require.Equal(t, "pending", got)
	require.NoError(t, old.Trim(Position{}, 0))
	require.NoError(t, old.Close())
	fresh, err := scoped()
	require.NoError(t, err)
	require.NoError(t, fresh.Close())
}

func TestAliasRecovery(t *testing.T) {
	dir := t.TempDir()
	const bucket = "bucket"
	const id = "items"
	load := func() (*Log, error) { return OpenFor(dir, bucket, "", id) }
	legacy, err := Open(dir, ".", id)
	require.NoError(t, err)
	_, err = load()
	require.ErrorIs(t, err, errWALLocked)
	require.NoError(t, legacy.Close())
	current, err := load()
	require.NoError(t, err)
	_, err = current.Append([]byte("canonical"))
	require.NoError(t, err)
	require.NoError(t, current.Close())
	alias, err := open(scopedDir(dir, bucket, ".", id))
	require.NoError(t, err)
	large := bytes.Repeat([]byte("a"), 1<<20)
	_, err = alias.Append([]byte("alias"))
	require.NoError(t, err)
	_, err = alias.Append(large)
	require.NoError(t, err)
	// A zero-byte record after the batch boundary still needs a commit.
	_, err = alias.Append(nil)
	require.NoError(t, err)
	_, err = load()
	require.ErrorIs(t, err, errWALLocked)
	require.NoError(t, alias.Close())
	for range 2 {
		log, err := load()
		require.NoError(t, err)
		var records []string
		require.NoError(t, log.Replay(t.Context(), func(_ Position, data []byte) error {
			records = append(records, string(data))
			return nil
		}))
		require.Len(t, records, 4)
		require.Equal(t, []string{"canonical", "alias", string(large), ""}, records)
		require.NoError(t, log.Close())
	}
}

func TestAliasCommitFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "alias")
	alias, err := open(path)
	require.NoError(t, err)
	_, err = alias.Append([]byte("pending"))
	require.NoError(t, err)
	require.NoError(t, alias.Close())

	current, err := open(filepath.Join(dir, "current"))
	require.NoError(t, err)
	// Prime the index so the backing log fails at commit, after replay.
	_, err = current.Append([]byte("first"))
	require.NoError(t, err)
	require.NoError(t, current.log.Close())
	require.ErrorContains(t, current.importAlias(path), "append WAL")
	require.NoError(t, current.Close())

	alias, err = open(path)
	require.NoError(t, err)
	var records []string
	require.NoError(t, alias.Replay(t.Context(), func(_ Position, data []byte) error {
		records = append(records, string(data))
		return nil
	}))
	require.Equal(t, []string{"pending"}, records)
	require.NoError(t, alias.Close())
}
