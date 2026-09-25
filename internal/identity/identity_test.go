package identity

import (
	cryptorand "crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"
)

func TestMachineID(t *testing.T) {
	t.Run("stable", func(t *testing.T) {
		first := machineID()
		require.Equal(t, first, machineID())
		require.NotZero(t, first)
		require.Equal(t, uint32(pid), uint32(first))
	})
	t.Run("sources", func(t *testing.T) {
		noID := func() (string, error) { return "", errors.New("missing") }
		assert.Equal(t, uint32(xxh3.HashString("platform"))&0x7fffffff,
			machineIDFrom(func() (string, error) { return "platform", nil }, noID, strings.NewReader("")))
		assert.Equal(t, uint32(xxh3.HashString("host"))&0x7fffffff,
			machineIDFrom(noID, func() (string, error) { return "host", nil }, strings.NewReader("")))
		assert.Equal(t, binary.BigEndian.Uint32([]byte("abcd"))&0x7fffffff,
			machineIDFrom(noID, noID, strings.NewReader("abcd")))
		assert.Equal(t, uint32(pid)&0x7fffffff,
			machineIDFrom(noID, noID, strings.NewReader("")))
	})
}

func TestProcessIDFrom(t *testing.T) {
	const process = 1234
	assert.Equal(t, process^int(crc32.ChecksumIEEE([]byte("/container"))),
		processIDFrom(process, []byte("/container"), nil))
	assert.Equal(t, process, processIDFrom(process, []byte("/"), nil))
	assert.Equal(t, process, processIDFrom(process, []byte("/container"), errors.New("missing")))
}

func TestValid(t *testing.T) {
	for _, id := range []string{"", ".", "..", "a/b", `a\b`} {
		assert.False(t, Valid(id), "ID %q must be rejected", id)
	}
	assert.True(t, Valid("row-1"))
	assert.True(t, Valid("a:b"))
}

func TestNew(t *testing.T) {
	t.Run("unique", func(t *testing.T) {
		const count = 1024
		ids := make(chan string, count)
		errs := make(chan error, count)
		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range count / 16 {
					id, err := New()
					if err != nil {
						errs <- err
						return
					}
					ids <- id
				}
			}()
		}
		wg.Wait()
		close(ids)
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
		seen := make(map[string]struct{}, count)
		for id := range ids {
			assert.Len(t, id, 22)
			assert.True(t, Valid(id))
			decoded, err := base64.RawURLEncoding.DecodeString(id)
			require.NoError(t, err)
			assert.Len(t, decoded, 16)
			_, exists := seen[id]
			assert.False(t, exists, "duplicate ID %q", id)
			seen[id] = struct{}{}
		}
		assert.Len(t, seen, count)
	})
	t.Run("entropy failure", func(t *testing.T) {
		reader := cryptorand.Reader
		cryptorand.Reader = strings.NewReader("")
		t.Cleanup(func() { cryptorand.Reader = reader })
		id, err := New()
		assert.Empty(t, id)
		assert.Error(t, err)
	})
}
