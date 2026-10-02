package identity

import (
	cryptorand "crypto/rand"
	"encoding/base64"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

func BenchmarkNew(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := New(); err != nil {
			b.Fatal(err)
		}
	}
}
