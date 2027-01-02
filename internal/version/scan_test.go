package version

import (
	"context"
	"io/fs"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type interruptedPin struct{ store.Objects }

func (s interruptedPin) Write(ctx context.Context, key string, data []byte) error {
	if _, err := s.Read(ctx, key); err == nil {
		return fs.ErrPermission
	}
	return s.Objects.Write(ctx, key, data)
}

func TestPinRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, err := store.Connect(":memory:", nil, 512, false)
		require.NoError(t, err)
		ctx, release, err := PinScan(t.Context(), interruptedPin{conn.Objects}, "scans", Snapshot{})
		require.NoError(t, err)
		defer release()
		time.Sleep(scanLifetime / 2)
		assert.ErrorIs(t, ctx.Err(), context.Canceled)
	})
}

func TestPinErrors(t *testing.T) {
	conn, err := store.Connect(":memory:", nil, 512, false)
	require.NoError(t, err)
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = PinScan(canceled, conn.Objects, "scans", Snapshot{})
	require.ErrorIs(t, err, context.Canceled)
	var plan Retention[uint64]
	plan.Begin(checkpoint.Pointer{})
	assert.ErrorIs(t, plan.RetainScans(canceled, conn.Objects, "scans", checkpoint.Store{}), context.Canceled)
	_, err = readScan(canceled, conn.Objects, "scans/key", nil)
	assert.ErrorIs(t, err, context.Canceled)
	// A reader can finish between listing and reading the pin.
	pin, err := readScan(ctx, conn.Objects, "scans/key", nil)
	require.NoError(t, err)
	assert.Empty(t, pin)
	// Corrupt metadata must stop collection.
	require.NoError(t, conn.Objects.Write(ctx, "scans/key", []byte("broken")))
	assert.Error(t, plan.RetainScans(ctx, conn.Objects, "scans", checkpoint.Store{}))
}

func TestScanPin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		conn, err := store.Connect(":memory:", nil, 512, false)
		require.NoError(t, err)
		view := Snapshot{Head: checkpoint.Pointer{ID: "old"}, Segments: []string{"b", "d"}}
		reader, cancel := context.WithCancel(ctx)
		_, release, err := PinScan(reader, conn.Objects, "scans", view)
		require.NoError(t, err)
		defer release()
		retained := func(names ...string) Retention[uint64] {
			plan := Retention[uint64]{Names: names}
			plan.Begin(checkpoint.Pointer{})
			require.NoError(t, plan.RetainScans(ctx, conn.Objects, "scans", checkpoint.Store{}))
			return plan
		}

		// A reader paused in a callback still renews its pin.
		time.Sleep(2*scanLifetime + time.Second)
		active := retained("a", "b", "c", "d", "e")
		assert.Contains(t, active.Live, "old")
		assert.Equal(t, []string{"a", "e"}, active.Prunable())
		assert.Equal(t, []string{"a", "e"}, retained("a", "c", "e").Prunable())
		assert.Empty(t, retained().Prunable())

		// Simulate a crash by stopping renewal without releasing the object.
		cancel()
		synctest.Wait()
		time.Sleep(scanLifetime + time.Second)
		expired := retained("a", "b", "c", "d", "e")
		assert.Empty(t, expired.Live)
		assert.Len(t, expired.Prunable(), 5)
		entries, err := conn.Objects.List(ctx, "scans")
		require.NoError(t, err)
		assert.Empty(t, entries)
	})
}
