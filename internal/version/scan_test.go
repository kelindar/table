package version

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
