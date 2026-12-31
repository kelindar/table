package table

import (
	"context"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/wait"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errInjectedCheckpointCrash = storetest.ErrCheckpointCrash

func openShards(t *testing.T, url string) *Table {
	t.Helper()
	store := mustStore(t, "s3://table-test/sharded", WithBucket(testBucketAt(url)), WithMaxObjectBytes(512), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	return mustOpen(t.Context(), t, store, "items", testSchema())
}

func seedShards(t *testing.T, items *Table) map[string]int64 {
	t.Helper()
	ctx := t.Context()
	scores := make(map[string]int64)
	for i := range 48 {
		row, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		scores[row.ID()] = int64(i)
	}
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	return scores
}

func TestBusyPoll(t *testing.T) {
	// A foreground operation already owns storage. The store's only
	// maintenance loop must be free to move on to the next table.
	table := &Table{records: make(map[string]recordState), storageGate: wait.NewGate(), store: &Store{ctx: t.Context()}}
	table.storageGate.Lock()
	defer table.storageGate.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.False(t, table.pollReady(0))
	table.maintain(ctx)
	require.NoError(t, ctx.Err())
}

func TestPollBackoff(t *testing.T) {
	const tick = time.Second
	items := &Table{store: &Store{options: options{RefreshInterval: tick}}, storageGate: wait.NewGate(), records: make(map[string]recordState)}
	items.sweepAt = time.Now().Add(time.Hour)
	items.skipPolls = 59
	items.mu.Lock()
	ready := items.pollReady(0)
	items.mu.Unlock()
	require.False(t, ready)
	require.Equal(t, 59, items.skipPolls)
	require.False(t, items.pollReady(int64(idleIntervals*tick-1)))
	require.True(t, items.pollReady(int64(idleIntervals*tick)))
	items.known = make(map[string]segmentState)
	for i := range checkpointSegmentLimit {
		items.known[strconv.Itoa(i)] = segmentState{}
	}
	require.True(t, items.pollReady(0))
	items.held = 1
	require.False(t, items.pollReady(0))
	items.requestSweep()
	require.True(t, items.pollReady(0))
	require.Equal(t, 57, items.skipPolls)
}

func TestIdlePolling(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/poll", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	calls := new(storetest.Calls)
	store.storage = calls.Count(store.storage)
	items := mustOpen(ctx, t, store, "items", testSchema())
	store.cancelRefresh()
	<-store.maintenance
	poll := func(want int64) {
		t.Helper()
		calls.Requests.Store(0)
		ready := items.pollReady(int64(time.Since(store.started)))
		require.Equal(t, want != 0, ready)
		if ready {
			items.maintain(ctx)
		}
		assert.Equal(t, want, calls.Requests.Load())
	}

	// Keep the table locally active through successive quiet polls.
	for _, ticks := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
		for range ticks - 1 {
			_, err := items.Count(ctx)
			require.NoError(t, err)
			poll(0)
		}
		poll(2)
	}
	require.NoError(t, items.Refresh(ctx))
	poll(2)
	poll(2)
	poll(0)

	other := mustStore(t, "s3://table-test/poll", WithBucket(bucket), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, other.Close(context.Background())) })
	writer := mustOpen(ctx, t, other, "items", nil)
	row, r := writeValues(t, writer, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, r.Wait())
	poll(3)
	poll(2)
	mustRead(ctx, t, items, row.ID())
	poll(0)
	hibernateTable(ctx, t, items)
	require.Greater(t, items.sleepUntil.Load(), int64(time.Since(store.started)))
	items.sweepAt = time.Now().Add(-time.Hour)
	poll(0)
	mustRead(ctx, t, items, row.ID())
	require.True(t, items.sweepDue(false))
	require.Zero(t, items.sleepUntil.Load())
}

func TestCompactBacklog(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	peer, writer := openShards(t, server.URL()), openShards(t, server.URL())
	writeValues(t, writer, ctx, "", map[string]any{scoreField: 42})
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, peer.Refresh(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))

	calls := new(storetest.Calls)
	peer.store.storage = calls.Count(peer.store.storage)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, peer.compactBacklog(canceled), context.Canceled)
	require.NoError(t, peer.compactBacklog(ctx))
	assert.EqualValues(t, 1, calls.Requests.Load(), "only recheck the pointer after a peer published")
	require.NoError(t, peer.Refresh(ctx))
	require.NoError(t, peer.compactBacklog(ctx))
	assert.Empty(t, peer.known)
}

func TestPinnedBacklog(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	store := mustStore(t, "s3://table-test/pinned-backlog", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items := mustOpen(ctx, t, store, "items", testSchema())
	for i := range checkpointSegmentLimit {
		writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.NoError(t, store.Flush(ctx))
	}
	v := pin(t, items)
	items.maintain(ctx)
	root, _, err := items.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, root.Head.ID)
	require.NotEmpty(t, root.Coverage.ID)
	items.maintain(ctx)
	// The next checkpoint covers both generations but prunes only the second.
	for i := range checkpointSegmentLimit {
		writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.NoError(t, store.Flush(ctx))
	}
	require.NoError(t, items.compact(ctx))
	require.NoError(t, items.Refresh(ctx))
	calls := new(storetest.Calls)
	store.storage = calls.Count(store.storage)
	items.maintain(ctx)
	assert.EqualValues(t, 2, calls.Requests.Load(), "only list and pointer, even with a full backlog held by a pin")
	require.NoError(t, items.Unpin(ctx, v))
	items.maintain(ctx)
	assert.Empty(t, server.ListObjects(items.key("segments/")))
	require.NoError(t, items.Refresh(ctx))
	n, err := items.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2*checkpointSegmentLimit, n)
	items.maintain(ctx)
	drained, _, err := items.disk().ReadRoot(ctx)
	require.NoError(t, err)
	assert.Empty(t, drained.Coverage)
	m, err := items.disk().ReadCurrent(ctx, drained, keepFrames)
	require.NoError(t, err)
	assert.Empty(t, m.Meta.Coverage)
	assert.Len(t, server.ListObjects(items.key("checkpoints/")), 1)
}

// Both the releasing handle and a live peer must be able to finish cleanup.
func TestRemoteRelease(t *testing.T) {
	for _, runner := range []string{"sleeping", "active peer", "reopened"} {
		t.Run(runner, func(t *testing.T) {
			ctx := t.Context()
			server, _ := testBucket(t)
			server.SetRequestLogging(false)
			a := openShards(t, server.URL())
			writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
			v := pin(t, a)
			require.NoError(t, a.Refresh(ctx))
			require.NoError(t, a.compact(ctx))
			require.NoError(t, a.Refresh(ctx))
			b := openShards(t, server.URL())
			hibernateTable(ctx, t, b)
			require.NoError(t, b.Unpin(ctx, v))
			require.Zero(t, b.sleepUntil.Load())
			require.Len(t, server.ListObjects(a.key("segments/")), 1)
			switch runner {
			case "active peer":
				a.maintain(ctx)
			case "reopened":
				openShards(t, server.URL()).maintain(ctx)
			default:
				b.maintain(ctx)
			}
			require.False(t, b.isActive())
			require.Empty(t, server.ListObjects(a.key("segments/")))
			require.Equal(t, 1, a.Stats().Rows)
		})
	}
}

type interruptFirstPin struct{ objectStore }

func (s interruptFirstPin) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if strings.HasSuffix(key, "/checkpoint.bin") {
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.Create(ctx, key, data)
}

func TestFirstPinSweep(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	original := a.store.storage
	a.store.storage = interruptFirstPin{original}
	for range 3 {
		_, err := a.Pin(ctx)
		require.ErrorIs(t, err, errInjectedCheckpointCrash)
	}
	a.store.storage = original
	abandoned := server.ListObjects(a.key("checkpoints/"))
	require.Len(t, abandoned, 3)
	peer := openShards(t, server.URL())
	deadline := peer.sweepAt
	hibernateTable(ctx, t, peer)
	require.Equal(t, deadline, peer.sweepAt)
	peer.sweepAt = time.Now().Add(-24 * time.Hour)
	peer.maintain(ctx)
	require.False(t, peer.isActive())
	for _, key := range abandoned {
		_, ok := server.GetObject(key)
		assert.False(t, ok)
	}
	root, _, err := peer.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, root.Head.ID, "a new checkpoint fences stale proposals")
	require.Zero(t, root.Last)
	require.EqualValues(t, 1, pin(t, a))
}

func TestCompactionBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &Table{commandMu: wait.NewGate(), store: &Store{}}
		run := func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Greater(t, time.Until(deadline), storageAttemptTimeout)
			<-ctx.Done()
			return ctx.Err()
		}
		a.store.longRunning.Store(maintenanceWorkers - 1)
		require.False(t, a.backgroundCompact(t.Context(), run))
		require.Zero(t, a.compactBudget)
		a.store.longRunning.Store(0)
		require.False(t, a.backgroundCompact(t.Context(), run))
		first := a.compactBudget
		require.False(t, a.backgroundCompact(t.Context(), run))
		assert.Greater(t, a.compactBudget, first)
		assert.ErrorIs(t, a.Stats().CompactionError, context.DeadlineExceeded)
		assert.NoError(t, a.Stats().RefreshError)
		assert.True(t, a.sweepAt.IsZero())
		require.False(t, a.backgroundCompact(t.Context(), func(context.Context) error { panic("storage unavailable") }))
		assert.ErrorContains(t, a.Stats().CompactionError, "storage unavailable")
	})
}

// Block one checkpoint listing until shutdown. Another table must still poll.
type stalledPolls struct {
	objectStore
	fast atomic.Int32
}

func (s *stalledPolls) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if strings.HasSuffix(key, "/fast/segments") {
		s.fast.Add(1)
		return nil, fs.ErrPermission
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRefreshFairness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		polls := new(stalledPolls)
		s := &Store{ctx: ctx, refreshCtx: ctx, started: time.Now(), storage: polls,
			options: options{RefreshInterval: time.Second}, maintenance: make(chan struct{})}
		for i := range maintenanceWorkers + 1 {
			a := &Table{store: s, id: "slow", storageGate: wait.NewGate(), records: make(map[string]recordState)}
			a.refreshBudget = time.Minute
			if i == maintenanceWorkers {
				a.id, a.refreshBudget = "fast", 0
			}
			s.opened = append(s.opened, a)
		}
		sleeping := &Table{store: s, id: "fast", storageGate: wait.NewGate(), records: make(map[string]recordState)}
		sleeping.sleepUntil.Store(int64(time.Hour))
		s.opened = append(s.opened, sleeping)
		go s.maintain()
		synctest.Wait()
		for i := range 3 {
			time.Sleep(time.Second)
			synctest.Wait()
			require.EqualValues(t, maintenanceWorkers-1, s.longRunning.Load())
			require.EqualValues(t, i+1, polls.fast.Load())
		}
		cancel()
		<-s.maintenance
	})
}

type holdSweep struct {
	objectStore
	armed           atomic.Bool
	entered, polled chan struct{}
}

func (s *holdSweep) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if s.armed.Load() {
		switch {
		case strings.HasSuffix(key, "/slow/checkpoints"):
			select {
			case s.entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		case strings.HasSuffix(key, "/fast/segments"):
			select {
			case s.polled <- struct{}{}:
			default:
			}
		}
	}
	return s.objectStore.List(ctx, key)
}

func TestIndependentPolls(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/parallel-poll", WithBucket(bucket), WithRefreshInterval(20*time.Millisecond))
	gate := &holdSweep{objectStore: store.storage, entered: make(chan struct{}, 1), polled: make(chan struct{}, 1)}
	store.storage = gate
	t.Cleanup(func() { gate.armed.Store(false); require.NoError(t, store.Close(context.Background())) })
	slow := mustOpen(ctx, t, store, "slow", testSchema())
	fast := mustOpen(ctx, t, store, "fast", testSchema())
	fast.lastUsed.Store(int64(time.Hour)) // Keep the peer resident while the checkpoint waits.
	v := pin(t, slow)
	gate.armed.Store(true)
	require.NoError(t, slow.Unpin(ctx, v))
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("checkpoint did not start")
	}
	// Ignore any listing started before the checkpoint.
	select {
	case <-gate.polled:
	default:
	}
	select {
	case <-gate.polled:
	case <-ctx.Done():
		t.Fatal("peer refresh stalled")
	}
	gate.armed.Store(false)
	require.NoError(t, store.Close(ctx))
}

// Adding history alone must not cause an observer to checkpoint every edit.
func TestPeerPins(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	writer, peer := openShards(t, server.URL()), openShards(t, server.URL())
	for i := range 9 {
		writeValues(t, writer, ctx, "", map[string]any{scoreField: i})
		pin(t, writer)
		peer.maintain(ctx)
	}
	root, _, err := peer.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.Empty(t, root.Head.ID)
	require.Equal(t, 9, peer.Stats().Rows)
	// A release followed by a pin between polls still requests cleanup.
	require.NoError(t, writer.Unpin(ctx, 1))
	pin(t, writer)
	peer.maintain(ctx)
	root, _, err = peer.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, root.Head.ID)
	require.EqualValues(t, 1, root.Released)
}

func TestSweepPublication(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	a := openShards(t, server.URL())
	first, second := pin(t, a), pin(t, a)
	require.NoError(t, a.Unpin(ctx, first))
	require.NoError(t, a.Unpin(ctx, second))
	// A sweep planned before the second release must not mark it clean.
	require.NoError(t, a.finishSweep(ctx, 1))
	root, _, err := a.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, root.PendingRelease())
	a.store.storage = &storetest.FailReplace{Objects: a.store.storage, Fail: true}
	require.ErrorIs(t, a.compact(ctx), errInjectedCheckpointCrash)
	peer := openShards(t, server.URL())
	require.True(t, peer.sweepAt.IsZero())
	require.NoError(t, peer.compact(ctx))
	root, _, err = peer.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.Zero(t, root.PendingRelease())
}

func TestCleanReopen(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	seedShards(t, a)
	pin(t, a)
	poll := func() int64 {
		b := openShards(t, server.URL())
		calls := new(storetest.Calls)
		b.store.storage = calls.Count(b.store.storage)
		b.maintain(ctx)
		return calls.Requests.Load()
	}
	baseline := poll()
	require.NoError(t, a.Unpin(ctx, pin(t, a)))
	require.NoError(t, a.compact(ctx))
	require.Equal(t, baseline, poll())
	require.Equal(t, baseline, poll())
}

func TestIdleCleanup(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	seedShards(t, items)
	require.NoError(t, items.Refresh(ctx))
	calls := new(storetest.Calls)
	items.store.storage = calls.Count(items.store.storage)
	require.NoError(t, items.compact(ctx))
	require.Zero(t, calls.Requests.Load())
	items.sweepAt = time.Time{}
	require.NoError(t, items.compact(ctx))
	require.Positive(t, calls.Requests.Load())
	require.Zero(t, calls.Written.Load())
}

type slowShards struct{ objectStore }

func (s slowShards) Read(ctx context.Context, key string) ([]byte, error) {
	// Model a generation that needs more than a single refresh deadline.
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= storageAttemptTimeout && strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 {
		return nil, context.DeadlineExceeded
	}
	return s.objectStore.Read(ctx, key)
}

func TestRefreshBudget(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	writer, peer := openShards(t, server.URL()), openShards(t, server.URL())
	scores := seedShards(t, writer)
	peer.store.storage = slowShards{peer.store.storage}
	peer.maintain(ctx)
	require.ErrorIs(t, peer.Stats().RefreshError, context.DeadlineExceeded)
	require.Equal(t, 2*storageAttemptTimeout, peer.refreshBudget)
	peer.maintain(ctx)
	require.NoError(t, peer.Stats().RefreshError)
	checkScores(ctx, t, peer, scores)
}

// BenchmarkTenants measures one maintenance pass over a store with 10%
// resident tables. Start quiet tables at their maximum poll delay.
func BenchmarkTenants(b *testing.B) {
	n := benchmarkSize(b, "TABLE_BENCH_TABLES", 100)
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	ctx := b.Context()
	s := mustStore(b, "s3://table-test/tenants", WithBucket(bucket))
	defer func() { assert.NoError(b, s.Close(ctx)) }()
	s.cancelRefresh()
	base := liveHeap()
	active := max(1, n/10)
	for i := range n {
		t := mustOpen(ctx, b, s, strconv.Itoa(i), Schema{scoreField: realType})
		if i >= active {
			t.lastUsed.Store(-int64(24 * time.Hour))
			t.maintain(ctx)
			require.False(b, t.isActive())
		}
	}
	<-s.maintenance
	heap := liveHeap() - base
	// Stagger the steady-state phase so every 60 passes sample all tables.
	for i, t := range s.opened[:active] {
		t.pollDelay, t.skipPolls = 60, i%60
	}
	before := s.Stats()
	dispatched := 0
	for b.Loop() {
		now := int64(time.Since(s.started))
		for i, t := range s.opened {
			if i < active {
				t.touch()
			}
			if t.pollReady(now) {
				dispatched++
				t.maintain(ctx)
			}
		}
	}
	b.ReportMetric(float64(dispatched)/float64(b.N), "dispatches/pass")
	after := s.Stats()
	b.ReportMetric(float64(heap)/float64(n), "heap-B/table")
	b.ReportMetric(float64(after.Lists-before.Lists)/float64(b.N), "lists/pass")
	b.ReportMetric(float64(after.Gets-before.Gets)/float64(b.N), "gets/pass")
	for i, t := range s.opened {
		require.Equal(b, i < active, t.isActive())
		require.NoError(b, t.Stats().RefreshError)
	}
}

type countRefreshList struct {
	objectStore
	segmentLists atomic.Int64
	fail         atomic.Bool
}

func (s *countRefreshList) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if strings.HasSuffix(key, "/segments") {
		s.segmentLists.Add(1)
		if s.fail.Load() {
			return nil, errInjectedRefresh
		}
	}
	return s.objectStore.List(ctx, key)
}

func TestPeriodicRefreshStats(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore := mustStore(t, "s3://table-test/periodic-refresh", WithBucket(bucket))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/periodic-refresh", WithBucket(bucket), WithRefreshInterval(15*time.Millisecond))
	counting := &countRefreshList{objectStore: readerStore.storage}
	readerStore.storage = counting
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{nameField: "from writer"})
	require.NoError(t, receipt.Wait())

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		_, err := reader.Read(ctx, row.ID())
		assert.NoError(check, err)
	}, 3*time.Second, 5*time.Millisecond)
	stats := reader.Stats()
	assert.False(t, stats.LastRefresh.IsZero())
	assert.NoError(t, stats.RefreshError)
	assert.Positive(t, counting.segmentLists.Load())

	counting.fail.Store(true)
	assert.ErrorIs(t, reader.Refresh(ctx), errInjectedRefresh)
	failed := reader.Stats()
	assert.False(t, failed.LastRefresh.Before(stats.LastRefresh))
	assert.ErrorIs(t, failed.RefreshError, errInjectedRefresh)
	counting.fail.Store(false)
	require.NoError(t, reader.Refresh(ctx))
	stats = reader.Stats()
	assert.NoError(t, stats.RefreshError)

	require.NoError(t, readerStore.Close(ctx))
	reader.recordRefresh(context.Canceled) // Simulate the last worker exiting during shutdown.
	assert.NoError(t, reader.Stats().RefreshError)
	listCount := counting.segmentLists.Load()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, listCount, counting.segmentLists.Load())
	require.NoError(t, writerStore.Close(ctx))
}

// Pause a refresh after its segment listing has been captured.
func duringListing(t *testing.T, items *Table, change func()) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	barrier := storetest.NewListBarrier(items.store.storage)
	items.store.storage = barrier
	done := make(chan error, 1)
	go func() { done <- items.Refresh(ctx) }()
	select {
	case <-barrier.Entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	change()
	close(barrier.Release)
	return <-done
}

func TestRefreshPruneRace(t *testing.T) {
	server, _ := testBucket(t)
	writer, reader := openShards(t, server.URL()), openShards(t, server.URL())
	ctx := t.Context()
	row, _ := writeValues(t, writer, ctx, "", map[string]any{nameField: "durable"})
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, duringListing(t, reader, func() {
		require.NoError(t, writer.writeCheckpoint(ctx))
		require.NoError(t, writer.prune(ctx))
	}))
	loaded := mustRead(ctx, t, reader, row.ID())
	name, ok := loaded.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "durable", name)
}

func TestRefreshMissingSegment(t *testing.T) {
	server, _ := testBucket(t)
	writer, reader := openShards(t, server.URL()), openShards(t, server.URL())
	writeValues(t, writer, t.Context(), "", map[string]any{nameField: "uncovered"})
	require.NoError(t, writer.store.Flush(t.Context()))
	err := duringListing(t, reader, func() {
		segments := server.ListObjects(writer.key("segments/"))
		require.Len(t, segments, 1)
		server.DeleteObject(segments[0])
	})
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestRefreshUpload(t *testing.T) {
	for mode, publish := range map[string]bool{"segment only": false, "peer checkpoint": true} {
		t.Run(mode, func(t *testing.T) {
			server, _ := testBucket(t)
			ctx := t.Context()
			items := openShards(t, server.URL())
			require.NoError(t, duringListing(t, items, func() {
				_, receipt := writeValues(t, items, ctx, "", map[string]any{nameField: "new"})
				require.NoError(t, items.store.Flush(ctx))
				require.NoError(t, receipt.Wait())
				if publish {
					// The checkpoint can include a segment newer than the listing.
					require.NoError(t, openShards(t, server.URL()).writeCheckpoint(ctx))
				}
			}))

			// The next refresh must not download the writer's own segment.
			start := len(server.GetRequestLog())
			require.NoError(t, items.Refresh(ctx))
			for _, req := range server.GetRequestLog()[start:] {
				if req.Method == "GET" {
					assert.NotContains(t, req.Path, "/segments/")
				}
			}
		})
	}
}

// BenchmarkCompact measures an incremental checkpoint including cleanup.
// Retaining a version keeps the original segment and checkpoint alive.
func BenchmarkCompact(b *testing.B) {
	for _, pinned := range []bool{false, true} {
		b.Run(fmt.Sprintf("pinned=%t", pinned), func(b *testing.B) {
			ctx := b.Context()
			server, bucket := testBucket(b)
			server.SetRequestLogging(false)
			store := mustStore(b, "s3://table-test/compaction", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			b.Cleanup(func() { require.NoError(b, store.Close(context.Background())) })
			items := mustOpen(ctx, b, store, "items", testSchema())
			var id string
			for i := range 1000 {
				row, r := items.Insert(ctx, func(r *Row) error { return r.Set(scoreField, i) })
				require.NoError(b, r.err)
				id = row.ID()
			}
			require.NoError(b, store.Flush(ctx))
			require.NoError(b, items.compact(ctx))
			if pinned {
				_, r := items.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, -1) })
				require.NoError(b, r.err)
				_, err := items.Pin(ctx)
				require.NoError(b, err)
			}
			calls := new(storetest.Calls)
			store.storage = calls.Count(store.storage)
			var requests, read int64
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				b.StopTimer()
				_, r := items.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, i) })
				require.NoError(b, r.err)
				require.NoError(b, store.Flush(ctx))
				calls.Requests.Store(0)
				calls.Read.Store(0)
				b.StartTimer()
				if err := items.compact(ctx); err != nil {
					b.Fatal(err)
				}
				requests += calls.Requests.Load()
				read += calls.Read.Load()
			}
			b.ReportMetric(float64(requests)/float64(b.N), "calls/op")
			b.ReportMetric(float64(read)/float64(b.N), "read-B/op")
		})
	}
}
