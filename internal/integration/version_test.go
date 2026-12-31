package integration

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersion(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	open := func() (*api.Store, *api.Table) {
		s := mustStore(t, "s3://table-test/versions", api.WithBucket(bucket), api.WithFlushInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		return s, mustOpen(ctx, t, s, "items", api.Schema{scoreField: realType, "vec": vec16Pair})
	}
	s, items := open()
	row, r := writeValues(ctx, t, items, "", map[string]any{scoreField: 1, "vec": []float32{1, 0}})
	id := row.ID()
	require.EqualValues(t, 1, pin(t, items))
	require.NoError(t, r.Wait())
	writeValues(ctx, t, items, id, map[string]any{scoreField: 2})
	other, _ := writeValues(ctx, t, items, "", map[string]any{scoreField: 3})
	deleted := items.Delete(ctx, id)
	require.EqualValues(t, 2, pin(t, items))
	require.NoError(t, deleted.Wait())
	require.NoError(t, s.Close(ctx))
	s, items = open()
	restored := items.Restore(ctx, id)
	require.EqualValues(t, 3, pin(t, items))
	require.NoError(t, restored.Wait())
	require.NoError(t, s.Close(ctx))
	_, items = open()
	first := historical(t, items, 1)
	checkScores(ctx, t, first, map[string]int64{id: 1})
	checkScores(ctx, t, historical(t, items, 2), map[string]int64{other.ID(): 3})
	checkScores(ctx, t, historical(t, items, 3), map[string]int64{id: 2, other.ID(): 3})
	for field, query := range map[string]any{scoreField: 1, "vec": []float32{1, 0}} {
		var ids []string
		for m, err := range first.Find(ctx, field, query) {
			require.NoError(t, err)
			ids = append(ids, m.ID())
		}
		assert.Equal(t, []string{id}, ids)
	}
	require.NoError(t, items.Unpin(ctx, 1))
	assert.ErrorIs(t, items.Unpin(ctx, 1), api.ErrNotFound)
	_, err := items.Version(ctx, 1)
	assert.ErrorIs(t, err, api.ErrNotFound)
	assert.Equal(t, id, mustRead(ctx, t, first, id).ID())
}

func TestVersionReadOnly(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	s, items := openShardStore(t, server.URL())
	_, err := items.Version(ctx, 1)
	require.ErrorIs(t, err, api.ErrNotFound)
	v := pin(t, items)
	view := historical(t, items, v)
	edit := func(*api.Row) error { t.Fatal("called edit"); return nil }
	_, a := view.Insert(ctx, edit)
	_, b := view.Write(ctx, "row", edit)
	_, err = view.Pin(ctx)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"insert", a.Wait()}, {"write", b.Wait()}, {"delete", view.Delete(ctx, "row").Wait()},
		{"restore", view.Restore(ctx, "row").Wait()}, {"refresh", view.Refresh(ctx)},
		{"unpin", view.Unpin(ctx, v)}, {"pin", err},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.ErrorIs(t, tc.err, api.ErrReadOnly) })
	}
	assert.ErrorIs(t, items.Unpin(ctx, 0), api.ErrNotFound)
	require.NoError(t, items.Unpin(ctx, v))
	require.NoError(t, s.Close(ctx))
	_, err = items.Version(ctx, v)
	assert.ErrorIs(t, err, api.ErrClosed)
	_, err = items.Pin(ctx)
	assert.ErrorIs(t, err, api.ErrClosed)
	count, err := view.Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, count)
	assert.EqualValues(t, 2, pin(t, openShards(t, server.URL())))
}

func TestPinColumns(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/pin-columns", api.WithBucket(bucket), api.WithFlushInterval(time.Hour), api.WithRefreshInterval(time.Hour))
	t.Cleanup(func() { require.NoError(t, s.Close(context.Background())) })
	items := mustOpen(ctx, t, s, "items", testSchema())
	var id string
	for i := range 32 {
		r, _ := writeValues(ctx, t, items, "", map[string]any{scoreField: i})
		id = r.ID()
	}
	require.NoError(t, s.Flush(ctx))
	require.NoError(t, s.Close(ctx))
	s = mustStore(t, "s3://table-test/pin-columns", api.WithBucket(bucket))
	items = mustOpen(ctx, t, s, "items", testSchema())
	writeValues(ctx, t, items, id, map[string]any{scoreField: 100})
	v := pin(t, items)
	writeValues(ctx, t, items, id, map[string]any{scoreField: 200})
	view := historical(t, items, v)
	r := mustRead(ctx, t, view, id)
	score, ok := r.Get[int](scoreField)
	require.True(t, ok)
	assert.Equal(t, 100, score)
}

func TestVersionCache(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	a := openShards(t, server.URL())
	bs, b := openShardStore(t, server.URL())
	row, _ := writeValues(ctx, t, a, "", map[string]any{scoreField: 1})
	first := pin(t, a)
	view := historical(t, b, first)
	server.SetRequestLogging(true)
	gets, heads := len(server.GetRequestsWithMethod("GET")), len(server.GetRequestsWithMethod("HEAD"))
	// Every independent reopen validates once. Reading the held view is local.
	const opens = 5
	for range opens {
		require.Same(t, view, historical(t, b, first))
		mustRead(ctx, t, view, row.ID())
	}
	require.Len(t, server.GetRequestsWithMethod("GET"), gets)
	require.Len(t, server.GetRequestsWithMethod("HEAD"), heads+opens)
	other := pin(t, a)
	before := bs.Stats()
	require.Same(t, view, historical(t, b, first))
	assert.EqualValues(t, 1, bs.Stats().Gets-before.Gets)
	require.NoError(t, a.Unpin(ctx, other))
	require.Same(t, view, historical(t, b, first))
	require.NoError(t, a.Unpin(ctx, first))
	_, err := b.Version(ctx, first)
	require.ErrorIs(t, err, api.ErrNotFound)
	before = bs.Stats()
	_, err = view.Version(ctx, first)
	require.ErrorIs(t, err, api.ErrNotFound)
	require.Equal(t, before.Gets, bs.Stats().Gets)
	n, err := view.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestReleaseValidation(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	as, a := openShardStore(t, server.URL())
	b := openShards(t, server.URL())
	first := pin(t, a)
	view := historical(t, a, first)
	_, err := a.Version(ctx, first+1)
	require.ErrorIs(t, err, api.ErrNotFound)
	second := pin(t, a)
	historical(t, a, second)
	require.NoError(t, a.Unpin(ctx, second))
	before := as.Stats().Gets
	_, err = a.Version(ctx, second)
	require.ErrorIs(t, err, api.ErrNotFound)
	require.Equal(t, before, as.Stats().Gets)
	server.SetRequestLogging(true)
	heads := len(server.GetRequestsWithMethod("HEAD"))
	require.Same(t, view, historical(t, a, first))
	require.Equal(t, before, as.Stats().Gets)
	require.Len(t, server.GetRequestsWithMethod("HEAD"), heads+1)
	third := pin(t, a)
	require.NoError(t, b.Unpin(ctx, first))
	require.NoError(t, a.Unpin(ctx, third))
	_, err = a.Version(ctx, first)
	require.ErrorIs(t, err, api.ErrNotFound)
}

func TestVersionEviction(t *testing.T) {
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	v := pin(t, items)
	first := historical(t, items, v)
	for range 8 {
		historical(t, items, pin(t, items))
	}
	require.NotSame(t, first, historical(t, items, v))
}

func TestSharedMembership(t *testing.T) {
	server, _ := testBucket(t)
	a := openShards(t, server.URL())
	bs, b := openShardStore(t, server.URL())
	first, second, third := pin(t, a), pin(t, a), pin(t, a)
	one, two := historical(t, b, first), historical(t, b, second)
	require.NoError(t, a.Unpin(t.Context(), third))
	require.Same(t, one, historical(t, b, first))
	before := bs.Stats()
	require.Same(t, two, historical(t, b, second))
	require.Equal(t, before.Gets, bs.Stats().Gets)
	require.NoError(t, a.Unpin(t.Context(), second))
	require.Same(t, one, historical(t, b, first))
	_, err := b.Version(t.Context(), second)
	require.ErrorIs(t, err, api.ErrNotFound)
}

// Exercise validation through live and historical handles. Block the previous
// HEAD so callers overlap deterministically, regardless of worker scheduling.
type validationGroup struct {
	items, view *api.Table
	server      *mock.Server
	store       *api.Store
	v           api.Version
	release     chan struct{}
	done        chan error
}

func holdValidation(t *testing.T) *validationGroup {
	t.Helper()
	g := &validationGroup{release: make(chan struct{}), done: make(chan error, 1)}
	entered := make(chan struct{})
	var armed atomic.Bool
	server, bucket := storetest.Bucket(t, func(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
		if req.Method == http.MethodHead && armed.CompareAndSwap(true, false) {
			close(entered)
			select {
			case <-g.release:
			case <-req.Context().Done():
			}
		}
		return false
	})
	g.server = server
	server.SetRequestLogging(true)
	g.store = mustStore(t, "s3://table-test/group", api.WithBucket(bucket), api.WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, g.store.Close(context.Background())) })
	g.items = mustOpen(t.Context(), t, g.store, "items", testSchema())
	g.v = pin(t, g.items)
	g.view = historical(t, g.items, g.v)
	armed.Store(true)
	go func() { _, err := g.items.Version(t.Context(), g.v); g.done <- err }()
	select {
	case <-entered:
	case err := <-g.done:
		t.Fatalf("expected a blocked validation, got %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("validation did not start")
	}
	return g
}

type versionWait struct {
	context.Context
	ready chan struct{}
}

func (c versionWait) Done() <-chan struct{} {
	select {
	case c.ready <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestVersionBatch(t *testing.T) {
	g := holdValidation(t)
	items, view, v := g.items, g.view, g.v
	before := g.store.Stats().Gets
	heads := len(g.server.GetRequestsWithMethod(http.MethodHead))
	results := make(chan *api.Table, 8)
	for i := range cap(results) {
		source := items
		if i%2 == 1 {
			source = view
		}
		ctx := versionWait{t.Context(), make(chan struct{}, 1)}
		go func() {
			got, err := source.Version(ctx, v)
			assert.NoError(t, err)
			results <- got
		}()
		<-ctx.ready
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := items.Version(canceled, v)
	assert.ErrorIs(t, err, context.Canceled)
	close(g.release)
	require.NoError(t, <-g.done)
	for range cap(results) {
		require.Same(t, view, <-results)
	}
	require.Equal(t, before, g.store.Stats().Gets)
	require.Len(t, g.server.GetRequestsWithMethod(http.MethodHead), heads+2)
	require.NoError(t, items.Unpin(t.Context(), v))
	_, err = items.Version(t.Context(), v)
	require.ErrorIs(t, err, api.ErrNotFound)
}

func TestVersionLeaderCancel(t *testing.T) {
	g := holdValidation(t)
	items, view, v := g.items, g.view, g.v
	defer func() { close(g.release); require.NoError(t, <-g.done) }()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := versionWait{ctx, make(chan struct{}, 1)}
	second := versionWait{t.Context(), make(chan struct{}, 1)}
	leader := make(chan error, 1)
	go func() {
		_, err := items.Version(first, v)
		leader <- err
	}()
	<-first.ready
	follower := make(chan *api.Table, 1)
	go func() {
		got, err := items.Version(second, v)
		assert.NoError(t, err)
		follower <- got
	}()
	<-second.ready
	cancel()
	require.ErrorIs(t, <-leader, context.Canceled)
	require.Same(t, view, <-follower)
}

func TestVersionOptIn(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	open := func() *api.Store {
		s := mustStore(t, "s3://table-test/opt-in", api.WithBucket(bucket))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		return s
	}
	first := open()
	for _, id := range []string{"one", "two"} {
		items := mustOpen(ctx, t, first, id, testSchema())
		_, receipt := writeValues(ctx, t, items, "", map[string]any{scoreField: 1})
		require.NoError(t, receipt.Wait())
		require.NoError(t, first.Flush(ctx))
	}
	require.NoError(t, first.Close(ctx))
	second := open()
	objects := store.New(bucket, 1<<20)
	for _, id := range []string{"one", "two"} {
		root, _, err := version.ReadRoot[api.Version](ctx, objects, store.Key("opt-in", id, "checkpoint.bin"))
		require.NoError(t, err)
		assert.NotEmpty(t, root.Head.ID)
		assert.Zero(t, root.Last)
		assert.Zero(t, root.Index)
		items := mustOpen(ctx, t, second, id, testSchema())
		assert.EqualValues(t, 1, pin(t, items))
	}
}
