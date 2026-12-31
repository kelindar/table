package version

import (
	"context"
	"sync"

	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/wait"
)

// Validation reuses the last confirmed root and coalesces concurrent reads.
// All calls for the same table must use the same registry mutex.
type Validation[V ~uint64] struct {
	current, cached *check[V]
}

// Published saves the exact root for the next HEAD check.
func (t *Validation[V]) Published(mu *sync.Mutex, root Root[V], etag string) {
	if root.Last != 0 && etag != "" {
		mu.Lock()
		t.cached = &check[V]{root: root, etag: etag}
		mu.Unlock()
	}
}

// Callers can share only a check started after they arrived. An Unpin
// may have completed while the preceding request was in flight.
type check[V ~uint64] struct {
	done    chan struct{}
	started bool
	root    Root[V]
	etag    string
	err     error
}

// Read checks whether any releases have occurred since the last validation.
func (t *Validation[V]) Read(ctx context.Context, mu *sync.Mutex, objects store.Objects, key string) (Root[V], string, error) {
	mu.Lock()
	prev := t.current
	if prev != nil && !prev.started {
		mu.Unlock()
		return prev.wait(ctx, objects, key)
	}
	// An uncontended validation needs no notification channel.
	check := &check[V]{started: prev == nil}
	if prev != nil {
		if prev.done == nil {
			prev.done = make(chan struct{})
		}
		check.done = make(chan struct{})
	}
	cached := t.cached
	t.current = check
	mu.Unlock()

	if prev != nil {
		check.err = wait.For(ctx, prev.done)
		mu.Lock()
		check.started = true
		cached = t.cached
		mu.Unlock()
	}
	if check.err == nil {
		check.root, check.etag, check.err = validateRoot(ctx, objects, key, cached)
	}
	mu.Lock()
	if check.err == nil && check.etag != "" {
		t.cached = check
	}
	if t.current == check {
		t.current = nil
	}
	if check.done != nil {
		close(check.done)
	}
	mu.Unlock()
	return check.root, check.etag, check.err
}

// Waiters can reuse a successful validation. A canceled leader must not
// cancel its followers, so retry a failed validation with the caller's context.
func (prev *check[V]) wait(ctx context.Context, objects store.Objects, key string) (Root[V], string, error) {
	if err := wait.For(ctx, prev.done); err != nil {
		return Root[V]{}, "", err
	}
	if prev.err != nil {
		return ReadRoot[V](ctx, objects, key)
	}
	return prev.root, prev.etag, ctx.Err()
}

// A remote Unpin can invalidate membership at any time. A matching
// checkpoint ETag proves that the cached release generation still applies.
func validateRoot[V ~uint64](ctx context.Context, objects store.Objects, key string, cached *check[V]) (Root[V], string, error) {
	if cached != nil {
		if s, ok := objects.(interface {
			Matches(context.Context, string, string) bool
		}); ok && s.Matches(ctx, key, cached.etag) {
			return cached.root, cached.etag, ctx.Err()
		}
	}
	return ReadRoot[V](ctx, objects, key)
}
