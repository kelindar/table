package version

import (
	"slices"
	"sync"
	"weak"
)

// Cache keeps a bounded directory without keeping an unused snapshot
// (or its ordered index) alive. Its zero value is ready for use.
type Cache[T any, V ~uint64] struct {
	mu      sync.Mutex
	entries [8]entry[T, V]
}

type entry[T any, V ~uint64] struct {
	id                string
	version, released V
	view              weak.Pointer[T]
	loading           chan struct{}
}

// Release advances only entries validated at the immediately preceding generation.
// A gap could hide a release from another store.
func (s *Cache[T, V]) Release(id string, v, generation V) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		e := &s.entries[i]
		if e.id == id && e.version != v && e.released == generation-1 {
			e.released = generation
		}
	}
}

// Slot promotes a cached view or reserves the front slot for one loader.
// The loader calls Finish and contenders wait on the returned channel.
func (s *Cache[T, V]) Slot(id string, v, released V) (*T, chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cached *T
	i := slices.IndexFunc(s.entries[:], func(e entry[T, V]) bool { return e.id == id && e.version == v })
	if i < 0 {
		i = len(s.entries) - 1
	} else {
		e := s.entries[i]
		copy(s.entries[1:], s.entries[:i])
		s.entries[0] = e
		cached = e.view.Value()
		if e.loading != nil || cached != nil && e.released == released {
			return cached, e.loading, false
		}
		i = 0
	}
	copy(s.entries[1:], s.entries[:i])
	done := make(chan struct{})
	s.entries[0] = entry[T, V]{id: id, version: v, released: released, loading: done}
	return cached, done, true
}

// Finish publishes the result to callers waiting for this slot.
func (s *Cache[T, V]) Finish(done chan struct{}, view *T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		if e := &s.entries[i]; e.loading == done {
			e.loading = nil
			e.view = weak.Make(view)
			break
		}
	}
	close(done)
}

// Confirm records the membership of cached views on a validated page.
// A later release still requires a fresh membership check.
func (s *Cache[T, V]) Confirm(id string, pins Groups, released V) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		e := &s.entries[i]
		if e.id != id || e.loading != nil || e.released >= released {
			continue
		}
		if group, _ := pins.Find(uint64(e.version)); group >= 0 {
			e.released = released
		}
	}
}
