package storetest

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/kelindar/table/internal/store"
)

// ErrCheckpointCrash marks an injected failure during checkpoint publication.
var ErrCheckpointCrash = errors.New("injected checkpoint crash")

// FailReplace rejects a single conditional publication.
type FailReplace struct {
	store.Objects
	Fail bool
}

// Replace fails once when armed, then forwards retries.
func (s *FailReplace) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if s.Fail {
		s.Fail = false
		return "", false, ErrCheckpointCrash
	}
	return s.Objects.Replace(ctx, key, etag, data)
}

// FailDelete interrupts cleanup after a fixed number of deletes.
type FailDelete struct {
	store.Objects
	DeleteBeforeFailure int
	Fail                bool
}

// Delete counts down successful attempts before injecting a cleanup failure.
func (s *FailDelete) Delete(ctx context.Context, key string) error {
	switch {
	case s.Fail && s.DeleteBeforeFailure == 0:
		s.Fail = false
		return ErrCheckpointCrash
	case s.Fail:
		s.DeleteBeforeFailure--
	}
	return s.Objects.Delete(ctx, key)
}

// ReplaceBarrier stops conditional writes just before publication.
type ReplaceBarrier struct {
	store.Objects
	Entered chan struct{}
	Release chan struct{}
}

// NewReplaceBarrier buffers arrival signals from competing writers.
func NewReplaceBarrier(objects store.Objects, buffer int) *ReplaceBarrier {
	return &ReplaceBarrier{Objects: objects, Entered: make(chan struct{}, buffer), Release: make(chan struct{})}
}

// Replace waits for Release before sending the conditional write.
func (s *ReplaceBarrier) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	select {
	case s.Entered <- struct{}{}:
	default:
	}
	select {
	case <-s.Release:
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
	return s.Objects.Replace(ctx, key, etag, data)
}

// ListBarrier stops the first successful segment listing after taking its snapshot.
type ListBarrier struct {
	store.Objects
	once    sync.Once
	Entered chan struct{}
	Release chan struct{}
}

// NewListBarrier watches the next segment listing.
func NewListBarrier(objects store.Objects) *ListBarrier {
	return &ListBarrier{Objects: objects, Entered: make(chan struct{}), Release: make(chan struct{})}
}

// List waits for Release after capturing the first segment listing.
func (s *ListBarrier) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	entries, err := s.Objects.List(ctx, key)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(key, "/segments") {
		s.once.Do(func() {
			close(s.Entered)
			select {
			case <-s.Release:
			case <-ctx.Done():
			}
		})
	}
	return entries, nil
}

// PausedShard pauses one shard download while a competing writer advances.
type PausedShard struct {
	store.Objects
	Entered, Release chan struct{}
	paused           atomic.Bool
}

// NewPausedShard watches the first single-part shard read.
func NewPausedShard(objects store.Objects) *PausedShard {
	return &PausedShard{Objects: objects, Entered: make(chan struct{}), Release: make(chan struct{})}
}

// Read pauses only the first matching request until Release closes.
func (s *PausedShard) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 && s.paused.CompareAndSwap(false, true) {
		close(s.Entered)
		select {
		case <-s.Release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Objects.Read(ctx, key)
}
