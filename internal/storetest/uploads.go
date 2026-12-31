package storetest

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
)

// FailingUploads rejects uploads to tables prefixed with failed- until released.
type FailingUploads struct {
	store.Objects
	Started   chan string
	Recovered atomic.Bool
}

// Write rejects writes to offline tables.
func (s *FailingUploads) Write(ctx context.Context, key string, data []byte) error {
	if strings.Contains(key, "/tables/failed-") && !s.Recovered.Load() {
		select {
		case s.Started <- key:
		default:
		}
		return errors.New("upload unavailable")
	}
	return s.Objects.Write(ctx, key, data)
}

// BlockedBatches waits for each segment’s individual release signal.
type BlockedBatches struct {
	store.Objects
	Started chan string
	Release map[string]chan struct{}
}

// Write signals the arrival of a batch before waiting for release.
func (s *BlockedBatches) Write(ctx context.Context, key string, data []byte) error {
	s.Started <- key
	select {
	case <-s.Release[key]:
		return s.Objects.Write(ctx, key, data)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitStart returns the next blocked key or fails the test on timeout.
func (s *BlockedBatches) WaitStart(ctx context.Context, t *testing.T) string {
	t.Helper()
	select {
	case key := <-s.Started:
		return key
	case <-ctx.Done():
		t.Fatalf("waiting for batch upload: %v", ctx.Err())
		return ""
	}
}

// PanicUploads panics on writes until recovered.
type PanicUploads struct {
	store.Objects
	Recovered atomic.Bool
}

// Write simulates a panic in the storage client.
func (s *PanicUploads) Write(ctx context.Context, key string, data []byte) error {
	if !s.Recovered.Load() {
		panic("broken storage")
	}
	return s.Objects.Write(ctx, key, data)
}

// DelayedUploads delays writes and can fail the first attempt in each group of five.
type DelayedUploads struct {
	store.Objects
	Attempts atomic.Int64
	Fail     bool
}

// Write applies the delay before checking for failure.
func (s *DelayedUploads) Write(ctx context.Context, key string, data []byte) error {
	if !upload.Wait(ctx, 5*time.Millisecond) {
		return ctx.Err()
	}
	if n := s.Attempts.Add(1); s.Fail && n%5 == 1 {
		return errors.New("temporary upload failure")
	}
	return s.Objects.Write(ctx, key, data)
}

// StalledObjects holds segment writes until released or canceled.
type StalledObjects struct {
	store.Objects
	Entered chan struct{}
	Release chan struct{}
}

// Write holds segment uploads but lets other writes proceed.
func (s *StalledObjects) Write(ctx context.Context, key string, data []byte) error {
	if strings.Contains(key, "/segments/") {
		select {
		case s.Entered <- struct{}{}:
		default:
		}
		select {
		case <-s.Release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.Objects.Write(ctx, key, data)
}

// FailingFinalization rejects the first listing and cancels the second.
type FailingFinalization struct {
	store.Objects
	Cancel context.CancelFunc
	calls  int
}

// List cancels only after returning a permission failure.
func (s *FailingFinalization) List(ctx context.Context, _ string) ([]fs.DirEntry, error) {
	s.calls++
	if s.calls == 1 {
		return nil, fs.ErrPermission
	}
	s.Cancel()
	return nil, ctx.Err()
}

// SimulationStorage holds one segment offline and drops the next segment’s first successful response.
type SimulationStorage struct {
	store.Objects
	Started  chan struct{}
	first    sync.Once
	offline  string
	Attempts atomic.Int32
}

// Write counts retries after the offline segment.
func (s *SimulationStorage) Write(ctx context.Context, key string, data []byte) error {
	s.first.Do(func() {
		s.offline = key
		close(s.Started)
	})
	if key == s.offline {
		<-ctx.Done()
		return ctx.Err()
	}
	attempt := s.Attempts.Add(1)
	if attempt == 1 {
		return errors.New("disconnected before PUT")
	}
	if err := s.Objects.Write(ctx, key, data); err != nil {
		return err
	}
	if attempt == 2 {
		return errors.New("lost PUT response")
	}
	return nil
}
