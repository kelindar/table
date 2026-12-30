package storetest

import (
	"context"
	"io/fs"
	"sync/atomic"

	"github.com/kelindar/table/internal/store"
)

// Calls counts logical operations and object payloads, excluding headers, list
// responses and retries internal to the S3 client.
type Calls struct {
	Requests, Read, Written atomic.Int64
}

// Count instruments a store, sharing this counter across operations.
func (c *Calls) Count(objects store.Objects) store.Objects {
	return countedStore{objects, c}
}

type countedStore struct {
	store.Objects
	calls *Calls
}

func (s countedStore) Read(ctx context.Context, key string) ([]byte, error) {
	s.calls.Requests.Add(1)
	data, err := s.Objects.Read(ctx, key)
	s.calls.Read.Add(int64(len(data)))
	return data, err
}

func (s countedStore) ReadVersion(ctx context.Context, key string) ([]byte, string, error) {
	s.calls.Requests.Add(1)
	data, version, err := s.Objects.ReadVersion(ctx, key)
	s.calls.Read.Add(int64(len(data)))
	return data, version, err
}

func (s countedStore) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	s.calls.Requests.Add(1)
	return s.Objects.List(ctx, key)
}

func (s countedStore) Write(ctx context.Context, key string, data []byte) error {
	s.calls.Requests.Add(1)
	s.calls.Written.Add(int64(len(data)))
	return s.Objects.Write(ctx, key, data)
}

func (s countedStore) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	s.calls.Requests.Add(1)
	s.calls.Written.Add(int64(len(data)))
	return s.Objects.Create(ctx, key, data)
}

func (s countedStore) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	s.calls.Requests.Add(1)
	s.calls.Written.Add(int64(len(data)))
	return s.Objects.Replace(ctx, key, etag, data)
}

func (s countedStore) Delete(ctx context.Context, key string) error {
	s.calls.Requests.Add(1)
	return s.Objects.Delete(ctx, key)
}
