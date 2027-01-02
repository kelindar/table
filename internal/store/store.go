// Package store provides bounded S3 object operations.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"path"
	"sync/atomic"

	"github.com/kelindar/s3"
)

// ErrTooLarge reports an object exceeding the configured byte limit.
var ErrTooLarge = errors.New("table: value too large")

// Bucket provides the operations needed to publish immutable objects.
type Bucket interface {
	Read(context.Context, string) ([]byte, error)
	Create(context.Context, string, []byte) (string, bool, error)
	Delete(context.Context, string) error
}

// Objects is the table storage contract. Reads return owned bytes, and
// writes borrow their payload only until the call returns.
type Objects interface {
	Bucket
	ReadVersion(context.Context, string) ([]byte, string, error)
	List(context.Context, string) ([]fs.DirEntry, error)
	Write(context.Context, string, []byte) error
	Replace(context.Context, string, string, []byte) (string, bool, error)
}

// New creates an object store with a positive encoded-object byte limit.
func New(bucket *s3.Bucket, maxObjectBytes int64) *Store {
	return &Store{Requests: new(Requests), bucket: bucket, maxObjectBytes: maxObjectBytes}
}

// Requests counts calls into the S3 client, including failed attempts.
type Requests struct {
	Gets, Lists, Puts, Deletes atomic.Uint64
}

// Store reads and writes opaque objects and is safe for concurrent use.
// Reads return owned bytes. Writes borrow bytes until the call returns.
type Store struct {
	*Requests
	bucket         *s3.Bucket
	maxObjectBytes int64
}

// Read fetches an object within the configured byte limit.
func (s Store) Read(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.ReadVersion(ctx, key)
	return data, err
}

// Matches validates a cached object without downloading its contents.
// Lazy changes OpenContext to HEAD. Never mutate a shared bucket.
func (s Store) Matches(ctx context.Context, key, tag string) bool {
	bucket := *s.bucket
	bucket.Lazy = true
	f, err := bucket.OpenContext(ctx, key)
	if err != nil {
		return false
	}
	file, ok := f.(*s3.File)
	matches := ok && tag != "" && file.ETag == tag
	return f.Close() == nil && matches
}

// ReadVersion fetches an object and its ETag for conditional replacement.
func (s Store) ReadVersion(ctx context.Context, key string) ([]byte, string, error) {
	s.Gets.Add(1)
	f, err := s.bucket.OpenContext(ctx, key)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	data, err := readBounded(f, s.maxObjectBytes)
	if err != nil {
		return nil, "", err
	}
	if file, ok := f.(*s3.File); ok {
		return data, file.ETag, nil
	}
	return data, "", nil
}

// Both backends provide a stable length, from S3 Content-Length or a
// file opened under the directory lock. Allocate the exact size once.
func readBounded(f fs.File, limit int64) ([]byte, error) {
	info, err := f.Stat()
	switch {
	case err != nil:
		return nil, err
	case info.Size() < 0 || info.Size() > min(limit, math.MaxInt):
		return nil, ErrTooLarge
	}
	data := make([]byte, info.Size())
	_, err = io.ReadFull(f, data)
	return data, err
}

// List returns the objects under a prefix.
func (s Store) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	s.Lists.Add(1)
	var entries []fs.DirEntry
	for entry, err := range s.bucket.List(ctx, key) {
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// Write stores an object, replacing any existing value.
func (s Store) Write(ctx context.Context, key string, data []byte) error {
	if int64(len(data)) > s.maxObjectBytes {
		return ErrTooLarge
	}
	s.Puts.Add(1)
	_, err := s.bucket.Write(ctx, key, data)
	return err
}

// Create stores an object only if absent, returning its ETag and whether it was created.
func (s Store) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if int64(len(data)) > s.maxObjectBytes {
		return "", false, ErrTooLarge
	}
	s.Puts.Add(1)
	return s.bucket.WriteIf(ctx, key, data, s3.IfNoneMatch("*"))
}

// Replace stores an object only if its ETag matches, returning the new ETag and success.
func (s Store) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if int64(len(data)) > s.maxObjectBytes {
		return "", false, ErrTooLarge
	}
	s.Puts.Add(1)
	return s.bucket.WriteIf(ctx, key, data, s3.IfMatch(etag))
}

// Delete removes an object. Concurrent collectors may already have removed it.
func (s Store) Delete(ctx context.Context, key string) error {
	s.Deletes.Add(1)
	err := s.bucket.Delete(ctx, key)
	if err == nil || ctx.Err() != nil {
		return err
	}

	// Delete returns an untyped error for 404. Confirm absence before
	// treating a failed request as successful.
	s.Gets.Add(1)
	f, check := s.bucket.OpenContext(ctx, key)
	if check == nil {
		defer f.Close()
		_, check = f.Stat()
	}
	if errors.Is(check, fs.ErrNotExist) {
		return nil
	}
	return err
}

// Key returns a table object key relative to the bucket.
func Key(prefix, id, suffix string) string {
	return path.Join(prefix, "tables", id, suffix)
}

// List treats a missing table directory as empty.
func List(ctx context.Context, objects Objects, prefix, id, dir string) ([]fs.DirEntry, error) {
	entries, err := objects.List(ctx, Key(prefix, id, dir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("table: list %s: %w", dir, err)
	}
	return entries, nil
}
