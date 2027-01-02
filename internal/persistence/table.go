// Package persistence manages a table's durable segments, checkpoints and version history.
package persistence

import (
	"context"
	"sync"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/version"
)

// Table borrows one table's schema and storage for an operation.
// Validation and Mu are optional and must be supplied together.
type Table[V ~uint64] struct {
	Reader      segment.Reader
	Paged       bool // Build checkpoints one hash range at a time.
	Limit       int64
	MaxRowBytes int64
	Validation  *version.Validation[V]
	Mu          *sync.Mutex
}

// Key resolves a path relative to the table directory.
func (t Table[V]) Key(suffix string) string {
	return store.Key(t.Reader.Prefix, t.Reader.Table, suffix)
}

// Parts provides bounded multipart storage for checkpoints and version metadata.
func (t Table[V]) Parts() checkpoint.Parts {
	return checkpoint.Parts{Bucket: t.Reader.Objects, Dir: t.Key("checkpoints"), Limit: t.Limit}
}

// Checkpoints binds the current schema and size limits to checkpoint storage.
func (t Table[V]) Checkpoints() checkpoint.Store {
	return checkpoint.Store{Paged: t.Paged, Parts: t.Parts(), Fields: t.Reader.Fields, Hash: t.Reader.Hash, MaxRowBytes: t.MaxRowBytes, MaxValueBytes: t.Reader.MaxValueBytes}
}

// ReadRoot returns the published root and its conditional write token.
func (t Table[V]) ReadRoot(ctx context.Context) (version.Root[V], string, error) {
	return version.ReadRoot[V](ctx, t.Reader.Objects, t.Key("checkpoint.bin"))
}

// PublishRoot conditionally updates the root and caches a successful publication.
func (t Table[V]) PublishRoot(ctx context.Context, etag string, root version.Root[V]) (bool, error) {
	etag, ok, err := root.Publish(ctx, t.Reader.Objects, t.Key("checkpoint.bin"), etag)
	if ok && err == nil && t.Validation != nil {
		t.Validation.Published(t.Mu, root, etag)
	}
	return ok, err
}
