package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	segments "github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/version"
)

type objectStore = store.Objects

func (t *Table) list(ctx context.Context, dir string) ([]fs.DirEntry, error) {
	entries, err := t.store.storage.List(ctx, t.key(dir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("table: list %s: %w", dir, err)
	}
	return entries, nil
}

// Storage workers cannot propagate panics back to the calling goroutine.
func recoverStorage(err *error) {
	if v := recover(); v != nil {
		*err = fmt.Errorf("storage panic: %v", v)
	}
}

func (s *Store) key(id, suffix string) string {
	return path.Join(s.prefix, "tables", id, suffix)
}

func (t *Table) key(suffix string) string {
	return t.store.key(t.id, suffix)
}

// Only suggest upgrading a recognized, checksum-valid older object.
func storageError(data []byte, err error, previous ...byte) error {
	for _, tag := range previous {
		if codec.Validate(tag, data) == nil {
			return fmt.Errorf("table: open this table with v0.7.1 to upgrade its storage before using v0.8.0 or later: %w", err)
		}
	}
	return err
}

const objectSegment = segments.Kind
const batchOverhead = segments.Overhead

type segment = segments.Segment[mutation]

// Encode directly from the queue. Decoding only needs the mutations.
type segmentOf[T mutation | queued] = segments.Segment[T]

func (t *Table) mergeSegment(name string, seg segment) error {
	for _, m := range seg.Mutations {
		if err := t.apply(m); err != nil {
			return fmt.Errorf("table: apply segment %q: %w", name, err)
		}
		t.observe(m.Stamp)
	}
	t.known[name] = segmentState{generation: t.generation}
	return nil
}

func (t *Table) readSegment(ctx context.Context, name string) (segment, error) {
	data, err := t.store.storage.Read(ctx, t.key(path.Join("segments", name)))
	if err != nil {
		return segment{}, fmt.Errorf("table: read segment %q: %w", name, err)
	}
	if err := ctx.Err(); err != nil {
		return segment{}, err
	}
	var seg segment
	switch err := codec.Unpack(objectSegment, data, &seg); {
	case err != nil:
		return segment{}, fmt.Errorf("table: decode segment %q: %w", name, err)
	case seg.ID != strings.TrimSuffix(name, ".bin") || seg.SchemaHash != t.hash:
		return segment{}, fmt.Errorf("table: invalid segment %q: %w", name, ErrInvalidSegment)
	}
	if !segments.Valid(seg, t.fields, t.maxValueBytes()) {
		return segment{}, fmt.Errorf("table: validate segment %q: %w", name, ErrInvalidSegment)
	}
	return seg, nil
}

type tableRoot = version.Root[Version]

func (t *Table) readCheckpointPointer(ctx context.Context) (checkpoint.Pointer, string, error) {
	root, etag, err := t.readRoot(ctx)
	return root.Head, etag, err
}

func (t *Table) readRoot(ctx context.Context) (tableRoot, string, error) {
	if err := ctx.Err(); err != nil {
		return tableRoot{}, "", err
	}
	data, etag, err := t.store.storage.ReadVersion(ctx, t.key("checkpoint.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return tableRoot{}, "", nil
	case err != nil:
		return tableRoot{}, "", fmt.Errorf("table: read checkpoint: %w", err)
	}
	root, ok := version.DecodeRoot[Version](data)
	if !ok {
		return tableRoot{}, "", storageError(data, ErrInvalidSegment, 4, 6, 8, 11)
	}
	return root, etag, nil
}

func (t *Table) publishRoot(ctx context.Context, etag string, root tableRoot) (bool, error) {
	data, err := root.Encode()
	if err != nil {
		return false, err
	}
	var ok bool
	if etag == "" {
		etag, ok, err = t.store.storage.Create(ctx, t.key("checkpoint.bin"), data)
	} else {
		etag, ok, err = t.store.storage.Replace(ctx, t.key("checkpoint.bin"), etag, data)
	}
	// A successful conditional write gives us the exact root for the
	// next HEAD check, even after compaction or a local release.
	if ok && err == nil && root.Last != 0 && etag != "" {
		t.store.mu.Lock()
		t.validated = &versionCheck{root: root, etag: etag}
		t.store.mu.Unlock()
	}
	return ok, err
}

func (t *Table) parts() checkpoint.Parts {
	return checkpoint.Parts{Bucket: t.store.storage, Dir: t.key("checkpoints"), Limit: t.store.options.MaxObjectBytes}
}
