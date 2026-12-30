package table

import (
	"context"
	"fmt"

	"github.com/kelindar/table/internal/checkpoint"
	segments "github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/version"
)

type objectStore = store.Objects

func (s *Store) key(id, suffix string) string {
	return store.Key(s.prefix, id, suffix)
}

func (t *Table) key(suffix string) string {
	return t.store.key(t.id, suffix)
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

type tableRoot = version.Root[Version]

func (t *Table) readCheckpointPointer(ctx context.Context) (checkpoint.Pointer, string, error) {
	root, etag, err := t.readRoot(ctx)
	return root.Head, etag, err
}

func (t *Table) segments() segments.Reader {
	return segments.Reader{Objects: t.store.storage, Prefix: t.store.prefix, Table: t.id, Fields: t.fields, Hash: t.hash, MaxValueBytes: t.maxValueBytes()}
}

func (t *Table) readSegment(ctx context.Context, name string) (segment, error) {
	return t.segments().Read(ctx, name)
}

func (t *Table) readRoot(ctx context.Context) (tableRoot, string, error) {
	return version.ReadRoot[Version](ctx, t.store.storage, t.key("checkpoint.bin"))
}

func (t *Table) publishRoot(ctx context.Context, etag string, root tableRoot) (bool, error) {
	etag, ok, err := root.Publish(ctx, t.store.storage, t.key("checkpoint.bin"), etag)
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
