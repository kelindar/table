package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/version"
)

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

func (t *Table) readParts(ctx context.Context, head checkpoint.Pointer) ([]byte, error) {
	var data []byte
	for i := range head.Parts {
		part, err := t.store.storage.Read(ctx, t.key("checkpoints/"+head.Part(i)))
		if err != nil {
			return nil, fmt.Errorf("table: read checkpoint manifest: %w", err)
		}
		if i == 0 {
			data = part
		} else {
			data = append(data, part...)
		}
	}
	return data, nil
}

func (t *Table) createPart(ctx context.Context, name string, data []byte) error {
	_, created, err := t.store.storage.Create(ctx, t.key("checkpoints/"+name), data)
	if err != nil {
		return fmt.Errorf("table: publish checkpoint object: %w", err)
	}
	if !created {
		return errCheckpointConflict
	}
	return nil
}

func (t *Table) writeManifest(ctx context.Context, m checkpoint.Manifest) (checkpoint.Pointer, error) {
	if len(m.Shards) > 0 {
		return t.writeParts(ctx, checkpoint.ManifestTag, m)
	}
	id, err := identity.New()
	head := checkpoint.Pointer{ID: id}
	if err != nil {
		return head, err
	}
	data, err := t.packCheckpoint(m.Meta)
	if err != nil {
		return head, err
	}
	return head, t.createPart(ctx, id+".bin", data)
}

func (t *Table) writeParts(ctx context.Context, tag byte, value any) (checkpoint.Pointer, error) {
	id, err := identity.New()
	head := checkpoint.Pointer{ID: id}
	if err != nil {
		return head, err
	}
	data, err := codec.Pack(tag, value)
	if err != nil {
		return head, err
	}
	for part := range slices.Chunk(data, int(min(int64(len(data)), t.store.options.MaxObjectBytes))) {
		if err := t.createPart(ctx, head.Part(head.Parts), part); err != nil {
			t.discardParts(ctx, head)
			return checkpoint.Pointer{}, err
		}
		head.Parts++
	}
	return head, nil
}

// Remove only confirmed uploads that cannot become reachable. Readers
// racing a replaced index retry from the new root. Ambiguous publication
// and interrupted cleanup are left to the next checkpoint.
func (t *Table) discardParts(ctx context.Context, head checkpoint.Pointer) {
	for i := range head.Parts {
		if err := t.store.storage.Delete(ctx, t.key("checkpoints/"+head.Part(i))); err != nil {
			return
		}
	}
}
