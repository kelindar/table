package table

import (
	"context"
	"errors"
	"io/fs"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
)

// Only the root commits the upgrade. Until its ETag matches, old readers
// and GC see the original graph. Unpublished parts use normal checkpoint GC.
func (t *Table) migrateRoot(ctx context.Context, root tableRoot, etag string) error {
	heads := make(map[checkpoint.Pointer]checkpoint.Pointer)
	err := t.migrateHead(ctx, &root.Head, heads)
	if err == nil && root.Index.ID != "" {
		err = t.migrateCatalog(ctx, &root, heads)
	}
	if errors.Is(err, fs.ErrNotExist) {
		// A concurrent publication can retire an index while we read it.
		_, current, check := t.store.storage.ReadVersion(ctx, t.key("checkpoint.bin"))
		if check == nil && current != etag {
			return nil
		}
	}
	if err != nil {
		return err
	}
	// Read back the winning root on either success or contention.
	_, err = t.publishRoot(ctx, etag, root)
	return err
}

func (t *Table) migrateHead(ctx context.Context, head *checkpoint.Pointer, heads map[checkpoint.Pointer]checkpoint.Pointer) error {
	if head.Parts == 0 {
		return nil
	}
	if next, ok := heads[*head]; ok {
		*head = next
		return nil
	}
	data, err := t.readParts(ctx, *head)
	if err != nil {
		return err
	}
	var m checkpoint.Manifest
	next := *head
	if codec.Unpack(checkpoint.ManifestTag, data, &m) != nil {
		m, err = t.decodeManifest(data)
		if err != nil {
			return err
		}
		next, err = t.writeManifest(ctx, m)
		if err != nil {
			return err
		}
	}
	heads[*head] = next
	*head = next
	return nil
}

func (t *Table) migrateCatalog(ctx context.Context, root *tableRoot, heads map[checkpoint.Pointer]checkpoint.Pointer) error {
	data, err := t.readParts(ctx, root.Index)
	if err != nil {
		return err
	}
	c, err := decodeCatalog(data, root.Last)
	if err != nil {
		return err
	}
	changed := data[5] != version.HistoryTag
	for i, page := range c.Pages {
		next, err := t.migratePage(ctx, c, i, heads)
		if err != nil {
			return err
		}
		changed = changed || next != page.Data
		c.Pages[i].Data = next
	}
	tail, err := t.migrateGroups(ctx, c.Tail, heads)
	if err != nil {
		return err
	}
	if changed || tail {
		root.Index, err = t.writeParts(ctx, version.HistoryTag, c)
	}
	return err
}

func (t *Table) migratePage(ctx context.Context, c version.Catalog, i int, heads map[checkpoint.Pointer]checkpoint.Pointer) (checkpoint.Pointer, error) {
	page := c.Pages[i].Data
	raw, err := t.readParts(ctx, page)
	if err != nil {
		return page, err
	}
	pins, err := decodePage(raw, c, i)
	if err != nil {
		return page, err
	}
	changed, err := t.migrateGroups(ctx, pins, heads)
	if err != nil || !changed && raw[5] == version.PageTag {
		return page, err
	}
	return t.writeParts(ctx, version.PageTag, pins)
}

func (t *Table) migrateGroups(ctx context.Context, pins version.Groups, heads map[checkpoint.Pointer]checkpoint.Pointer) (bool, error) {
	changed := false
	for i := range pins {
		old := pins[i].Head
		if err := t.migrateHead(ctx, &pins[i].Head, heads); err != nil {
			return false, err
		}
		changed = changed || pins[i].Head != old
	}
	return changed, nil
}

// The schema and root can upgrade independently because neither transition
// changes the hash used by immutable data or local recovery.
func (t *Table) migrateSchema(ctx context.Context, etag string) error {
	data, err := codec.Pack(schemaTag, diskSchema{t.schema, t.hash})
	if err != nil {
		return err
	}
	_, ok, err := t.store.storage.Replace(ctx, t.key("schema.bin"), etag, data)
	if err != nil || ok {
		return err
	}
	return t.loadSchema(ctx)
}
