package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/store"
)

// ErrConflict indicates that a conditional publication lost a race.
var ErrConflict = errors.New("table: checkpoint pointer changed repeatedly")

// Parts stores a table's objects in Dir, splitting encoded values at Limit bytes.
type Parts struct {
	Bucket store.Bucket
	Dir    string
	Limit  int64
}

// Read assembles a multipart object in order.
func (p Parts) Read(ctx context.Context, head Pointer) ([]byte, error) {
	var data []byte
	for i := range head.Parts {
		part, err := p.Bucket.Read(ctx, path.Join(p.Dir, head.Part(i)))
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

// Create stores one immutable part and rejects an existing name.
func (p Parts) Create(ctx context.Context, name string, data []byte) error {
	_, created, err := p.Bucket.Create(ctx, path.Join(p.Dir, name), data)
	switch {
	case err != nil:
		return fmt.Errorf("table: publish checkpoint object: %w", err)
	case !created:
		return ErrConflict
	}
	return nil
}

// Write encodes a value and removes confirmed parts if publication fails.
func (p Parts) Write(ctx context.Context, tag byte, value any) (Pointer, error) {
	id, err := identity.New()
	head := Pointer{ID: id}
	if err != nil {
		return head, err
	}
	data, err := codec.Pack(tag, value)
	if err != nil {
		return head, err
	}
	for part := range slices.Chunk(data, int(min(int64(len(data)), p.Limit))) {
		if err := p.Create(ctx, head.Part(head.Parts), part); err != nil {
			p.Discard(ctx, head)
			return Pointer{}, err
		}
		head.Parts++
	}
	return head, nil
}

// Discard removes only confirmed uploads that cannot become reachable. Readers
// racing a replaced index retry from the new root. Ambiguous publication
// and interrupted cleanup are left to the next
func (p Parts) Discard(ctx context.Context, head Pointer) {
	for i := range head.Parts {
		if err := p.Bucket.Delete(ctx, path.Join(p.Dir, head.Part(i))); err != nil {
			return
		}
	}
}

// Only our generated IDs and numbered manifest parts are eligible for deletion.
var checkpointFile = regexp.MustCompile("^[a-zA-Z0-9_-]{21}[AQgw]([.][0-9]+)?[.]bin$")

// Collect marks the new head and shards in live and deletes unreachable candidates.
func (p Parts) Collect(ctx context.Context, entries []fs.DirEntry, live map[string]int, head Pointer, shards []Shard) error {
	live[head.ID] = 1
	for _, s := range shards {
		live[s.ID] = 1
	}
	for _, entry := range entries {
		name := entry.Name()
		id, _, _ := strings.Cut(name, ".")
		if entry.IsDir() || live[id] != 0 || !checkpointFile.MatchString(name) {
			continue
		}
		if err := p.Bucket.Delete(ctx, path.Join(p.Dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: collect checkpoint %q: %w", name, err)
		}
	}
	return nil
}
