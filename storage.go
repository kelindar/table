package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"

	"github.com/kelindar/table/internal/codec"
)

type objectStore interface {
	Read(context.Context, string) ([]byte, error)
	ReadVersion(context.Context, string) ([]byte, string, error)
	List(context.Context, string) ([]fs.DirEntry, error)
	Write(context.Context, string, []byte) error
	Create(context.Context, string, []byte) (string, bool, error)
	Replace(context.Context, string, string, []byte) (string, bool, error)
	Delete(context.Context, string) error
}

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
