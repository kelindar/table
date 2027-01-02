package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/kelindar/table/internal/filelock"
	"github.com/kelindar/table/internal/wait"
)

// A local store serializes each object operation, including the read and
// publication of conditional writes. Independent handles also share a file lock.
type local struct {
	gate   wait.Gate
	file   *os.File
	dir    string
	memory map[string][]byte
	limit  int64
}

func (s *local) lock(ctx context.Context) error {
	if err := s.gate.Acquire(ctx); err != nil {
		return err
	}
	if s.memory != nil {
		return nil
	}
	f, err := filelock.Acquire(ctx, filepath.Join(s.dir, ".table.lock"))
	if err != nil {
		s.gate.Unlock()
		return err
	}
	s.file = f
	return nil
}

func (s *local) unlock(err *error) {
	if s.file != nil {
		if e := s.file.Close(); e != nil {
			*err = errors.Join(*err, e)
		}
		s.file = nil
	}
	s.gate.Unlock()
}

// Encode each component to preserve case and avoid reserved filesystem names.
func (s *local) path(key string) string {
	parts := strings.Split(key, "/")
	for i, part := range parts {
		parts[i] = hex.EncodeToString([]byte(part))
	}
	return filepath.Join(s.dir, filepath.Join(parts...))
}

func (s *local) read(key string) ([]byte, error) {
	if s.memory != nil {
		data, ok := s.memory[key]
		if !ok {
			return nil, fs.ErrNotExist
		}
		return data, nil
	}
	f, err := os.Open(s.path(key))
	if err != nil {
		return nil, err
	}
	data, err := readBounded(f, s.limit)
	return data, errors.Join(err, f.Close())
}

func (s *local) Read(ctx context.Context, key string) (data []byte, err error) {
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock(&err)
	data, err = s.read(key)
	if s.memory != nil {
		data = bytes.Clone(data)
	}
	return data, err
}

func tag(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *local) ReadVersion(ctx context.Context, key string) ([]byte, string, error) {
	data, err := s.Read(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return data, tag(data), nil
}

func (s *local) Write(ctx context.Context, key string, data []byte) error {
	_, _, err := s.put(ctx, key, nil, data)
	return err
}

func (s *local) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	return s.put(ctx, key, new(string), data)
}

func (s *local) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if etag == "" {
		return "", false, nil
	}
	return s.put(ctx, key, &etag, data)
}

// A nil condition overwrites, an empty tag requires absence.
func (s *local) put(ctx context.Context, key string, condition *string, data []byte) (etag string, written bool, err error) {
	if int64(len(data)) > s.limit {
		return "", false, ErrTooLarge
	}
	if err := s.lock(ctx); err != nil {
		return "", false, err
	}
	defer s.unlock(&err)
	if condition != nil {
		old, err := s.read(key)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if *condition != "" {
				return "", false, nil
			}
		case err != nil:
			return "", false, err
		case *condition == "" || tag(old) != *condition:
			return "", false, nil
		}
	}
	if s.memory != nil {
		s.memory[key] = bytes.Clone(data)
	} else if err := s.publish(key, data); err != nil {
		return "", false, err
	}
	if condition == nil {
		return "", true, nil
	}
	return tag(data), true, nil
}

// The lock protects a single staging file outside the object tree. A process
// exit before rename leaves the previous object intact and the next write
// truncates any partial staging file.
func (s *local) publish(key string, data []byte) error {
	name := s.path(key)
	if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		return err
	}
	tmp := filepath.Join(s.dir, ".table.pending")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, name)
}

func (s *local) Delete(ctx context.Context, key string) (err error) {
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock(&err)
	if s.memory != nil {
		delete(s.memory, key)
		return nil
	}
	err = os.Remove(s.path(key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func (s *local) List(ctx context.Context, key string) (out []fs.DirEntry, err error) {
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock(&err)
	if s.memory != nil {
		return s.children(key + "/"), nil
	}
	entries, err := os.ReadDir(s.path(key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	for _, entry := range entries {
		name, e := hex.DecodeString(entry.Name())
		if e == nil {
			out = append(out, localEntry{name: string(name), mode: entry.Type()})
		}
	}
	return out, err
}

func (s *local) children(prefix string) []fs.DirEntry {
	var entries []fs.DirEntry
	dirs := make(map[string]bool)
	for key, data := range s.memory {
		tail, ok := strings.CutPrefix(key, prefix)
		if !ok {
			continue
		}
		name, _, dir := strings.Cut(tail, "/")
		switch {
		case !dir:
			entries = append(entries, localEntry{name: name, size: int64(len(data))})
		case !dirs[name]:
			entries = append(entries, localEntry{name: name, mode: fs.ModeDir})
			dirs[name] = true
		}
	}
	return entries
}

type localEntry struct {
	name string
	mode fs.FileMode
	size int64
}

func (e localEntry) Name() string               { return e.name }
func (e localEntry) IsDir() bool                { return e.mode.IsDir() }
func (e localEntry) Type() fs.FileMode          { return e.mode.Type() }
func (e localEntry) Info() (fs.FileInfo, error) { return e, nil }
func (e localEntry) Mode() fs.FileMode          { return e.mode }
func (e localEntry) Size() int64                { return e.size }
func (e localEntry) Sys() any                   { return nil }
func (e localEntry) ModTime() time.Time         { return time.Time{} }

// IsFile reports whether the bucket supports local positional reads.
func IsFile(bucket Bucket) bool {
	s, ok := bucket.(*local)
	return ok && s.memory == nil
}

// OpenFile exposes immutable objects for positional reads. Publication
// renames a complete file, so an open descriptor survives replacement.
func OpenFile(bucket Bucket, key string) (*os.File, error) {
	if s, ok := bucket.(*local); ok && s.memory == nil {
		name := s.path(key)
		// OpenInRoot shares delete access on Windows. Cleanup can unlink a
		// checkpoint even while another store still holds its read handle.
		if runtime.GOOS == "windows" {
			return os.OpenInRoot(filepath.Dir(name), filepath.Base(name))
		}
		return os.Open(name)
	}
	return nil, nil
}
