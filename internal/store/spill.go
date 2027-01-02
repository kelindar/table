package store

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

// Mapping owns a read-only view of an immutable file until Close.
type Mapping struct{ Data []byte }

// MapSpill closes the writer on success. On failure the caller still
// owns the file and must close it.
func MapSpill(f *os.File) (*Mapping, error) {
	return mapFile(f, math.MaxInt)
}

func mapFile(f *os.File, limit int64) (*Mapping, error) {
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	if size <= 0 || size > min(limit, math.MaxInt) {
		return nil, os.ErrInvalid
	}
	data, err := mapSpill(f, int(size))
	if err != nil {
		return nil, fmt.Errorf("table: map file: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, errors.Join(err, unmapSpill(data))
	}
	return &Mapping{Data: data}, nil
}

// Close invalidates the mapping and all subslices.
func (m *Mapping) Close() {
	if m.Data != nil && unmapSpill(m.Data) == nil {
		m.Data = nil
	}
}

// MapObject borrows an immutable local object for decoding. Fall back to
// the bounded reader when mapping is unsupported or the file is too large.
func MapObject(bucket Bucket, key string, limit int64) (*Mapping, error) {
	f, err := OpenFile(bucket, key)
	if f == nil {
		return nil, err
	}
	view, err := mapFile(f, limit)
	if err != nil {
		return nil, f.Close()
	}
	return view, nil
}
