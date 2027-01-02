package store

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

// NewSpill creates a private temporary file removed by the OS on exit.
func NewSpill() (*os.File, error) {
	f, err := openSpill()
	if err != nil {
		return nil, fmt.Errorf("table: create spill: %w", err)
	}
	return f, nil
}

// Mapping owns a read-only view of a finished spill until Close.
type Mapping struct{ Data []byte }

// MapSpill closes the writer on success. On failure the caller still
// owns the file and must close it.
func MapSpill(f *os.File) (*Mapping, error) {
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	if size <= 0 || size > math.MaxInt {
		return nil, os.ErrInvalid
	}
	data, err := mapSpill(f, int(size))
	if err != nil {
		return nil, fmt.Errorf("table: map spill: %w", err)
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
