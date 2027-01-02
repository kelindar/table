package store

import (
	"fmt"
	"math"
	"os"
)

// Spill is a single-writer temporary file. Do not copy it or call its
// methods concurrently. The caller must close it even when a write fails.
type Spill struct {
	file *os.File
	data []byte
}

// NewSpill creates a private file removed by the OS on process exit.
func NewSpill() (*Spill, error) {
	f, err := openSpill()
	if err != nil {
		return nil, fmt.Errorf("table: create spill: %w", err)
	}
	return &Spill{file: f}, nil
}

// Write appends p before Map. It does not retain p.
func (s *Spill) Write(p []byte) (int, error) {
	if s.file == nil {
		return 0, os.ErrClosed
	}
	return s.file.Write(p)
}

// Map ends writing and borrows a read-only view until Close. Call it once
// after writing nonempty data. Neither the view nor subslices may escape.
func (s *Spill) Map() ([]byte, error) {
	if s.file == nil {
		return nil, os.ErrClosed
	}
	info, err := s.file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() <= 0 || info.Size() > math.MaxInt {
		return nil, os.ErrInvalid
	}
	data, err := mapSpill(s.file, int(info.Size()))
	if err != nil {
		return nil, fmt.Errorf("table: map spill: %w", err)
	}
	s.data = data
	err = s.file.Close()
	s.file = nil
	if err != nil {
		s.Close()
		return nil, err
	}
	return data, nil
}

// Close releases both an unfinished file and a mapped view. It is idempotent.
func (s *Spill) Close() {
	if s.file != nil && s.file.Close() == nil {
		s.file = nil
	}
	if s.data != nil && unmapSpill(s.data) == nil {
		s.data = nil
	}
}
