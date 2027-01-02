//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos

package store

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// NewSpill creates private scratch storage removed by the OS on exit.
func NewSpill() (*os.File, error) {
	f, err := os.CreateTemp("", "table-spill-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func mapSpill(f *os.File, size int) ([]byte, error) {
	return unix.Mmap(int(f.Fd()), 0, size, unix.PROT_READ, unix.MAP_PRIVATE)
}

func unmapSpill(data []byte) error { return unix.Munmap(data) }
