//go:build !(windows || linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos)

package store

import "os"

// NewSpill creates private scratch storage removed by the OS on exit.
func NewSpill() (*os.File, error)            { return nil, os.ErrInvalid }
func mapSpill(*os.File, int) ([]byte, error) { return nil, os.ErrInvalid }
func unmapSpill([]byte) error                { return os.ErrInvalid }
