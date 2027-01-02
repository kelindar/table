//go:build !(windows || linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos)

package store

import "os"

func openSpill() (*os.File, error)           { return nil, os.ErrInvalid }
func mapSpill(*os.File, int) ([]byte, error) { return nil, os.ErrInvalid }
func unmapSpill([]byte) error                { return os.ErrInvalid }
