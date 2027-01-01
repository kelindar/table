//go:build !(windows || linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos)

package filelock

import (
	"errors"
	"os"
)

var errUnavailable = errors.New("file locking unavailable on this platform")

// Try attempts to lock file without waiting.
func Try(*os.File) error { return errUnavailable }

// Unlock releases the lock held by file.
func Unlock(*os.File) error { return nil }
