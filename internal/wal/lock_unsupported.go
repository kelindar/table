//go:build !(windows || linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos)

package wal

import (
	"errors"
	"os"
)

var errWALLockUnavailable = errors.New("WAL locking unavailable on this platform")

func lockWAL(*os.File) error { return errWALLockUnavailable }

func unlockWAL(*os.File) error { return nil }
