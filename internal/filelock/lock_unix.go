//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos

package filelock

import (
	"errors"
	"os"
	"syscall"
)

// Try attempts to lock file without waiting.
func Try(file *os.File) error {
	err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return ErrBusy
	}
	return err
}

// Unlock releases the lock held by file.
func Unlock(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
}
