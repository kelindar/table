//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || illumos

package wal

import (
	"errors"
	"os"
	"syscall"
)

func lockWAL(file *os.File) error {
	err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return errWALLocked
	}
	return err
}

func unlockWAL(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
}
