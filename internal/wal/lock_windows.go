//go:build windows

package wal

import (
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

const (
	lockFileFailImmediately = 0x00000001
	lockFileExclusiveLock   = 0x00000002
)

var (
	kernel32     = syscall.NewLazyDLL("kernel32.dll")
	lockFileEx   = kernel32.NewProc("LockFileEx")
	unlockFileEx = kernel32.NewProc("UnlockFileEx")
)

func lockWAL(file *os.File) error {
	var overlapped syscall.Overlapped
	result, _, err := lockFileEx.Call(
		file.Fd(),
		lockFileFailImmediately|lockFileExclusiveLock,
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&overlapped)),
	)
	runtime.KeepAlive(&overlapped)
	switch code, ok := err.(syscall.Errno); {
	case result != 0:
		return nil
	case ok && code == syscall.Errno(33):
		return errWALLocked
	default:
		return err
	}
}

func unlockWAL(file *os.File) error {
	var overlapped syscall.Overlapped
	result, _, err := unlockFileEx.Call(
		file.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&overlapped)),
	)
	runtime.KeepAlive(&overlapped)
	if result == 0 {
		return err
	}
	return nil
}
