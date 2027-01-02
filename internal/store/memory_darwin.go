package store

import "golang.org/x/sys/unix"

func systemMemory(limit uint64) uint64 {
	if total, err := unix.SysctlUint64("hw.memsize"); err == nil {
		limit = min(limit, total)
	}
	return limit
}
