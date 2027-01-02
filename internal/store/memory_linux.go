package store

import (
	"os"

	"golang.org/x/sys/unix"
)

func systemMemory(limit uint64) uint64 {
	var info unix.Sysinfo_t
	if unix.Sysinfo(&info) == nil {
		limit = min(limit, uint64(info.Totalram)*uint64(info.Unit))
	}
	var address unix.Rlimit
	if unix.Getrlimit(unix.RLIMIT_AS, &address) == nil {
		limit = min(limit, address.Cur)
	}
	return cgroupLimit(os.DirFS("/"), limit)
}
