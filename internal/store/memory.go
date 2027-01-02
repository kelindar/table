package store

import (
	"errors"
	"io/fs"
	"math"
	"path"
	"runtime/debug"
	"strconv"
	"strings"
)

// MemoryPercent samples limits only when a percentage was requested.
func MemoryPercent(value string) (int64, error) {
	number, ok := strings.CutSuffix(value, "%")
	percent, err := strconv.ParseUint(number, 10, 8)
	if !ok || err != nil || percent > 100 {
		return 0, errors.New("table: memory percentage must be a whole number from 0% to 100%")
	}
	if percent == 0 {
		return 0, nil
	}
	// A negative argument reads the runtime limit without changing it.
	limit := systemMemory(uint64(debug.SetMemoryLimit(-1)))
	if limit == 0 || limit >= math.MaxInt64 {
		return 0, errors.New("table: cannot determine memory limit, specify WithMaxMemory in bytes")
	}
	return int64(max(1, limit/100*percent+limit%100*percent/100)), nil
}

// Check the process cgroup and its visible ancestors. In a container the
// mount root itself may be the only visible limit.
func cgroupLimit(root fs.FS, limit uint64) uint64 {
	data, err := fs.ReadFile(root, "proc/self/cgroup")
	if err != nil {
		return limit
	}
	for line := range strings.Lines(string(data)) {
		_, rest, _ := strings.Cut(strings.TrimSpace(line), ":")
		controllers, dir, ok := strings.Cut(rest, ":")
		if !ok {
			continue
		}
		base, file := "sys/fs/cgroup", "memory.max"
		switch {
		case controllers == "":
		case strings.Contains(","+controllers+",", ",memory,"):
			base, file = base+"/memory", "memory.limit_in_bytes"
		default:
			continue
		}
		limit = ancestorLimit(root, base, dir, file, limit)
	}
	return limit
}

func ancestorLimit(root fs.FS, base, dir, file string, limit uint64) uint64 {
	for dir = path.Clean("/" + dir); ; dir = path.Dir(dir) {
		raw, err := fs.ReadFile(root, path.Join(base, dir, file))
		if err == nil {
			if n, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64); err == nil {
				limit = min(limit, n)
			}
		}
		if dir == "/" {
			return limit
		}
	}
}
