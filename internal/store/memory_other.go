//go:build !linux && !darwin && !windows

package store

func systemMemory(limit uint64) uint64 { return limit }
