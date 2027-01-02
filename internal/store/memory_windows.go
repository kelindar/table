package store

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

func systemMemory(limit uint64) uint64 {
	// MEMORYSTATUSEX includes six more counters after ullTotalPhys.
	var status struct {
		length, load uint32
		total        uint64
		unused       [6]uint64
	}
	status.length = uint32(unsafe.Sizeof(status))
	query := windows.NewLazySystemDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")
	if ok, _, err := query.Call(uintptr(unsafe.Pointer(&status))); ok == 0 && err != nil {
		return 0
	}
	limit = min(limit, status.total)
	var job windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	if windows.QueryInformationJobObject(0, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&job)), uint32(unsafe.Sizeof(job)), nil) == nil {
		flags := job.BasicLimitInformation.LimitFlags
		if flags&windows.JOB_OBJECT_LIMIT_JOB_MEMORY != 0 {
			limit = min(limit, uint64(job.JobMemoryLimit))
		}
		if flags&windows.JOB_OBJECT_LIMIT_PROCESS_MEMORY != 0 {
			limit = min(limit, uint64(job.ProcessMemoryLimit))
		}
	}
	return limit
}
