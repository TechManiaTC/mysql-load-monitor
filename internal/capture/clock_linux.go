//go:build linux

package capture

import (
	"syscall"
	"unsafe"
)

const clockMonotonic = 1

func systemMonotonicNS() int64 {
	var value syscall.Timespec
	_, _, errno := syscall.Syscall(
		syscall.SYS_CLOCK_GETTIME,
		clockMonotonic,
		uintptr(unsafe.Pointer(&value)),
		0,
	)
	if errno != 0 {
		return MonotonicUnavailableNS
	}
	return value.Sec*nanosecondsPerSecond + value.Nsec
}
