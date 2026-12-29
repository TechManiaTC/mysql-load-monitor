//go:build windows

package capture

import (
	"math"
	"syscall"
	"unsafe"
)

var (
	kernel32                  = syscall.NewLazyDLL("kernel32.dll")
	queryPerformanceCounter   = kernel32.NewProc("QueryPerformanceCounter")
	queryPerformanceFrequency = kernel32.NewProc("QueryPerformanceFrequency")
)

func systemMonotonicNS() int64 {
	var counter int64
	result, _, _ := queryPerformanceCounter.Call(
		uintptr(unsafe.Pointer(&counter)),
	)
	if result == 0 || counter < 0 {
		return MonotonicUnavailableNS
	}
	var frequency int64
	result, _, _ = queryPerformanceFrequency.Call(
		uintptr(unsafe.Pointer(&frequency)),
	)
	if result == 0 || frequency <= 0 {
		return MonotonicUnavailableNS
	}
	seconds := counter / frequency
	if seconds > (math.MaxInt64-nanosecondsPerSecond)/nanosecondsPerSecond {
		return MonotonicUnavailableNS
	}
	remainder := counter % frequency
	return seconds*nanosecondsPerSecond +
		remainder*nanosecondsPerSecond/frequency
}
