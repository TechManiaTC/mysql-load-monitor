//go:build !linux && !windows

package capture

func systemMonotonicNS() int64 {
	return MonotonicUnavailableNS
}
