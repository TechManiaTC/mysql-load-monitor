//go:build !windows && !aix && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !solaris

package uploadqueue

import "errors"

func defaultDiskFree(string) (uint64, error) {
	return 0, errors.New("disk free check is unsupported on this platform")
}
