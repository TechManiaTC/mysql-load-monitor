//go:build windows

package uploadqueue

import "golang.org/x/sys/windows"

func defaultDiskFree(path string) (uint64, error) {
	directory, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	var available, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(
		directory,
		&available,
		&total,
		&totalFree,
	); err != nil {
		return 0, err
	}
	return available, nil
}
