package linuxproc

import (
	"fmt"
	"os"
	"runtime"

	"mysql-load-monitor/internal/model"
)

type ProcFS interface {
	Readlink(path string) (string, error)
}

type OSProcFS struct{}

func (OSProcFS) Readlink(path string) (string, error) {
	return os.Readlink(path)
}

func (OSProcFS) ReadFile(name string) ([]byte, error) {
	return os.ReadFile(name)
}

type ThreadVisibilityChecker struct {
	proc ProcFS
}

func NewThreadVisibilityChecker() *ThreadVisibilityChecker {
	if runtime.GOOS != "linux" {
		return &ThreadVisibilityChecker{}
	}
	return &ThreadVisibilityChecker{proc: OSProcFS{}}
}

func (c *ThreadVisibilityChecker) CheckThreadVisibility(osTIDs []uint64) model.ThreadVisibility {
	return CheckThreadVisibility(c.proc, osTIDs)
}

func CheckThreadVisibility(proc ProcFS, osTIDs []uint64) model.ThreadVisibility {
	result := model.ThreadVisibility{PIDNamespace: model.PIDNamespaceUnverifiable}
	if proc == nil {
		result.PIDNamespace = model.PIDNamespaceUnsupported
		return result
	}
	if len(osTIDs) == 0 {
		return result
	}

	selfNamespace, err := proc.Readlink("/proc/self/ns/pid")
	if err != nil {
		return result
	}

	differentNamespace := 0
	for _, tid := range osTIDs {
		if tid == 0 {
			continue
		}
		namespace, err := proc.Readlink(fmt.Sprintf("/proc/%d/ns/pid", tid))
		if err != nil {
			continue
		}
		if namespace == selfNamespace {
			result.Visible++
		} else {
			differentNamespace++
		}
	}

	switch {
	case result.Visible > 0:
		result.PIDNamespace = model.PIDNamespaceSame
	case differentNamespace > 0:
		result.PIDNamespace = model.PIDNamespaceIsolated
	}
	return result
}
