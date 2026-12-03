//go:build !linux

package backend

import "errors"

func openCgroupV2(string) (ManagedRunner, error) {
	return nil, errors.New("cgroup v2 is only supported on Linux")
}
