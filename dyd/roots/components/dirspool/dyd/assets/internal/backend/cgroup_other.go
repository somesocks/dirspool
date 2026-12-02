//go:build !linux

package backend

import (
	"context"
	"errors"
)

func openCgroupV2(context.Context, string) (ManagedRunner, error) {
	return nil, errors.New("cgroup v2 is only supported on Linux")
}
