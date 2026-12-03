// Package backend supervises individual attempts independently of scheduling.
package backend

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"dirspool/internal/resources"
)

const (
	POSIXName    = "posix"
	CgroupV2Name = "cgroupv2"
)

func DefaultName() string {
	if runtime.GOOS == "linux" {
		return CgroupV2Name
	}
	return POSIXName
}

// Identity describes the workload address reserved by the durable intent.
// A cgroup path is diagnostic, not authority to kill by path after a restart.
type Identity struct {
	Backend string `json:"backend"`
	Cgroup  string `json:"cgroup,omitempty"`
}

func (i Identity) Validate(executionID string) error {
	switch i.Backend {
	case POSIXName:
		if i.Cgroup != "" {
			return errors.New("POSIX attempt intent has an unexpected cgroup")
		}
	case CgroupV2Name:
		if !filepath.IsAbs(i.Cgroup) || filepath.Base(i.Cgroup) != cgroupName(executionID) {
			return errors.New("cgroupv2 attempt intent has an invalid cgroup identity")
		}
	default:
		return fmt.Errorf("attempt intent has unknown backend %q", i.Backend)
	}
	return nil
}

func cgroupName(id string) string { return "dirspool-" + id }

type Request struct {
	ExecutionID    string
	Resources      resources.Request
	Command        []string
	WorkDir        string
	Env            []string
	Timeout        time.Duration // Measured from command launch; zero is unlimited.
	Stdout, Stderr *os.File
	BindCgroup     func(CgroupBinding) error // Must commit the binding before launch.
}

// CgroupBinding records the identity of a created cgroup, not just its name.
// A kernel handle is compared on the open directory used for cleanup.
type CgroupBinding struct {
	ExecutionID string `json:"execution_id"`
	BootID      string `json:"boot_id"`
	HandleType  int32  `json:"handle_type"`
	Handle      []byte `json:"handle"`
}

type CgroupRecovery interface {
	Recover(context.Context, Identity, CgroupBinding) (Outcome, error)
	RemoveEmpty(Identity, CgroupBinding) error // Only after the result is durable; never signals.
}

type Outcome struct {
	Reason          string `json:"reason"`
	Diagnostic      string `json:"diagnostic,omitempty"`
	ExitCode        *int   `json:"exit_code,omitempty"`
	Signal          string `json:"signal,omitempty"`
	CPUTimeNS       *int64 `json:"cpu_time_ns,omitempty"`
	PeakMemoryBytes *int64 `json:"peak_memory_bytes,omitempty"`
}

// A Runner returns an outcome for a completed or unlaunched workload. An
// error means cleanup could not be established and no outcome may be committed.
type Runner interface {
	Identity(executionID string) Identity
	Run(context.Context, Request) (Outcome, error)
}

// ErrJobCancelled distinguishes a job cancellation request from worker shutdown.
var ErrJobCancelled = errors.New("job cancellation requested")

type Config struct {
	Name         string
	CgroupParent string
}

func (c Config) Validate() error {
	switch c.Name {
	case POSIXName:
		if c.CgroupParent != "" {
			return errors.New("--cgroup-parent is only valid with the cgroupv2 backend")
		}
	case CgroupV2Name:
	default:
		return fmt.Errorf("unknown backend %q (use posix or cgroupv2)", c.Name)
	}
	return nil
}

type ManagedRunner interface {
	Runner
	CheckLaunch(context.Context) error
	Close() error
}

// Open initializes the backend without launching anything. Launch readiness
// must not prevent recovery of workloads already running in the backend.
func Open(c Config) (ManagedRunner, error) {
	switch c.Name {
	case POSIXName:
		return POSIX{}, nil
	case CgroupV2Name:
		return openCgroupV2(c.CgroupParent)
	default:
		return nil, fmt.Errorf("unknown backend %q", c.Name)
	}
}
