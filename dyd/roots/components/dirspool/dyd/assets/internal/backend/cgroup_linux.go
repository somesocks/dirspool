package backend

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"dirspool/internal/resources"

	"golang.org/x/sys/unix"
)

const (
	cgroupMount = "/sys/fs/cgroup"
	cpuPeriodUS = 100_000
)

type cgroupV2 struct{ parent *os.Root }

func openCgroupV2(ctx context.Context, parent string) (*cgroupV2, error) {
	if parent == "" {
		data, err := os.ReadFile("/proc/self/cgroup")
		if err != nil {
			return nil, err
		}
		parent, err = currentCgroup(string(data))
		if err != nil {
			return nil, err
		}
	}
	parent, err := filepath.Abs(parent)
	if err != nil {
		return nil, err
	}
	parent, err = filepath.EvalSymlinks(parent)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return nil, err
	}
	b := &cgroupV2{parent: root}
	if err := b.probe(ctx); err != nil {
		return nil, fmt.Errorf("parent %q: %w", parent, errors.Join(err, b.Close()))
	}
	return b, nil
}

func currentCgroup(proc string) (string, error) {
	for line := range strings.SplitSeq(proc, "\n") {
		if path, ok := strings.CutPrefix(line, "0::"); ok && filepath.IsAbs(path) {
			return filepath.Join(cgroupMount, filepath.Clean(path)), nil
		}
	}
	return "", errors.New("no unified cgroup v2 entry in /proc/self/cgroup; specify --cgroup-parent")
}

func (b *cgroupV2) Close() error { return b.parent.Close() }

func (b *cgroupV2) Identity(id string) Identity {
	identity := Identity{Backend: CgroupV2Name}
	if id != "" {
		identity.Cgroup = filepath.Join(b.parent.Name(), cgroupName(id))
	}
	return identity
}

func (b *cgroupV2) probe(ctx context.Context) error {
	fd, err := b.parent.Open(".")
	if err != nil {
		return err
	}
	var stat unix.Statfs_t
	err = unix.Fstatfs(int(fd.Fd()), &stat)
	fd.Close()
	if err != nil {
		return fmt.Errorf("check filesystem type: %w", err)
	}
	if stat.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("not a cgroup v2 filesystem")
	}
	controllers, err := b.parent.ReadFile("cgroup.subtree_control")
	if err != nil {
		return fmt.Errorf("read cgroup.subtree_control: %w", err)
	}
	enabled := strings.Fields(string(controllers))
	for _, required := range []string{"cpu", "memory"} {
		if !slices.Contains(enabled, required) {
			return fmt.Errorf("%s controller not enabled for children; select a parent with cpu and memory enabled using --cgroup-parent", required)
		}
	}

	// Exercise limit writes, atomic placement and cleanup before touching the
	// spool. A writable directory alone does not establish those capabilities.
	out, err := b.Run(ctx, Request{
		ExecutionID: rand.Text(), Resources: resources.Request{CPU: 1, Memory: 64 << 20},
		Command: []string{"/bin/true"}, Timeout: cleanupTimeout,
	})
	if err != nil {
		return fmt.Errorf("probe cleanup: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if out.Reason != "exit" || out.ExitCode == nil || *out.ExitCode != 0 {
		return fmt.Errorf("probe failed (%s): %s", out.Reason, out.Diagnostic)
	}
	return nil
}

func (b *cgroupV2) Run(ctx context.Context, req Request) (Outcome, error) {
	if ctx.Err() != nil {
		return Outcome{Reason: stopReason(ctx)}, nil
	}
	cmd, err := taskCommand(req)
	if err != nil {
		return launchFailure(err), nil
	}
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = req.WorkDir, req.Env, req.Stdout, req.Stderr

	if req.ExecutionID == "" || !filepath.IsLocal(req.ExecutionID) || filepath.Base(req.ExecutionID) != req.ExecutionID {
		return launchFailure(errors.New("invalid cgroup execution identity")), nil
	}
	name := cgroupName(req.ExecutionID)
	if err := b.parent.Mkdir(name, 0755); err != nil {
		return launchFailure(fmt.Errorf("create attempt cgroup: %w", err)), nil
	}
	group, err := b.parent.OpenRoot(name)
	if err != nil {
		if removeErr := b.parent.Remove(name); removeErr != nil {
			return Outcome{}, errors.Join(err, removeErr)
		}
		return launchFailure(err), nil
	}
	defer group.Close()

	var out Outcome
	var entryErr error
	var entryDone <-chan error
	if err := configureCgroup(group, req.Resources); err != nil {
		out = launchFailure(err)
	} else if ctx.Err() != nil {
		out.Reason = stopReason(ctx)
	} else if err := startInCgroup(cmd, group); err != nil {
		out = launchFailure(fmt.Errorf("launch in attempt cgroup: %w", err))
	} else {
		var timeout <-chan time.Time
		if req.Timeout > 0 {
			timer := time.NewTimer(req.Timeout)
			defer timer.Stop()
			timeout = timer.C
		}
		entryDone = waitAsync(cmd)
		select {
		case entryErr = <-entryDone:
			entryDone = nil
		case <-ctx.Done():
			out.Reason = stopReason(ctx)
		case <-timeout:
			out.Reason = "timeout"
			out.Diagnostic = fmt.Sprintf("command exceeded timeout of %s", req.Timeout)
		}
	}

	// No workload was admitted if Start failed. Remove the empty group
	// directly then, including when setup failed before cgroup.kill was usable.
	if cmd.Process != nil {
		if err := writeControl(group, "cgroup.kill", "1"); err != nil {
			return Outcome{}, err
		}
		deadline := time.Now().Add(cleanupTimeout)
		if entryDone != nil {
			entryErr = waitUntil(entryDone, deadline)
		}
		if !exited(entryErr) {
			return Outcome{}, fmt.Errorf("wait for cgroup entry point: %w", entryErr)
		}
		if err := waitCgroupEmpty(group, deadline); err != nil {
			return Outcome{}, err
		}
		recordExit(&out, cmd.ProcessState)
		readCgroupUsage(group, &out)
	}
	if err := b.parent.Remove(name); err != nil {
		return Outcome{}, fmt.Errorf("remove attempt cgroup %q: %w", name, err)
	}
	return out, nil
}

func configureCgroup(group *os.Root, req resources.Request) error {
	cpu, memory, err := cgroupLimits(req, uint64(os.Getpagesize()))
	if err != nil {
		return err
	}
	if err := writeControl(group, "cpu.max", cpu); err != nil {
		return err
	}
	if err := writeControl(group, "memory.max", memory); err != nil {
		return err
	}
	// Very large values can be accepted by the kernel but become "max".
	actual, err := group.ReadFile("memory.max")
	if err != nil {
		return fmt.Errorf("read memory.max: %w", err)
	}
	if strings.TrimSpace(string(actual)) != memory {
		return fmt.Errorf("kernel did not apply memory.max %s (got %q)", memory, strings.TrimSpace(string(actual)))
	}
	kill, err := group.OpenFile("cgroup.kill", os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open cgroup.kill: %w", err)
	}
	return kill.Close()
}

func cgroupLimits(req resources.Request, pageSize uint64) (cpu, memory string, err error) {
	if err := req.Validate(); err != nil {
		return "", "", err
	}
	if int64(req.CPU) > math.MaxInt64/cpuPeriodUS {
		return "", "", errors.New("CPU request exceeds the supported cgroup quota range")
	}
	if req.Memory > math.MaxInt64-(pageSize-1) {
		return "", "", errors.New("memory request exceeds the supported cgroup limit range")
	}
	rounded := (req.Memory + pageSize - 1) / pageSize * pageSize
	return fmt.Sprintf("%d %d", int64(req.CPU)*cpuPeriodUS, cpuPeriodUS), strconv.FormatUint(rounded, 10), nil
}

func startInCgroup(cmd *exec.Cmd, group *os.Root) error {
	fd, err := group.Open(".")
	if err != nil {
		return err
	}
	defer fd.Close()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, UseCgroupFD: true, CgroupFD: int(fd.Fd())}
	return cmd.Start()
}

func writeControl(group *os.Root, name, value string) error {
	f, err := group.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	_, err = f.WriteString(value + "\n")
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

func waitCgroupEmpty(group *os.Root, deadline time.Time) error {
	for {
		data, err := group.ReadFile("cgroup.events")
		if err != nil {
			return fmt.Errorf("read cgroup.events: %w", err)
		}
		populated, found := cgroupField(string(data), "populated")
		if !found || (populated != "0" && populated != "1") {
			return errors.New("could not read populated state from cgroup.events")
		}
		if populated == "0" {
			return nil
		}
		if !time.Now().Before(deadline) {
			return errors.New("could not confirm cgroup empty before cleanup deadline")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func cgroupField(data, key string) (string, bool) {
	for line := range strings.SplitSeq(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == key {
			return fields[1], true
		}
	}
	return "", false
}

func readCgroupUsage(group *os.Root, out *Outcome) {
	if data, err := group.ReadFile("cpu.stat"); err == nil {
		if value, found := cgroupField(string(data), "usage_usec"); found {
			if us, err := strconv.ParseInt(value, 10, 64); err == nil && us >= 0 && us <= math.MaxInt64/1000 {
				ns := us * 1000
				out.CPUTimeNS = &ns
			}
		}
	}
	if data, err := group.ReadFile("memory.peak"); err == nil {
		if peak, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64); err == nil && peak >= 0 {
			out.PeakMemoryBytes = &peak
		}
	}
}
