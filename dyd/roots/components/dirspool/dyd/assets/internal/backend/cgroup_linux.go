package backend

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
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

type cgroupV2 struct{ parent *os.File }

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
	fd, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open cgroup parent %q: %w", parent, err)
	}
	b := &cgroupV2{parent: os.NewFile(uintptr(fd), parent)}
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
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(b.parent.Fd()), &stat); err != nil {
		return fmt.Errorf("check filesystem type: %w", err)
	}
	if stat.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("not a cgroup v2 filesystem")
	}
	controllers, err := readControl(b.parent, "cgroup.subtree_control")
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
	if out.Reason != "exit" || out.ExitCode == nil || *out.ExitCode != 0 || out.Diagnostic != "" {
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
	if err := unix.Mkdirat(int(b.parent.Fd()), name, 0755); err != nil {
		return launchFailure(fmt.Errorf("create attempt cgroup: %w", err)), nil
	}
	// Keep the original cgroup directory open across launch and cleanup.
	dir, err := openCgroupEntry(b.parent, name, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		if removeErr := removeCgroup(b.parent, name); removeErr != nil {
			return Outcome{}, errors.Join(err, removeErr)
		}
		return launchFailure(err), nil
	}
	defer dir.Close()

	var out Outcome
	var entryErr error
	var entryDone <-chan error
	if err := configureCgroup(dir, req.Resources); err != nil {
		out = launchFailure(err)
	} else if ctx.Err() != nil {
		out.Reason = stopReason(ctx)
	} else if err := startInCgroup(cmd, dir); err != nil {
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
		if err := writeControl(dir, "cgroup.kill", "1"); err != nil {
			return Outcome{}, err
		}
		deadline := time.Now().Add(cleanupTimeout)
		if entryDone != nil {
			entryErr = waitUntil(entryDone, deadline)
		}
		if !exited(entryErr) {
			return Outcome{}, fmt.Errorf("wait for cgroup entry point: %w", entryErr)
		}
		if err := waitCgroupEmpty(dir, deadline); err != nil {
			return Outcome{}, err
		}
		recordExit(&out, cmd.ProcessState)
		readCgroupUsage(dir, &out)
		if err := b.removeAttemptCgroup(dir, name, deadline); err != nil {
			// Recheck the original group via its open descriptor. Only
			// confirmed emptiness lets a removal failure become a warning.
			if emptyErr := waitCgroupEmpty(dir, deadline); emptyErr != nil {
				return Outcome{}, errors.Join(err, emptyErr)
			}
			if out.Diagnostic != "" {
				out.Diagnostic += "; "
			}
			out.Diagnostic += fmt.Sprintf("warning: left empty attempt cgroup %q: %v", b.Identity(req.ExecutionID).Cgroup, err)
		}
		return out, nil
	}
	if err := removeCgroup(b.parent, name); err != nil {
		return Outcome{}, err
	}
	return out, nil
}

func (b *cgroupV2) removeAttemptCgroup(dir *os.File, name string, deadline time.Time) error {
	if err := removeChildCgroups(dir, deadline); err != nil {
		return err
	}
	return removeCgroup(b.parent, name)
}

func configureCgroup(dir *os.File, req resources.Request) error {
	cpu, memory, err := cgroupLimits(req, uint64(os.Getpagesize()))
	if err != nil {
		return err
	}
	if err := writeControl(dir, "cpu.max", cpu); err != nil {
		return err
	}
	if err := writeControl(dir, "memory.max", memory); err != nil {
		return err
	}
	// Very large values can be accepted by the kernel but become "max".
	actual, err := readControl(dir, "memory.max")
	if err != nil {
		return fmt.Errorf("read memory.max: %w", err)
	}
	if strings.TrimSpace(string(actual)) != memory {
		return fmt.Errorf("kernel did not apply memory.max %s (got %q)", memory, strings.TrimSpace(string(actual)))
	}
	kill, err := openCgroupEntry(dir, "cgroup.kill", unix.O_WRONLY)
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

func startInCgroup(cmd *exec.Cmd, dir *os.File) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, UseCgroupFD: true, CgroupFD: int(dir.Fd())}
	return cmd.Start()
}

func writeControl(dir *os.File, name, value string) error {
	f, err := openCgroupEntry(dir, name, unix.O_WRONLY)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value + "\n")
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write %s: %w", f.Name(), err)
	}
	return nil
}

func readControl(dir *os.File, name string) ([]byte, error) {
	f, err := openCgroupEntry(dir, name, unix.O_RDONLY)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(f)
	return data, errors.Join(err, f.Close())
}

func waitCgroupEmpty(dir *os.File, deadline time.Time) error {
	for {
		data, err := readControl(dir, "cgroup.events")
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

// Once the whole subtree is empty, remove descendant cgroups from the leaves
// up. Skip control files, and never recurse into an overmounted directory.
func removeChildCgroups(group *os.File, deadline time.Time) error {
	entries, err := group.ReadDir(-1)
	if err != nil {
		return fmt.Errorf("list child cgroups: %w", err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if !time.Now().Before(deadline) {
			return errors.New("cleanup deadline exceeded while removing child cgroups")
		}
		name := entry.Name()
		child, err := openCgroupEntry(group, name, unix.O_RDONLY|unix.O_DIRECTORY)
		if err != nil {
			return err
		}
		if err := errors.Join(removeChildCgroups(child, deadline), child.Close()); err != nil {
			return err
		}
		if err := removeCgroup(group, name); err != nil {
			return err
		}
	}
	return nil
}

func removeCgroup(parent *os.File, name string) error {
	if err := unix.Unlinkat(int(parent.Fd()), name, unix.AT_REMOVEDIR); err != nil {
		return fmt.Errorf("remove cgroup %q: %w", filepath.Join(parent.Name(), name), err)
	}
	return nil
}

func openCgroupEntry(parent *os.File, name string, flags uint64) (*os.File, error) {
	path := filepath.Join(parent.Name(), name)
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags:   flags | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_BENEATH,
	})
	if errors.Is(err, unix.EXDEV) {
		return nil, fmt.Errorf("refusing to cross mount boundary at %q: %w", path, err)
	}
	if err != nil {
		return nil, fmt.Errorf("open cgroup entry %q: %w", path, err)
	}
	return os.NewFile(uintptr(fd), path), nil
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

func readCgroupUsage(dir *os.File, out *Outcome) {
	if data, err := readControl(dir, "cpu.stat"); err == nil {
		if value, found := cgroupField(string(data), "usage_usec"); found {
			if us, err := strconv.ParseInt(value, 10, 64); err == nil && us >= 0 && us <= math.MaxInt64/1000 {
				ns := us * 1000
				out.CPUTimeNS = &ns
			}
		}
	}
	if data, err := readControl(dir, "memory.peak"); err == nil {
		if peak, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64); err == nil && peak >= 0 {
			out.PeakMemoryBytes = &peak
		}
	}
}
