// Package backend supervises individual attempts independently of scheduling.
package backend

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type Request struct {
	Command        []string
	WorkDir        string
	Env            []string
	Timeout        time.Duration // Measured from command launch; zero is unlimited.
	Stdout, Stderr *os.File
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
	Run(context.Context, Request) (Outcome, error)
}

// ErrJobCancelled distinguishes a job cancellation request from worker shutdown.
var ErrJobCancelled = errors.New("job cancellation requested")

type POSIX struct{}

const (
	terminationGrace = time.Second
	cleanupTimeout   = 5 * time.Second
)

func (POSIX) Run(ctx context.Context, req Request) (Outcome, error) {
	if ctx.Err() != nil {
		return Outcome{Reason: stopReason(ctx)}, nil
	}
	cmd, err := taskCommand(req)
	if err != nil {
		return launchFailure(err), nil
	}
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = req.WorkDir, req.Env, req.Stdout, req.Stderr

	// Keep the group leader's PID allocated until all destructive group
	// signals have been sent. The entry point is still our direct child and
	// defines the attempt lifetime. The anchor exits on EOF if we crash.
	reader, writer, err := os.Pipe()
	if err != nil {
		return launchFailure(err), nil
	}
	defer writer.Close()
	anchor := exec.Command("/bin/sh", "-c", "IFS= read -r line")
	anchor.Stdin = reader
	anchor.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = anchor.Start()
	reader.Close()
	if err != nil {
		return launchFailure(err), nil
	}
	pgid := anchor.Process.Pid

	var out Outcome
	var entryErr error
	var entryDone <-chan error
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: pgid}
	switch {
	case ctx.Err() != nil:
		out.Reason = stopReason(ctx)
	default:
		if err := cmd.Start(); err != nil {
			out = launchFailure(err)
			break
		}
		var timer *time.Timer
		var timeout <-chan time.Time
		if req.Timeout > 0 {
			timer = time.NewTimer(req.Timeout)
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
		if timer != nil {
			timer.Stop()
		}
		if entryDone != nil {
			// Timeout, shutdown, and cancellation share group termination.
			// Always follow TERM with KILL and a cleanup check, even if
			// the entry point exits during the grace period.
			_ = unix.Kill(-pgid, unix.SIGTERM)
			grace := time.NewTimer(terminationGrace)
			select {
			case entryErr = <-entryDone:
				entryDone = nil
			case <-grace.C:
			}
			grace.Stop()
		}
	}

	killErr := unix.Kill(-pgid, unix.SIGKILL)
	writer.Close() // Also release the anchor if signalling did not succeed.
	if killErr != nil && !errors.Is(killErr, unix.ESRCH) {
		// Reap both direct children if they eventually exit; don't signal
		// the group again once anchor.Wait might have reaped its leader.
		go anchor.Wait()
		return Outcome{}, fmt.Errorf("kill process group %d: %w", pgid, killErr)
	}

	deadline := time.Now().Add(cleanupTimeout)
	if err := waitUntil(waitAsync(anchor), deadline); !exited(err) {
		return Outcome{}, fmt.Errorf("reap process group leader %d: %w", pgid, err)
	}
	if entryDone != nil {
		entryErr = waitUntil(entryDone, deadline)
	}
	if !exited(entryErr) {
		return Outcome{}, fmt.Errorf("wait for entry point: %w", entryErr)
	}
	if err := confirmStopped(pgid, deadline); err != nil {
		return Outcome{}, err
	}

	if state := cmd.ProcessState; state != nil {
		status := state.Sys().(syscall.WaitStatus)
		if status.Exited() {
			code := status.ExitStatus()
			out.ExitCode = &code
			if out.Reason == "" {
				out.Reason = "exit"
			}
		} else if status.Signaled() {
			out.Signal = status.Signal().String()
			if out.Reason == "" {
				out.Reason = "signal"
			}
		}
		cpuTime := (state.UserTime() + state.SystemTime()).Nanoseconds()
		out.CPUTimeNS = &cpuTime
		if usage, ok := state.SysUsage().(*syscall.Rusage); ok {
			peak := int64(usage.Maxrss)
			if runtime.GOOS == "linux" {
				peak *= 1024 // Linux reports KiB; macOS reports bytes.
			}
			out.PeakMemoryBytes = &peak
		}
	}
	return out, nil
}

func stopReason(ctx context.Context) string {
	if errors.Is(context.Cause(ctx), ErrJobCancelled) {
		return "cancelled"
	}
	return "interrupted"
}

// exec.Command normally uses the worker's PATH, not Cmd.Env. Respect an
// overridden job/variant PATH when looking up a bare executable name.
func taskCommand(req Request) (*exec.Cmd, error) {
	name := req.Command[0]
	path := ""
	for _, v := range req.Env {
		if value, ok := strings.CutPrefix(v, "PATH="); ok {
			path = value // Cmd.Env uses the last occurrence.
		}
	}
	if strings.ContainsRune(name, '/') || req.Env == nil || path == os.Getenv("PATH") {
		cmd := exec.Command(name, req.Command[1:]...)
		return cmd, cmd.Err
	}
	work, err := filepath.Abs(req.WorkDir)
	if err != nil {
		return nil, err
	}
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(work, dir)
		}
		candidate := filepath.Join(dir, name)
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && unix.Access(candidate, unix.X_OK) == nil {
			return &exec.Cmd{Path: candidate, Args: req.Command}, nil
		}
	}
	return nil, &exec.Error{Name: name, Err: exec.ErrNotFound}
}

func launchFailure(err error) Outcome {
	return Outcome{Reason: "launch_error", Diagnostic: err.Error()}
}

func waitAsync(cmd *exec.Cmd) <-chan error {
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	return done
}

func waitUntil(done <-chan error, deadline time.Time) error {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return errors.New("cleanup deadline exceeded")
	}
}

func exited(err error) bool {
	var exit *exec.ExitError
	return err == nil || errors.As(err, &exit)
}

func confirmStopped(pgid int, deadline time.Time) error {
	for {
		err := unix.Kill(-pgid, 0)
		if errors.Is(err, unix.ESRCH) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("check process group %d: %w", pgid, err)
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("could not confirm process group %d stopped before cleanup deadline", pgid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
