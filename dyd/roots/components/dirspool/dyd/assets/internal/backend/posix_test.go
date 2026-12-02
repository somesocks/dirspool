package backend

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestExecutableLookupUsesTaskPATH(t *testing.T) {
	work := t.TempDir()
	bin := filepath.Join(work, "bin")
	if err := os.Mkdir(bin, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "dirspool-test-command"), []byte("#!/bin/sh\nexit 11\n"), 0755); err != nil {
		t.Fatal(err)
	}
	out, err := (POSIX{}).Run(t.Context(), Request{
		Command: []string{"dirspool-test-command"},
		WorkDir: work,
		Env:     append(os.Environ(), "PATH=bin"),
	})
	if err != nil || out.ExitCode == nil || *out.ExitCode != 11 {
		t.Fatalf("attempt = %+v, %v; want exit 11 from command in task PATH", out, err)
	}
}

func TestEntryPointExitCleansUpGroup(t *testing.T) {
	work := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	out, err := (POSIX{}).Run(ctx, Request{
		Command: []string{"/bin/sh", "-c", "sleep 30 & echo $! > child.pid; exit 7"},
		WorkDir: work,
		Timeout: 15 * time.Second,
	})
	if err != nil || out.ExitCode == nil || *out.ExitCode != 7 || out.Reason != "exit" {
		t.Fatalf("attempt = %+v, %v; want entry point exit code 7", out, err)
	}
	assertStoppedChild(t, work)
}

func TestCancellationCleansUpGroup(t *testing.T) {
	work := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Signal the worker context only once the workload has really started.
	go func() {
		for ctx.Err() == nil {
			if _, err := os.Stat(filepath.Join(work, "ready")); err == nil {
				cancel()
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	out, err := (POSIX{}).Run(ctx, Request{
		Command: []string{"/bin/sh", "-c", "sleep 30 & echo $! > child.pid; touch ready; wait"},
		WorkDir: work,
		Timeout: 15 * time.Second,
	})
	if err != nil || out.Reason != "interrupted" {
		t.Fatalf("attempt = %+v, %v; want interruption", out, err)
	}
	assertStoppedChild(t, work)
}

func TestTimeoutKeepsReasonWhenTermHandlerExitsZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	out, err := (POSIX{}).Run(ctx, Request{
		Command: []string{"/bin/sh", "-c", "trap 'exit 0' TERM; while :; do sleep 0.05; done"},
		WorkDir: t.TempDir(),
		Timeout: 500 * time.Millisecond,
	})
	if err != nil || out.Reason != "timeout" || out.ExitCode == nil || *out.ExitCode != 0 {
		t.Fatalf("attempt = %+v, %v; want timeout even though the TERM handler exits 0", out, err)
	}
}

func assertStoppedChild(t *testing.T, work string) {
	t.Helper()
	pidFile, err := os.ReadFile(filepath.Join(work, "child.pid"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(pidFile)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid child PID %q", pidFile)
	}
	if err := unix.Kill(pid, 0); !errors.Is(err, unix.ESRCH) {
		t.Fatalf("child %d still exists after cleanup (probe error: %v)", pid, err)
	}
}
