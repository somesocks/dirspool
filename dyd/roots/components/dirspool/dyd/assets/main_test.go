package main

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestHelp(t *testing.T) {
	for _, args := range [][]string{nil, {"--help"}, {"-h"}} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 0 || stderr.Len() != 0 || !strings.Contains(stdout.String(), "Usage: dirspool") {
			t.Errorf("run(%q) = %d, stdout %q, stderr %q; want help on stdout", args, code, stdout.String(), stderr.String())
		}
	}
}

func TestWorkerLimits(t *testing.T) {
	var stdout, stderr bytes.Buffer
	args := []string{"run", t.TempDir(), "--until-empty", "--backend=posix", "--max-tasks", "2", "--max-cpu=3", "--max-memory", "4MiB"}
	if code := run(args, &stdout, &stderr); code != 0 || !strings.Contains(stderr.String(), "tasks=2 CPU=3 memory=4194304B") {
		t.Fatalf("run = %d, diagnostics %q; want successful drain with chosen limits", code, stderr.String())
	}
}

func TestInvalidWorkerLimits(t *testing.T) {
	for _, flag := range []string{"--max-tasks=0", "--max-cpu=-1", "--max-memory=0MiB"} {
		var stdout, stderr bytes.Buffer
		args := []string{"run", t.TempDir(), "--until-empty", "--max-memory=1GiB", flag}
		if code := run(args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), "positive") {
			t.Errorf("run with %s = %d, diagnostics %q; want usage error", flag, code, stderr.String())
		}
	}
}

func TestDefaultBackend(t *testing.T) {
	root := t.TempDir()
	spool := filepath.Join(root, "spool")
	args := []string{"run", spool, "--until-empty", "--max-memory=1GiB"}
	code, diagnostic := 0, "backend: posix"
	if runtime.GOOS == "linux" {
		// An ordinary directory makes the startup failure deterministic and
		// shows that Linux chooses cgroupv2 without an explicit backend flag.
		args = append(args, "--cgroup-parent", root)
		code, diagnostic = 1, "not a cgroup v2 filesystem"
	}
	var stdout, stderr bytes.Buffer
	if got := run(args, &stdout, &stderr); got != code || !strings.Contains(stderr.String(), diagnostic) {
		t.Errorf("run with defaults = %d, diagnostics %q; want %d and %q", got, stderr.String(), code, diagnostic)
	}
	if code != 0 {
		if _, err := os.Lstat(spool); !os.IsNotExist(err) {
			t.Errorf("startup failure touched the spool: %v", err)
		}
	}
}

func TestInvalidBackendOptions(t *testing.T) {
	for _, tc := range []struct {
		flags      []string
		diagnostic string
	}{
		{[]string{"--backend=unknown"}, `unknown backend "unknown"`},
		{[]string{"--backend=posix", "--cgroup-parent=/tmp"}, "--cgroup-parent is only valid with the cgroupv2 backend"},
	} {
		path := filepath.Join(t.TempDir(), "spool")
		var stdout, stderr bytes.Buffer
		args := append([]string{"run", path, "--until-empty"}, tc.flags...)
		if code := run(args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), tc.diagnostic) {
			t.Errorf("run with %v = %d, diagnostics %q; want usage error", tc.flags, code, stderr.String())
		}
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Errorf("invalid options touched the spool: %v", err)
		}
	}
}

func TestValidateProject(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "job.yaml")
	if err := os.WriteFile(path, []byte("command: [echo, hello]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	reserved := t.TempDir()
	if err := os.Symlink("missing", filepath.Join(reserved, ".dirspool")); err != nil {
		t.Fatal(err)
	}
	linked := t.TempDir()
	if err := os.Symlink(path, filepath.Join(linked, "job.yaml")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"validate", "--help"}, 0, "Usage: dirspool validate"},
		{[]string{"validate"}, 2, "Usage: dirspool validate"},
		{[]string{"validate", root}, 0, "Valid project: 1 task."},
		{[]string{"validate", path}, 1, "not a project directory"},
		{[]string{"validate", reserved}, 1, "reserved .dirspool metadata"},
		{[]string{"validate", linked}, 1, "job.yaml must be a regular file"},
	} {
		var stdout, stderr bytes.Buffer
		text, other := &stdout, &stderr
		if tc.code != 0 {
			text, other = other, text
		}
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(text.String(), tc.want) || other.Len() != 0 {
			t.Errorf("run(%q) = %d, stdout %q, stderr %q; want %d and %q", tc.args, code, stdout.String(), stderr.String(), tc.code, tc.want)
		}
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 1 || entries[0].Name() != "job.yaml" {
		t.Fatalf("validation changed the project directory: %v, %v", entries, err)
	}
}

func TestStatusUsage(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"status", "--help"}, 0, "Usage: dirspool status"},
		{[]string{"status"}, 2, "Usage: dirspool status"},
		{[]string{"status", t.TempDir()}, 0, "Completed (0)"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.want) {
			t.Errorf("run(%q) = %d, stdout %q, stderr %q; want %d and %q", tc.args, code, stdout.String(), stderr.String(), tc.code, tc.want)
		}
	}
}

func TestCancelUsageAndMissingJobs(t *testing.T) {
	root := t.TempDir()
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"cancel", "-h"}, 0, "Usage: dirspool cancel"},
		{[]string{"cancel", root}, 2, "Usage: dirspool cancel"},
		{[]string{"cancel", root, "missing"}, 1, "not found in processing/"},
		{[]string{"cancel", root, "../escape"}, 1, "invalid job ID"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.want) {
			t.Errorf("run(%q) = %d, stdout %q, stderr %q; want %d and %q", tc.args, code, stdout.String(), stderr.String(), tc.code, tc.want)
		}
	}
}

func TestRetryUsageAndMissingJobs(t *testing.T) {
	root := t.TempDir()
	for _, tc := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"retry", "--help"}, 0, "Usage: dirspool retry"},
		{[]string{"retry", root}, 2, "Usage: dirspool retry"},
		{[]string{"retry", root, "job", "task"}, 2, "Usage: dirspool retry"},
		{[]string{"retry", root, "missing"}, 1, "no completed entry in outbox/"},
		{[]string{"retry", root, "../escape"}, 1, "invalid job ID"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.want) {
			t.Errorf("run(%q) = %d, stdout %q, stderr %q; want %d and %q", tc.args, code, stdout.String(), stderr.String(), tc.code, tc.want)
		}
	}
}

func TestUnexpectedArguments(t *testing.T) {
	for _, args := range [][]string{{"--unknown"}, {"--help", "extra"}} {
		var stdout, stderr bytes.Buffer
		if code := run(args, &stdout, &stderr); code != 2 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "unexpected arguments") {
			t.Errorf("run(%q) = %d, stdout %q, stderr %q; want usage error on stderr", args, code, stdout.String(), stderr.String())
		}
	}
}
