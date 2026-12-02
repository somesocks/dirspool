package backend

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dirspool/internal/resources"

	"golang.org/x/sys/unix"
)

func TestCurrentCgroup(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{"1:net_cls:/\n0::/user.slice/example.scope\n", "/sys/fs/cgroup/user.slice/example.scope"},
		{"0::/\n", "/sys/fs/cgroup"},
		{"5:memory:/worker\n0::relative\n", ""},
	} {
		got, err := currentCgroup(tc.input)
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("currentCgroup(%q) = %q, %v; want %q", tc.input, got, err, tc.want)
		}
	}
}

func TestCgroupLimits(t *testing.T) {
	for _, tc := range []struct {
		req         resources.Request
		cpu, memory string
	}{
		{resources.Request{CPU: 2, Memory: 4097}, "200000 100000", "8192"},
		{resources.Request{CPU: 1, Memory: 4096}, "100000 100000", "4096"},
		{resources.Request{CPU: 0, Memory: 4096}, "", ""},
		{resources.Request{CPU: math.MaxInt, Memory: 4096}, "", ""},
		{resources.Request{CPU: 1, Memory: math.MaxUint64}, "", ""},
	} {
		cpu, memory, err := cgroupLimits(tc.req, 4096)
		if cpu != tc.cpu || memory != tc.memory || (err != nil) != (tc.cpu == "") {
			t.Errorf("cgroupLimits(%v) = %q, %q, %v; want %q, %q", tc.req, cpu, memory, err, tc.cpu, tc.memory)
		}
	}
}

func requireOpenat2(t *testing.T) {
	t.Helper()
	fd, err := unix.Openat2(unix.AT_FDCWD, ".", &unix.OpenHow{Flags: unix.O_PATH | unix.O_CLOEXEC})
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EPERM) {
		t.Skipf("openat2 unavailable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	unix.Close(fd)
}

func TestWaitCgroupEmpty(t *testing.T) {
	requireOpenat2(t)
	for _, tc := range []struct {
		events string
		empty  bool
	}{
		{"populated 0\nfrozen 0\n", true},
		{"populated 1\nfrozen 0\n", false},
		{"populated unknown\n", false},
		{"frozen 0\n", false},
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte(tc.events), 0600); err != nil {
			t.Fatal(err)
		}
		root, err := os.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		err = waitCgroupEmpty(root, time.Now())
		root.Close()
		if (err == nil) != tc.empty {
			t.Errorf("waitCgroupEmpty with %q returned %v, want empty=%t", tc.events, err, tc.empty)
		}
	}
}

func TestOpenCgroupEntryRefusesMount(t *testing.T) {
	requireOpenat2(t)
	// Use an existing Linux mount to exercise the kernel guard without
	// mounting anything or attempting to remove directories from /proc.
	root, err := os.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	entry, err := openCgroupEntry(root, "proc", unix.O_RDONLY|unix.O_DIRECTORY)
	if entry != nil {
		entry.Close()
	}
	if !errors.Is(err, unix.EXDEV) {
		t.Fatalf("open /proc from / = %v; want a mount boundary error", err)
	}
}

func TestRemoveChildCgroups(t *testing.T) {
	requireOpenat2(t)
	dir := t.TempDir()
	child := filepath.Join(dir, "child")
	if err := os.MkdirAll(filepath.Join(child, "grandchild"), 0700); err != nil {
		t.Fatal(err)
	}
	// On a regular filesystem, this file prevents rmdir. The cleanup must
	// report the failure rather than try to unlink a control file.
	control := filepath.Join(child, "cgroup.events")
	if err := os.WriteFile(control, []byte("populated 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	root, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := removeChildCgroups(root, time.Now().Add(cleanupTimeout)); err == nil {
		t.Fatal("expected removal of the nonempty child to fail")
	}
	if _, err := os.Stat(control); err != nil {
		t.Fatalf("control file should be left alone: %v", err)
	}
	if _, err := os.Stat(filepath.Join(child, "grandchild")); !os.IsNotExist(err) {
		t.Fatalf("grandchild should be removed before its parent: %v", err)
	}
}
