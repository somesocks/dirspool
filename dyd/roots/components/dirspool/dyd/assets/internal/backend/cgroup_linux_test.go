package backend

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dirspool/internal/resources"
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

func TestWaitCgroupEmpty(t *testing.T) {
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
		root, err := os.OpenRoot(dir)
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
