package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

func (b *cgroupV2) captureBinding(dir *os.File, id string) (CgroupBinding, error) {
	handle, _, err := unix.NameToHandleAt(int(dir.Fd()), "", unix.AT_EMPTY_PATH)
	if err != nil {
		return CgroupBinding{}, fmt.Errorf("get kernel handle for cgroup %q: %w", dir.Name(), err)
	}
	if handle.Size() == 0 {
		return CgroupBinding{}, errors.New("kernel returned an empty cgroup handle")
	}
	return CgroupBinding{ExecutionID: id, BootID: b.bootID, HandleType: handle.Type(), Handle: handle.Bytes()}, nil
}

// Only open the recorded child of this worker's configured cgroup parent.
// Compare the kernel handle on the same descriptor that will be used to
// signal or inspect the workload; reopening by path after comparison is unsafe.
func (b *cgroupV2) openVerifiedCgroup(id Identity, binding CgroupBinding) (*os.File, error) {
	if binding.ExecutionID == "" || id.Validate(binding.ExecutionID) != nil || id != b.Identity(binding.ExecutionID) {
		return nil, errors.New("recorded cgroup does not match the configured cgroup parent or execution ID")
	}
	if binding.BootID == "" || binding.BootID != b.bootID {
		return nil, errors.New("recorded cgroup belongs to a different Linux boot")
	}
	dir, err := openCgroupEntry(b.parent, filepath.Base(id.Cgroup), unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return nil, err
	}
	current, err := b.captureBinding(dir, binding.ExecutionID)
	if err == nil && (current.HandleType != binding.HandleType || !bytes.Equal(current.Handle, binding.Handle)) {
		err = fmt.Errorf("cgroup identity does not match the recorded handle at %q", id.Cgroup)
	}
	if err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	return dir, nil
}

func (b *cgroupV2) Recover(ctx context.Context, id Identity, binding CgroupBinding) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	dir, err := b.openVerifiedCgroup(id, binding)
	if err != nil {
		return Outcome{}, err
	}
	defer dir.Close()
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	if err := writeControl(dir, "cgroup.kill", "1"); err != nil {
		return Outcome{}, err
	}
	out := Outcome{Reason: "interrupted", Diagnostic: "recovered after worker exit; original exit status unknown"}
	if err := confirmAndPruneCgroup(dir, &out, time.Now().Add(cleanupTimeout)); err != nil {
		return Outcome{}, err
	}
	return out, nil
}

func (b *cgroupV2) RemoveEmpty(id Identity, binding CgroupBinding) error {
	dir, err := b.openVerifiedCgroup(id, binding)
	if errors.Is(err, os.ErrNotExist) {
		return nil // No directory to remove. Not evidence of workload cleanup.
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := waitCgroupEmpty(dir, time.Now()); err != nil {
		return err
	}
	return removeCgroup(b.parent, filepath.Base(id.Cgroup))
}
