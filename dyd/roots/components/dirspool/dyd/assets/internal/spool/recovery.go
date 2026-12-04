package spool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"dirspool/internal/backend"
)

// Recover under the spool lock before intake or admission. A blocker stops
// scheduling, not the recovery of other workloads with verifiable records.
func (w worker) recoverWorkloads(ctx context.Context) error {
	entries, err := os.ReadDir(w.processing)
	if err != nil {
		return err
	}
	var issues []error
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(issues, err)...)
		}
		if !isProcessingJob(entry) {
			continue
		}
		id := entry.Name()
		p := newProject(w.processing, id)
		published, err := w.legacyCompletion(p)
		if err == nil && !published {
			err = w.recoverProject(ctx, p)
		}
		if err != nil {
			issues = append(issues, fmt.Errorf("job %s: %w", id, err))
		}
	}
	return errors.Join(append(issues, ctx.Err())...)
}

func (w worker) recoverProject(ctx context.Context, p *project) error {
	// If processing was populated just before registration was interrupted,
	// there is no attempt history yet. Leave registration to the scheduler.
	for _, dir := range []string{p.meta, p.tasks} {
		if exists, err := existingDir(dir); err != nil || !exists {
			return err
		}
	}
	if err := p.readManifest(); err != nil {
		return fmt.Errorf("load manifest for recovery: %w", err)
	}
	progress := jobProgress{project: p, counts: make(map[string]int)}
	var issues []error
	changed := false
	for _, spec := range p.definition.Tasks {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(issues, err)...)
		}
		t := p.taskFor(spec)
		next, unfinished, err := t.inspectAttempts(ctx, w.recoverSettledAttempt)
		if unfinished != nil {
			changed = true
			if unfinished.CgroupProtocol == cgroupProtocolV1 {
				next, err = w.recoverCgroupAttempt(ctx, t, *unfinished)
			}
		}
		if next.State == "blocked" {
			err = errors.Join(errors.New(next.Message), t.updateStatus(next))
		}
		if err != nil {
			changed = true
			issues = append(issues, fmt.Errorf("task %s: %w", spec.ID, err))
			next = status{State: "blocked", Message: err.Error()}
		}
		progress.observe(next)
	}
	if changed {
		// Update the live projection even when another job prevents
		// scheduling. Only an outbox entry may claim completion.
		next := progress.snapshot()
		if next.State == "completed" {
			next.State, next.Outcome = "in_progress", ""
		}
		if err := writeJSON(filepath.Join(p.meta, "status.json"), next); err != nil {
			issues = append(issues, err)
		}
	}
	return errors.Join(issues...)
}

func readCgroupBinding(t taskInstance, started intent) (*backend.CgroupBinding, error) {
	path := filepath.Join(t.attempt, cgroupBindingFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	var binding backend.CgroupBinding
	if err := readJSON(path, &binding); err != nil {
		return nil, err
	}
	if binding.ExecutionID != started.ExecutionID || binding.BootID == "" || len(binding.Handle) == 0 {
		return nil, errors.New("invalid cgroup binding for the recorded execution ID")
	}
	return &binding, nil
}

func (w worker) recoverCgroupAttempt(ctx context.Context, t taskInstance, started intent) (status, error) {
	blocked := func(err error) (status, error) {
		return status{State: "blocked", Message: fmt.Sprintf("cgroupv2 cleanup cannot be verified after restart (%s): %v", started.Cgroup, err)}, nil
	}
	binding, err := readCgroupBinding(t, started)
	if err != nil {
		return blocked(err)
	}
	out := backend.Outcome{Reason: "interrupted", Diagnostic: "worker exited before recording a cgroup binding; command did not launch"}
	if binding != nil {
		recoverer, ok := w.runner.(backend.CgroupRecovery)
		if !ok {
			return blocked(errors.New("restart with the cgroupv2 backend and the original cgroup parent"))
		}
		out, err = recoverer.Recover(ctx, started.Identity, *binding)
		if ctx.Err() != nil {
			return status{}, ctx.Err()
		}
		if err != nil {
			return blocked(err)
		}
	}
	// Use the normal result and retry path; never infer a command's exit
	// status from a cgroup being empty.
	err, saved := persistResult(ctx, finished{taskInstance: t, result: result{
		intent: started, Outcome: out, State: attemptState(out), FinishedAt: now(), Variant: t.spec.Variant,
	}, binding: binding})
	if err != nil {
		return status{}, err
	}
	w.removeSettledCgroup(t, saved)
	return saved.status, nil
}

func (w worker) recoverSettledAttempt(t taskInstance, started intent) error {
	// The previous worker may have renamed the result but stopped before
	// syncing the directory. Make the rename durable before using the result.
	if err := syncDir(t.attempt); err != nil {
		return fmt.Errorf("sync attempt result directory: %w", err)
	}

	// A crash after saving a result may leave an empty cgroup. Never signal
	// a workload or change the result when removing that directory.
	if _, ok := w.runner.(backend.CgroupRecovery); !ok || started.CgroupProtocol != cgroupProtocolV1 {
		return nil
	}
	binding, err := readCgroupBinding(t, started)
	if err != nil {
		w.warnCgroup(t, started, err)
	} else {
		w.removeSettledCgroup(t, settled{intent: started, binding: binding})
	}
	return nil
}
