package spool

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dirspool/internal/backend"
)

type recoverableCgroupStub struct {
	cgroupRunnerStub
	recover func(backend.Identity, backend.CgroupBinding) (backend.Outcome, error)
	remove  func(backend.CgroupBinding) error
}

func (r recoverableCgroupStub) Recover(_ context.Context, id backend.Identity, c backend.CgroupBinding) (backend.Outcome, error) {
	return r.recover(id, c)
}

func (r recoverableCgroupStub) RemoveEmpty(_ backend.Identity, c backend.CgroupBinding) error {
	return r.remove(c)
}

func TestCgroupRecoveryRecords(t *testing.T) {
	for _, tc := range []struct {
		name          string
		binding       bool
		badBinding    bool
		cleanupErr    error
		wantRecovered bool
		wantBlocked   bool
	}{
		{name: "before binding"},
		{name: "after binding", binding: true, wantRecovered: true},
		{name: "corrupt binding", binding: true, badBinding: true, wantBlocked: true},
		{name: "unverified cleanup", binding: true, cleanupErr: errors.New("cleanup unconfirmed"), wantRecovered: true, wantBlocked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, p := submission(t)
			crashed := errors.New("worker crashed")
			runner := recoverableCgroupStub{cgroupRunnerStub: cgroupRunnerStub{parent: t.TempDir()}}
			runner.runnerFunc = func(_ context.Context, req backend.Request) (backend.Outcome, error) {
				if tc.binding {
					if err := req.BindCgroup(backend.CgroupBinding{ExecutionID: req.ExecutionID, BootID: "boot", Handle: []byte{1}}); err != nil {
						return backend.Outcome{}, err
					}
				}
				return backend.Outcome{}, crashed
			}
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); !errors.Is(err, crashed) {
				t.Fatalf("initial drain error = %v, want %v", err, crashed)
			}
			if tc.badBinding {
				if err := os.WriteFile(filepath.Join(p.attempt, cgroupBindingFile), []byte(`{"execution_id":"wrong"}`), 0600); err != nil {
					t.Fatal(err)
				}
			}
			resultPath := filepath.Join(p.attempt, "result.json")
			assertAbsent(t, resultPath)
			recovered, removed := false, false
			runner.runnerFunc = neverRun(t)
			runner.recover = func(id backend.Identity, binding backend.CgroupBinding) (backend.Outcome, error) {
				recovered = true
				if id != runner.Identity(binding.ExecutionID) {
					t.Errorf("unexpected binding or attempt identity: %+v, %+v", binding, id)
				}
				assertAbsent(t, resultPath)
				return backend.Outcome{Reason: "interrupted"}, tc.cleanupErr
			}
			runner.remove = func(binding backend.CgroupBinding) error {
				removed = true
				var saved result
				readRecord(t, resultPath, &saved)
				if saved.ExecutionID != binding.ExecutionID || saved.Reason != "interrupted" {
					t.Errorf("removed cgroup before recording its interruption: %+v", saved)
				}
				return nil
			}
			err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner)
			if recovered != tc.wantRecovered || removed != (tc.wantRecovered && !tc.wantBlocked) {
				t.Errorf("recovery called = %t; removal called = %t", recovered, removed)
			}
			if tc.wantBlocked {
				if err == nil || !strings.Contains(err.Error(), "cleanup cannot be verified") {
					t.Fatalf("restart error = %v, want blocked attempt", err)
				}
				assertAbsent(t, resultPath)
				assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var saved result
			readRecord(t, filepath.Join(archivedTask(p).attempt, "result.json"), &saved)
			if saved.Reason != "interrupted" || saved.State != "failed" || saved.ExitCode != nil || saved.Signal != "" {
				t.Fatalf("unexpected recovered result: %+v", saved)
			}
			assertCompletion(t, root, p.id, "failed")
		})
	}
}

func TestStartupRequiresDurableResultBeforeRemovingCgroup(t *testing.T) {
	root, p := submission(t)
	removals := 0
	runner := recoverableCgroupStub{
		cgroupRunnerStub: cgroupRunnerStub{parent: t.TempDir(), runnerFunc: neverRun(t)},
		remove: func(backend.CgroupBinding) error {
			removals++
			return nil
		},
	}
	w := worker{layout: testLayout(t, root), diagnostics: io.Discard, limits: serialLimits, runner: runner}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	j, err := w.discoverJob(t.Context(), p.project)
	if err != nil {
		t.Fatal(err)
	}
	err, a := w.prepareAttempt(t.Context(), j.pending[0])
	if err != nil {
		t.Fatal(err)
	}
	binding := backend.CgroupBinding{ExecutionID: a.ExecutionID, BootID: "boot", Handle: []byte{1}}
	if err := writeJSON(filepath.Join(a.attempt, cgroupBindingFile), binding); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(a.attempt, 0755) })
	// Simulate failure after the rename: files within the directory are
	// still readable, but the worker cannot open the directory to sync it.
	path := filepath.Join(a.attempt, "result.json")
	saved := result{intent: a.intent, Outcome: backend.Outcome{Reason: "interrupted"}, State: "failed", FinishedAt: now(), Variant: a.spec.Variant}
	err = commitJSON(path, saved, func(temp, dest string) error {
		if err := os.Rename(temp, dest); err != nil {
			return err
		}
		return os.Chmod(a.attempt, 0111)
	})
	if err == nil {
		t.Skip("filesystem permits opening an execute-only directory")
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("result commit error = %v; want permission denied syncing attempt directory", err)
	}
	readRecord(t, path, &saved)

	err = runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner)
	if !errors.Is(err, os.ErrPermission) || removals != 0 {
		t.Fatalf("restart error = %v, removals = %d; want sync failure and no removal", err, removals)
	}
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
	if err := os.Chmod(p.attempt, 0755); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); err != nil {
		t.Fatal(err)
	}
	if removals != 1 {
		t.Fatalf("removals = %d; want one after the result is durable", removals)
	}
	assertCompletion(t, root, p.id, "failed")
}

func TestStartupRecoveryContinuesAfterInvalidTaskHistory(t *testing.T) {
	root, p := submission(t)
	def := []byte("command: [echo]\nmatrix: {dimensions: {ITEM: [early, later]}}\n")
	if err := os.WriteFile(filepath.Join(root, "inbox", "example", "job.yaml"), def, 0644); err != nil {
		t.Fatal(err)
	}
	var recovered []string
	runner := recoverableCgroupStub{
		cgroupRunnerStub: cgroupRunnerStub{parent: t.TempDir(), runnerFunc: neverRun(t)},
		recover: func(_ backend.Identity, c backend.CgroupBinding) (backend.Outcome, error) {
			recovered = append(recovered, c.ExecutionID)
			return backend.Outcome{Reason: "interrupted"}, nil
		},
		remove: func(backend.CgroupBinding) error { return nil },
	}
	w := worker{layout: testLayout(t, root), diagnostics: io.Discard, limits: serialLimits, runner: runner}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	j, err := w.discoverJob(t.Context(), p.project)
	if err != nil {
		t.Fatal(err)
	}
	if len(j.pending) != 2 {
		t.Fatalf("expected two pending tasks, got %d", len(j.pending))
	}
	var attempts []prepared
	for _, task := range j.pending {
		err, a := w.prepareAttempt(t.Context(), task)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(filepath.Join(a.attempt, cgroupBindingFile), backend.CgroupBinding{ExecutionID: a.ExecutionID, BootID: "boot", Handle: []byte{1}}); err != nil {
			t.Fatal(err)
		}
		attempts = append(attempts, a)
	}
	first, later := attempts[0], attempts[1]
	if err := os.WriteFile(filepath.Join(first.attempt, "intent.json"), []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := w.recoverWorkloads(t.Context()); err == nil || !strings.Contains(err.Error(), first.spec.ID) {
		t.Fatalf("startup recovery error = %v; want an error for %s", err, first.spec.ID)
	}
	if len(recovered) != 1 || recovered[0] != later.ExecutionID {
		t.Fatalf("recovered executions = %v; want only %s", recovered, later.ExecutionID)
	}
	assertAbsent(t, filepath.Join(first.attempt, "result.json"))
	var saved result
	readRecord(t, filepath.Join(later.attempt, "result.json"), &saved)
	if saved.Reason != "interrupted" {
		t.Fatalf("later attempt result = %+v; want interrupted", saved)
	}
	var live jobStatus
	readRecord(t, filepath.Join(p.meta, "status.json"), &live)
	if live.State != "in_progress" || live.Tasks["blocked"] != 1 || live.Tasks["failed"] != 1 {
		t.Fatalf("live job status = %+v; want one blocked and one failed task", live)
	}
}
