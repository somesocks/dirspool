package spool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dirspool/internal/backend"
	"dirspool/internal/job"
	"dirspool/internal/resources"
)

var serialLimits = resources.Limits{Tasks: 1, Request: resources.DefaultRequest()}

func testClaimTime() time.Time { return time.Date(2026, 1, 20, 12, 24, 59, 0, time.UTC) }

type runnerFunc func(context.Context, backend.Request) (backend.Outcome, error)

func (runnerFunc) Identity(id string) backend.Identity { return (backend.POSIX{}).Identity(id) }

func (f runnerFunc) Run(ctx context.Context, req backend.Request) (backend.Outcome, error) {
	return f(ctx, req)
}

func runUntilEmpty(ctx context.Context, root string, diagnostics io.Writer, limits resources.Limits, runner backend.Runner) error {
	return runWithRunner(ctx, root, diagnostics, limits, true, runner)
}

func runWithRunner(ctx context.Context, path string, diagnostics io.Writer, limits resources.Limits, untilEmpty bool, runner backend.Runner) error {
	root, lock, err := lockSpool(path)
	if err != nil {
		return err
	}
	defer lock.Close()
	layout, err := openLayout(root)
	if err != nil {
		return err
	}
	w := worker{layout: layout, diagnostics: diagnostics, limits: limits, runner: runner, claimClock: testClaimTime}
	if err := w.recoverStartup(ctx); err != nil {
		return err
	}
	return w.schedule(ctx, untilEmpty)
}

func (w worker) registerOne(name string) error {
	w.claimClock = testClaimTime
	return w.registerSubmission(context.Background(), name)
}

func TestCommitAfterCleanup(t *testing.T) {
	root, p := submission(t)
	runner := runnerFunc(func(_ context.Context, _ backend.Request) (backend.Outcome, error) {
		var started intent
		if err := readJSON(filepath.Join(p.attempt, "intent.json"), &started); err != nil {
			return backend.Outcome{}, err
		}
		if started.ExecutionID == "" {
			return backend.Outcome{}, errors.New("intent has no execution identity")
		}
		for _, path := range []string{filepath.Join(p.attempt, "result.json"), filepath.Dir(outboxStatus(root, p.id))} {
			if exists, err := entryExists(path); exists || err != nil {
				return backend.Outcome{}, errors.Join(fmt.Errorf("unexpected %s before cleanup", path), err)
			}
		}
		code := 0
		return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
	})
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); err != nil {
		t.Fatal(err)
	}
	var finished result
	archived := archivedTask(p)
	readRecord(t, filepath.Join(archived.attempt, "result.json"), &finished)
	if finished.State != "succeeded" || finished.ExitCode == nil || *finished.ExitCode != 0 {
		t.Fatalf("unexpected result: %+v", finished)
	}
	assertAbsent(t, p.dir)
	assertAbsent(t, filepath.Join(archived.meta, "status.json"))
	committed := assertCompletion(t, root, p.id, "succeeded")
	if info, err := os.Lstat(archived.dir); err != nil || !info.IsDir() {
		t.Fatalf("outbox project is not a real directory: %v, %v", info, err)
	}
	before, err := os.Stat(outboxStatus(root, p.id))
	if err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(outboxStatus(root, p.id))
	if err != nil || !os.SameFile(before, after) || committed.Tasks["succeeded"] != 1 {
		t.Fatalf("unexpected outbox change/contents: %v, %v, %+v", after, err, committed)
	}
}

func TestJobLimitsAreResolvedOnce(t *testing.T) {
	root, p := submission(t)
	incoming := filepath.Join(root, "inbox", "example")
	def := "command: [echo]\nlimits: {concurrency: 1, cpu: 2, memory: 2GiB}\nmatrix: {dimensions: {X: ['1', '2']}}\n"
	if err := os.WriteFile(filepath.Join(incoming, "job.yaml"), []byte(def), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Dir(p.dir), 0755); err != nil {
		t.Fatal(err)
	}
	if err := renameNoReplace(incoming, p.dir); err != nil {
		t.Fatal(err)
	}
	w := worker{limits: resources.Limits{Tasks: 4, Request: resources.Request{CPU: 4, Memory: 4 * resources.GiB}}, diagnostics: io.Discard}
	if err := p.loadManifest(); err != nil {
		t.Fatal(err)
	}
	var saved manifest
	readRecord(t, filepath.Join(p.meta, "manifest.json"), &saved)
	if want := (resources.JobLimits{Concurrency: 1, CPU: 2, Memory: 2 * resources.GiB}); saved.Limits != want {
		t.Fatalf("saved limits = %+v; want %+v", saved.Limits, want)
	}
	if err := os.WriteFile(filepath.Join(p.dir, "job.yaml"), []byte("command: [echo]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	reloaded, err := w.discoverJob(t.Context(), newProject(filepath.Dir(p.dir), p.id))
	if err != nil || reloaded == nil {
		t.Fatalf("recover queued matrix = %v, %v", reloaded, err)
	}
	want := resources.Limits{Tasks: 1, Request: resources.Request{CPU: 2, Memory: 2 * resources.GiB}}
	if reloaded.capacity.free != want || len(reloaded.pending) != 2 {
		t.Fatalf("recovered capacity = %+v, pending = %d; want %+v and two tasks", reloaded.capacity.free, len(reloaded.pending), want)
	}
}

func TestUnconfirmedCleanupBlocksRestart(t *testing.T) {
	root, p := submission(t)
	if err := os.WriteFile(filepath.Join(root, "inbox", "example", "job.yaml"), []byte("command: [echo]\nretries: 3\n"), 0644); err != nil {
		t.Fatal(err)
	}
	uncertain := errors.New("cleanup unconfirmed")
	first := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		return backend.Outcome{}, uncertain
	})
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, first); !errors.Is(err, uncertain) {
		t.Fatalf("initial drain error = %v; want %v", err, uncertain)
	}
	assertAbsent(t, filepath.Join(p.attempt, "result.json"))
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err == nil || !strings.Contains(err.Error(), "cleanup cannot be verified") {
		t.Fatalf("restarted drain error = %v; want blocked attempt", err)
	}
	var got status
	readRecord(t, filepath.Join(p.task, "status.json"), &got)
	if got.State != "blocked" {
		t.Fatalf("task status = %+v; want blocked", got)
	}
	assertAbsent(t, filepath.Join(p.attempt, "result.json"))
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
}

type cgroupRunnerStub struct {
	runnerFunc
	parent string
}

func (r cgroupRunnerStub) Identity(id string) backend.Identity {
	return backend.Identity{Backend: backend.CgroupV2Name, Cgroup: filepath.Join(r.parent, "dirspool-"+id)}
}

func TestCgroupIntentBlocksRestartWithoutResult(t *testing.T) {
	root, p := submission(t)
	uncertain := errors.New("cgroup cleanup unconfirmed")
	runner := cgroupRunnerStub{parent: t.TempDir()}
	runner.runnerFunc = func(_ context.Context, req backend.Request) (backend.Outcome, error) {
		var started intent
		if err := readJSON(filepath.Join(p.attempt, "intent.json"), &started); err != nil {
			return backend.Outcome{}, err
		}
		if started.ExecutionID != req.ExecutionID || started.Identity != runner.Identity(req.ExecutionID) || req.Resources != serialLimits.Request {
			t.Errorf("unexpected intent %+v or resources %v", started, req.Resources)
		}
		return backend.Outcome{}, uncertain
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); !errors.Is(err, uncertain) {
		t.Fatalf("initial drain error = %v; want %v", err, uncertain)
	}
	// The next worker uses POSIX, but recovery must report the original
	// backend and not treat an unverified cgroup path as proof of cleanup.
	err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t))
	if err == nil || !strings.Contains(err.Error(), "cgroupv2 (") || !strings.Contains(err.Error(), runner.parent) {
		t.Fatalf("restarted drain error = %v; want blocked cgroup attempt", err)
	}
	assertAbsent(t, filepath.Join(p.attempt, "result.json"))
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
}

func TestJobCollisionLeavesInboxIntact(t *testing.T) {
	root, p := submission(t)
	w := worker{layout: testLayout(t, root)}
	if err := os.WriteFile(p.dir, []byte("occupied"), 0644); err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	if err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, neverRun(t)); err == nil || !strings.Contains(diagnostics.String(), "job ID collision") {
		t.Fatalf("drain error = %v, diagnostics = %q; want collision", err, diagnostics.String())
	}
	if _, err := os.Stat(filepath.Join(w.inbox, "example", "job.yaml")); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(p.dir); err != nil || string(data) != "occupied" {
		t.Fatalf("existing entry was changed: %q, %v", data, err)
	}
}

func TestRegistrationReconsidersInboxIssues(t *testing.T) {
	root, p := submission(t)
	var diagnostics strings.Builder
	w := worker{layout: testLayout(t, root), diagnostics: &diagnostics, limits: serialLimits, claimClock: testClaimTime}
	if err := os.Mkdir(p.dir, 0755); err != nil {
		t.Fatal(err)
	}
	var issues map[string]error
	for range 2 {
		var err error
		issues, err = w.register(t.Context(), issues)
		if err != nil || issues["example"] == nil {
			t.Fatalf("registration = %v, %v; want a collision", issues, err)
		}
	}
	if strings.Count(diagnostics.String(), "job ID collision") != 1 {
		t.Fatalf("persistent problem was not reported exactly once: %q", diagnostics.String())
	}
	if err := os.Remove(p.dir); err != nil {
		t.Fatal(err)
	}
	if issues, err := w.register(t.Context(), issues); err != nil || len(issues) != 0 {
		t.Fatalf("registration after conflict cleared = %v, %v", issues, err)
	}
	assertAbsent(t, filepath.Join(w.inbox, "example"))
	var registered manifest
	readRecord(t, filepath.Join(p.meta, "manifest.json"), &registered)
	if registered.JobID != p.id {
		t.Fatalf("manifest job ID = %q; want %q", registered.JobID, p.id)
	}
}

func TestContinuousStopsOnUnconfirmedCleanup(t *testing.T) {
	root, p := submission(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	uncertain := errors.New("cleanup not verified")
	runner := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		return backend.Outcome{}, uncertain
	})
	if err := runWithRunner(ctx, root, io.Discard, serialLimits, false, runner); !errors.Is(err, uncertain) {
		t.Fatalf("continuous worker = %v; want cleanup error", err)
	}
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
}

func TestRejectSubmittedMetadata(t *testing.T) {
	root, p := submission(t)
	source := filepath.Join(root, "inbox", "example")
	if err := os.Mkdir(filepath.Join(source, metadataDir), 0755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(metadataDir, "status.json")
	if err := os.WriteFile(filepath.Join(source, marker), []byte("submitted metadata"), 0644); err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	if err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, source)
	assertAbsent(t, p.dir)
	assertAbsent(t, filepath.Join(root, metadataDir, "rejected"))
	got := assertCompletion(t, root, p.id, "rejected")
	if !strings.Contains(got.Message, "remove it before resubmitting") || !strings.Contains(diagnostics.String(), deliveryPath(p.id)) {
		t.Fatalf("rejection lacks actionable reason and location: %+v, %q", got, diagnostics.String())
	}
	original, err := os.ReadFile(filepath.Join(filepath.Dir(outboxStatus(root, p.id)), "project", marker))
	if err != nil || string(original) != "submitted metadata" {
		t.Fatalf("original metadata = %q, %v", original, err)
	}
}

func TestSpoolLockRejectsSecondWorker(t *testing.T) {
	root, _ := submission(t)
	meta := filepath.Join(root, metadataDir)
	if err := ensureDir(meta); err != nil {
		t.Fatal(err)
	}
	lock, err := lockWorker(meta)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	// If backend initialization runs first, the invalid parent masks the lock error.
	config := backend.Config{Name: backend.CgroupV2Name, CgroupParent: filepath.Join(root, "missing-cgroup")}
	if err := Run(t.Context(), root, io.Discard, serialLimits, true, config); err == nil || !strings.Contains(err.Error(), "holds the spool lock") {
		t.Fatalf("second worker = %v; want lock error before backend initialization", err)
	}
}

func submission(t *testing.T) (string, taskInstance) {
	t.Helper()
	root := t.TempDir()
	incoming := filepath.Join(root, "inbox", "example")
	if err := os.MkdirAll(incoming, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(incoming, "job.yaml"), []byte("command: [echo, hello]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	p := newProject(filepath.Join(root, "processing"), jobIDAtClaim("example", testClaimTime()))
	return root, p.taskFor(taskSpec{ID: job.SingleTaskID})
}

func archivedTask(p taskInstance) taskInstance {
	if filepath.Base(p.dir) == "project" {
		return p
	}
	root := filepath.Dir(filepath.Dir(p.dir))
	archived := newProject(filepath.Join(root, "outbox", p.id), "project")
	archived.id = p.id
	return archived.taskFor(p.spec).attemptNumber(p.number, p.retryAt)
}

func outboxStatus(root, id string) string { return filepath.Join(root, "outbox", id, "status.json") }

func assertCompletion(t *testing.T, root, id, outcome string) jobStatus {
	t.Helper()
	var got jobStatus
	readRecord(t, outboxStatus(root, id), &got)
	if got.JobID != id || got.State != "completed" || got.Outcome != outcome {
		t.Fatalf("outbox status = %+v; want %s completed with outcome %s", got, id, outcome)
	}
	return got
}

func neverRun(t *testing.T) runnerFunc {
	t.Helper()
	return func(context.Context, backend.Request) (backend.Outcome, error) {
		t.Error("worker unexpectedly launched a workload")
		return backend.Outcome{}, errors.New("unexpected workload launch")
	}
}

func readRecord(t *testing.T, path string, out any) {
	t.Helper()
	if err := readJSON(path, out); err != nil {
		t.Fatal(err)
	}
}

func assertAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s should be absent, stat error = %v", path, err)
	}
}
