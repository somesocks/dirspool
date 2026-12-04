package spool

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"dirspool/internal/backend"
	"dirspool/internal/resources"
)

func TestReservationsRespectEachBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits resources.Limits
	}{
		{"slots", resources.Limits{Tasks: 1, Request: resources.Request{CPU: 4, Memory: 8}}},
		{"CPU", resources.Limits{Tasks: 2, Request: resources.Request{CPU: 1, Memory: 8}}},
		{"memory", resources.Limits{Tasks: 2, Request: resources.Request{CPU: 4, Memory: 2}}},
	} {
		for _, scope := range []string{"worker", "job"} {
			t.Run(scope+"/"+tc.name, func(t *testing.T) {
				roomy := resources.Limits{Tasks: 5, Request: resources.Request{CPU: 5, Memory: 10}}
				worker, job := reservations{free: roomy}, reservations{free: roomy}
				if scope == "worker" {
					worker.free = tc.limits
				} else {
					job.free = tc.limits
				}
				initialWorker, initialJob := worker.free, job.free
				request := resources.Request{CPU: 1, Memory: 2}
				if !reserve(&worker, &job, request) {
					t.Fatal("first task did not fit")
				}
				afterWorker, afterJob := worker.free, job.free
				if reserve(&worker, &job, request) || worker.free != afterWorker || job.free != afterJob {
					t.Fatal("failed reservation exceeded a budget or changed one of the ledgers")
				}
				worker.release(request)
				job.release(request)
				if worker.free != initialWorker || job.free != initialJob || !reserve(&worker, &job, request) {
					t.Fatal("release did not restore capacity")
				}
			})
		}
	}
}

func TestMatrixAdmitsMultipleTasksWithinWorkerSlots(t *testing.T) {
	root, p := submission(t)
	def := "command: [echo]\nmatrix: {dimensions: {X: ['3', '1', '2']}}\n"
	if err := os.WriteFile(filepath.Join(root, "inbox", "example", "job.yaml"), []byte(def), 0644); err != nil {
		t.Fatal(err)
	}
	started := make(chan string, 3)
	release := make(chan struct{})
	runner := runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
		started <- filepath.Base(filepath.Dir(req.WorkDir))
		select {
		case <-release:
			code := 0
			return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
		case <-ctx.Done():
			return backend.Outcome{Reason: "interrupted"}, nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	drained := make(chan struct{})
	var drainErr error
	go func() {
		defer close(drained)
		limits := resources.Limits{Tasks: 2, Request: resources.Request{CPU: 3, Memory: 3 * resources.GiB}}
		drainErr = runUntilEmpty(ctx, root, io.Discard, limits, runner)
	}()
	defer func() { cancel(); <-drained }()

	var first []string
	for len(first) < 2 {
		select {
		case id := <-started:
			first = append(first, id)
		case <-ctx.Done():
			t.Fatal("worker did not launch two independent tasks of the matrix")
		}
	}
	slices.Sort(first) // Admission is deterministic; process start order is not.
	if !slices.Equal(first, []string{"X=1", "X=2"}) {
		t.Fatalf("first admissions = %v; want X=1 and X=2", first)
	}
	assertAbsent(t, filepath.Join(p.tasks, "X=3", "attempts", "0001", "intent.json"))
	close(release)
	<-drained
	if drainErr != nil {
		t.Fatal(drainErr)
	}
	select {
	case id := <-started:
		if id != "X=3" {
			t.Fatalf("final admitted task = %s; want X=3", id)
		}
	default:
		t.Fatal("worker didn't admit the final task after releasing reservations")
	}
	got := assertCompletion(t, root, p.id, "succeeded")
	if got.Tasks["succeeded"] != 3 {
		t.Fatalf("matrix status = %+v; want three succeeded tasks", got)
	}
}

func TestAlreadyRegisteredJobWaitsForSuitableLimits(t *testing.T) {
	root, p := submission(t)
	if err := os.Mkdir(filepath.Dir(p.dir), 0755); err != nil {
		t.Fatal(err)
	}
	if err := renameNoReplace(filepath.Join(root, "inbox", "example"), p.dir); err != nil {
		t.Fatal(err)
	}
	if err := p.loadManifest(); err != nil {
		t.Fatal(err)
	}
	// Change the source to ensure reconciliation uses resolved resources.
	if err := os.Remove(filepath.Join(p.dir, "job.yaml")); err != nil {
		t.Fatal(err)
	}
	limited := serialLimits
	limited.Memory--
	if err := runUntilEmpty(t.Context(), root, io.Discard, limited, neverRun(t)); err == nil || !strings.Contains(err.Error(), "exceeds worker limits") {
		t.Fatalf("drain with reduced limits = %v; want a diagnostic", err)
	}
	assertAbsent(t, filepath.Join(p.attempt, "intent.json"))
	var got status
	readRecord(t, filepath.Join(p.task, "status.json"), &got)
	if got.State != "queued" {
		t.Fatalf("status = %+v; want queued", got)
	}
	var live jobStatus
	readRecord(t, filepath.Join(p.meta, "status.json"), &live)
	if live.State != "pending" || live.Tasks["queued"] != 1 || live.Outcome != "" {
		t.Fatalf("job status = %+v; want pending with one queued task", live)
	}
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
	complete := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		code := 0
		return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
	})
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, complete); err != nil {
		t.Fatal(err)
	}
	readRecord(t, filepath.Join(archivedTask(p).task, "status.json"), &got)
	if got.State != "succeeded" {
		t.Fatalf("status = %+v; want succeeded", got)
	}
}
