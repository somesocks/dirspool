package spool

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"dirspool/internal/backend"
)

func TestUntilEmptyExhaustsRetryBudget(t *testing.T) {
	root, task := submission(t)
	setRetryDefinition(t, root, "retries: 2\n")
	failed := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		code := 9
		return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
	})
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, failed); err != nil {
		t.Fatal(err)
	}
	task = archivedTask(task)
	for n := 1; n <= 3; n++ {
		var r result
		readRecord(t, filepath.Join(task.attemptNumber(n, time.Time{}).attempt, "result.json"), &r)
		if r.Attempt != n || r.ExitCode == nil || *r.ExitCode != 9 || r.State != "failed" {
			t.Fatalf("attempt %d = %+v; want recorded failure", n, r)
		}
		if (n < 3 && !r.RetryAt.Equal(r.FinishedAt)) || (n == 3 && !r.RetryAt.IsZero()) {
			t.Fatalf("attempt %d has unexpected retry deadline %s", n, r.RetryAt)
		}
	}
	assertAbsent(t, task.attemptNumber(4, time.Time{}).attempt)
	assertCompletion(t, root, task.id, "failed")
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
}

func TestImmediateRetryKeepsQueuePosition(t *testing.T) {
	root, _ := submission(t)
	setRetryDefinition(t, root, "retries: 1\nmatrix: {dimensions: {X: ['2', '1']}}\n")
	var ran []string
	runner := runnerFunc(func(_ context.Context, req backend.Request) (backend.Outcome, error) {
		id := filepath.Base(filepath.Dir(req.WorkDir))
		var number string
		for _, v := range req.Env {
			if n, ok := strings.CutPrefix(v, "DIRSPOOL_ATTEMPT="); ok {
				number = n
			}
		}
		ran = append(ran, id+":"+number)
		code := 0
		if id == "X=1" && number == "1" {
			code = 7
		}
		return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
	})
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); err != nil {
		t.Fatal(err)
	}
	want := []string{"X=1:1", "X=1:2", "X=2:1"}
	if !slices.Equal(ran, want) {
		t.Fatalf("execution order = %v; want %v", ran, want)
	}
}

func TestRetryRecoveryUsesResultDeadline(t *testing.T) {
	root, task := submission(t)
	setRetryDefinition(t, root, "retries: 1\nretry_delay: 1h\n")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		cancel() // Shutdown after admission, with confirmed cleanup.
		return backend.Outcome{Reason: "interrupted"}, nil
	})
	if err := runUntilEmpty(ctx, root, io.Discard, serialLimits, interrupted); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown = %v; want context cancellation", err)
	}
	var first result
	readRecord(t, filepath.Join(task.attempt, "result.json"), &first)
	if first.Reason != "interrupted" || first.RetryAt.Sub(first.FinishedAt) != time.Hour {
		t.Fatalf("first attempt = %+v; want retry after one hour", first)
	}
	if err := os.Remove(filepath.Join(task.task, "status.json")); err != nil {
		t.Fatal(err)
	}
	// An empty next directory can be left by shutdown before intent.
	second := task.attemptNumber(2, time.Time{})
	if err := os.Mkdir(second.attempt, 0755); err != nil {
		t.Fatal(err)
	}
	w := worker{limits: serialLimits, diagnostics: io.Discard}
	j, err := w.discoverJob(t.Context(), newProject(filepath.Dir(task.dir), task.id))
	if err != nil || j == nil || len(j.pending) != 1 {
		t.Fatalf("recovered job = %v, %v; want a single delayed attempt", j, err)
	}
	pending := j.pending[0]
	if pending.number != 2 || !pending.retryAt.Equal(first.RetryAt) {
		t.Fatalf("recovered attempt %d at %s; want #2 at %s", pending.number, pending.retryAt, first.RetryAt)
	}
	var got status
	readRecord(t, filepath.Join(task.task, "status.json"), &got)
	if got.State != "retry-wait" || !got.RetryAt.Equal(first.RetryAt) {
		t.Fatalf("recovered task status = %+v; want persisted retry deadline", got)
	}
}

func setRetryDefinition(t *testing.T, root, settings string) {
	t.Helper()
	path := filepath.Join(root, "inbox", "example", "job.yaml")
	if err := os.WriteFile(path, []byte("command: [echo]\n"+settings), 0644); err != nil {
		t.Fatal(err)
	}
}
