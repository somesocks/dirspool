package spool

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dirspool/internal/backend"
)

func TestWorkerStateIsNotAJob(t *testing.T) {
	root := t.TempDir()
	l := testLayout(t, root)
	for _, id := range []string{metadataDir, strings.ToUpper(metadataDir)} {
		if saved, err := RequestCancellation(root, id); saved || err == nil || !strings.Contains(err.Error(), "invalid job ID") {
			t.Errorf("cancel %q = %t, %v; want invalid job ID", id, saved, err)
		}
	}
	assertAbsent(t, filepath.Join(l.meta, metadataDir))
}

func TestCancelPendingJobWithoutWorker(t *testing.T) {
	root, p := submission(t)
	w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	requestCancellation(t, root, p.id)
	marker := filepath.Join(p.meta, cancelFile)
	var before, repeated cancellationRequest
	readRecord(t, marker, &before)
	requestCancellation(t, root, p.id)
	readRecord(t, marker, &repeated)
	if before.RequestedAt.IsZero() || !before.RequestedAt.Equal(repeated.RequestedAt) {
		t.Fatalf("repeat changed request: %+v -> %+v", before, repeated)
	}
	lowered := serialLimits
	lowered.Memory-- // Cancellation doesn't need enough capacity to run the task.
	if err := runUntilEmpty(t.Context(), root, io.Discard, lowered, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	got := assertCompletion(t, root, p.id, "cancelled")
	if got.Tasks["cancelled"] != 1 {
		t.Fatalf("completion = %+v; want one cancelled task", got)
	}
	assertAbsent(t, p.attempts)
	if saved, err := RequestCancellation(root, p.id); saved || err != nil {
		t.Fatalf("cancel completed job = %t, %v; want no-op", saved, err)
	}
}

func TestCancelDelayedRetryBetweenWorkers(t *testing.T) {
	root, p := submission(t)
	setRetryDefinition(t, root, "retries: 1\nretry_delay: 12h\n")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		cancel()
		return backend.Outcome{Reason: "interrupted"}, nil
	})
	if err := runUntilEmpty(ctx, root, io.Discard, serialLimits, interrupted); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown = %v; want interruption", err)
	}
	resultPath := filepath.Join(p.attempt, "result.json")
	before, err := os.ReadFile(resultPath)
	if err != nil {
		t.Fatal(err)
	}
	requestCancellation(t, root, p.id)
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	assertCompletion(t, root, p.id, "cancelled")
	assertAbsent(t, filepath.Join(archivedTask(p).attempts, "0002"))
	after, err := os.ReadFile(filepath.Join(archivedTask(p).attempt, "result.json"))
	if err != nil || string(before) != string(after) {
		t.Fatalf("cancelling the retry changed the first attempt result: %v", err)
	}
}

func TestRestartAfterCancelledAttemptBeforePublication(t *testing.T) {
	root, p := submission(t)
	w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard, runner: backend.POSIX{}}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	j, err := w.discoverJob(t.Context(), p.project)
	if err != nil {
		t.Fatal(err)
	}
	a, err := w.startAttempt(t.Context(), j, j.pending[0])
	if err != nil {
		t.Fatal(err)
	}
	requestCancellation(t, root, p.id)
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(backend.ErrJobCancelled) // The attempt has an intent, but has not launched.
	next, err := w.runAttempt(ctx, a)
	if err != nil || next.State != "cancelled" {
		t.Fatalf("attempt = %+v, %v; want cancelled", next, err)
	}
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
	if err := os.Remove(filepath.Join(p.task, "status.json")); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	assertCompletion(t, root, p.id, "cancelled")
	readRecord(t, filepath.Join(archivedTask(p).task, "status.json"), &next)
	if next.State != "cancelled" {
		t.Fatalf("recovered status = %+v; want cancelled", next)
	}
}

func TestCancellationWaitsForCleanup(t *testing.T) {
	uncertain := errors.New("cleanup not verified")
	for _, tc := range []struct {
		name       string
		outcome    backend.Outcome
		runnerErr  error
		jobOutcome string
	}{
		{name: "cancelled", outcome: backend.Outcome{Reason: "cancelled"}, jobOutcome: "cancelled"},
		{name: "timeout-before-cancellation", outcome: backend.Outcome{Reason: "timeout"}, jobOutcome: "cancelled"},
		{name: "exit-before-cancellation", outcome: backend.Outcome{Reason: "exit", ExitCode: new(int)}, jobOutcome: "succeeded"},
		{name: "unconfirmed-cleanup", runnerErr: uncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, p := submission(t)
			setRetryDefinition(t, root, "retries: 1\n")
			started := make(chan struct{})
			stopping := make(chan error, 1)
			finishCleanup := make(chan struct{})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			runner := runnerFunc(func(ctx context.Context, _ backend.Request) (backend.Outcome, error) {
				select {
				case <-started:
					return backend.Outcome{}, errors.New("unexpected retry")
				default:
					close(started)
				}
				<-ctx.Done()
				stopping <- context.Cause(ctx)
				<-finishCleanup
				return tc.outcome, tc.runnerErr
			})
			done := make(chan struct{})
			var drainErr error
			go func() {
				defer close(done)
				drainErr = runUntilEmpty(ctx, root, io.Discard, serialLimits, runner)
			}()
			released := false
			defer func() {
				cancel()
				if !released {
					close(finishCleanup)
				}
				<-done
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("worker never started the task")
			}
			requestCancellation(t, root, p.id)
			select {
			case cause := <-stopping:
				if !errors.Is(cause, backend.ErrJobCancelled) {
					t.Fatalf("stop cause = %v; want job cancellation", cause)
				}
			case <-ctx.Done():
				t.Fatal("worker never noticed cancellation")
			}
			assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
			close(finishCleanup)
			released = true
			<-done
			if !errors.Is(drainErr, tc.runnerErr) {
				t.Fatalf("drain = %v; want %v", drainErr, tc.runnerErr)
			}
			assertAbsent(t, filepath.Join(p.attempts, "0002"))
			if tc.runnerErr != nil {
				assertAbsent(t, filepath.Join(p.attempt, "result.json"))
				if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err == nil {
					t.Fatal("restart did not report blocked cleanup")
				}
				assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
				var state status
				readRecord(t, filepath.Join(p.task, "status.json"), &state)
				if state.State != "blocked" {
					t.Fatalf("task status = %+v; want blocked", state)
				}
				return
			}
			assertCompletion(t, root, p.id, tc.jobOutcome)
			assertAbsent(t, filepath.Join(archivedTask(p).attempts, "0002"))
			var got result
			readRecord(t, filepath.Join(archivedTask(p).attempt, "result.json"), &got)
			if got.Reason != tc.outcome.Reason || (got.Reason == "cancelled" && !got.RetryAt.IsZero()) {
				t.Fatalf("attempt history = %+v; want %s", got, tc.outcome.Reason)
			}
		})
	}
}

func requestCancellation(t *testing.T, root, id string) {
	t.Helper()
	if saved, err := RequestCancellation(root, id); !saved || err != nil {
		t.Fatalf("cancel = %t, %v; want durable request", saved, err)
	}
}
