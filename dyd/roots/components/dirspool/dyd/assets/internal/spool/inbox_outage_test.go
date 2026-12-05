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

func TestInboxUnavailableOnRestartDrainsAcceptedWork(t *testing.T) {
	for _, outcome := range []string{"succeeded", "rejected"} {
		t.Run(outcome, func(t *testing.T) {
			root, accepted := submission(t)
			w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
			if err := w.registerOne("example"); err != nil {
				t.Fatal(err)
			}
			later := filepath.Join(w.inbox, "later.job.yaml")
			id := jobIDAtClaim("later", testClaimTime())
			definition := "command: [echo, later]\n"
			if outcome == "rejected" {
				definition = "command: []\n"
			}
			if err := os.WriteFile(later, []byte(definition), 0644); err != nil {
				t.Fatal(err)
			}
			claim, err := w.stageClaim(later, testClaimTime())
			if err != nil {
				t.Fatal(err)
			}
			// Simulate failure retiring the claim, after its local commit.
			if err := os.Mkdir(w.inboxTrash, 0755); err != nil {
				t.Fatal(err)
			}
			if err := w.finishClaim(t.Context(), claim); !w.inboxUnavailable(err) {
				t.Fatalf("finish claim error = %v; want inbox retirement error", err)
			}
			if present, err := existingDir(w.intakeGate(id)); err != nil || !present {
				t.Fatalf("intake gate present = %t, %v", present, err)
			}
			parked := filepath.Join(root, "offline-inbox")
			if err := os.Rename(w.inbox, parked); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(w.inbox, nil, 0600); err != nil {
				t.Fatal(err)
			}
			var diagnostics strings.Builder
			if err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, succeedRunner); err == nil || !strings.Contains(err.Error(), "could not drain inbox") {
				t.Fatalf("drain error = %v; want inbox unavailable", err)
			}
			if !strings.Contains(diagnostics.String(), "intake paused") {
				t.Fatalf("missing intake warning: %s", &diagnostics)
			}
			assertCompletion(t, root, accepted.id, "succeeded")
			assertAbsent(t, filepath.Join(w.outbox, id))
			if outcome != "rejected" {
				assertAbsent(t, filepath.Join(w.processing, id, metadataDir, "tasks"))
			}
			if err := os.Remove(w.inbox); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(parked, w.inbox); err != nil {
				t.Fatal(err)
			}
			calls := 0
			runner := runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
				calls++
				if strings.Join(req.Command, " ") != "echo later" {
					t.Errorf("unexpected command: %q", req.Command)
				}
				return succeedRunner.Run(ctx, req)
			})
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); err != nil {
				t.Fatal(err)
			}
			wantCalls := 1
			if outcome == "rejected" {
				wantCalls = 0
			}
			if calls != wantCalls {
				t.Fatalf("started %d attempts; want %d", calls, wantCalls)
			}
			assertCompletion(t, root, id, outcome)
			assertAbsent(t, filepath.Join(w.claims, claim.Token))
			assertAbsent(t, w.intakeGate(id))
		})
	}
}

func TestContinuousWorkerResumesIntakeAfterPermissionOutage(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged user for a filesystem permission outage")
	}
	root, first := submission(t)
	inbox := filepath.Join(root, "inbox")
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	done := make(chan struct{})
	started, release, paused := make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)
	runner := runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
		if strings.Join(req.Command, " ") == "echo hello" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return backend.Outcome{}, ctx.Err()
			}
		}
		return succeedRunner.Run(ctx, req)
	})
	var workerErr error
	go func() {
		defer close(done)
		workerErr = runWithRunner(ctx, root, intakePauseNotice{paused}, serialLimits, false, runner)
	}()
	t.Cleanup(func() {
		cancel()
		_ = os.Chmod(inbox, 0755)
		<-done
	})
	await := func(event <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-event:
		case <-done:
			t.Fatalf("worker stopped before %s: %v", what, workerErr)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	await(started, "first job started")
	if err := os.Chmod(inbox, 0); err != nil {
		t.Fatal(err)
	}
	await(paused, "intake paused")
	close(release)
	waitOutbox := func(id string) {
		t.Helper()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := os.Stat(outboxStatus(root, id)); err == nil {
				assertCompletion(t, root, id, "succeeded")
				return
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			select {
			case <-tick.C:
			case <-done:
				t.Fatalf("worker stopped before delivering %s: %v", id, workerErr)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for delivery of %s", id)
			}
		}
	}
	waitOutbox(first.id)
	if err := os.Chmod(inbox, 0755); err != nil {
		t.Fatal(err)
	}
	later := filepath.Join(root, "later.job.yaml")
	if err := os.WriteFile(later, []byte("command: [echo, later]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(later, filepath.Join(inbox, "later.job.yaml")); err != nil {
		t.Fatal(err)
	}
	waitOutbox(jobIDAtClaim("later", testClaimTime()))
}

type intakePauseNotice struct{ paused chan<- struct{} }

func (n intakePauseNotice) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "intake paused") {
		select {
		case n.paused <- struct{}{}:
		default:
		}
	}
	return len(p), nil
}
