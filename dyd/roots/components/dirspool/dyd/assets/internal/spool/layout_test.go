package spool

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dirspool/internal/backend"
	"golang.org/x/sys/unix"
)

func TestRestartFinishesJobPublication(t *testing.T) {
	for _, phase := range []string{"after-result", "before-handoff", "queued", "interrupted-status-write", "prepared-move", "after-atomic-commit", "after-atomic-removal", "after-partial-copy", "after-commit", "after-outbox-removal", "after-retirement"} {
		t.Run(phase, func(t *testing.T) {
			root, p := submission(t)
			w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard, runner: succeedRunner}
			submitted, err := os.Stat(filepath.Join(w.inbox, "example"))
			if err != nil {
				t.Fatal(err)
			}
			if err := w.registerOne("example"); err != nil {
				t.Fatal(err)
			}
			assertSameFile(t, submitted, p.dir)
			j, err := w.discoverJob(t.Context(), p.project)
			if err != nil {
				t.Fatal(err)
			}
			a, err := w.startAttempt(t.Context(), j, j.pending[0])
			if err != nil {
				t.Fatal(err)
			}
			next, err := w.runAttempt(t.Context(), a)
			if err != nil {
				t.Fatal(err)
			}
			result := filepath.Join(p.attempt, "result.json")
			before, err := os.ReadFile(result)
			if err != nil {
				t.Fatal(err)
			}
			original, err := os.Stat(result)
			if err != nil {
				t.Fatal(err)
			}
			j.transition("running", next.status)
			r := j.snapshot()
			r.TransferID = "test-transfer"
			final := filepath.Dir(outboxStatus(root, p.id))
			stage := filepath.Join(w.outboxStage, r.TransferID)
			trash := filepath.Join(w.processing, metadataDir, "trash")
			retired := filepath.Join(trash, r.TransferID)
			dir := w.deliveryDir(p.id)
			if phase == "before-handoff" {
				if err := os.Mkdir(dir, 0755); err != nil {
					t.Fatal(err)
				}
				if err := writeJSON(filepath.Join(dir, "delivery.json"), r); err != nil {
					t.Fatal(err)
				}
			} else if phase != "after-result" {
				if err := os.Remove(filepath.Join(p.meta, "status.json")); err != nil {
					t.Fatal(err)
				}
				if err := w.queueDelivery(t.Context(), r); err != nil {
					t.Fatal(err)
				}
				assertAbsent(t, p.dir)
				switch phase {
				case "queued":
				case "interrupted-status-write":
					if err := os.WriteFile(filepath.Join(dir, ".write-interrupted"), []byte(`{"state":`), 0600); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(dir, "project", ".write-user-file"), []byte("user data"), 0600); err != nil {
						t.Fatal(err)
					}
				case "prepared-move", "after-atomic-commit", "after-atomic-removal":
					if err := w.prepareDeliveryMove(t.Context(), r); err != nil {
						t.Fatal(err)
					}
					assertAbsent(t, filepath.Join(dir, "delivery.json"))
					if phase != "prepared-move" {
						if err := renameNoReplace(dir, final); err != nil {
							t.Fatal(err)
						}
					} else if got := spoolStatus(t, root); !strings.Contains(got, "awaiting outbox delivery") || !strings.Contains(got, "Completed (0)") {
						t.Fatalf("prepared delivery status: %s", got)
					}
				default:
					if err := w.copyToOutbox(t.Context(), stage, r); err != nil {
						t.Fatal(err)
					}
					if phase == "after-partial-copy" {
						if err := os.RemoveAll(filepath.Join(stage, "project", metadataDir)); err != nil {
							t.Fatal(err)
						}
					} else if err := renameNoReplace(stage, final); err != nil {
						t.Fatal(err)
					}
				}
			}
			if phase == "after-retirement" {
				if err := ensureDir(trash); err != nil {
					t.Fatal(err)
				}
				if err := renameNoReplace(dir, retired); err != nil {
					t.Fatal(err)
				}
				if err := os.RemoveAll(filepath.Join(retired, "project", metadataDir)); err != nil {
					t.Fatal(err)
				}
			}
			if phase == "after-outbox-removal" || phase == "after-retirement" || phase == "after-atomic-removal" {
				if err := os.RemoveAll(final); err != nil {
					t.Fatal(err)
				}
			}
			if phase != "after-commit" && phase != "after-atomic-commit" {
				assertAbsent(t, final)
			}
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
				t.Fatal(err)
			}
			assertAbsent(t, dir)
			assertAbsent(t, p.dir)
			assertAbsent(t, retired)
			if phase == "after-retirement" || phase == "after-atomic-removal" {
				assertAbsent(t, final) // Cleanup never republishes a retrieved completion.
				return
			}
			assertCompletion(t, root, p.id, "succeeded")
			assertAbsent(t, filepath.Join(final, ".write-interrupted"))
			if phase == "interrupted-status-write" {
				if data, err := os.ReadFile(filepath.Join(final, "project", ".write-user-file")); err != nil || string(data) != "user data" {
					t.Fatalf("user file = %q, %v; want preserved contents", data, err)
				}
			}
			assertAbsent(t, filepath.Join(final, "delivery.json"))
			assertAbsent(t, filepath.Join(archivedTask(p).meta, "status.json"))
			archived := filepath.Join(archivedTask(p).attempt, "result.json")
			after, err := os.ReadFile(archived)
			if err != nil || string(after) != string(before) {
				t.Fatalf("restart changed the attempt result: %v", err)
			}
			if phase != "after-commit" {
				assertSameFile(t, original, archived)
				assertSameFile(t, submitted, filepath.Join(final, "project"))
			}
		})
	}
}

func TestPublicationDoesNotDeleteSymlinkTarget(t *testing.T) {
	root, p := submission(t)
	w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	r := jobStatus{JobID: p.id, State: "completed", Outcome: "succeeded", TransferID: "test-transfer"}
	if err := w.queueDelivery(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	final := filepath.Dir(outboxStatus(root, p.id))
	if err := os.Mkdir(final, 0755); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(w.deliveryDir(p.id), "project")
	if err := os.Symlink(source, filepath.Join(final, "project")); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(final, "status.json"), r); err != nil {
		t.Fatal(err)
	}
	if err := w.deliver(t.Context(), p.id); err == nil {
		t.Fatal("publication accepted a symlink as a committed project")
	}
	if _, err := os.Stat(filepath.Join(source, "job.yaml")); err != nil {
		t.Fatalf("publication removed the symlink's target: %v", err)
	}
}

func TestOutboxCollisionDoesNotPreventExecutionOrOverwriteRejection(t *testing.T) {
	root, p := submission(t)
	l := testLayout(t, root)
	if err := os.Mkdir(filepath.Join(l.outbox, p.id), 0755); err != nil {
		t.Fatal(err)
	}
	record := jobStatus{JobID: p.id, State: "completed", Outcome: "rejected", Message: "previous result"}
	if err := writeJSON(outboxStatus(root, p.id), record); err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, succeedRunner)
	if err == nil || !strings.Contains(diagnostics.String(), "job ID collision") {
		t.Fatalf("drain = %v, %q; want job ID collision", err, diagnostics.String())
	}
	if got := assertCompletion(t, root, p.id, "rejected"); got.Message != record.Message {
		t.Fatalf("original outbox entry replaced: %+v", got)
	}
	assertAbsent(t, filepath.Join(l.inbox, "example"))
	if r, err := l.deliveryRecord(p.id); err != nil || r.Outcome != "succeeded" {
		t.Fatalf("queued delivery = %+v, %v; want executed job", r, err)
	}
}

func TestOutboxUnavailableDoesNotBlockExecution(t *testing.T) {
	root, p := submission(t)
	w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	_, other := createNamedJobFile(t, w.layout, "later", "command: [echo, later]\n")
	// Make every outbox path lookup fail, independently of privileges.
	if err := os.Remove(w.outbox); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(w.outbox, []byte("not accessible as a directory"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, succeedRunner); err == nil || !strings.Contains(err.Error(), "deliver job") {
		t.Fatalf("drain = %v; want delivery errors", err)
	}
	for _, id := range []string{p.id, other} {
		if r, err := w.deliveryRecord(id); err != nil || r.Outcome != "succeeded" {
			t.Fatalf("queued delivery for %s = %+v, %v; want executed job", id, r, err)
		}
	}
	if err := os.Remove(w.outbox); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	assertCompletion(t, root, p.id, "succeeded")
	assertCompletion(t, root, other, "succeeded")
}

func TestUndeliverableJobDoesNotBlockOtherJobs(t *testing.T) {
	root, blocked := submission(t)
	l := testLayout(t, root)
	runner := runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
		if err := unix.Mkfifo(filepath.Join(blocked.work, "pipe"), 0600); err != nil {
			return backend.Outcome{}, err
		}
		return succeedRunner(ctx, req)
	})
	var diagnostics strings.Builder
	if err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, runner); err == nil || !strings.Contains(err.Error(), "unsupported file type") {
		t.Fatalf("drain = %v; want publication error", err)
	}
	assertAbsent(t, blocked.dir)
	assertAbsent(t, outboxStatus(root, blocked.id))
	record, err := l.deliveryRecord(blocked.id)
	if err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, filepath.Join(l.outboxStage, record.TransferID))
	queued := filepath.Join(l.deliveryDir(blocked.id), "project")
	var finished result
	readRecord(t, filepath.Join(queued, metadataDir, "tasks", "default", "attempts", "0001", "result.json"), &finished)
	if finished.State != "succeeded" {
		t.Fatalf("attempt result = %+v; want succeeded", finished)
	}
	if got := spoolStatus(t, root); !strings.Contains(got, "awaiting outbox delivery") || !strings.Contains(got, "Completed (0)") {
		t.Fatalf("status does not show undelivered job: %s", got)
	}
	if requested, err := RequestCancellation(root, blocked.id); err != nil || requested {
		t.Fatalf("cancel delivery = %v, %v; want no-op", requested, err)
	}
	// Restart while the old job is still undeliverable. It must not rerun,
	// and a new submission must still finish and be published.
	_, other := createNamedJobFile(t, l, "later", "command: [echo, later]\n")
	calls := 0
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
		calls++
		return succeedRunner(ctx, req)
	})); err == nil || !strings.Contains(err.Error(), "unsupported file type") {
		t.Fatalf("second drain = %v; want remaining delivery error", err)
	}
	if calls != 1 {
		t.Fatalf("started %d attempts after restart; want only the unrelated submission", calls)
	}
	assertCompletion(t, root, other, "succeeded")
	if err := os.Remove(filepath.Join(queued, metadataDir, "tasks", "default", "work", "pipe")); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	assertCompletion(t, root, blocked.id, "succeeded")
	assertAbsent(t, l.deliveryDir(blocked.id))
}

func TestContinuousWorkerRetriesDelivery(t *testing.T) {
	root, p := submission(t)
	l := testLayout(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	done := make(chan error, 1)
	defer func() {
		cancel()
		if err := <-done; err == nil || !strings.Contains(err.Error(), "context canceled") {
			t.Errorf("continuous worker = %v; want cancellation", err)
		}
	}()
	failed := make(chan struct{}, 1)
	go func() {
		done <- runWithRunner(ctx, root, deliveryDiagnostics{failed}, serialLimits, false, runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
			if len(req.Command) > 1 && req.Command[1] == "later" {
				return succeedRunner(ctx, req)
			}
			if err := unix.Mkfifo(filepath.Join(p.work, "pipe"), 0600); err != nil {
				return backend.Outcome{}, err
			}
			return succeedRunner(ctx, req)
		}))
	}()
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("worker never reported failed delivery")
	}
	// Submit after delivery failed, with the worker still running.
	incoming := filepath.Join(root, "later.job.yaml")
	if err := os.WriteFile(incoming, []byte("command: [echo, later]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	other := jobIDAtClaim("later", testClaimTime())
	if err := renameNoReplace(incoming, filepath.Join(l.inbox, "later.job.yaml")); err != nil {
		t.Fatal(err)
	}
	wait := func(id string) {
		t.Helper()
		for {
			if present, err := entryExists(outboxStatus(root, id)); present {
				return
			} else if err != nil {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("worker never delivered %s", id)
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	wait(other)
	assertAbsent(t, outboxStatus(root, p.id))
	if err := os.Remove(filepath.Join(l.deliveryDir(p.id), "project", metadataDir, "tasks", "default", "work", "pipe")); err != nil {
		t.Fatal(err)
	}
	wait(p.id)
}

type deliveryDiagnostics struct{ failed chan<- struct{} }

func (d deliveryDiagnostics) Write(b []byte) (int, error) {
	if strings.Contains(string(b), "delivery failed") {
		select {
		case d.failed <- struct{}{}:
		default:
		}
	}
	return len(b), nil
}

var succeedRunner = runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
	code := 0
	return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
})

func testLayout(t *testing.T, root string) layout {
	t.Helper()
	l := layoutAt(root)
	if err := l.prepareWorkerDir(); err != nil {
		t.Fatal(err)
	}
	l, err := l.initializeWorker()
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{l.inbox, l.outbox} {
		if err := ensureDir(dir); err != nil {
			t.Fatal(err)
		}
	}
	return l
}
