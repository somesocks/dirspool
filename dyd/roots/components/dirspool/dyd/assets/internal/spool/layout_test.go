package spool

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dirspool/internal/backend"
)

func TestRestartFinishesJobPublication(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "after-result"
		if staged {
			name = "after-staging"
		}
		t.Run(name, func(t *testing.T) {
			root, p := submission(t)
			w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard,
				runner: runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
					code := 0
					return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
				}),
			}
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
			next, err := w.runAttempt(t.Context(), a)
			if err != nil {
				t.Fatal(err)
			}
			record := filepath.Join(p.attempt, "result.json")
			before, err := os.ReadFile(record)
			if err != nil {
				t.Fatal(err)
			}
			// Simulate stopping before the scheduler consumes the result, or
			// after it has prepared the entire entry but before the rename.
			if staged {
				if err := os.Remove(filepath.Join(p.meta, "status.json")); err != nil {
					t.Fatal(err)
				}
				j.transition("running", next.status)
				if err := w.stagePublication(j.snapshot()); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(projectLink(p.id), filepath.Join(w.publication, "project")); err != nil {
					t.Fatal(err)
				}
			}
			assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
			if err := os.Remove(filepath.Join(p.dir, "job.yaml")); err != nil {
				t.Fatal(err)
			}
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
				t.Fatal(err)
			}
			assertCompletion(t, root, p.id, "succeeded")
			assertAbsent(t, w.publication)
			assertAbsent(t, filepath.Join(p.meta, "status.json"))
			after, err := os.ReadFile(record)
			if err != nil || string(after) != string(before) {
				t.Fatalf("restart changed the attempt result: %v", err)
			}
		})
	}
}

func TestRestartFinishesRejectionPublication(t *testing.T) {
	for _, moved := range []bool{false, true} {
		name := "before-moving-project"
		if moved {
			name = "after-moving-project"
		}
		t.Run(name, func(t *testing.T) {
			root, p := submission(t)
			l := testLayout(t, root)
			source := filepath.Join(l.inbox, "example")
			invalid := []byte("command: []\n")
			if err := os.WriteFile(filepath.Join(source, "job.yaml"), invalid, 0644); err != nil {
				t.Fatal(err)
			}
			record := jobStatus{JobID: p.id, State: "completed", Outcome: "rejected", Message: "command cannot be empty"}
			if err := l.stagePublication(record); err != nil {
				t.Fatal(err)
			}
			if moved {
				if err := renameNoReplace(source, filepath.Join(l.publication, "project")); err != nil {
					t.Fatal(err)
				}
			}
			assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
				t.Fatal(err)
			}
			got := assertCompletion(t, root, p.id, "rejected")
			if !strings.Contains(got.Message, "command") || (moved && got.Message != record.Message) {
				t.Fatalf("rejection reason = %q", got.Message)
			}
			contents, err := os.ReadFile(filepath.Join(l.outbox, p.id, "project", "job.yaml"))
			if err != nil || string(contents) != string(invalid) {
				t.Fatalf("original project was not preserved: %q, %v", contents, err)
			}
			assertAbsent(t, source)
			assertAbsent(t, p.dir)
			assertAbsent(t, l.publication)
		})
	}
}

func TestOutboxCollisionDoesNotReplaceRejection(t *testing.T) {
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
	err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, neverRun(t))
	if err == nil || !strings.Contains(diagnostics.String(), "job ID collision") {
		t.Fatalf("drain = %v, %q; want job ID collision", err, diagnostics.String())
	}
	if got := assertCompletion(t, root, p.id, "rejected"); got.Message != record.Message {
		t.Fatalf("original outbox entry replaced: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(l.inbox, "example", "job.yaml")); err != nil {
		t.Fatal(err)
	}
}

func TestDrainFailsIfCompletionCannotBePublished(t *testing.T) {
	root, p := submission(t)
	outbox := filepath.Dir(outboxStatus(root, p.id))
	runner := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
		// Simulate a conflicting entry appearing after admission.
		if err := os.Mkdir(outbox, 0755); err != nil {
			return backend.Outcome{}, err
		}
		code := 0
		return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
	})
	err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner)
	if err == nil || !strings.Contains(err.Error(), "publish outbox/") {
		t.Fatalf("drain = %v; want publication error", err)
	}
	assertAbsent(t, outboxStatus(root, p.id)) // The conflict was not overwritten.
	var finished result
	readRecord(t, filepath.Join(p.attempt, "result.json"), &finished)
	if finished.State != "succeeded" {
		t.Fatalf("attempt result = %+v; want succeeded", finished)
	}
	if err := os.Remove(outbox); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	assertCompletion(t, root, p.id, "succeeded")
}

func testLayout(t *testing.T, root string) layout {
	t.Helper()
	if err := ensureDir(filepath.Join(root, metadataDir)); err != nil {
		t.Fatal(err)
	}
	l, err := openLayout(root)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
