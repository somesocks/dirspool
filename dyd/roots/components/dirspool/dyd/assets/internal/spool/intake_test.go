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

func TestResumeFileIntake(t *testing.T) {
	for _, phase := range []string{"empty-wrapper", "claimed", "promoted", "invalid-claimed", "rejecting"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			w := worker{layout: testLayout(t, root)}
			definition := "command: [echo, hello]\n"
			invalid := phase == "invalid-claimed" || phase == "rejecting"
			if invalid {
				definition = "command: []\n"
			}
			source, id := createJobFile(t, w.layout, definition)
			staged := filepath.Join(w.intake, id)
			project := filepath.Join(w.processing, id)
			outcome, path := "succeeded", filepath.Join(w.outbox, id, "project", "job.yaml")
			if invalid {
				outcome, path = "rejected", filepath.Join(w.outbox, id, "project", "job.yaml")
			}
			if phase == "empty-wrapper" {
				if err := os.MkdirAll(staged, 0755); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := w.stageJobFile(id, source); err != nil {
					t.Fatal(err)
				}
			}
			switch phase {
			case "promoted":
				if err := renameNoReplace(staged, project); err != nil {
					t.Fatal(err)
				}
			case "rejecting":
				// Simulate stopping with the rejection queued for delivery.
				r := jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: "empty command"}
				if err := w.queueDelivery(t.Context(), r); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			runner := runnerFunc(func(context.Context, backend.Request) (backend.Outcome, error) {
				calls++
				code := 0
				return backend.Outcome{Reason: "exit", ExitCode: &code}, nil
			})
			if outcome == "rejected" {
				runner = neverRun(t)
			}
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); err != nil {
				t.Fatal(err)
			}
			assertCompletion(t, root, id, outcome)
			if outcome == "succeeded" && calls != 1 {
				t.Fatalf("started %d attempts; want exactly one", calls)
			}
			if installed, err := os.ReadFile(path); err != nil || string(installed) != definition {
				t.Fatalf("job file did not move to %s: %v", path, err)
			}
			assertAbsent(t, project)
			assertAbsent(t, source)
			assertAbsent(t, staged)
			assertAbsent(t, w.deliveryDir(id))
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFileIntakeCollisionLeavesSubmission(t *testing.T) {
	root := t.TempDir()
	l := testLayout(t, root)
	source, id := createJobFile(t, l, "command: [echo, hello]\n")
	// A rejection queued for delivery still owns its local job ID.
	previous := filepath.Join(l.intake, id)
	if err := os.MkdirAll(previous, 0755); err != nil {
		t.Fatal(err)
	}
	if err := l.queueDelivery(t.Context(), jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: "previous submission"}); err != nil {
		t.Fatal(err)
	}
	// Keep the previous job in local outtake throughout this drain.
	if err := os.Mkdir(filepath.Join(l.outbox, id), 0755); err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	if err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, neverRun(t)); err == nil || !strings.Contains(diagnostics.String(), "job ID collision") {
		t.Fatalf("drain = %v, %q; want job ID collision", err, diagnostics.String())
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, previous)
	if got, err := l.deliveryRecord(id); err != nil || got.Message != "previous submission" {
		t.Fatalf("existing queued delivery was changed: %+v, %v", got, err)
	}
}

func (w worker) stageJobFile(id, source string) (string, error) {
	staged := filepath.Join(w.intake, id)
	if err := os.MkdirAll(staged, 0755); err != nil {
		return "", err
	}
	return staged, renameNoReplace(source, filepath.Join(staged, "job.yaml"))
}

func createJobFile(t *testing.T, l layout, definition string) (path, id string) {
	t.Helper()
	return createNamedJobFile(t, l, "example", definition)
}

func createNamedJobFile(t *testing.T, l layout, name, definition string) (path, id string) {
	t.Helper()
	path = filepath.Join(l.inbox, name+fileJobSuffix)
	if err := os.WriteFile(path, []byte(definition), 0644); err != nil {
		t.Fatal(err)
	}
	created, err := birthTime(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, created.UTC().Format("2006.01.02-15.04.05") + "-" + name
}
