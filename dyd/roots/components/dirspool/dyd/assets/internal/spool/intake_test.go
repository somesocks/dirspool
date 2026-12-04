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
			original, err := os.Stat(source)
			if err != nil {
				t.Fatal(err)
			}
			staged := filepath.Join(w.intake, id)
			project := filepath.Join(w.processing, id)
			outcome, path := "succeeded", filepath.Join(project, "job.yaml")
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
				// Simulate stopping after moving the wrapper into the existing
				// outbox staging directory, but before publication.
				if err := w.stagePublication(jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: "empty command"}); err != nil {
					t.Fatal(err)
				}
				if err := renameNoReplace(staged, filepath.Join(w.publication, "project")); err != nil {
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
			if installed, err := os.Stat(path); err != nil || !os.SameFile(original, installed) {
				t.Fatalf("job file did not move to %s: %v", path, err)
			}
			assertAbsent(t, source)
			assertAbsent(t, staged)
			assertAbsent(t, w.publication)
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
	// Use a committed rejection with the same ID to check the collision
	// before moving the new file into intake.
	previous := filepath.Join(l.inbox, "previous")
	if err := os.Mkdir(previous, 0755); err != nil {
		t.Fatal(err)
	}
	if err := l.publishRejection(id, previous, "previous submission"); err != nil {
		t.Fatal(err)
	}
	var diagnostics strings.Builder
	if err := runUntilEmpty(t.Context(), root, &diagnostics, serialLimits, neverRun(t)); err == nil || !strings.Contains(diagnostics.String(), "job ID collision") {
		t.Fatalf("drain = %v, %q; want job ID collision", err, diagnostics.String())
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatal(err)
	}
	assertAbsent(t, l.intake)
	if got := assertCompletion(t, root, id, "rejected"); got.Message != "previous submission" {
		t.Fatalf("existing result was changed: %+v", got)
	}
}

func createJobFile(t *testing.T, l layout, definition string) (path, id string) {
	t.Helper()
	path = filepath.Join(l.inbox, "example.job.yaml")
	if err := os.WriteFile(path, []byte(definition), 0644); err != nil {
		t.Fatal(err)
	}
	created, err := birthTime(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, created.UTC().Format("2006.01.02-15.04.05") + "-example"
}
