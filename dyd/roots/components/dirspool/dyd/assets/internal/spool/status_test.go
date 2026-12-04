package spool

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dirspool/internal/backend"
)

func TestWriteStatusDoesNotInitializeSpool(t *testing.T) {
	root := t.TempDir()
	if got := spoolStatus(t, root); got != "Pending (0)\nIn progress (0)\nCompleted (0)\n" {
		t.Fatalf("empty spool status:\n%s", got)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("status wrote to the spool: %v, %v", entries, err)
	}
	missing := filepath.Join(root, "missing")
	if err := WriteStatus(missing, io.Discard); err == nil {
		t.Fatal("status succeeded for a missing spool")
	}
	assertAbsent(t, missing)
}

func TestWriteStatusShowsExistingRecords(t *testing.T) {
	root := t.TempDir()
	l := testLayout(t, root)
	live := func(id, state, message string, counts map[string]int) *project {
		t.Helper()
		p := newProject(l.processing, id)
		if err := os.MkdirAll(p.meta, 0755); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(filepath.Join(p.meta, "status.json"), jobStatus{
			JobID: id, State: state, Message: message, Tasks: counts,
		}); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := os.Mkdir(filepath.Join(l.inbox, "new project"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(l.intake, "bad"), 0755); err != nil {
		t.Fatal(err)
	}
	live("waiting", "pending", "resource request exceeds worker limits", map[string]int{"queued": 2})
	live("active", "in_progress", "", map[string]int{"running": 1, "queued": 2})
	live("blocked", "in_progress", "POSIX cleanup cannot be verified", map[string]int{"blocked": 1})
	delayed := live("delayed", "in_progress", "", map[string]int{"retry-wait": 2})
	deadline := now().Add(time.Hour).Truncate(time.Second)
	for id, at := range map[string]time.Time{"A": deadline.Add(time.Hour), "B": deadline} {
		task := filepath.Join(delayed.tasks, id)
		if err := os.MkdirAll(task, 0755); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(filepath.Join(task, "status.json"), status{State: "retry-wait", RetryAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	live("done", "in_progress", "stale processing status", map[string]int{"running": 1})
	for _, r := range []jobStatus{
		{JobID: "done", State: "completed", Outcome: "succeeded", Tasks: map[string]int{"succeeded": 1}},
		{JobID: "bad", State: "completed", Outcome: "rejected", Message: "unknown job.yaml key"},
	} {
		if err := l.queueDelivery(t.Context(), r); err != nil {
			t.Fatal(err)
		}
		if err := l.deliver(t.Context(), r.JobID); err != nil {
			t.Fatal(err)
		}
	}
	want := `Pending (2)
  "inbox/new project": awaiting intake
  "processing/waiting": 2 queued; resource request exceeds worker limits
In progress (3)
  "processing/active": 1 running, 2 queued; awaiting admission
  "processing/blocked": 1 blocked; POSIX cleanup cannot be verified
  "processing/delayed": 2 retry-wait; retry not before ` + deadline.Format(time.RFC3339) + `
Completed (2)
  "outbox/bad": rejected; unknown job.yaml key
  "outbox/done": succeeded; 1 succeeded
`
	if got := spoolStatus(t, root); got != want {
		t.Fatalf("status:\n%s\nwant:\n%s", got, want)
	}
}

func TestWriteStatusShowsClaimedFile(t *testing.T) {
	root := t.TempDir()
	w := worker{layout: testLayout(t, root)}
	const yaml = "command: [echo, hello]\n"
	source, id := createJobFile(t, w.layout, yaml)
	staged, err := w.stageJobFile(id, source)
	if err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(w.intake, "empty-wrapper")
	if err := os.Mkdir(empty, 0755); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("Pending (1)\n  %q: awaiting intake\nIn progress (0)\nCompleted (0)\n", filepath.Join(processingDir, metadataDir, "incoming", id))
	if got := spoolStatus(t, root); got != want {
		t.Fatalf("status:\n%s\nwant:\n%s", got, want)
	}
	if data, err := os.ReadFile(filepath.Join(staged, "job.yaml")); err != nil || string(data) != yaml {
		t.Fatalf("status changed or moved the job file: %q, %v", data, err)
	}
	if entries, err := os.ReadDir(empty); err != nil || len(entries) != 0 {
		t.Fatalf("status changed the empty wrapper: %v, %v", entries, err)
	}
	assertAbsent(t, filepath.Join(w.processing, id))
}

func TestWriteStatusDoesNotPublishFinishedAttempt(t *testing.T) {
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
	if got := spoolStatus(t, root); !strings.Contains(got, "Pending (1)") || !strings.Contains(got, "1 queued") {
		t.Fatalf("newly registered job should be pending:\n%s", got)
	}
	j, err := w.discoverJob(t.Context(), p.project)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := w.startAttempt(t.Context(), j, j.pending[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.runAttempt(t.Context(), attempt); err != nil {
		t.Fatal(err)
	}
	live := filepath.Join(p.meta, "status.json")
	if err := os.Remove(live); err != nil {
		t.Fatal(err)
	}
	if got := spoolStatus(t, root); !strings.Contains(got, "In progress (1)") || !strings.Contains(got, "1 succeeded; awaiting outbox publication") || !strings.Contains(got, "Completed (0)") {
		t.Fatalf("finished attempt is not a committed completion:\n%s", got)
	}
	assertAbsent(t, live)
	assertAbsent(t, w.deliveryDir(p.id))
	assertAbsent(t, filepath.Dir(outboxStatus(root, p.id)))
}

func spoolStatus(t *testing.T, root string) string {
	t.Helper()
	var text strings.Builder
	if err := WriteStatus(root, &text); err != nil {
		t.Fatal(err)
	}
	return text.String()
}
