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

	"golang.org/x/sys/unix"
)

func TestRetryRequiresPublishedRunnableJob(t *testing.T) {
	t.Run("not-published", func(t *testing.T) {
		root, p := submission(t)
		w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
		if err := w.registerOne("example"); err != nil {
			t.Fatal(err)
		}
		if err := w.queueDelivery(t.Context(), jobStatus{JobID: p.id, State: "completed", Outcome: "succeeded"}); err != nil {
			t.Fatal(err)
		}
		if _, err := Retry(t.Context(), root, p.id); err == nil || !strings.Contains(err.Error(), "no completed entry in outbox/") {
			t.Fatalf("retry = %v; want an unpublished job error", err)
		}
		assertEmptyInbox(t, w.inbox)
	})
	t.Run("rejected", func(t *testing.T) {
		root, p := submission(t)
		if err := os.Remove(filepath.Join(root, "inbox", "example", "job.yaml")); err != nil {
			t.Fatal(err)
		}
		if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
			t.Fatal(err)
		}
		assertCompletion(t, root, p.id, "rejected")
		if _, err := Retry(t.Context(), root, p.id); err == nil || !strings.Contains(err.Error(), "rejected submission") {
			t.Fatalf("retry = %v; want a rejected submission error", err)
		}
		assertEmptyInbox(t, filepath.Join(root, "inbox"))
	})
}

func TestRetryCopiesProjectFiles(t *testing.T) {
	for _, outcome := range []string{"succeeded", "failed", "cancelled"} {
		t.Run(outcome, func(t *testing.T) {
			root, p := completedRetrySource(t, outcome)
			script := filepath.Join(p.dir, "run.sh")
			contents := []byte("#!/bin/sh\necho hello\n")
			if err := os.WriteFile(script, contents, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(script, 0750); err != nil {
				t.Fatal(err)
			}
			mtime := time.Unix(1_000_000_000, 0)
			if err := os.Chtimes(script, mtime, mtime); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("run.sh", filepath.Join(p.dir, "link")); err != nil {
				t.Fatal(err)
			}
			nested := filepath.Join("input", metadataDir)
			if err := os.MkdirAll(filepath.Join(p.dir, nested), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(p.dir, nested, "data"), []byte("user input"), 0644); err != nil {
				t.Fatal(err)
			}

			name, err := Retry(t.Context(), root, p.id)
			if err != nil {
				t.Fatal(err)
			}
			repeated, err := Retry(t.Context(), root, p.id)
			if err != nil || repeated == name {
				t.Fatalf("second retry = %q, %v; want a separate submission", repeated, err)
			}
			copied := filepath.Join(root, "inbox", name)
			assertAbsent(t, filepath.Join(copied, metadataDir))
			if target, err := os.Readlink(filepath.Join(copied, "link")); err != nil || target != "run.sh" {
				t.Fatalf("copied symlink = %q, %v; want run.sh", target, err)
			}
			for _, path := range []string{"job.yaml", "run.sh", filepath.Join(nested, "data")} {
				want, err := os.ReadFile(filepath.Join(p.dir, path))
				if err != nil {
					t.Fatal(err)
				}
				if got, err := os.ReadFile(filepath.Join(copied, path)); err != nil || string(want) != string(got) {
					t.Fatalf("copied %s = %q, %v; want %q", path, got, err, want)
				}
			}
			originalInfo, err := os.Stat(script)
			if err != nil {
				t.Fatal(err)
			}
			if info, err := os.Stat(filepath.Join(copied, "run.sh")); err != nil || info.Mode().Perm() != 0750 || !info.ModTime().Equal(mtime) || os.SameFile(info, originalInfo) {
				t.Fatalf("copied script info = %v, %v; want separate file with original mode and modification time", info, err)
			}
			assertCompletion(t, root, p.id, outcome)
		})
	}
}

func TestRetryCopyFailureLeavesInboxEmpty(t *testing.T) {
	root, p := completedRetrySource(t, "succeeded")
	inputs := filepath.Join(p.dir, "inputs")
	if err := os.Mkdir(inputs, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inputs, "data"), []byte("read-only directory"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(inputs, 0555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(inputs, 0755) })
	if err := unix.Mkfifo(filepath.Join(p.dir, "z-special"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Retry(t.Context(), root, p.id); err == nil || !strings.Contains(err.Error(), "unsupported file type") {
		t.Fatalf("retry = %v; want copy failure", err)
	}
	assertEmptyInbox(t, filepath.Join(root, "inbox"))
	if staged, err := filepath.Glob(filepath.Join(root, "inbox", metadataDir, ".retry-*")); err != nil || len(staged) != 0 {
		t.Fatalf("temporary copies = %v, %v; want none", staged, err)
	}
	if info, err := os.Stat(inputs); err != nil || info.Mode().Perm() != 0555 {
		t.Fatalf("source permissions changed: %v, %v", info, err)
	}
	assertCompletion(t, root, p.id, "succeeded")
}

func TestRetryInterruptedBeforePublication(t *testing.T) {
	root, p := completedRetrySource(t, "succeeded")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Retry(ctx, root, p.id); !errors.Is(err, context.Canceled) {
		t.Fatalf("retry = %v; want cancellation", err)
	}
	assertEmptyInbox(t, filepath.Join(root, "inbox"))
}

func completedRetrySource(t *testing.T, outcome string) (string, taskInstance) {
	t.Helper()
	root, p := submission(t)
	w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	if err := w.queueDelivery(t.Context(), jobStatus{JobID: p.id, State: "completed", Outcome: outcome}); err != nil {
		t.Fatal(err)
	}
	if err := w.deliver(t.Context(), p.id); err != nil {
		t.Fatal(err)
	}
	return root, archivedTask(p)
}

func assertEmptyInbox(t *testing.T, inbox string) {
	t.Helper()
	entries, err := os.ReadDir(inbox)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != metadataDir {
			t.Fatalf("inbox = %v; want no submissions", entries)
		}
	}
}
