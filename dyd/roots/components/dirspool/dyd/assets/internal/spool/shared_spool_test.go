package spool

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dirspool/internal/backend"
	"golang.org/x/sys/unix"
)

func TestSharedInboxClaimHasOneOwner(t *testing.T) {
	root := t.TempDir()
	inbox, outbox := filepath.Join(root, "inbox"), filepath.Join(root, "outbox")
	if err := ensureDir(inbox); err != nil {
		t.Fatal(err)
	}
	a := initializeTestWorker(t, layoutFor(inbox, filepath.Join(root, "a"), outbox))
	b := initializeTestWorker(t, layoutFor(inbox, filepath.Join(root, "b"), outbox))
	if a.workerID == b.workerID {
		t.Fatalf("distinct processing directories have the same worker ID %q", a.workerID)
	}
	const yaml = "command: [echo, hello]\n"
	source := filepath.Join(inbox, "example.job.yaml")
	if err := os.WriteFile(source, []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	// Both workers have seen the same submission, so both try the rename.
	type result struct {
		w     worker
		claim inboxClaim
		err   error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	for _, w := range []worker{a, b} {
		go func() {
			<-start
			c, err := w.stageClaim(source, testClaimTime())
			results <- result{w, c, err}
		}()
	}
	close(start)
	var winner, loser result
	for range 2 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.claim.Token == "" {
			loser = r
		} else {
			winner = r
		}
	}
	if winner.w.workerID == "" || loser.w.workerID == "" {
		t.Fatal("expected exactly one worker to win the claim")
	}
	assertAbsent(t, source)
	payload := claimPayload(filepath.Join(winner.w.claims, winner.claim.Token))
	// The winner goes offline. Its trash and its claim belong to it even
	// as the other worker recovers and drains the shared inbox.
	if err := os.Mkdir(winner.w.inboxTrash, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inbox, "other.job.yaml"), []byte("command: [echo, other]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	rows, err := loser.w.statusRows()
	if err != nil || len(rows) != 1 || rows[0].path != filepath.Join("inbox", "other.job.yaml") {
		t.Fatalf("loser's status shows more than the visible submission: %+v, %v", rows, err)
	}
	wantRun := func(command string) backend.Runner {
		return runnerFunc(func(ctx context.Context, req backend.Request) (backend.Outcome, error) {
			if got := strings.Join(req.Command, " "); got != command {
				t.Errorf("ran %q; want %q", got, command)
			}
			return succeedRunner.Run(ctx, req)
		})
	}
	runTestWorker(t, loser.w, wantRun("echo other"))
	assertCompletion(t, root, jobIDAtClaim("other", testClaimTime()), "succeeded")
	if data, err := os.ReadFile(payload); err != nil || string(data) != yaml {
		t.Fatalf("loser changed the winning claim: %q, %v", data, err)
	}
	if exists, err := existingDir(winner.w.inboxTrash); err != nil || !exists {
		t.Fatalf("loser cleaned the winner's trash: exists=%t, err=%v", exists, err)
	}

	runTestWorker(t, winner.w, wantRun("echo hello"))
	id := jobIDAtClaim("example", testClaimTime())
	assertCompletion(t, root, id, "succeeded")
	assertAbsent(t, payload)
	assertAbsent(t, winner.w.inboxTrash)
	runTestWorker(t, winner.w, neverRun(t))
	runTestWorker(t, loser.w, neverRun(t))
}

func TestInboxRenameLostReplyChecksPrivatePayload(t *testing.T) {
	root := t.TempDir()
	source, dest := filepath.Join(root, "visible"), filepath.Join(root, "private")
	if err := os.WriteFile(source, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	won, err := renameInboxPayload(source, dest, func(from, to string) error {
		if err := os.Rename(from, to); err != nil {
			return err
		}
		if err := os.WriteFile(from, []byte("replacement"), 0600); err != nil {
			t.Fatal(err)
		}
		return unix.EIO // The server performed the rename, but the reply was lost.
	})
	if err != nil || !won {
		t.Fatalf("rename with lost reply: won=%t, err=%v", won, err)
	}
	for path, want := range map[string]string{source: "replacement", dest: "original"} {
		if data, err := os.ReadFile(path); err != nil || string(data) != want {
			t.Fatalf("%s: %q, %v; want %q", path, data, err, want)
		}
	}
	won, err = renameInboxPayload(source, filepath.Join(root, "absent"), func(string, string) error { return unix.EIO })
	if won || !errors.Is(err, unix.EIO) {
		t.Fatalf("rename with no payload and unexpected error: won=%t, err=%v", won, err)
	}
}

func TestWorkerIDIsNotRegeneratedWhenInvalid(t *testing.T) {
	l := initializeTestWorker(t, layoutAt(t.TempDir())).layout
	path := filepath.Join(l.meta, workerIDFile)
	if err := os.WriteFile(path, []byte("invalid\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := l.initializeWorker(); err == nil || !strings.Contains(err.Error(), "invalid worker ID") {
		t.Fatalf("initialize with invalid identity: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "invalid\n" {
		t.Fatalf("invalid identity was replaced: %q, %v", data, err)
	}
}

func initializeTestWorker(t *testing.T, l layout) worker {
	t.Helper()
	if err := l.prepareWorkerDir(); err != nil {
		t.Fatal(err)
	}
	lock, err := lockWorker(l.meta)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	l, err = l.initializeWorker()
	if err != nil {
		t.Fatal(err)
	}
	return worker{layout: l, diagnostics: io.Discard, limits: serialLimits, claimClock: testClaimTime}
}

func runTestWorker(t *testing.T, w worker, runner backend.Runner) {
	t.Helper()
	lock, err := lockWorker(w.meta)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	l, err := w.layout.initializeWorker()
	if err != nil || l.workerID != w.workerID {
		t.Fatalf("worker ID changed on restart: %q to %q, %v", w.workerID, l.workerID, err)
	}
	w.layout, w.runner = l, runner
	if err := w.recoverStartup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := w.schedule(t.Context(), true); err != nil {
		t.Fatal(err)
	}
}
