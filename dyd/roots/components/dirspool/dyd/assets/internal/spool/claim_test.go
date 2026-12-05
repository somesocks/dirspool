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

func TestResumeInboxClaim(t *testing.T) {
	for _, phase := range []string{"partial-copy", "committed", "in-trash"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard}
			const definition = "command: [echo, hello]\n"
			source, id := createJobFile(t, w.layout, definition)
			claim, err := w.stageClaim(source, testClaimTime())
			if err != nil {
				t.Fatal(err)
			}
			claimDir := filepath.Join(w.claims, claim.Token)
			trash := filepath.Join(w.inbox, metadataDir, w.workerID, "trash")
			if phase == "partial-copy" {
				partial := filepath.Join(w.intake, id)
				if err := os.MkdirAll(partial, 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(partial, "job.yaml"), []byte("command:"), 0644); err != nil {
					t.Fatal(err)
				}
				if got := spoolStatus(t, root); !strings.Contains(got, "Pending (1)") || !strings.Contains(got, "inbox/.dirspool/"+w.workerID+"/outgoing/"+claim.Token) {
					t.Fatalf("interrupted claim status: %s", got)
				}
			} else {
				if err := w.holdIntakeGate(id); err != nil {
					t.Fatal(err)
				}
				p := newProject(w.processing, id)
				if err := os.MkdirAll(p.meta, 0755); err != nil {
					t.Fatal(err)
				}
				if err := ensureDir(w.intake); err != nil {
					t.Fatal(err)
				}
				if err := writeJSON(filepath.Join(p.meta, intakeReceipt), claim.Token); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(p.dir, "job.yaml"), []byte(definition), 0644); err != nil {
					t.Fatal(err)
				}
				if phase == "in-trash" {
					if err := renameNoReplace(claimDir, trash); err != nil {
						t.Fatal(err)
					}
					if err := os.Remove(filepath.Join(trash, "claim.json")); err != nil {
						t.Fatal(err)
					}
				}
			}
			// A producer may reuse the original inbox name while the old
			// claim is still pending. Recovery must not touch the new file.
			const replacement = "command: [echo, replacement]\n"
			if err := os.WriteFile(source, []byte(replacement), 0644); err != nil {
				t.Fatal(err)
			}
			if err := w.resumeClaims(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(source); err != nil || string(got) != replacement {
				t.Fatalf("recovery altered the new submission: %q, %v", got, err)
			}
			if err := os.Remove(source); err != nil {
				t.Fatal(err)
			}
			calls := 0
			runner := runnerFunc(func(_ context.Context, req backend.Request) (backend.Outcome, error) {
				calls++
				if strings.Join(req.Command, " ") != "echo hello" {
					t.Errorf("unexpected command: %q", req.Command)
				}
				return backend.Outcome{Reason: "exit", ExitCode: new(int)}, nil
			})
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, runner); err != nil {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatalf("started %d attempts; want exactly one", calls)
			}
			assertCompletion(t, root, id, "succeeded")
			for _, path := range []string{source, claimDir, trash, filepath.Join(w.processing, id), filepath.Join(w.intake, id)} {
				assertAbsent(t, path)
			}
			if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestResumeMovedInboxClaim(t *testing.T) {
	for _, name := range []string{"example", "example.job.yaml"} {
		for _, phase := range []string{"moved", "validated", "promoted"} {
			t.Run(name+"/"+phase, func(t *testing.T) {
				root := t.TempDir()
				w := worker{layout: testLayout(t, root), limits: serialLimits, diagnostics: io.Discard, claimClock: testClaimTime}
				id := jobIDAtClaim("example", testClaimTime())
				source := filepath.Join(w.inbox, name)
				directory := name == "example"
				input := source
				if directory {
					if err := os.Mkdir(source, 0755); err != nil {
						t.Fatal(err)
					}
					input = filepath.Join(source, "job.yaml")
				}
				if err := os.WriteFile(input, []byte("command: [echo, hello]\n"), 0644); err != nil {
					t.Fatal(err)
				}
				original, err := os.Stat(input)
				if err != nil {
					t.Fatal(err)
				}
				c, err := w.stageClaim(source, testClaimTime())
				if err != nil {
					t.Fatal(err)
				}
				if err := ensureDir(w.intake); err != nil {
					t.Fatal(err)
				}
				dir := filepath.Join(w.claims, c.Token)
				staged := newProject(w.intake, id)
				moved, err := stageClaimProject(t.Context(), dir, staged.dir, &c)
				if err != nil || !moved {
					t.Fatalf("stageClaimProject: moved=%t, err=%v", moved, err)
				}
				assertAbsent(t, claimPayload(dir))
				assertSameFile(t, original, filepath.Join(staged.dir, "job.yaml"))
				if phase != "moved" {
					c.Validated = true
					if err := writeJSON(filepath.Join(dir, "claim.json"), c); err != nil {
						t.Fatal(err)
					}
					// Crash just after creating the otherwise reserved directory.
					if err := ensureDir(staged.meta); err != nil {
						t.Fatal(err)
					}
				}
				if phase == "promoted" {
					if err := writeJSON(filepath.Join(staged.meta, intakeReceipt), c.Token); err != nil {
						t.Fatal(err)
					}
					if err := renameNoReplace(staged.dir, filepath.Join(w.processing, id)); err != nil {
						t.Fatal(err)
					}
				}
				if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, succeedRunner); err != nil {
					t.Fatal(err)
				}
				assertCompletion(t, root, id, "succeeded")
				assertSameFile(t, original, filepath.Join(w.outbox, id, "project", "job.yaml"))
				assertAbsent(t, dir)
				assertAbsent(t, staged.dir)
			})
		}
	}
}

func assertSameFile(t *testing.T, original os.FileInfo, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(original, info) {
		t.Fatalf("%s is a copy, not the original inode", path)
	}
}

func TestResumeRejectedClaimAfterOuttakeHandoff(t *testing.T) {
	root := t.TempDir()
	w := worker{layout: testLayout(t, root), diagnostics: io.Discard, limits: serialLimits}
	const definition = "command: []\n"
	source, id := createJobFile(t, w.layout, definition)
	claim, err := w.stageClaim(source, testClaimTime())
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(w.intake, id)
	if err := os.MkdirAll(stage, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "job.yaml"), []byte(definition), 0644); err != nil {
		t.Fatal(err)
	}
	r := jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: "empty command", TransferID: claim.Token}
	if err := w.holdIntakeGate(id); err != nil {
		t.Fatal(err)
	}
	if err := w.queueDelivery(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	// The inbox claim still exists, but the local outtake owns delivery.
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	if got := assertCompletion(t, root, id, "rejected"); got.TransferID != claim.Token {
		t.Fatalf("restart replaced the queued rejection: %+v", got)
	}
	assertAbsent(t, filepath.Join(w.claims, claim.Token))
	assertAbsent(t, w.deliveryDir(id))
}

func TestLegacyCompletionKeepsLocalProject(t *testing.T) {
	root, p := submission(t)
	w := worker{layout: testLayout(t, root), diagnostics: io.Discard, limits: serialLimits}
	if err := w.registerOne("example"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(p.meta, intakeReceipt)); err != nil {
		t.Fatal(err)
	}
	statusPath := outboxStatus(root, p.id)
	if err := os.Mkdir(filepath.Dir(statusPath), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(projectLink(p.id), filepath.Join(filepath.Dir(statusPath), "project")); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(statusPath, jobStatus{JobID: p.id, State: "completed", Outcome: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	if err := runUntilEmpty(t.Context(), root, io.Discard, serialLimits, neverRun(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(p.dir, "job.yaml")); err != nil {
		t.Fatalf("legacy project was removed: %v", err)
	}
	if _, err := Retry(t.Context(), root, p.id); err != nil {
		t.Fatalf("legacy project cannot be retried: %v", err)
	}
}
