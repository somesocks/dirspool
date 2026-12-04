package spool

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"dirspool/internal/job"
	"golang.org/x/sys/unix"
)

const intakeReceipt = "intake.json"

type inboxClaim struct {
	Token     string `json:"token"`
	Directory bool   `json:"directory"`
	Moving    bool   `json:"moving,omitempty"`    // The payload may already be in local intake.
	Validated bool   `json:"validated,omitempty"` // A moved payload may now contain our metadata.
}

func (c inboxClaim) payload(dir string) string {
	if c.Directory {
		return filepath.Join(dir, "project")
	}
	return filepath.Join(dir, "job.yaml")
}

func (w worker) claimSubmission(ctx context.Context, id, source string, directory bool) error {
	c, err := w.stageClaim(id, source, directory)
	if err != nil {
		return err
	}
	return w.finishClaim(ctx, id, c)
}

func (w worker) stageClaim(id, source string, directory bool) (inboxClaim, error) {
	if err := ensureDir(filepath.Dir(w.claims)); err != nil {
		return inboxClaim{}, err
	}
	if err := ensureDir(w.claims); err != nil {
		return inboxClaim{}, err
	}
	dir := filepath.Join(w.claims, id)
	if err := os.Mkdir(dir, 0755); err != nil {
		return inboxClaim{}, err
	}
	if err := syncDir(w.claims); err != nil {
		return inboxClaim{}, err
	}
	c := inboxClaim{Token: rand.Text(), Directory: directory}
	if err := writeJSON(filepath.Join(dir, "claim.json"), c); err != nil {
		return inboxClaim{}, err
	}
	if err := renameNoReplace(source, c.payload(dir)); err != nil {
		return inboxClaim{}, &inboxIOError{fmt.Errorf("claim inbox submission: %w", err)}
	}
	return c, nil
}

func (w worker) resumeClaims(ctx context.Context) error {
	if exists, err := existingDir(w.claims); err != nil || !exists {
		return err
	}
	if err := w.cleanInboxTrash(); err != nil {
		return err
	}
	entries, err := os.ReadDir(w.claims)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := entry.Name()
		if !entry.IsDir() || !validJobID(id) {
			return fmt.Errorf("invalid inbox claim %q", id)
		}
		dir := filepath.Join(w.claims, id)
		var c inboxClaim
		if err := readJSON(filepath.Join(dir, "claim.json"), &c); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			// No file can have been claimed before its record was durable.
			for _, name := range []string{"project", "job.yaml"} {
				if exists, err := entryExists(filepath.Join(dir, name)); err != nil || exists {
					return errors.Join(errors.New("inbox claim has no record"), err)
				}
			}
			if err := w.retireClaim(dir); err != nil {
				return err
			}
			continue
		}
		if !validJobID(c.Token) {
			return fmt.Errorf("invalid inbox claim token for %s", id)
		}
		if exists, err := entryExists(c.payload(dir)); err != nil {
			return err
		} else if !exists && !c.Moving {
			if err := w.retireClaim(dir); err != nil {
				return err
			}
			continue
		}
		if err := w.finishClaim(ctx, id, c); err != nil {
			return fmt.Errorf("finish inbox claim %s: %w", id, err)
		}
	}
	return nil
}

func (w worker) finishClaim(ctx context.Context, id string, c inboxClaim) error {
	dir := filepath.Join(w.claims, id)
	if present, err := entryExists(c.payload(dir)); err != nil {
		return err
	} else if present {
		// Make the initial inbox claim durable before advancing it. If the
		// payload already moved to intake, sync that destination first.
		if err := syncDir(dir); err != nil {
			return err
		}
	}
	if err := syncDir(w.inbox); err != nil {
		return err
	}
	p := newProject(w.processing, id)
	if exists, err := existingDir(p.dir); err != nil {
		return err
	} else if exists {
		var token string
		if err := readJSON(filepath.Join(p.meta, intakeReceipt), &token); err != nil || token != c.Token {
			return fmt.Errorf("processing/%s: job ID collision", id)
		}
		if err := syncDir(w.processing); err != nil {
			return err
		}
		if err := syncDir(w.intake); err != nil {
			return err
		}
		return w.finishClaimRetirement(id)
	}
	if exists, err := existingDir(filepath.Join(w.deliveryDir(id), "project")); err != nil {
		return err
	} else if exists {
		r, err := w.deliveryRecord(id)
		if err != nil || r.TransferID != c.Token || r.Outcome != "rejected" {
			return fmt.Errorf("%s: job ID collision", deliveryPath(id))
		}
		return w.finishClaimRetirement(id)
	}
	if err := ensureDir(w.intake); err != nil {
		return err
	}
	staged := newProject(w.intake, id)
	moved, err := stageClaimProject(ctx, dir, staged.dir, &c)
	if err != nil {
		return err
	}
	var def job.Definition
	var rejection error
	if moved && c.Validated {
		// Intake may already have created its reserved .dirspool directory.
		// The claim proves this project passed validation before that write.
		def, err = job.Load(filepath.Join(staged.dir, "job.yaml"))
		if err != nil {
			return fmt.Errorf("resume validated claim %s: %w", id, err)
		}
	} else {
		def, rejection = LoadSubmission(staged.dir)
		if rejection != nil {
			var invalid *projectRejection
			if !errors.As(rejection, &invalid) {
				return rejection
			}
		} else if !w.limits.Fits(def.Resources) {
			rejection = w.limitError(def.Resources)
		}
	}
	// Persist the gate before exposing a processing or outtake entry. If
	// inbox retirement fails, neither execution nor delivery may consume it.
	if err := w.holdIntakeGate(id); err != nil {
		return err
	}
	if rejection != nil {
		r := jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: rejection.Error(), TransferID: c.Token}
		if err := w.queueDelivery(ctx, r); err != nil {
			return err
		}
		fmt.Fprintf(w.diagnostics, "rejected submission %s: %s; queued for delivery at %s\n", id, rejection, deliveryPath(id))
	} else {
		if moved && !c.Validated {
			c.Validated = true
			if err := writeJSON(filepath.Join(dir, "claim.json"), c); err != nil {
				return err
			}
		}
		if err := staged.saveManifest(def); err != nil {
			return err
		}
		if err := writeJSON(filepath.Join(staged.meta, intakeReceipt), c.Token); err != nil {
			return err
		}
		if err := renameNoReplace(staged.dir, p.dir); err != nil {
			return fmt.Errorf("promote job to processing: %w", err)
		}
		if err := errors.Join(syncDir(w.processing), syncDir(w.intake)); err != nil {
			return err
		}
	}
	return w.finishClaimRetirement(id)
}

func (w worker) finishClaimRetirement(id string) error {
	if err := w.retireClaim(filepath.Join(w.claims, id)); err != nil {
		return err
	}
	return w.releaseIntakeGate(id)
}

// stageClaimProject keeps the claim record on the inbox mount until the
// local commit. A missing source with a move intent means the local stage
// holds the only copy; never clear it as an interrupted cross-mount copy.
func stageClaimProject(ctx context.Context, claimDir, staged string, c *inboxClaim) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	source := c.payload(claimDir)
	dest := staged
	if !c.Directory {
		dest = filepath.Join(staged, "job.yaml")
	}
	info, err := os.Lstat(source)
	if errors.Is(err, os.ErrNotExist) && c.Moving {
		info, err = os.Lstat(dest)
		if err != nil {
			return false, fmt.Errorf("locate moved inbox payload: %w", err)
		}
		if (c.Directory && !info.IsDir()) || (!c.Directory && !info.Mode().IsRegular()) {
			return false, fmt.Errorf("invalid moved inbox payload %s", dest)
		}
		return true, syncMovedClaim(ctx, claimDir, staged)
	}
	if err != nil {
		return false, err
	}
	if (c.Directory && !info.IsDir()) || (!c.Directory && !info.Mode().IsRegular()) {
		return false, fmt.Errorf("invalid claimed inbox payload %s", source)
	}
	if err := removeCopiedTree(staged); err != nil {
		return false, err
	}
	if !c.Directory {
		if err := ensureDir(staged); err != nil {
			return false, err
		}
	}
	c.Moving = true
	c.Validated = false
	if err := writeJSON(filepath.Join(claimDir, "claim.json"), c); err != nil {
		return false, err
	}
	if err := renameNoReplace(source, dest); err == nil {
		return true, syncMovedClaim(ctx, claimDir, staged)
	} else if !errors.Is(err, unix.EXDEV) {
		if errors.Is(err, os.ErrExist) {
			return false, fmt.Errorf("move inbox payload into local intake: %w", err)
		}
		return false, &inboxIOError{fmt.Errorf("move inbox payload into local intake: %w", err)}
	}
	if c.Directory {
		err = copyProject(ctx, source, dest, false)
	} else {
		err = copyProjectFile(ctx, source, dest, info)
	}
	if err != nil {
		return false, err
	}
	return false, errors.Join(syncDir(staged), syncDir(filepath.Dir(staged)))
}

func syncMovedClaim(ctx context.Context, claimDir, staged string) error {
	if err := syncProject(ctx, staged); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(staged)); err != nil {
		return err
	}
	return syncDir(claimDir)
}

func (w worker) retireClaim(dir string) error {
	// Rename before deleting, so a partially deleted claim is never read
	// as an uncommitted submission on restart.
	if err := renameNoReplace(dir, w.inboxTrash); err != nil {
		return &inboxIOError{fmt.Errorf("retire inbox claim: %w", err)}
	}
	return w.cleanInboxTrash()
}

func (w worker) cleanInboxTrash() error {
	if err := syncDir(filepath.Dir(w.inboxTrash)); err != nil {
		return err
	}
	if err := syncDir(w.claims); err != nil {
		return err
	}
	if err := removeCopiedTree(w.inboxTrash); err != nil {
		return err
	}
	return syncDir(filepath.Dir(w.inboxTrash))
}
