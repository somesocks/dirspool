package spool

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const intakeReceipt = "intake.json"

type inboxClaim struct {
	Token     string `json:"token"`
	Directory bool   `json:"directory"`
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
		return inboxClaim{}, fmt.Errorf("claim inbox submission: %w", err)
	}
	return c, nil
}

func (w worker) resumeClaims(ctx context.Context) error {
	if exists, err := existingDir(w.claims); err != nil || !exists {
		return err
	}
	if err := w.cleanRetiredClaim(); err != nil {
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
		} else if !exists {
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
	if err := syncDir(dir); err != nil {
		return err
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
		return w.retireClaim(dir)
	}
	if exists, err := existingDir(filepath.Join(w.deliveryDir(id), "project")); err != nil {
		return err
	} else if exists {
		r, err := w.deliveryRecord(id)
		if err != nil || r.TransferID != c.Token || r.Outcome != "rejected" {
			return fmt.Errorf("%s: job ID collision", deliveryPath(id))
		}
		return w.retireClaim(dir)
	}
	if err := ensureDir(w.intake); err != nil {
		return err
	}
	staged := newProject(w.intake, id)
	if err := removeCopiedTree(staged.dir); err != nil {
		return err
	}
	source := c.payload(dir)
	if c.Directory {
		if err := copyProject(ctx, source, staged.dir, false); err != nil {
			return err
		}
	} else {
		info, err := os.Lstat(source)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("claimed job %s is not a regular file", id)
		}
		if err := ensureDir(staged.dir); err != nil {
			return err
		}
		if err := copyProjectFile(ctx, source, filepath.Join(staged.dir, "job.yaml"), info); err != nil {
			return err
		}
	}
	if err := syncDir(staged.dir); err != nil {
		return err
	}
	if err := syncDir(w.intake); err != nil {
		return err
	}
	def, rejection := LoadSubmission(staged.dir)
	if rejection != nil {
		var invalid *projectRejection
		if !errors.As(rejection, &invalid) {
			return rejection
		}
	} else if !w.limits.Fits(def.Resources) {
		rejection = w.limitError(def.Resources)
	}
	if rejection != nil {
		r := jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: rejection.Error(), TransferID: c.Token}
		if err := w.queueDelivery(ctx, r); err != nil {
			return err
		}
		fmt.Fprintf(w.diagnostics, "rejected submission %s: %s; queued for delivery at %s\n", id, rejection, deliveryPath(id))
	} else {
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
	return w.retireClaim(dir)
}

func (w worker) retireClaim(dir string) error {
	// Rename before deleting, so a partially deleted claim is never read
	// as an uncommitted submission on restart.
	if err := renameNoReplace(dir, w.retired); err != nil {
		return err
	}
	return w.cleanRetiredClaim()
}

func (w worker) cleanRetiredClaim() error {
	if err := syncDir(filepath.Dir(w.retired)); err != nil {
		return err
	}
	if err := syncDir(w.claims); err != nil {
		return err
	}
	if err := removeCopiedTree(w.retired); err != nil {
		return err
	}
	return syncDir(filepath.Dir(w.retired))
}
