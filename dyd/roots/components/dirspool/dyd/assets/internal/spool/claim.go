package spool

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"dirspool/internal/job"
	"golang.org/x/sys/unix"
)

const intakeReceipt = "intake.json"

type inboxClaim struct {
	Token     string    `json:"token"`
	Name      string    `json:"name"`
	ClaimedAt time.Time `json:"claimed_at"`
	Directory bool      `json:"directory,omitempty"` // Authoritative once Moving is set.
	Moving    bool      `json:"moving,omitempty"`    // The payload may already be in local intake.
	Validated bool      `json:"validated,omitempty"` // A moved payload may now contain our metadata.
}

func claimPayload(dir string) string { return filepath.Join(dir, "payload") }

func readClaim(dir string) (inboxClaim, error) {
	var c inboxClaim
	if err := readJSON(filepath.Join(dir, "claim.json"), &c); err != nil {
		return c, err
	}
	if c.Token != filepath.Base(dir) || !validJobID(c.Token) || !validJobID(c.Name) || c.ClaimedAt.IsZero() || (c.Validated && !c.Moving) {
		return c, fmt.Errorf("invalid inbox claim record at %s", dir)
	}
	return c, nil
}

// Derive the public ID from the actual claimed entry. Another worker and a
// producer may have removed and reused the visible name since the scan.
func (c *inboxClaim) identify(info os.FileInfo) (string, error) {
	mode := os.FileMode(0)
	if info != nil {
		mode = info.Mode()
		if c.Moving && c.Directory != info.IsDir() {
			return "", fmt.Errorf("claimed submission %q changed type", c.Name)
		}
		c.Directory = info.IsDir()
	} else if c.Directory {
		mode = os.ModeDir
	}
	base, ok := submissionName(c.Name, mode)
	if !ok {
		return "", fmt.Errorf("claimed entry %q is not a submission", c.Name)
	}
	return jobIDAtClaim(base, c.ClaimedAt), nil
}

func (w worker) claimSubmission(ctx context.Context, source string, at time.Time) error {
	c, err := w.stageClaim(source, at)
	if err != nil || c.Token == "" {
		return err
	}
	return w.finishClaim(ctx, c)
}

// A zero claim with no error means the visible submission was already taken.
func (w worker) stageClaim(source string, at time.Time) (inboxClaim, error) {
	for _, dir := range []string{filepath.Join(w.inbox, metadataDir), filepath.Dir(w.claims), w.claims} {
		if err := ensureDir(dir); err != nil {
			return inboxClaim{}, err
		}
	}
	c := inboxClaim{Token: rand.Text(), Name: filepath.Base(source), ClaimedAt: at.UTC()}
	dir := filepath.Join(w.claims, c.Token)
	if err := os.Mkdir(dir, 0755); err != nil {
		return inboxClaim{}, err
	}
	if err := syncDir(w.claims); err != nil {
		return inboxClaim{}, err
	}
	if err := writeJSON(filepath.Join(dir, "claim.json"), c); err != nil {
		return inboxClaim{}, err
	}
	won, err := renameInboxPayload(source, claimPayload(dir), os.Rename)
	if err != nil {
		return inboxClaim{}, err // Leave the wrapper for intake recovery.
	}
	if !won {
		return inboxClaim{}, w.retireClaim(dir)
	}
	return c, nil
}

// dest is inside a newly created private wrapper. Nobody else can publish
// there, so ordinary atomic rename is sufficient even on a shared mount.
func renameInboxPayload(source, dest string, rename func(string, string) error) (bool, error) {
	renameErr := rename(source, dest)
	if renameErr == nil {
		return true, nil
	}
	if present, err := entryExists(dest); err != nil {
		return false, &inboxIOError{fmt.Errorf("check outcome of inbox claim: %w", errors.Join(renameErr, err))}
	} else if present {
		return true, nil // The server performed the rename despite the error.
	}
	if errors.Is(renameErr, os.ErrNotExist) {
		return false, nil
	}
	return false, &inboxIOError{fmt.Errorf("claim inbox submission: %w", renameErr)}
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
		token := entry.Name()
		if !entry.IsDir() || !validJobID(token) {
			return fmt.Errorf("invalid inbox claim %q", token)
		}
		dir := filepath.Join(w.claims, token)
		c, err := readClaim(dir)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			// No file can have been claimed before its record was durable.
			if exists, err := entryExists(claimPayload(dir)); err != nil || exists {
				return errors.Join(errors.New("inbox claim has no record"), err)
			}
			if err := w.retireClaim(dir); err != nil {
				return err
			}
			continue
		}
		if exists, err := entryExists(claimPayload(dir)); err != nil {
			return err
		} else if !exists && !c.Moving {
			if err := w.retireClaim(dir); err != nil {
				return err
			}
			continue
		}
		if err := w.finishClaim(ctx, c); err != nil {
			return fmt.Errorf("finish inbox claim %s: %w", token, err)
		}
	}
	return nil
}

func (w worker) finishClaim(ctx context.Context, c inboxClaim) error {
	dir := filepath.Join(w.claims, c.Token)
	info, err := os.Lstat(claimPayload(dir))
	if err != nil && !(c.Moving && errors.Is(err, os.ErrNotExist)) {
		return err
	}
	id, err := c.identify(info)
	if err != nil {
		return err
	}
	if info != nil {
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
		return w.finishClaimRetirement(dir, id)
	}
	if exists, err := existingDir(filepath.Join(w.deliveryDir(id), "project")); err != nil {
		return err
	} else if exists {
		r, err := w.deliveryRecord(id)
		if err != nil || r.TransferID != c.Token || r.Outcome != "rejected" {
			return fmt.Errorf("%s: job ID collision", deliveryPath(id))
		}
		return w.finishClaimRetirement(dir, id)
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
	return w.finishClaimRetirement(dir, id)
}

func (w worker) finishClaimRetirement(dir, id string) error {
	if err := w.retireClaim(dir); err != nil {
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
	source := claimPayload(claimDir)
	info, err := os.Lstat(source)
	if err == nil {
		if _, err := c.identify(info); err != nil {
			return false, err
		}
	}
	dest := staged
	if !c.Directory {
		dest = filepath.Join(staged, "job.yaml")
	}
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
	// This slot is private to the worker. Never replace a previous claim
	// left there, even if its deletion got as far as emptying the directory.
	if exists, err := entryExists(w.inboxTrash); err != nil || exists {
		if err == nil {
			err = fmt.Errorf("%s already exists", w.inboxTrash)
		}
		return &inboxIOError{err}
	}
	if err := os.Rename(dir, w.inboxTrash); err != nil {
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
