package spool

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func (l layout) deliveryDir(id string) string { return filepath.Join(l.outtake, id) }

func deliveryPath(id string) string {
	return filepath.Join(processingDir, metadataDir, outgoingDir, id)
}

func (l layout) deliveryRecord(id string) (jobStatus, error) {
	var r jobStatus
	dir := l.deliveryDir(id)
	err := readJSON(filepath.Join(dir, "delivery.json"), &r)
	state := "in_progress"
	if errors.Is(err, os.ErrNotExist) {
		// An interrupted rename may have left the publication record
		// prepared. In private outtake this is still an undelivered job.
		err = readJSON(filepath.Join(dir, "status.json"), &r)
		state = "completed"
	}
	if err != nil {
		return r, err
	}
	if r.JobID != id || !validJobID(r.TransferID) || r.State != state || (!acceptedOutcome(r.Outcome) && r.Outcome != "rejected") {
		return r, fmt.Errorf("invalid outtake record for %s", id)
	}
	r.State = "in_progress"
	return r, nil
}

// The project rename is the local handoff. Until it happens, the source is
// still the authority; the empty wrapper can be discarded after a crash.
func (l layout) queueDelivery(ctx context.Context, r jobStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := l.processing
	if r.Outcome == "rejected" {
		parent = l.intake
	}
	if r.TransferID == "" {
		r.TransferID = rand.Text()
	}
	dir := l.deliveryDir(r.JobID)
	if err := os.Mkdir(dir, 0755); err != nil {
		return err
	}
	if err := syncDir(l.outtake); err != nil {
		return err
	}
	r.State = "in_progress" // Only the outbox commit means completed.
	if err := writeJSON(filepath.Join(dir, "delivery.json"), r); err != nil {
		return err
	}
	if err := renameNoReplace(filepath.Join(parent, r.JobID), filepath.Join(dir, "project")); err != nil {
		return fmt.Errorf("move project into local outtake: %w", err)
	}
	return errors.Join(syncDir(dir), syncDir(parent))
}

func (w worker) recoverOuttake() error {
	legacy := filepath.Join(w.meta, "publication")
	if present, err := entryExists(legacy); err != nil {
		return err
	} else if present {
		return errors.New("unfinished legacy outbox publication; finish it with the previous version before upgrading")
	}
	entries, err := os.ReadDir(w.outtake)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		dir := w.deliveryDir(entry.Name())
		if !entry.IsDir() || !validJobID(entry.Name()) {
			return fmt.Errorf("invalid local outtake entry %s", dir)
		}
		if present, err := existingDir(filepath.Join(dir, "project")); err != nil {
			return err
		} else if !present {
			if err := removeCopiedTree(dir); err != nil {
				return err
			}
		} else if err := syncDir(dir); err != nil {
			return err
		}
	}
	if err := syncDir(w.outtake); err != nil {
		return err
	}
	if err := syncDir(w.processing); err != nil {
		return err
	}
	if present, err := existingDir(w.intake); err != nil {
		return err
	} else if present {
		if err := syncDir(w.intake); err != nil {
			return err
		}
	}
	if present, err := existingDir(w.processingTrash); err != nil || !present {
		return err
	}
	trash, err := os.ReadDir(w.processingTrash)
	if err != nil || len(trash) == 0 {
		return err
	}
	if err := syncDir(w.processingTrash); err != nil {
		return err
	}
	for _, entry := range trash {
		if err := w.removeRetiredDelivery(filepath.Join(w.processingTrash, entry.Name())); err != nil {
			fmt.Fprintf(w.diagnostics, "warning: clean processing trash %s: %v\n", entry.Name(), err)
		}
	}
	return nil
}

func (l layout) deliver(ctx context.Context, id string) error {
	r, err := l.deliveryRecord(id)
	if err != nil {
		return err
	}
	// Outbox availability matters only to delivery, not to local intake.
	if err := ensureDir(l.outbox); err != nil {
		return err
	}
	r.State = "completed"
	final := filepath.Join(l.outbox, id)
	stage := filepath.Join(l.outboxStage, r.TransferID)
	committed, err := publishedTransfer(final, r)
	if err != nil {
		return err
	}
	if !committed {
		if err := l.prepareDeliveryMove(ctx, r); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := renameNoReplace(l.deliveryDir(id), final); err == nil {
			if err := syncDir(l.outbox); err != nil {
				return err
			}
			return syncDir(l.outtake)
		} else if !errors.Is(err, unix.EXDEV) {
			return publishRenameError(id, err)
		}
		if err := l.copyToOutbox(ctx, stage, r); err != nil {
			return errors.Join(err, removeCopiedTree(stage))
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(err, removeCopiedTree(stage))
		}
		// A completed entry is a nonempty directory. Ordinary directory
		// rename on the outbox mount cannot overwrite another completion.
		if err := os.Rename(stage, final); err != nil {
			return errors.Join(publishRenameError(id, err), removeCopiedTree(stage))
		}
	}
	if err := errors.Join(syncDir(l.outbox), syncDir(l.outboxStage)); err != nil {
		return err
	}
	// Rename the queue entry before deleting any bytes. Restart must never
	// mistake a partial removal for a project that still needs delivery.
	if err := ensureDir(l.processingTrash); err != nil {
		return err
	}
	trash := filepath.Join(l.processingTrash, r.TransferID)
	if err := renameNoReplace(l.deliveryDir(id), trash); err != nil {
		return err
	}
	if err := errors.Join(syncDir(l.processingTrash), syncDir(l.outtake)); err != nil {
		return err
	}
	return l.removeRetiredDelivery(trash)
}

// Prepare the exact public wrapper in private outtake. The status file
// becomes authoritative only when the entire wrapper is renamed into outbox.
func (l layout) prepareDeliveryMove(ctx context.Context, r jobStatus) error {
	dir := l.deliveryDir(r.JobID)
	if err := syncProject(ctx, filepath.Join(dir, "project")); err != nil {
		return err
	}
	// A crash can leave commitJSON's temporary files behind. This entire
	// wrapper will become public, so discard them before preparing it again.
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), jsonTempPrefix) {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	if err := writeJSON(filepath.Join(dir, "status.json"), r); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(dir, "delivery.json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDir(dir)
}

func publishRenameError(id string, err error) error {
	if errors.Is(err, os.ErrExist) || errors.Is(err, unix.ENOTEMPTY) {
		return fmt.Errorf("publish outbox/%s: job ID collision: %w", id, err)
	}
	return fmt.Errorf("publish outbox/%s: %w", id, err)
}

func (l layout) removeRetiredDelivery(path string) error {
	if err := removeCopiedTree(path); err != nil {
		return err
	}
	return syncDir(l.processingTrash)
}

func publishedTransfer(final string, r jobStatus) (bool, error) {
	if present, err := existingDir(final); err != nil || !present {
		return false, err
	}
	var have jobStatus
	var verifyErr error
	if err := readJSON(filepath.Join(final, "status.json"), &have); err != nil || have.JobID != r.JobID || have.State != r.State || have.Outcome != r.Outcome || have.TransferID != r.TransferID {
		verifyErr = fmt.Errorf("publish outbox/%s: job ID collision", r.JobID)
	} else if exists, err := existingDir(filepath.Join(final, "project")); err != nil || !exists {
		verifyErr = errors.Join(fmt.Errorf("publish outbox/%s: committed project is missing or invalid", r.JobID), err)
	}
	if verifyErr != nil {
		// A consumer may have removed the entry. Republish only from the
		// intact queue item, never from a partially deleted retired copy.
		if stillPresent, err := entryExists(final); err != nil || stillPresent {
			return false, errors.Join(verifyErr, err)
		}
		return false, nil
	}
	return true, nil
}

func (l layout) copyToOutbox(ctx context.Context, stage string, r jobStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, dir := range []string{filepath.Join(l.outbox, metadataDir), filepath.Dir(l.outboxStage), l.outboxStage} {
		if err := ensureDir(dir); err != nil {
			return err
		}
	}
	if err := removeCopiedTree(stage); err != nil {
		return err
	}
	if err := ensureDir(stage); err != nil {
		return err
	}
	source := filepath.Join(l.deliveryDir(r.JobID), "project")
	if err := copyProject(ctx, source, filepath.Join(stage, "project"), false); err != nil {
		return fmt.Errorf("copy project to outbox: %w", err)
	}
	return writeJSON(filepath.Join(stage, "status.json"), r)
}
