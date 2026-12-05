package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	processingDir = "processing"
	incomingDir   = "incoming"
	outgoingDir   = "outgoing"
	trashDir      = "trash"
)

type layout struct {
	inbox, processing, outbox, outtake string
	meta, intake, intakePending        string
	claims, inboxTrash                 string
	outboxStage, processingTrash       string
	workerID                           string
}

func layoutAt(root string) layout {
	return layoutFor(filepath.Join(root, "inbox"), filepath.Join(root, processingDir), filepath.Join(root, "outbox"))
}

func layoutFor(inbox, processing, outbox string) layout {
	meta := filepath.Join(processing, metadataDir)
	return layout{
		inbox: inbox, processing: processing, outbox: outbox, outtake: filepath.Join(meta, outgoingDir),
		meta: meta, intake: filepath.Join(meta, incomingDir), intakePending: filepath.Join(meta, "intake-pending"),
		processingTrash: filepath.Join(meta, trashDir),
	}
}

func (l layout) withWorkerID(id string) layout {
	l.workerID = id
	inboxState := filepath.Join(l.inbox, metadataDir, id)
	l.claims = filepath.Join(inboxState, outgoingDir)
	l.inboxTrash = filepath.Join(inboxState, trashDir)
	l.outboxStage = filepath.Join(l.outbox, metadataDir, id, incomingDir)
	return l
}

// prepareWorkerDir creates only the directories needed to acquire the lock.
// Initialize the rest of the worker state after taking that lock.
func (l layout) prepareWorkerDir() error {
	if err := ensureDir(l.processing); err != nil {
		return err
	}
	return ensureDir(l.meta)
}

func isProcessingJob(entry os.DirEntry) bool {
	return entry.IsDir() && !isMetadataDir(entry.Name())
}

// A processing mount may be case-insensitive (for example, on macOS).
func isMetadataDir(name string) bool { return strings.EqualFold(name, metadataDir) }

type jobStatus struct {
	JobID      string         `json:"job_id"`
	State      string         `json:"state"`
	Outcome    string         `json:"outcome,omitempty"`
	Message    string         `json:"message,omitempty"`
	Tasks      map[string]int `json:"tasks,omitempty"`
	TransferID string         `json:"transfer_id,omitempty"`
}

func (l layout) completionPublished(id string) (bool, error) {
	_, found, err := l.completedProject(id)
	return found, err
}

// Only older processing projects can be completed in place. New ones have
// a local intake receipt and never need to consult the outbox for admission.
func (l layout) legacyCompletion(p *project) (bool, error) {
	if present, err := entryExists(filepath.Join(p.meta, intakeReceipt)); err != nil || present {
		return false, err
	}
	info, err := os.Lstat(filepath.Join(l.outbox, p.id, "project"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return false, err
	}
	return l.completionPublished(p.id)
}

// A historical completion may still have the original relative link. Read
// that format, but never treat it as permission to remove the local project.
func (l layout) completedProject(id string) (string, bool, error) {
	dir := filepath.Join(l.outbox, id)
	if exists, err := existingDir(dir); err != nil || !exists {
		return "", false, err
	}
	var record jobStatus
	if err := readJSON(filepath.Join(dir, "status.json"), &record); err != nil {
		return "", false, err
	}
	if record.JobID != id || record.State != "completed" || (!acceptedOutcome(record.Outcome) && record.Outcome != "rejected") {
		return "", false, fmt.Errorf("outbox/%s is not a completion for its processing project", id)
	}
	path := filepath.Join(dir, "project")
	info, err := os.Lstat(path)
	if err != nil {
		return "", false, err
	}
	if !info.IsDir() {
		target, err := os.Readlink(path)
		if err != nil || target != projectLink(id) || record.TransferID != "" || record.Outcome == "rejected" {
			return "", false, fmt.Errorf("outbox/%s has an invalid project", id)
		}
		path = filepath.Join(l.processing, id)
	}
	if record.Outcome == "rejected" {
		return "", false, fmt.Errorf("outbox/%s is a rejected submission and has no runnable project", id)
	}
	return path, true, nil
}

func acceptedOutcome(outcome string) bool {
	return outcome == "succeeded" || outcome == "failed" || outcome == "cancelled"
}

func projectLink(id string) string { return filepath.Join("..", "..", "processing", id) }
