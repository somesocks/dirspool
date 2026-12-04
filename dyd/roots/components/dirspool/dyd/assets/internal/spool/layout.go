package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type layout struct {
	inbox, processing, outbox string
	intake, publication       string
}

func layoutAt(root string) layout {
	return layout{
		inbox: filepath.Join(root, "inbox"), processing: filepath.Join(root, "processing"),
		outbox: filepath.Join(root, "outbox"), intake: filepath.Join(root, metadataDir, "intake"),
		publication: filepath.Join(root, metadataDir, "publication"),
	}
}

func openLayout(root string) (layout, error) {
	l := layoutAt(root)
	for _, dir := range []string{l.inbox, l.processing, l.outbox} {
		if err := ensureDir(dir); err != nil {
			return layout{}, err
		}
	}
	// Intake may have been interrupted between the rename and parent syncs.
	return l, errors.Join(syncDir(l.processing), syncDir(l.inbox))
}

type jobStatus struct {
	JobID   string         `json:"job_id"`
	State   string         `json:"state"`
	Outcome string         `json:"outcome,omitempty"`
	Message string         `json:"message,omitempty"`
	Tasks   map[string]int `json:"tasks,omitempty"`
}

func (l layout) completionPublished(id string) (bool, error) {
	dir := filepath.Join(l.outbox, id)
	if exists, err := entryExists(dir); err != nil || !exists {
		return false, err
	}
	var record jobStatus
	if err := readJSON(filepath.Join(dir, "status.json"), &record); err != nil {
		return false, err
	}
	if record.JobID == id && record.State == "completed" && record.Outcome == "rejected" {
		return false, fmt.Errorf("outbox/%s is a rejected submission and has no runnable project", id)
	}
	if record.JobID != id || record.State != "completed" || !acceptedOutcome(record.Outcome) {
		return false, fmt.Errorf("outbox/%s is not a completion for its processing project", id)
	}
	target, err := os.Readlink(filepath.Join(dir, "project"))
	if err != nil {
		return false, err
	}
	if target != projectLink(id) {
		return false, fmt.Errorf("outbox/%s points to a different project", id)
	}
	return true, nil
}

func acceptedOutcome(outcome string) bool {
	return outcome == "succeeded" || outcome == "failed" || outcome == "cancelled"
}

func projectLink(id string) string { return filepath.Join("..", "..", "processing", id) }

// There is only one in-flight publication: intake and job completion both run
// on the scheduler goroutine under the spool lock. The private directory is
// preparation, not a completion record. Only the rename into outbox commits.
func (l layout) stagePublication(record jobStatus) error {
	if err := os.Mkdir(l.publication, 0755); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(l.publication)); err != nil {
		return err
	}
	return writeJSON(filepath.Join(l.publication, "status.json"), record)
}

func (l layout) publishRejection(id, source, reason string) error {
	record := jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: reason}
	if err := l.stagePublication(record); err != nil {
		return err
	}
	// Move the entire project; don't read or modify its reserved metadata.
	if err := renameNoReplace(source, filepath.Join(l.publication, "project")); err != nil {
		return err
	}
	return l.commitPublication(record)
}

func (l layout) publishJob(record jobStatus) error {
	if err := l.stagePublication(record); err != nil {
		return err
	}
	// Relative to the final entry under outbox, not the private staging path.
	if err := os.Symlink(projectLink(record.JobID), filepath.Join(l.publication, "project")); err != nil {
		return err
	}
	return l.commitPublication(record)
}

func (l layout) commitPublication(record jobStatus) error {
	if err := syncDir(l.publication); err != nil {
		return err
	}
	if record.Outcome == "rejected" {
		if err := syncDir(l.inbox); err != nil {
			return err
		}
		// A wrapped file came from private intake rather than the inbox.
		// Sync both possible source parents when resuming a rejection.
		if err := syncDir(l.intake); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := renameNoReplace(l.publication, filepath.Join(l.outbox, record.JobID)); err != nil {
		return fmt.Errorf("publish outbox/%s: %w", record.JobID, err)
	}
	return errors.Join(syncDir(l.outbox), syncDir(filepath.Dir(l.publication)))
}

func (l layout) resumePublication() error {
	info, err := os.Lstat(l.publication)
	if errors.Is(err, os.ErrNotExist) {
		// An interrupted worker might have renamed the entry before syncing
		// its parents. Make the visible rename durable before draining.
		return errors.Join(syncDir(l.outbox), syncDir(filepath.Dir(l.publication)))
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("outbox publication staging path is not a directory")
	}
	project, err := os.Lstat(filepath.Join(l.publication, "project"))
	if errors.Is(err, os.ErrNotExist) {
		// No rejection was moved, and no link is ready. Intake or normal
		// attempt reconciliation can start the interrupted publication again.
		if err := os.RemoveAll(l.publication); err != nil {
			return err
		}
		return syncDir(filepath.Dir(l.publication))
	}
	if err != nil {
		return err
	}
	var record jobStatus
	if err := readJSON(filepath.Join(l.publication, "status.json"), &record); err != nil {
		return err
	}
	if !validJobID(record.JobID) || record.State != "completed" {
		return errors.New("invalid staged outbox record")
	}
	switch record.Outcome {
	case "rejected":
		if !project.IsDir() || record.Message == "" {
			return errors.New("staged rejection lacks its project or reason")
		}
	case "succeeded", "failed", "cancelled":
		if project.Mode()&os.ModeSymlink == 0 {
			return errors.New("staged job completion lacks its project link")
		}
	default:
		return fmt.Errorf("invalid staged outcome %q", record.Outcome)
	}
	return l.commitPublication(record)
}
