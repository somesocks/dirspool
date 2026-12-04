package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"dirspool/internal/backend"
)

const cancelFile = "cancel.json"

type cancellationRequest struct {
	RequestedAt time.Time `json:"requested_at"`
}

func validJobID(id string) bool {
	return filepath.IsLocal(id) && filepath.Base(id) == id && id != "." && !isMetadataDir(id)
}

// RequestCancellation durably records a request without taking the worker
// lock. A false result with no error means execution already finished.
func RequestCancellation(root, id string) (bool, error) {
	if !validJobID(id) {
		return false, fmt.Errorf("invalid job ID %q", id)
	}
	l := layoutAt(root)
	if ready, err := existingDir(filepath.Join(l.deliveryDir(id), "project")); ready || err != nil {
		return false, err
	}
	p := newProject(l.processing, id)
	for _, dir := range []string{l.processing, p.dir} {
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			if ready, err := existingDir(filepath.Join(l.deliveryDir(id), "project")); ready || err != nil {
				return false, err
			}
			if complete, err := l.completionPublished(id); complete || err != nil {
				return false, err
			}
			return false, fmt.Errorf("job %q not found in processing/", id)
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() {
			return false, fmt.Errorf("%s is not a directory", dir)
		}
	}
	if complete, err := l.legacyCompletion(p); complete || err != nil {
		return false, err
	}
	if err := ensureDir(p.meta); err != nil {
		return false, err
	}
	if err := syncDir(l.processing); err != nil {
		return false, err
	}
	if err := commitJSON(filepath.Join(p.meta, cancelFile), cancellationRequest{RequestedAt: now()}, renameNoReplace); err != nil {
		if errors.Is(err, os.ErrExist) {
			requested, readErr := p.cancellationRequested()
			if !requested && readErr == nil {
				readErr = errors.New("cancellation request disappeared")
			}
			return requested, readErr
		}
		return false, err
	}
	return true, nil
}

func (p *project) cancellationRequested() (bool, error) {
	path := filepath.Join(p.meta, cancelFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("%s is not a regular file", path)
	}
	var request cancellationRequest
	if err := readJSON(path, &request); err != nil {
		return false, err
	}
	if request.RequestedAt.IsZero() {
		return false, fmt.Errorf("%s lacks a request timestamp", path)
	}
	// The worker (or another requester) can see the rename before its
	// publisher syncs the directory. Make it durable before acting on it.
	return true, syncDir(p.meta)
}

func cancelledStatus() status {
	return status{State: "cancelled", Message: "job cancellation requested"}
}

func (j *queuedJob) cancelWork() error {
	j.cancelling = true
	j.stopAttempts(backend.ErrJobCancelled)
	for _, t := range j.pending {
		next := cancelledStatus()
		if err := t.updateStatus(next); err != nil {
			return fmt.Errorf("task %s: %w", t.spec.ID, err)
		}
		j.transition(t.waitingStatus().State, next)
	}
	j.pending = nil
	j.waiting = ""
	return nil
}
