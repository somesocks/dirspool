package spool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// A rename involving the inbox may have taken effect despite a transport
// error. Retry through claim recovery, never by blindly reissuing the rename.
type inboxIOError struct{ error }

func (e *inboxIOError) Unwrap() error { return e.error }

func (l layout) inboxUnavailable(err error) bool {
	var inboxErr *inboxIOError
	if errors.As(err, &inboxErr) {
		return true
	}
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		return false
	}
	path := filepath.Clean(pathErr.Path)
	return path == l.inbox || strings.HasPrefix(path, l.inbox+string(os.PathSeparator))
}

func (w worker) intakePass(ctx context.Context, previous map[string]error, recoverClaims bool) (map[string]error, error) {
	if err := ctx.Err(); err != nil {
		return previous, err
	}
	// Initialize the inbox lazily. Neither startup recovery nor task
	// scheduling should touch a potentially unavailable inbox mount.
	info, err := os.Lstat(w.inbox)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := ensureDir(w.inbox); err != nil {
			return previous, &inboxIOError{err}
		}
	case err != nil:
		return previous, err
	case !info.IsDir():
		return previous, &inboxIOError{fmt.Errorf("%s is not a directory", w.inbox)}
	}
	if recoverClaims {
		if err := w.resumeClaims(ctx); err != nil {
			return previous, fmt.Errorf("resume inbox transfer: %w", err)
		}
		if err := w.releaseRetiredIntakeGates(); err != nil {
			return previous, fmt.Errorf("recover intake gates: %w", err)
		}
		if err := w.resumeIntake(ctx); err != nil {
			return previous, fmt.Errorf("resume file intake: %w", err)
		}
	}
	return w.register(ctx, previous)
}

func (l layout) intakeGate(id string) string { return filepath.Join(l.intakePending, id) }

func (l layout) holdIntakeGate(id string) error {
	if err := ensureDir(l.intakePending); err != nil {
		return err
	}
	return ensureDir(l.intakeGate(id))
}

func (l layout) releaseIntakeGate(id string) error {
	if err := os.Remove(l.intakeGate(id)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDir(l.intakePending)
}

// resumeClaims has retired all remaining claims and synced their removal.
// A gate left after that point can be cleared without consulting outbox.
func (w worker) releaseRetiredIntakeGates() error {
	entries, err := readOptionalDir(w.intakePending)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !validJobID(entry.Name()) {
			return fmt.Errorf("invalid intake gate %q", entry.Name())
		}
		if err := w.releaseIntakeGate(entry.Name()); err != nil {
			return err
		}
	}
	return nil
}

// Resume standalone files staged by earlier workers, after resuming any
// current inbox claims. An empty legacy wrapper never held the source.
func (w worker) resumeIntake(ctx context.Context) error {
	if exists, err := existingDir(w.intake); err != nil || !exists {
		return err
	}
	if err := syncDir(w.intake); err != nil {
		return err
	}
	entries, err := os.ReadDir(w.intake)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := entry.Name()
		if !entry.IsDir() || !validJobID(id) {
			return fmt.Errorf("invalid staged submission %q", id)
		}
		staged := filepath.Join(w.intake, id)
		present, err := entryExists(filepath.Join(staged, "job.yaml"))
		if err != nil {
			return err
		}
		if !present {
			if err := os.Remove(staged); err != nil {
				return err
			}
			if err := syncDir(w.intake); err != nil {
				return err
			}
			continue
		}
		if err := w.checkJobID(id); err != nil {
			return err
		}
		if err := w.registerLegacyFile(ctx, id); err != nil {
			return fmt.Errorf("register %s: %w", id, err)
		}
	}
	return nil
}
