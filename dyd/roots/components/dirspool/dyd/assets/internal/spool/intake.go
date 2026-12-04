package spool

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// Move a standalone file before exposing its wrapper as a normal project.
// The staging directory's name is the ID derived from the original file.
func (w worker) stageJobFile(id, source string) (string, error) {
	if err := ensureDir(w.intake); err != nil {
		return "", err
	}
	staged := filepath.Join(w.intake, id)
	if err := os.Mkdir(staged, 0755); err != nil {
		return "", err
	}
	if err := syncDir(w.intake); err != nil {
		return "", err
	}
	if err := renameNoReplace(source, filepath.Join(staged, "job.yaml")); err != nil {
		return "", err
	}
	return staged, nil
}

// Resume a claimed file before reading new inbox entries. An empty wrapper
// was never claimed and can be removed without touching the inbox.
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
		if err := w.registerProject(id, staged, "staged submission "+id); err != nil {
			return fmt.Errorf("register %s: %w", id, err)
		}
	}
	return nil
}
