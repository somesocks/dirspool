package spool

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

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
