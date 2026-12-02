package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"dirspool/internal/job"
)

// A project rejection is safe to publish in the outbox. An unexpected error
// inspecting the submission directory instead stops intake.
type projectRejection struct{ error }

func (r *projectRejection) Unwrap() error { return r.error }

// LoadSubmission validates the project and resolves its tasks without writing
// any state. A worker checks its own capacity separately.
func LoadSubmission(path string) (job.Definition, error) {
	path = filepath.Clean(path)
	info, err := os.Lstat(path)
	if err != nil {
		return job.Definition{}, err
	}
	if !info.IsDir() {
		return job.Definition{}, fmt.Errorf("%q is not a project directory", path)
	}
	present, err := entryExists(filepath.Join(path, metadataDir))
	if err != nil {
		return job.Definition{}, err
	}
	if present {
		return job.Definition{}, &projectRejection{errors.New("submitted project contains reserved .dirspool metadata; remove it before resubmitting")}
	}
	def, err := job.Load(filepath.Join(path, "job.yaml"))
	if err != nil {
		return job.Definition{}, &projectRejection{err}
	}
	return def, nil
}
