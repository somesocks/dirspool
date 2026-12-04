package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"dirspool/internal/job"
)

// A project rejection is safe to publish in the outbox. An unexpected error
// inspecting the submission instead stops intake.
type projectRejection struct{ error }

func (r *projectRejection) Unwrap() error { return r.error }

const fileJobSuffix = ".job.yaml"

func submissionName(name string, mode os.FileMode) (string, bool) {
	if mode.IsDir() {
		return name, true
	}
	base, ok := strings.CutSuffix(name, fileJobSuffix)
	return base, mode.IsRegular() && ok && base != ""
}

// LoadSubmission validates a project directory or standalone job file and
// resolves its tasks without writing state. Worker capacity is checked separately.
func LoadSubmission(path string) (job.Definition, error) {
	path = filepath.Clean(path)
	info, err := os.Lstat(path)
	if err != nil {
		return job.Definition{}, err
	}
	if _, ok := submissionName(info.Name(), info.Mode()); !ok {
		return job.Definition{}, fmt.Errorf("%q is not a project directory or a regular NAME.job.yaml file", path)
	}
	if info.IsDir() {
		present, err := entryExists(filepath.Join(path, metadataDir))
		if err != nil {
			return job.Definition{}, err
		}
		if present {
			return job.Definition{}, &projectRejection{errors.New("submitted project contains reserved .dirspool metadata; remove it before resubmitting")}
		}
		path = filepath.Join(path, "job.yaml")
	}
	def, err := job.Load(path)
	if err != nil {
		return job.Definition{}, &projectRejection{err}
	}
	return def, nil
}
