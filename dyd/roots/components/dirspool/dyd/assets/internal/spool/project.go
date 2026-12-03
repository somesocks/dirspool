package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"dirspool/internal/job"
	"dirspool/internal/resources"
)

const manifestVersion = 6

type taskSpec struct {
	ID        string            `json:"id"`
	Variant   map[string]string `json:"variant"`
	Resources resources.Request `json:"resources"`
}

type manifest struct {
	Version int                 `json:"version"`
	JobID   string              `json:"job_id"`
	Command []string            `json:"command"`
	Env     map[string]string   `json:"env,omitempty"`
	Limits  resources.JobLimits `json:"limits,omitzero"`
	Retry   job.RetryPolicy     `json:"retry,omitzero"`
	Timeout time.Duration       `json:"timeout_ns,omitempty"`
	Tasks   []taskSpec          `json:"tasks"`
}

type status struct {
	State   string    `json:"state"`
	Message string    `json:"message,omitempty"`
	RetryAt time.Time `json:"retry_at,omitzero"`
}

type project struct {
	id, dir, meta, tasks string
	definition           manifest
}

func newProject(processing, id string) *project {
	dir := filepath.Join(processing, id)
	meta := filepath.Join(dir, metadataDir)
	return &project{id: id, dir: dir, meta: meta, tasks: filepath.Join(meta, "tasks")}
}

func (p *project) saveManifest(def job.Definition) error {
	if err := ensureDir(p.meta); err != nil {
		return err
	}
	p.definition = manifest{
		Version: manifestVersion, JobID: p.id, Command: def.Command, Env: def.Env,
		Limits: def.Limits, Retry: def.Retry, Timeout: def.Timeout,
		Tasks: make([]taskSpec, 0, len(def.Variants)),
	}
	for _, v := range def.Variants {
		p.definition.Tasks = append(p.definition.Tasks, taskSpec{ID: v.ID, Variant: v.Values, Resources: def.Resources})
	}
	return writeJSON(filepath.Join(p.meta, "manifest.json"), p.definition)
}

// A project in processing was already accepted. If intake stopped after
// moving it but before committing its manifest, finish registration before
// making any tasks. Don't reject it using a different worker's limits.
func (p *project) loadManifest() error {
	if err := ensureDir(p.meta); err != nil {
		return err
	}
	switch err := p.readManifest(); {
	case errors.Is(err, os.ErrNotExist):
		if exists, err := entryExists(p.tasks); err != nil || exists {
			return errors.Join(errors.New("task state exists without a readable manifest"), err)
		}
		def, err := job.Load(filepath.Join(p.dir, "job.yaml"))
		if err != nil {
			return fmt.Errorf("finish registration: %w", err)
		}
		if err := p.saveManifest(def); err != nil {
			return err
		}
	case err != nil:
		return err
	}
	return ensureDir(p.tasks)
}

func (p *project) readManifest() error {
	if err := readJSON(filepath.Join(p.meta, "manifest.json"), &p.definition); err != nil {
		return err
	}
	if err := p.validateManifest(); err != nil {
		return fmt.Errorf("invalid manifest: %w", err)
	}
	return nil
}

func (p *project) validateManifest() error {
	m := &p.definition
	if m.Version < 1 || m.Version > manifestVersion || m.JobID != p.id || len(m.Tasks) == 0 || len(m.Tasks) > job.MaxMatrixCandidates {
		return errors.New("unsupported manifest version, job ID, or task count")
	}
	if m.Version < 3 && (len(m.Tasks) != 1 || len(m.Tasks[0].Variant) != 0 || len(m.Env) != 0) {
		return errors.New("legacy manifest does not describe a single-task job")
	}
	if m.Version < 4 && m.Limits != (resources.JobLimits{}) {
		return errors.New("legacy manifest version does not support job limits")
	}
	if m.Version < 5 && m.Retry != (job.RetryPolicy{}) {
		return errors.New("legacy manifest version does not support retries")
	}
	if m.Version < 6 && m.Timeout != 0 {
		return errors.New("legacy manifest version does not support a timeout")
	}
	if m.Timeout < 0 {
		return errors.New("timeout must be a nonnegative duration")
	}
	if m.Version == 1 {
		// Version 1 predates resource accounting. Do not rewrite the manifest.
		m.Tasks[0].Resources = resources.DefaultRequest()
	}
	request := m.Tasks[0].Resources
	if err := errors.Join(job.ValidateCommand(m.Command), job.ValidateEnv(m.Env), request.Validate(), m.Limits.ValidateRequest(request), m.Retry.Validate()); err != nil {
		return err
	}
	if len(m.Tasks) > 1 && len(m.Tasks[0].Variant) == 0 {
		return errors.New("a matrix requires variant dimensions")
	}
	seen := make(map[string]bool)
	for i := range m.Tasks {
		t := &m.Tasks[i]
		if t.Variant == nil {
			t.Variant = map[string]string{}
		}
		if err := job.ValidateEnv(t.Variant); err != nil {
			return fmt.Errorf("task %q: %w", t.ID, err)
		}
		first := m.Tasks[0]
		if t.Resources != first.Resources || len(t.Variant) != len(first.Variant) {
			return fmt.Errorf("task %q has inconsistent resources or dimensions", t.ID)
		}
		for key := range t.Variant {
			if _, present := m.Env[key]; present {
				return fmt.Errorf("matrix dimension %q conflicts with env", key)
			}
			if _, present := first.Variant[key]; !present {
				return fmt.Errorf("task %q has unexpected dimension %q", t.ID, key)
			}
		}
		if seen[t.ID] || t.ID != job.TaskID(t.Variant) {
			return fmt.Errorf("duplicate or noncanonical task ID %q", t.ID)
		}
		seen[t.ID] = true
	}
	slices.SortFunc(m.Tasks, func(a, b taskSpec) int { return strings.Compare(a.ID, b.ID) })
	return nil
}

func projectStatus(dir string, next status) error {
	path := filepath.Join(dir, "status.json")
	var previous status
	if err := readJSON(path, &previous); err == nil && previous == next {
		return nil
	}
	return writeJSON(path, next)
}

// jobProgress is owned by the scheduler. Attempt goroutines write only their
// own task records; they cannot race to overwrite the aggregate job status.
type jobProgress struct {
	*project
	capacity reservations
	counts   map[string]int
	blocked  string
	waiting  string
	failure  string
}

func (j *jobProgress) observe(s status) {
	j.counts[s.State]++
	switch s.State {
	case "blocked":
		if j.blocked == "" {
			j.blocked = s.Message
		}
	case "queued":
		if s.Message != "" {
			j.waiting = s.Message
		}
	case "failed":
		j.failure = s.Message
	}
}

func (j *jobProgress) transition(from string, to status) {
	if j.counts[from]--; j.counts[from] == 0 {
		delete(j.counts, from)
	}
	j.observe(to)
}

func (j *jobProgress) terminal() bool {
	return j.counts["failed"]+j.counts["succeeded"]+j.counts["cancelled"] == len(j.definition.Tasks)
}

func (j *jobProgress) snapshot() jobStatus {
	count := len(j.definition.Tasks)
	failed := j.counts["failed"]
	next := jobStatus{JobID: j.id, Tasks: j.counts}
	switch {
	case j.terminal():
		next.State, next.Outcome = "completed", "succeeded"
		if j.counts["cancelled"] > 0 {
			next.Outcome = "cancelled"
		} else if failed > 0 {
			next.Outcome, next.Message = "failed", j.failure
			if count > 1 {
				next.Message = fmt.Sprintf("%d of %d tasks failed", failed, count)
			}
		}
	case j.counts["queued"] == count:
		next.State, next.Message = "pending", j.waiting
	default:
		next.State, next.Message = "in_progress", j.waiting
		if j.blocked != "" {
			next.Message = j.blocked
		}
	}
	return next
}
