package spool

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type statusRow struct {
	jobStatus
	path, hint string
	retryAt    time.Time
}

// WriteStatus shows existing spool records without taking the worker lock or
// performing recovery. A concurrent worker can advance jobs during the scan.
func WriteStatus(root string, out io.Writer) error {
	info, err := os.Stat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a spool directory", root)
	}
	l := layoutAt(root)
	id, err := l.loadWorkerID()
	if err != nil {
		return err
	}
	if id != "" {
		l = l.withWorkerID(id)
	}
	rows, err := l.statusRows()
	if err != nil {
		return err
	}
	slices.SortFunc(rows, func(a, b statusRow) int { return strings.Compare(a.path, b.path) })
	groups := make(map[string][]statusRow)
	for _, row := range rows {
		groups[row.State] = append(groups[row.State], row)
	}
	var text strings.Builder
	at := now()
	for _, group := range []struct{ state, label string }{
		{"pending", "Pending"}, {"in_progress", "In progress"}, {"completed", "Completed"},
	} {
		entries := groups[group.state]
		fmt.Fprintf(&text, "%s (%d)\n", group.label, len(entries))
		for _, row := range entries {
			fmt.Fprintf(&text, "  %q: %s\n", row.path, row.description(at))
		}
	}
	_, err = io.WriteString(out, text.String())
	return err
}

func (l layout) statusRows() ([]statusRow, error) {
	inbox, err := readOptionalDir(l.inbox)
	if err != nil {
		return nil, err
	}
	var claims []os.DirEntry
	if l.workerID != "" {
		claims, err = readOptionalDir(l.claims)
		if err != nil {
			return nil, err
		}
	}
	intake, err := readOptionalDir(l.intake)
	if err != nil {
		return nil, err
	}
	processing, err := readOptionalDir(l.processing)
	if err != nil {
		return nil, err
	}
	outtake, err := readOptionalDir(l.outtake)
	if err != nil {
		return nil, err
	}
	outbox, err := readOptionalDir(l.outbox)
	if err != nil {
		return nil, err
	}
	var rows []statusRow
	known := make(map[string]bool)
	for _, entry := range outtake {
		id := entry.Name()
		if !entry.IsDir() || !validJobID(id) {
			continue
		}
		row, found, err := l.inspectDeliveryOrCompletion(id)
		if err != nil {
			return nil, err
		}
		if found {
			known[id] = true
			rows = append(rows, row)
		}
	}
	for _, entry := range outbox {
		id := entry.Name()
		if !entry.IsDir() || isMetadataDir(id) || known[id] {
			continue
		}
		row, found, err := l.inspectCompletion(id)
		if err != nil {
			return nil, err
		}
		if found {
			known[id] = true
			rows = append(rows, row)
		}
	}
	for _, entry := range processing {
		id := entry.Name()
		if !isProcessingJob(entry) || known[id] {
			continue
		}
		row, liveErr := newProject(l.processing, id).inspectStatus()
		// Prefer the most advanced state observed during the unlocked scan.
		if advanced, found, err := l.inspectDeliveryOrCompletion(id); err != nil {
			return nil, err
		} else if found {
			row = advanced
		} else if liveErr != nil {
			return nil, liveErr
		}
		known[id] = true
		rows = append(rows, row)
	}
	for _, entry := range claims {
		token := entry.Name()
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(l.claims, token)
		claim, err := readClaim(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return nil, err
		}
		info, err := os.Lstat(claimPayload(dir))
		if errors.Is(err, os.ErrNotExist) && !claim.Moving {
			continue
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		id, err := claim.identify(info)
		if err != nil {
			return nil, err
		}
		if known[id] {
			continue
		}
		known[id] = true
		rows = append(rows, statusRow{
			jobStatus: jobStatus{JobID: id, State: "pending"},
			path:      filepath.Join("inbox", metadataDir, l.workerID, outgoingDir, token), hint: "awaiting intake",
		})
	}
	for _, entry := range intake {
		id := entry.Name()
		if !entry.IsDir() || known[id] {
			continue
		}
		// An empty wrapper has not claimed a file yet. A populated wrapper
		// may also have moved to processing or outbox during this scan.
		present, err := entryExists(filepath.Join(l.intake, id, "job.yaml"))
		if err != nil {
			return nil, err
		}
		if present {
			rows = append(rows, statusRow{
				jobStatus: jobStatus{JobID: id, State: "pending"},
				path:      filepath.Join(processingDir, metadataDir, incomingDir, id), hint: "awaiting intake",
			})
		}
	}
	for _, entry := range inbox {
		if _, ok := submissionName(entry.Name(), entry.Type()); !ok || isMetadataDir(entry.Name()) {
			continue
		}
		// Intake may already have moved a submission seen in the first scan.
		info, err := os.Lstat(filepath.Join(l.inbox, entry.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if _, ok := submissionName(info.Name(), info.Mode()); ok {
			rows = append(rows, statusRow{
				jobStatus: jobStatus{State: "pending"},
				path:      filepath.Join("inbox", entry.Name()), hint: "awaiting intake",
			})
		}
	}
	return rows, nil
}

func readOptionalDir(path string) ([]os.DirEntry, error) {
	entries, err := os.ReadDir(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return entries, err
}

func (l layout) inspectDeliveryOrCompletion(id string) (statusRow, bool, error) {
	delivery, ready, err := l.inspectDelivery(id)
	if err != nil {
		return statusRow{}, false, err
	}
	done, published, err := l.inspectCompletion(id)
	if ready && (!published || done.TransferID != delivery.TransferID) {
		// A foreign outbox entry may be the reason this delivery is blocked.
		return delivery, true, nil
	}
	return done, published, err
}

func (l layout) inspectDelivery(id string) (statusRow, bool, error) {
	if exists, err := existingDir(filepath.Join(l.deliveryDir(id), "project")); err != nil || !exists {
		return statusRow{}, false, err
	}
	r, err := l.deliveryRecord(id)
	if errors.Is(err, os.ErrNotExist) {
		return statusRow{}, false, nil // The worker may have retired it during the scan.
	}
	if err != nil {
		return statusRow{}, false, err
	}
	return statusRow{jobStatus: r, path: deliveryPath(id), hint: "awaiting outbox delivery"}, true, nil
}

func (l layout) inspectCompletion(id string) (statusRow, bool, error) {
	dir := filepath.Join(l.outbox, id)
	if exists, err := entryExists(dir); err != nil || !exists {
		return statusRow{}, false, err
	}
	var record jobStatus
	path := filepath.Join(dir, "status.json")
	if err := readJSON(path, &record); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if stillPresent, statErr := entryExists(dir); statErr == nil && !stillPresent {
				return statusRow{}, false, nil
			}
		}
		return statusRow{}, false, err
	}
	if record.JobID != id || record.State != "completed" || (!acceptedOutcome(record.Outcome) && record.Outcome != "rejected") {
		return statusRow{}, false, fmt.Errorf("invalid completion in %s", path)
	}
	return statusRow{jobStatus: record, path: filepath.Join("outbox", id)}, true, nil
}

func (p *project) inspectStatus() (statusRow, error) {
	row := statusRow{path: filepath.Join("processing", p.id)}
	path := filepath.Join(p.meta, "status.json")
	if err := readJSON(path, &row.jobStatus); errors.Is(err, os.ErrNotExist) {
		return p.inspectWithoutJobStatus(row.path)
	} else if err != nil {
		return statusRow{}, err
	}
	if row.JobID != p.id || (row.State != "pending" && row.State != "in_progress") || row.Outcome != "" {
		return statusRow{}, fmt.Errorf("invalid unfinished job status in %s", path)
	}
	if row.Tasks["retry-wait"] > 0 {
		entries, err := readOptionalDir(p.tasks)
		if err != nil {
			return statusRow{}, err
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			var task status
			if err := readJSON(filepath.Join(p.tasks, entry.Name(), "status.json"), &task); err != nil && !errors.Is(err, os.ErrNotExist) {
				return statusRow{}, err
			}
			row.observeRetry(task)
		}
	}
	return row, nil
}

// There may be no job status yet, or it may have been removed just before
// publication. Read the underlying records without trying to recover work.
func (p *project) inspectWithoutJobStatus(path string) (statusRow, error) {
	row := statusRow{jobStatus: jobStatus{JobID: p.id, State: "pending"}, path: path}
	if err := readJSON(filepath.Join(p.meta, "manifest.json"), &p.definition); errors.Is(err, os.ErrNotExist) {
		row.hint = "awaiting registration"
		return row, nil
	} else if err != nil {
		return statusRow{}, err
	}
	if err := p.validateManifest(); err != nil {
		return statusRow{}, fmt.Errorf("invalid manifest for %s: %w", p.id, err)
	}
	row.Tasks = make(map[string]int)
	missing := 0
	for _, spec := range p.definition.Tasks {
		t := p.taskFor(spec)
		started, err := entryExists(filepath.Join(t.attempt, "intent.json"))
		if err != nil {
			return statusRow{}, err
		}
		if started {
			row.State = "in_progress"
		}
		var next status
		if err := readJSON(filepath.Join(t.task, "status.json"), &next); errors.Is(err, os.ErrNotExist) {
			if started {
				// An intent alone does not distinguish an active from an
				// interrupted attempt. Do not invent a task status.
				missing++
				continue
			}
			next.State = "queued"
		} else if err != nil {
			return statusRow{}, err
		}
		row.Tasks[next.State]++
		row.observeRetry(next)
		if next.State == "blocked" || (next.State == "queued" && row.Message == "") {
			row.Message = next.Message
		}
	}
	switch {
	case missing > 0:
		row.hint = fmt.Sprintf("task status not recorded for %d attempt(s)", missing)
	case row.Tasks["succeeded"]+row.Tasks["failed"]+row.Tasks["cancelled"] == len(p.definition.Tasks):
		row.hint = "awaiting outbox publication"
	}
	return row, nil
}

func (r *statusRow) observeRetry(task status) {
	if task.State == "retry-wait" && !task.RetryAt.IsZero() && (r.retryAt.IsZero() || task.RetryAt.Before(r.retryAt)) {
		r.retryAt = task.RetryAt
	}
}

func (r statusRow) description(at time.Time) string {
	var parts, counts []string
	if r.Outcome != "" {
		parts = append(parts, r.Outcome)
	}
	for _, state := range []string{"running", "queued", "retry-wait", "blocked", "succeeded", "failed", "cancelled"} {
		if n := r.Tasks[state]; n > 0 {
			counts = append(counts, fmt.Sprintf("%d %s", n, state))
		}
	}
	if len(counts) != 0 {
		parts = append(parts, strings.Join(counts, ", "))
	}
	if r.hint != "" {
		parts = append(parts, r.hint)
	} else if r.Tasks["queued"] > 0 && r.Message == "" && r.Tasks["blocked"] == 0 {
		parts = append(parts, "awaiting admission")
	}
	if !r.retryAt.IsZero() {
		if r.retryAt.After(at) {
			parts = append(parts, "retry not before "+r.retryAt.UTC().Format(time.RFC3339Nano))
		} else {
			parts = append(parts, "retry eligible for admission")
		}
	}
	if message := strings.Join(strings.Fields(r.Message), " "); message != "" {
		parts = append(parts, message)
	}
	return strings.Join(parts, "; ")
}
