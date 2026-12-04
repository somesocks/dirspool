package spool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"dirspool/internal/resources"
)

const (
	reconcileInterval     = 250 * time.Millisecond
	intakeRetryInterval   = time.Second
	deliveryRetryInterval = 5 * time.Second
)

type queue struct {
	seen map[string]bool
	jobs map[string]*queuedJob // includes active jobs with no further work queued
}

type queuedJob struct {
	*jobProgress
	pending      []taskInstance // sorted by canonical task ID
	attemptCtx   context.Context
	stopAttempts context.CancelCauseFunc
	cancelling   bool
}

func (j *queuedJob) enqueue(t taskInstance) error {
	i, found := slices.BinarySearchFunc(j.pending, t.spec.ID, func(other taskInstance, id string) int {
		return strings.Compare(other.spec.ID, id)
	})
	if found {
		return fmt.Errorf("task %s already queued", t.spec.ID)
	}
	j.pending = slices.Insert(j.pending, i, t)
	return nil
}

func (q queue) hasPending() bool {
	for _, j := range q.jobs {
		if j.waiting == "" && len(j.pending) > 0 {
			return true
		}
	}
	return false
}

func (q queue) limitErrors() error {
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(q.jobs)) {
		if j := q.jobs[id]; j.waiting != "" {
			errs = append(errs, fmt.Errorf("queued job %s: %s", id, j.waiting))
		}
	}
	return errors.Join(errs...)
}

func (q queue) earliestRetry(after time.Time) time.Time {
	var earliest time.Time
	for _, j := range q.jobs {
		if j.waiting != "" {
			continue
		}
		for _, t := range j.pending {
			if t.retryAt.After(after) && (earliest.IsZero() || t.retryAt.Before(earliest)) {
				earliest = t.retryAt
			}
		}
	}
	return earliest
}

type reservations struct{ free resources.Limits }

// reserve checks both scopes before changing either ledger. Only the
// scheduler calls it, so there is no race between checking and reserving.
func reserve(worker, job *reservations, req resources.Request) bool {
	if !worker.free.Fits(req) || !job.free.Fits(req) {
		return false
	}
	worker.take(req)
	job.take(req)
	return true
}

func (r *reservations) take(req resources.Request) {
	r.free.Tasks--
	r.free.CPU -= req.CPU
	r.free.Memory -= req.Memory
}

func (r *reservations) release(req resources.Request) {
	r.free.Tasks++
	r.free.CPU += req.CPU
	r.free.Memory += req.Memory
}

type completion struct {
	job  *queuedJob
	task taskInstance
	next settled
	err  error
}

type intakeResult struct {
	issues map[string]error
	err    error
}

// Diagnostics may now be written by both intake and the scheduler.
type diagnosticWriter struct {
	mu  sync.Mutex
	out io.Writer
}

func (w *diagnosticWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Write(p)
}

type deliveryResult struct {
	id  string
	err error
}

type deliveryFailure struct {
	err     error
	retryAt time.Time
}

func (l layout) nextDelivery(failures map[string]deliveryFailure, untilEmpty bool) (string, error) {
	entries, err := os.ReadDir(l.outtake)
	if err != nil {
		return "", err
	}
	at := now()
	for _, entry := range entries {
		id := entry.Name()
		if id == metadataDir {
			continue
		}
		if !entry.IsDir() || !validJobID(id) {
			return "", fmt.Errorf("invalid local outtake entry %s", id)
		}
		if held, err := entryExists(l.intakeGate(id)); err != nil {
			return "", err
		} else if held {
			continue
		}
		if failed, ok := failures[id]; !ok || (!untilEmpty && !at.Before(failed.retryAt)) {
			return id, nil
		}
	}
	return "", nil
}

// schedule is the only owner of queue admission and capacity. Each attempt
// reports completion only after backend cleanup and persistence have finished.
func (w worker) schedule(parent context.Context, untilEmpty bool) error {
	ctx, cancel := context.WithCancel(parent)
	w.diagnostics = &diagnosticWriter{out: w.diagnostics}
	poll := time.NewTicker(reconcileInterval)
	defer poll.Stop()

	q := queue{seen: make(map[string]bool), jobs: make(map[string]*queuedJob)}
	var inboxIssues map[string]error
	var intake <-chan intakeResult
	var inboxErr error
	var intakeRetryAt time.Time
	scanInbox, reconcileInbox := true, true
	capacity := reservations{free: w.limits}
	completed := make(chan completion)
	active := 0
	var delivery <-chan deliveryResult
	failures := make(map[string]deliveryFailure)
	defer func() {
		cancel()
		if intake != nil {
			<-intake // Retain the spool lock until inbox mutations have stopped.
		}
		if delivery != nil {
			<-delivery // Join the transfer before releasing the spool lock.
		}
	}()
	var stopErr error
	stop := func(err error) {
		stopErr = errors.Join(stopErr, err)
		cancel() // Stop admitting and terminate any other active attempts.
	}
	publish := func(j *queuedJob) {
		if err := w.publishProgress(ctx, j.jobProgress); err != nil {
			stop(fmt.Errorf("publish job %s: %w", j.id, err))
		} else if j.terminal() {
			j.stopAttempts(nil)
			delete(q.jobs, j.id)
		}
	}
	launch := func(j *queuedJob, a prepared) {
		active++
		go func() {
			next, err := w.runAttempt(j.attemptCtx, a)
			completed <- completion{job: j, task: a.taskInstance, next: next, err: err}
		}()
	}
	finish := func(c completion) {
		active--
		scanInbox = true // Recheck submissions that arrived while work ran.
		next := c.next.status
		if c.err == nil {
			w.removeSettledCgroup(c.task, c.next)
			capacity.release(c.task.request())
			c.job.capacity.release(c.task.request())
			if next.State == "retry-wait" {
				switch {
				case c.job.cancelling:
					// The attempt raced cancellation and kept its own outcome.
					// Cancel only the retry, without changing attempt history.
					next = cancelledStatus()
					if err := c.task.updateStatus(next); err != nil {
						stop(fmt.Errorf("cancel retry for job %s task %s: %w", c.job.id, c.task.spec.ID, err))
					}
				case stopErr == nil:
					t := c.task.attemptNumber(c.task.number+1, next.RetryAt)
					if err := c.job.enqueue(t); err != nil {
						stop(fmt.Errorf("job %s: %w", c.job.id, err))
					}
				}
			}
		} else {
			// An error is not proof of cleanup. Do not reuse the reservation.
			next = status{State: "blocked", Message: c.err.Error()}
			stop(fmt.Errorf("job %s task %s: %w", c.task.id, c.task.spec.ID, errors.Join(c.err, c.task.updateStatus(next))))
		}
		c.job.transition("running", next)
		publish(c.job)
	}

	for {
		// Apply available completions before reconsidering the oldest job.
	collect:
		for active > 0 {
			select {
			case c := <-completed:
				finish(c)
			default:
				break collect
			}
		}

		admissionTime := now()
		if stopErr == nil {
			if scanInbox && intake == nil && (!untilEmpty || inboxErr == nil) && !admissionTime.Before(intakeRetryAt) && ctx.Err() == nil {
				done := make(chan intakeResult, 1)
				intake, scanInbox = done, false
				go func(previous map[string]error, recoverClaims bool) {
					issues, err := w.intakePass(ctx, previous, recoverClaims)
					done <- intakeResult{issues, err}
				}(inboxIssues, reconcileInbox)
			}
			if err := ctx.Err(); err != nil {
				stop(err)
			} else if ordered, err := w.discover(ctx, &q); err != nil {
				stop(err)
			} else {
				admissionTime = now()
				for _, j := range ordered {
					if j.cancelling {
						continue
					}
					requested, err := w.admit(j, &capacity, admissionTime, launch)
					if err != nil {
						stop(fmt.Errorf("schedule job %s: %w", j.id, err))
					} else if requested {
						if err := j.cancelWork(); err != nil {
							stop(fmt.Errorf("cancel job %s: %w", j.id, err))
						} else {
							publish(j)
						}
					}
					if stopErr != nil {
						break
					}
				}
			}
		}

		// One delivery at a time, independent of task admission. A slow or
		// failed copy must not hold reservations or delay cancellation polling.
		if stopErr == nil && delivery == nil {
			id, err := w.nextDelivery(failures, untilEmpty)
			if err != nil {
				stop(err)
			} else if id != "" {
				done := make(chan deliveryResult, 1)
				delivery = done
				go func() { done <- deliveryResult{id, w.deliver(ctx, id)} }()
			}
		}
		pending := q.hasPending()
		drained := untilEmpty && !pending && delivery == nil && intake == nil && (!scanInbox || inboxErr != nil)
		if active == 0 && (stopErr != nil || drained) {
			if inboxErr != nil {
				stopErr = errors.Join(stopErr, fmt.Errorf("could not drain inbox: %w", inboxErr))
			}
			if len(inboxIssues) != 0 {
				stopErr = errors.Join(stopErr, fmt.Errorf("%d inbox submission(s) could not be registered", len(inboxIssues)))
			}
			if stopErr == nil {
				stopErr = parent.Err()
			}
			for _, id := range slices.Sorted(maps.Keys(failures)) {
				stopErr = errors.Join(stopErr, fmt.Errorf("deliver job %s: %w", id, failures[id].err))
			}
			return errors.Join(stopErr, q.limitErrors())
		}
		if stopErr != nil {
			finish(<-completed) // Retain the spool lock until all attempts return.
			continue
		}
		var timer *time.Timer
		var retryWake <-chan time.Time
		if deadline := q.earliestRetry(admissionTime); !deadline.IsZero() {
			timer = time.NewTimer(time.Until(deadline))
			retryWake = timer.C
		} else if active == 0 && pending {
			return errors.New("queued tasks cannot be admitted despite no active attempts")
		}
		select {
		case c := <-completed:
			finish(c)
		case result := <-intake:
			intake, inboxIssues = nil, result.issues
			switch {
			case result.err == nil:
				inboxErr, reconcileInbox = nil, false
			case ctx.Err() != nil:
				stop(ctx.Err())
			case w.inboxUnavailable(result.err):
				if inboxErr == nil || inboxErr.Error() != result.err.Error() {
					fmt.Fprintf(w.diagnostics, "inbox: intake paused: %v\n", result.err)
				}
				inboxErr, reconcileInbox, scanInbox = result.err, true, true
				intakeRetryAt = now().Add(intakeRetryInterval)
			default:
				stop(result.err)
			}
		case result := <-delivery:
			delivery = nil
			if result.err == nil {
				delete(failures, result.id)
			} else if ctx.Err() == nil {
				if previous := failures[result.id].err; previous == nil || previous.Error() != result.err.Error() {
					fmt.Fprintf(w.diagnostics, "%s: delivery failed: %v\n", deliveryPath(result.id), result.err)
				}
				failures[result.id] = deliveryFailure{result.err, now().Add(deliveryRetryInterval)}
			}
		case <-ctx.Done():
			stop(ctx.Err())
		case <-retryWake:
			// At least one retry was delayed when this pass started.
		case <-poll.C:
			// Notice submissions and cancellation, including when idle.
			if intake == nil {
				scanInbox = true
			}
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// admit runs on the scheduler goroutine, including when a job has no
// pending tasks so a cancellation can still reach its running attempts.
func (w worker) admit(j *queuedJob, capacity *reservations, at time.Time, launch func(*queuedJob, prepared)) (requested bool, err error) {
	if requested, err := j.cancellationRequested(); requested || err != nil || j.waiting != "" {
		return requested, err
	}
	remaining := j.pending[:0]
	for i, t := range j.pending {
		if err = j.attemptCtx.Err(); err != nil {
			remaining = append(remaining, j.pending[i:]...)
			break
		}
		if t.retryAt.After(at) {
			remaining = append(remaining, t) // Still allow eligible siblings.
			continue
		}
		if i > 0 {
			// Notice requests that arrive during a batch of admissions.
			requested, err = j.cancellationRequested()
			if requested || err != nil {
				remaining = append(remaining, j.pending[i:]...)
				break
			}
		}
		if !reserve(capacity, &j.capacity, t.request()) {
			// This job's tasks are homogeneous. Try a later job.
			remaining = append(remaining, j.pending[i:]...)
			break
		}
		attempt, startErr := w.startAttempt(j.attemptCtx, j, t)
		if startErr != nil {
			err = startErr
			remaining = append(remaining, j.pending[i:]...)
			break
		}
		launch(j, attempt)
	}
	j.pending = remaining
	return requested, err
}

func (w worker) startAttempt(ctx context.Context, j *queuedJob, t taskInstance) (prepared, error) {
	// The first durable intent, not reservation alone, starts the job.
	err, attempt := w.prepareAttempt(ctx, t)
	if err != nil {
		return prepared{}, fmt.Errorf("prepare job %s task %s: %w", j.id, t.spec.ID, err)
	}
	j.transition(t.waitingStatus().State, status{State: "running"})
	if err := w.publishProgress(ctx, j.jobProgress); err != nil {
		return prepared{}, fmt.Errorf("publish job %s: %w", j.id, err)
	}
	return attempt, nil
}

func (w worker) discover(ctx context.Context, q *queue) ([]*queuedJob, error) {
	entries, err := os.ReadDir(w.processing) // ReadDir sorts by name.
	if err != nil {
		return nil, err
	}
	var ordered []*queuedJob
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := entry.Name()
		if !isProcessingJob(entry) {
			continue
		}
		if p, ok := q.jobs[id]; ok {
			ordered = append(ordered, p)
			continue
		}
		if q.seen[id] {
			continue
		}
		if held, err := entryExists(w.intakeGate(id)); err != nil {
			return nil, err
		} else if held {
			continue
		}
		p := newProject(w.processing, id)
		published, err := w.legacyCompletion(p)
		if err != nil {
			return nil, fmt.Errorf("check completion for job %s: %w", id, err)
		}
		if published {
			q.seen[id] = true
			continue
		}
		j, err := w.discoverJob(ctx, p)
		if err != nil {
			return nil, fmt.Errorf("job %s: %w", id, err)
		}
		if !j.terminal() {
			j.attemptCtx, j.stopAttempts = context.WithCancelCause(ctx)
			q.jobs[id] = j
			ordered = append(ordered, j)
		}
	}
	return ordered, nil
}

func (w worker) discoverJob(ctx context.Context, p *project) (*queuedJob, error) {
	if err := p.loadManifest(); err != nil {
		return nil, err
	}
	j := &queuedJob{jobProgress: &jobProgress{
		project: p, counts: make(map[string]int),
		capacity: reservations{free: p.definition.Limits.Within(w.limits)},
	}}
	requested, err := p.cancellationRequested()
	if err != nil {
		return nil, err
	}
	var blocked error
	for _, spec := range p.definition.Tasks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t := p.taskFor(spec)
		next, _, err := t.inspectAttempts(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("task %s: %w", spec.ID, err)
		}
		if err := ensureDir(t.task); err != nil {
			return nil, fmt.Errorf("task %s: %w", spec.ID, err)
		}
		switch next.State {
		case "blocked":
			blocked = errors.Join(blocked, fmt.Errorf("task %s: %s", spec.ID, next.Message))
		case "queued", "retry-wait":
			if requested {
				next = cancelledStatus()
			} else {
				j.pending = append(j.pending, t)
				if !w.limits.Fits(t.request()) {
					next.Message = w.limitError(t.request()).Error()
					j.waiting = next.Message
				}
			}
		}
		if err := t.updateStatus(next); err != nil {
			return nil, fmt.Errorf("task %s: %w", spec.ID, err)
		}
		j.observe(next)
	}
	return j, errors.Join(blocked, w.publishProgress(ctx, j.jobProgress))
}

func (w worker) publishProgress(ctx context.Context, j *jobProgress) error {
	next := j.snapshot()
	live := filepath.Join(j.meta, "status.json")
	if next.State != "completed" {
		return writeJSON(live, next)
	}
	// Don't leave a nonterminal status alongside a committed completion.
	// If interrupted here, durable attempt results still drive publication.
	if err := os.Remove(live); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := syncDir(j.meta); err != nil {
		return err
	}
	return w.queueDelivery(ctx, next)
}

func (w worker) limitError(req resources.Request) error {
	return fmt.Errorf("resource request (%s) exceeds worker limits (%s)", req, w.limits)
}
