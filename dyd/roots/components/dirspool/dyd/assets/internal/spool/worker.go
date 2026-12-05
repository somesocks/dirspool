// Package spool registers projects and persists the worker's execution state.
package spool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"dirspool/internal/backend"
	"dirspool/internal/resources"

	"golang.org/x/sys/unix"
)

const metadataDir = ".dirspool"

// Run processes the spool using the selected backend. Unless untilEmpty is
// set, it waits for new submissions when idle.
func Run(ctx context.Context, path string, diagnostics io.Writer, limits resources.Limits, untilEmpty bool, config backend.Config) (err error) {
	if err := errors.Join(config.Validate(), limits.Validate()); err != nil {
		return err
	}
	l, lock, err := lockSpool(path)
	if err != nil {
		return err
	}
	defer lock.Close()

	runner, err := backend.Open(config)
	if err != nil {
		return fmt.Errorf("%s startup: %w", config.Name, err)
	}
	defer func() { err = errors.Join(err, runner.Close()) }()

	l, err = l.initializeWorker()
	if err != nil {
		return fmt.Errorf("initialize worker: %w", err)
	}
	w := worker{layout: l, diagnostics: diagnostics, limits: limits, runner: runner}
	if err := w.recoverStartup(ctx); err != nil {
		return err
	}
	if err := runner.CheckLaunch(ctx); err != nil {
		return fmt.Errorf("%s startup: %w", config.Name, err)
	}
	name := config.Name
	if name == backend.POSIXName {
		name += " (accounting only; no hard CPU or memory enforcement)"
	}
	fmt.Fprintf(diagnostics, "backend: %s; limits: %s\n", name, limits)
	return w.schedule(ctx, untilEmpty)
}

func (w worker) recoverStartup(ctx context.Context) error {
	var startup []error
	if err := w.recoverWorkloads(ctx); err != nil {
		startup = append(startup, fmt.Errorf("recover workloads: %w", err))
	}
	if err := w.recoverOuttake(); err != nil {
		startup = append(startup, fmt.Errorf("recover local outtake: %w", err))
	}
	return errors.Join(startup...)
}

func lockSpool(path string) (layout, *os.File, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return layout{}, nil, err
	}
	if err := os.MkdirAll(absolute, 0755); err != nil {
		return layout{}, nil, err
	}
	root, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return layout{}, nil, err
	}
	l := layoutAt(root)
	if err := l.prepareWorkerDir(); err != nil {
		return layout{}, nil, err
	}
	lock, err := lockWorker(l.meta)
	return l, lock, err
}

func lockWorker(meta string) (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(meta, "worker.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, errors.New("another worker holds the spool lock")
		}
		return nil, fmt.Errorf("lock spool: %w", err)
	}
	return lock, nil
}

type worker struct {
	layout
	diagnostics io.Writer
	limits      resources.Limits
	runner      backend.Runner
	claimClock  func() time.Time
}

func (w worker) register(ctx context.Context, previous map[string]error) (map[string]error, error) {
	entries, err := os.ReadDir(w.inbox)
	if err != nil {
		return previous, err
	}
	var issues map[string]error
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return previous, err
		}
		name := entry.Name()
		if _, ok := submissionName(name, entry.Type()); !ok || isMetadataDir(name) {
			continue
		}
		if err := w.registerSubmission(ctx, name); err != nil {
			var invalid *submissionError
			if !errors.As(err, &invalid) {
				return previous, fmt.Errorf("register %s: %w", name, err)
			}
			// Report a persistent issue once, but reconsider the entry on
			// later passes: the submission or the conflict may have changed.
			if prior := previous[name]; prior == nil || prior.Error() != invalid.Error() {
				fmt.Fprintf(w.diagnostics, "inbox/%s: %v\n", name, invalid)
			}
			if issues == nil {
				issues = make(map[string]error)
			}
			issues[name] = invalid
		}
	}
	return issues, nil
}

// Submission errors leave the inbox entry intact and do not prevent other
// submissions from being processed. Durability errors stop the worker.
type submissionError struct{ error }

func (w worker) registerSubmission(ctx context.Context, name string) error {
	source := filepath.Join(w.inbox, name)
	info, err := os.Lstat(source)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	base, ok := submissionName(name, info.Mode())
	if !ok {
		return nil
	}
	// Pick the ID before the inbox rename so recovery uses the same ID
	// from the claim directory, even if registration finishes much later.
	clock := w.claimClock
	if clock == nil {
		clock = now
	}
	at := clock()
	if err := w.checkJobID(jobIDAtClaim(base, at)); err != nil {
		return err
	}
	return w.claimSubmission(ctx, source, at)
}

func jobIDAtClaim(name string, at time.Time) string {
	return at.UTC().Format("2006.01.02-15.04.05") + "-" + name
}

func (w worker) checkJobID(id string) error {
	for _, path := range []string{filepath.Join(w.processing, id), w.deliveryDir(id), w.intakeGate(id)} {
		exists, err := entryExists(path)
		if errors.Is(err, unix.ENAMETOOLONG) {
			return &submissionError{fmt.Errorf("job ID is too long: %s", id)}
		}
		if err != nil {
			return err
		}
		if exists {
			return &submissionError{fmt.Errorf("job ID collision: %s", id)}
		}
	}
	return nil
}

func (w worker) registerLegacyFile(ctx context.Context, id string) error {
	source := filepath.Join(w.intake, id)
	// Make the move from the inbox durable before moving the wrapper.
	if err := syncDir(source); err != nil {
		return err
	}
	if err := syncDir(w.inbox); err != nil {
		return err
	}
	def, rejection := LoadSubmission(source)
	if rejection != nil {
		var invalid *projectRejection
		if !errors.As(rejection, &invalid) {
			return rejection
		}
	} else if !w.limits.Fits(def.Resources) {
		rejection = w.limitError(def.Resources)
	}
	if err := w.holdIntakeGate(id); err != nil {
		return err
	}
	if rejection != nil {
		r := jobStatus{JobID: id, State: "completed", Outcome: "rejected", Message: rejection.Error()}
		if err := w.queueDelivery(ctx, r); err != nil {
			return err
		}
		fmt.Fprintf(w.diagnostics, "rejected staged submission %s: %s; queued for delivery at %s\n", id, rejection, deliveryPath(id))
		return w.releaseIntakeGate(id)
	}
	p := newProject(w.processing, id)
	if err := renameNoReplace(source, p.dir); err != nil {
		return fmt.Errorf("no-replace rename into processing: %w", err)
	}
	if err := errors.Join(syncDir(w.processing), syncDir(w.intake)); err != nil {
		return err
	}
	if err := p.saveManifest(def); err != nil {
		return err
	}
	return w.releaseIntakeGate(id)
}

func now() time.Time { return time.Now().UTC() }
