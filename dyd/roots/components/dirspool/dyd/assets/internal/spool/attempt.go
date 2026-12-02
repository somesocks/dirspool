package spool

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"dirspool/internal/backend"
	"dirspool/internal/job"
	"dirspool/internal/resources"
	"dirspool/internal/task"
)

const firstAttempt = 1

type intent struct {
	ExecutionID string `json:"execution_id"`
	backend.Identity
	Attempt   int       `json:"attempt"`
	StartedAt time.Time `json:"started_at"`
}

type result struct {
	intent
	backend.Outcome
	Variant    map[string]string `json:"variant"`
	FinishedAt time.Time         `json:"finished_at"`
	RetryAt    time.Time         `json:"retry_at,omitzero"`
	State      string            `json:"state"`
}

type taskInstance struct {
	*project
	spec                          taskSpec
	task, work, attempts, attempt string
	number                        int
	retryAt                       time.Time
}

func (p *project) taskFor(spec taskSpec) taskInstance {
	taskDir := filepath.Join(p.tasks, spec.ID)
	attempts := filepath.Join(taskDir, "attempts")
	t := taskInstance{
		project: p, spec: spec, task: taskDir, attempts: attempts, work: filepath.Join(taskDir, "work"),
	}
	return t.attemptNumber(firstAttempt, time.Time{})
}

func (t taskInstance) request() resources.Request { return t.spec.Resources }

func (t taskInstance) attemptNumber(number int, retryAt time.Time) taskInstance {
	t.number, t.retryAt = number, retryAt
	t.attempt = filepath.Join(t.attempts, fmt.Sprintf("%04d", number))
	return t
}

func (t taskInstance) waitingStatus() status {
	if !t.retryAt.IsZero() {
		return status{State: "retry-wait", RetryAt: t.retryAt}
	}
	return status{State: "queued"}
}

// Read the actual ordered history, not the status projection. Mutate t to
// identify the next eligible attempt if the task still has work to do.
func (t *taskInstance) recoverStatus() (status, error) {
	if err := ensureDir(t.task); err != nil {
		return status{}, err
	}
	entries, err := os.ReadDir(t.attempts)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return status{}, err
	}
	numbers := make([]int, 0, len(entries))
	for _, entry := range entries {
		n, err := strconv.Atoi(entry.Name())
		if err != nil || n < firstAttempt || entry.Name() != fmt.Sprintf("%04d", n) || !entry.IsDir() {
			return status{}, fmt.Errorf("invalid attempt directory %q", entry.Name())
		}
		numbers = append(numbers, n)
	}
	slices.Sort(numbers)

	plan := t.attemptNumber(firstAttempt, time.Time{})
	next := plan.waitingStatus()
	for i, n := range numbers {
		if n != plan.number || (next.State != "queued" && next.State != "retry-wait") {
			return status{}, fmt.Errorf("unexpected attempt %04d after %s", n, next.State)
		}
		recorded, err := plan.readAttempt()
		if err != nil {
			return status{}, fmt.Errorf("attempt %04d: %w", n, err)
		}
		if recorded.State == "" {
			// Directory creation may have happened just before a clean stop
			// or crash. Without intent and logs the attempt never started.
			if i != len(numbers)-1 {
				return status{}, fmt.Errorf("attempt %04d has no record before later attempts", n)
			}
			break
		}
		next = recorded
		if next.State == "retry-wait" {
			plan = plan.attemptNumber(n+1, next.RetryAt)
		}
	}
	*t = plan
	return next, nil
}

// An empty status means the attempt never started. An intent without a
// result is an uncertain workload, blocked rather than retried.
func (t taskInstance) readAttempt() (status, error) {
	var started intent
	intentErr := readJSON(filepath.Join(t.attempt, "intent.json"), &started)
	if intentErr != nil && !errors.Is(intentErr, os.ErrNotExist) {
		return status{}, intentErr
	}
	var completed result
	resultErr := readJSON(filepath.Join(t.attempt, "result.json"), &completed)
	if resultErr != nil && !errors.Is(resultErr, os.ErrNotExist) {
		return status{}, resultErr
	}
	if intentErr != nil {
		if resultErr == nil {
			return status{}, errors.New("attempt has a result without intent")
		}
		for _, name := range []string{"stdout.log", "stderr.log"} {
			exists, err := entryExists(filepath.Join(t.attempt, name))
			if err != nil {
				return status{}, err
			}
			if exists {
				return status{}, errors.New("attempt has logs without intent")
			}
		}
		return status{}, nil
	}
	if started.ExecutionID == "" || started.Attempt != t.number {
		return status{}, errors.New("attempt intent has invalid execution identity or number")
	}
	if err := started.Identity.Validate(started.ExecutionID); err != nil {
		return status{}, err
	}
	if resultErr != nil {
		workload := "POSIX"
		if started.Backend == backend.CgroupV2Name {
			workload = fmt.Sprintf("cgroupv2 (%s)", started.Cgroup)
		}
		return status{State: "blocked", Message: fmt.Sprintf("interrupted attempt has no result; %s cleanup cannot be verified after restart", workload)}, nil
	}
	if completed.intent != started || !maps.Equal(completed.Variant, t.spec.Variant) ||
		completed.State != attemptState(completed.Outcome) || !completed.RetryAt.Equal(completed.eligibleRetry(t.definition.Retry)) {
		return status{}, errors.New("attempt result does not match its task, intent or retry policy")
	}
	return completed.taskStatus(), nil
}

func (r result) eligibleRetry(policy job.RetryPolicy) time.Time {
	if r.State == "failed" && r.Attempt <= policy.Retries {
		return r.FinishedAt.Add(policy.Delay)
	}
	return time.Time{}
}

func (r result) taskStatus() status {
	if !r.RetryAt.IsZero() {
		return status{State: "retry-wait", Message: r.Diagnostic, RetryAt: r.RetryAt}
	}
	return status{State: r.State, Message: r.Diagnostic}
}

func (t taskInstance) updateStatus(next status) error { return projectStatus(t.task, next) }

func (t taskInstance) block(reason error) error {
	return errors.Join(reason, t.updateStatus(status{State: "blocked", Message: reason.Error()}))
}

func (w worker) runAttempt(ctx context.Context, a prepared) (status, error) {
	runAttempt := task.Series(w.executeAttempt, persistResult)
	err, next := runAttempt(ctx, a)
	return next, err
}

type prepared struct {
	taskInstance
	intent
}

type finished struct {
	taskInstance
	result
}

func (w worker) prepareAttempt(ctx context.Context, t taskInstance) (error, prepared) {
	for _, dir := range []string{t.work, t.attempts, t.attempt} {
		if err := ensureDir(dir); err != nil {
			return err, prepared{}
		}
	}
	if err := ctx.Err(); err != nil {
		return err, prepared{}
	}
	id := rand.Text()
	a := prepared{taskInstance: t, intent: intent{
		ExecutionID: id, Identity: w.runner.Identity(id), Attempt: t.number, StartedAt: now(),
	}}
	if err := writeJSON(filepath.Join(t.attempt, "intent.json"), a.intent); err != nil {
		return err, prepared{}
	}
	if err := t.updateStatus(status{State: "running"}); err != nil {
		return err, prepared{}
	}
	return nil, a
}

func (w worker) executeAttempt(ctx context.Context, a prepared) (error, finished) {
	stdOut, err := openLog(a.attempt, "stdout.log")
	if err != nil {
		return a.block(err), finished{}
	}
	stdErr, err := openLog(a.attempt, "stderr.log")
	if err != nil {
		return a.block(errors.Join(err, stdOut.Close())), finished{}
	}
	outcome, runErr := w.runner.Run(ctx, backend.Request{
		ExecutionID: a.ExecutionID, Resources: a.request(),
		Command: a.definition.Command, WorkDir: a.work, Env: a.environment(),
		Timeout: a.definition.Timeout, Stdout: stdOut, Stderr: stdErr,
	})
	if runErr != nil {
		return a.block(errors.Join(runErr, stdOut.Close(), stdErr.Close())), finished{}
	}
	if err := errors.Join(stdOut.Sync(), stdErr.Sync(), stdOut.Close(), stdErr.Close()); err != nil {
		return a.block(err), finished{}
	}
	return nil, finished{taskInstance: a.taskInstance, result: result{
		intent: a.intent, Outcome: outcome, State: attemptState(outcome), FinishedAt: now(), Variant: a.spec.Variant,
	}}
}

func attemptState(outcome backend.Outcome) string {
	if outcome.Reason == "cancelled" {
		return "cancelled"
	}
	if outcome.Reason == "exit" && outcome.ExitCode != nil && *outcome.ExitCode == 0 {
		return "succeeded"
	}
	return "failed"
}

func persistResult(_ context.Context, f finished) (error, status) {
	f.RetryAt = f.eligibleRetry(f.definition.Retry)
	next := f.taskStatus()
	if err := writeJSON(filepath.Join(f.attempt, "result.json"), f.result); err != nil {
		return err, status{}
	}
	return f.updateStatus(next), next
}

func openLog(dir, name string) (*os.File, error) {
	return os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
}

func (a prepared) environment() []string {
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool { return strings.HasPrefix(entry, "DIRSPOOL_") })
	for _, overlay := range []map[string]string{a.definition.Env, a.spec.Variant} {
		for _, key := range slices.Sorted(maps.Keys(overlay)) {
			env = append(env, key+"="+overlay[key])
		}
	}
	variant, _ := json.Marshal(a.spec.Variant) // A map of strings is always encodable.
	return append(env,
		"DIRSPOOL_JOB_ID="+a.id,
		"DIRSPOOL_TASK_ID="+a.spec.ID,
		"DIRSPOOL_VARIANT="+string(variant),
		fmt.Sprintf("DIRSPOOL_ATTEMPT=%d", a.Attempt),
		"DIRSPOOL_PROJECT_DIR="+a.dir,
		"DIRSPOOL_TASK_DIR="+a.task,
		"DIRSPOOL_WORK_DIR="+a.work,
		"DIRSPOOL_ATTEMPT_DIR="+a.attempt,
	)
}
