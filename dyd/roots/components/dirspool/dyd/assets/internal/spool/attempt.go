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

const (
	firstAttempt      = 1
	cgroupProtocolV1  = 1
	cgroupBindingFile = "cgroup.json"
)

type intent struct {
	ExecutionID string `json:"execution_id"`
	backend.Identity
	Attempt        int       `json:"attempt"`
	StartedAt      time.Time `json:"started_at"`
	CgroupProtocol int       `json:"cgroup_protocol,omitempty"`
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

// Inspect the ordered history, not the status projection. Set t to the
// unfinished attempt, next eligible attempt, or last terminal attempt.
// This does not resolve an unfinished intent; only startup recovery may do so.
func (t *taskInstance) inspectAttempts(ctx context.Context, onSettled func(taskInstance, intent) error) (status, *intent, error) {
	plan := t.attemptNumber(firstAttempt, time.Time{})
	next := plan.waitingStatus()
	for _, dir := range []string{t.task, t.attempts} {
		if exists, err := existingDir(dir); err != nil {
			return status{}, nil, err
		} else if !exists {
			*t = plan
			return next, nil, nil
		}
	}
	entries, err := os.ReadDir(t.attempts)
	if err != nil {
		return status{}, nil, err
	}
	numbers := make([]int, 0, len(entries))
	for _, entry := range entries {
		n, err := strconv.Atoi(entry.Name())
		if err != nil || n < firstAttempt || entry.Name() != fmt.Sprintf("%04d", n) || !entry.IsDir() {
			return status{}, nil, fmt.Errorf("invalid attempt directory %q", entry.Name())
		}
		numbers = append(numbers, n)
	}
	slices.Sort(numbers)

	for i, n := range numbers {
		if err := ctx.Err(); err != nil {
			return status{}, nil, err
		}
		if n != plan.number || (next.State != "queued" && next.State != "retry-wait") {
			return status{}, nil, fmt.Errorf("unexpected attempt %04d after %s", n, next.State)
		}
		started, completed, err := plan.readAttempt()
		if err != nil {
			return status{}, nil, fmt.Errorf("attempt %04d: %w", n, err)
		}
		if completed == nil {
			if i != len(numbers)-1 {
				return status{}, nil, fmt.Errorf("attempt %04d has no result before later attempts", n)
			}
			*t = plan
			if started.ExecutionID != "" {
				return started.unverifiedStatus(), &started, nil
			}
			// Directory creation may precede the intent. With no record,
			// leave this attempt eligible exactly as before.
			return next, nil, nil
		}
		if onSettled != nil {
			if err := onSettled(plan, started); err != nil {
				return status{}, nil, fmt.Errorf("attempt %04d: %w", n, err)
			}
		}
		next = completed.taskStatus()
		if next.State == "retry-wait" {
			plan = plan.attemptNumber(n+1, next.RetryAt)
		}
	}
	*t = plan
	return next, nil, nil
}

func (i intent) unverifiedStatus() status {
	workload := "POSIX"
	if i.Backend == backend.CgroupV2Name {
		workload = fmt.Sprintf("cgroupv2 (%s)", i.Cgroup)
	}
	return status{State: "blocked", Message: fmt.Sprintf("interrupted attempt has no result; %s cleanup cannot be verified after restart", workload)}
}

// Read and validate records without writing anything or touching a workload.
// A zero intent means the attempt directory was created but never used.
func (t taskInstance) readAttempt() (intent, *result, error) {
	var started intent
	intentErr := readJSON(filepath.Join(t.attempt, "intent.json"), &started)
	if intentErr != nil && !errors.Is(intentErr, os.ErrNotExist) {
		return intent{}, nil, intentErr
	}
	var completed result
	resultErr := readJSON(filepath.Join(t.attempt, "result.json"), &completed)
	if resultErr != nil && !errors.Is(resultErr, os.ErrNotExist) {
		return intent{}, nil, resultErr
	}
	if intentErr != nil {
		if resultErr == nil {
			return intent{}, nil, errors.New("attempt has a result without intent")
		}
		for _, name := range []string{cgroupBindingFile, "stdout.log", "stderr.log"} {
			exists, err := entryExists(filepath.Join(t.attempt, name))
			if err != nil {
				return intent{}, nil, err
			}
			if exists {
				return intent{}, nil, fmt.Errorf("attempt has %s without intent", name)
			}
		}
		return intent{}, nil, nil
	}
	if started.ExecutionID == "" || started.Attempt != t.number {
		return intent{}, nil, errors.New("attempt intent has invalid execution identity or number")
	}
	if err := started.Identity.Validate(started.ExecutionID); err != nil {
		return intent{}, nil, err
	}
	if started.CgroupProtocol != 0 && (started.CgroupProtocol != cgroupProtocolV1 || started.Backend != backend.CgroupV2Name) {
		return intent{}, nil, errors.New("attempt intent has unsupported cgroup protocol")
	}
	if resultErr != nil {
		return started, nil, nil
	}
	if completed.intent != started || !maps.Equal(completed.Variant, t.spec.Variant) ||
		completed.State != attemptState(completed.Outcome) || !completed.RetryAt.Equal(completed.eligibleRetry(t.definition.Retry)) {
		return intent{}, nil, errors.New("attempt result does not match its task, intent or retry policy")
	}
	return started, &completed, nil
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

func (w worker) runAttempt(ctx context.Context, a prepared) (settled, error) {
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
	binding *backend.CgroupBinding
}

type settled struct {
	status
	intent
	binding *backend.CgroupBinding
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
	if _, ok := w.runner.(backend.CgroupRecovery); ok && a.Backend == backend.CgroupV2Name {
		a.CgroupProtocol = cgroupProtocolV1
	}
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
	req := backend.Request{
		ExecutionID: a.ExecutionID, Resources: a.request(),
		Command: a.definition.Command, WorkDir: a.work, Env: a.environment(),
		Timeout: a.definition.Timeout, Stdout: stdOut, Stderr: stdErr,
	}
	var binding *backend.CgroupBinding
	if a.CgroupProtocol == cgroupProtocolV1 {
		req.BindCgroup = func(c backend.CgroupBinding) error {
			if err := writeJSON(filepath.Join(a.attempt, cgroupBindingFile), c); err != nil {
				return err
			}
			binding = &c
			return nil
		}
	}
	outcome, runErr := w.runner.Run(ctx, req)
	if runErr != nil {
		return a.block(errors.Join(runErr, stdOut.Close(), stdErr.Close())), finished{}
	}
	if err := errors.Join(stdOut.Sync(), stdErr.Sync(), stdOut.Close(), stdErr.Close()); err != nil {
		return a.block(err), finished{}
	}
	return nil, finished{taskInstance: a.taskInstance, result: result{
		intent: a.intent, Outcome: outcome, State: attemptState(outcome), FinishedAt: now(), Variant: a.spec.Variant,
	}, binding: binding}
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

func persistResult(_ context.Context, f finished) (error, settled) {
	f.RetryAt = f.eligibleRetry(f.definition.Retry)
	next := f.taskStatus()
	if err := writeJSON(filepath.Join(f.attempt, "result.json"), f.result); err != nil {
		return err, settled{}
	}
	return f.updateStatus(next), settled{status: next, intent: f.intent, binding: f.binding}
}

func (w worker) removeSettledCgroup(t taskInstance, saved settled) {
	if saved.binding == nil {
		return
	}
	if err := w.runner.(backend.CgroupRecovery).RemoveEmpty(saved.Identity, *saved.binding); err != nil {
		w.warnCgroup(t, saved.intent, err)
	}
}

func (w worker) warnCgroup(t taskInstance, started intent, err error) {
	fmt.Fprintf(w.diagnostics, "job %s task %s attempt %04d: warning: cgroup %q not removed: %v\n", t.id, t.spec.ID, started.Attempt, started.Cgroup, err)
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
