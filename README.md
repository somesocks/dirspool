# Dirspool

Dirspool is a filesystem-native local compute spooler for Linux and macOS. The foreground worker schedules single-task jobs and parameter sweeps within declared resource budgets. Linux defaults to cgroup v2 CPU and memory enforcement. macOS defaults to POSIX, which accounts for reservations but does not enforce them.

See the [implementation specification](docs/dirspool-spec.md) for the filesystem contract and recovery rules.

## Build and test

Install [Dryad](https://github.com/somesocks/dryad). The garden provisions pinned Go and Dhall tools; neither needs to be installed separately. The pinned Dhall tool supports Linux amd64 and macOS amd64/arm64 build hosts. You can cross-build the CLI for Linux arm64 from a supported host.

```sh
dryad run build --scope=dev
dryad run test --scope=dev
```

Run the built CLI:

```sh
dryad sprout run ./dyd/sprouts/components/dirspool \
  --scope=none --variant=arch=host+os=host+output=build -- --help
```

The dev suite runs Go tests and all end-to-end roots under `dyd/roots/tests/dirspool-*`. Each end-to-end root uses the built host CLI:

| Root | Scenario |
| --- | --- |
| `dirspool-cli-smoke` | Help, embedded version, and invalid arguments. |
| `dirspool-posix-job` | Atomic submission, birth-time IDs, task records, and outbox publication for success and rejection. |
| `dirspool-posix-restart` | SIGTERM interrupts the active attempt; restart leaves its completion alone and runs the queued job. |
| `dirspool-scheduling` | A later job fits while an older job waits; a request above the budget is rejected without running. |
| `dirspool-matrix` | A filtered sweep injects variant variables, isolates task outputs, and recovers without rerunning completed tasks. |
| `dirspool-job-limits` | Each per-job cap restricts a sweep while a later job uses spare worker capacity. |
| `dirspool-retries` | A retry reuses its checkpoint, releases capacity during the delay, and survives a worker restart. |
| `dirspool-timeouts` | Timeout kills a TERM-resistant process group before retry; queue time is not charged. |
| `dirspool-cancel` | Cancel a running matrix job without starting its queued task or disrupting unrelated work. |
| `dirspool-manual-retry` | Resubmit a whole completed matrix job with its inputs but none of its worker state. |
| `dirspool-continuous` | One worker starts empty, handles successive submissions, and releases the spool lock on shutdown. |
| `dirspool-status` | Inspect inbox, queued and running work, and completed outcomes while the worker holds the lock. |
| `dirspool-validate` | Check a project before submission and verify that preflight and intake agree on its task count and job caps. |
| `dirspool-cgroupv2` | Check startup rejection, limits at launch, nested cgroup and process cleanup, timeout/retry, and cancellation on Linux. |
| `dirspool-cgroup-recovery` | Recover orphaned workloads after a crash. A replacement cgroup is left untouched and stops admission, not recovery of other jobs. |

Build and run just one scenario by naming its root and sprout:

```sh
dryad root build ./dyd/roots/tests/dirspool-posix-restart --scope=none
dryad sprout run ./dyd/sprouts/tests/dirspool-posix-restart --scope=none
```

The cgroup v2 and cgroup recovery tests skip their kernel exercises if the default cgroup parent cannot support them. To require the kernel exercise, pass a parent explicitly, for example `dryad sprout run --scope=none ./dyd/sprouts/tests/dirspool-cgroup-recovery -- /path/to/cgroup`.

To change the `job.yaml` input shape, edit [`job.dhall`](dyd/roots/libraries/dirspool-job-schema/dyd/assets/job.dhall). Dryad generates the Go codec when building the CLI or tests. The built CLI does not need Dhall.

## Build release artifacts

```sh
dryad run build --scope=release
```

The release build collects the Linux and macOS binaries for amd64 and arm64 as `dirspool-<version>-<os>-<arch>`, with a `SHA256SUMS` file. Find them under `dyd/sprouts/deployments/release/dyd/dependencies/stem~output=release-artifacts/dyd/assets/`. The version comes from the [Dirspool version trait](dyd/roots/components/dirspool/dyd/traits/version) and is embedded in each binary (`dirspool --version`). The build does not tag or publish anything.

To publish the Git tag separately:

```sh
dryad run publish-release-tag --scope=release
```

This creates `release-<version>` at `HEAD` if the tag does not already exist. It reuses any existing local tag without moving it, and pushes the tag to `origin` by default. To choose another remote, append `-- REMOTE`. This command does not upload the release binaries.

## Run a job

With the CLI on `PATH`, start from a fresh spool:

```sh
mkdir -p spool/staging/example spool/inbox
printf '%s\n' 'command: [echo, hello]' > spool/staging/example/job.yaml
dirspool validate spool/staging/example
mv spool/staging/example spool/inbox/example
dirspool run spool --until-empty
```

`dirspool validate PROJECT` is optional. It checks the submission directory, `job.yaml`, and the job’s own resource caps, then reports the resolved task count. It doesn’t modify the project or run its command. The worker checks its own limits at intake.

On Linux, this uses [cgroup v2](#linux-cgroup-v2-enforcement) and fails to start if enforcement is unavailable. Use `--backend=posix` if you want accounting without enforcement.

Use `dirspool run spool` to keep the worker in the foreground waiting for new submissions when idle. Submit from another terminal and stop the worker with Ctrl-C when done. Use `--until-empty` for a one-shot drain.

Prepare projects outside `inbox/` and move them into it on the **same filesystem** after finishing all writes. Use a destination that does not exist. `staging/` in the example is optional and is ignored by the worker.

| Directory | Role |
| --- | --- |
| `inbox/` | Complete submissions awaiting intake. |
| `processing/<id>/` | The stable project path for accepted jobs. The project stays here after completion. |
| `outbox/<id>/` | The completed outcome in `status.json`. `project` is a relative link back to an accepted project, or the untouched original directory for a rejected submission. |

IDs use the submitted directory's birth time (not its modification time) and its name. A collision leaves the submission in `inbox/` with a diagnostic. For a rejection, the worker prints the reason and where it saved the project.

Commands start in the task's work directory. To run a script from the project, use:

```yaml
command: [sh, -c, 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"']
```

The project's `.dirspool/` holds its manifest and tasks. While the job is unfinished, its `status.json` shows `pending` before the first attempt intent is saved, or `in_progress` afterward, with task counts. A job becomes `completed` when its outbox entry is published. Outcomes are `succeeded`, `failed`, `cancelled`, or `rejected`.

A job without a matrix has the single task `default`. Look under `.dirspool/tasks/default/attempts/0001/` for the two logs and `result.json`. An unsuccessful command gets a failed result. By default it is not retried. The worker's exit status reports whether it drained the spool, not whether every command succeeded or every submission was accepted.

## Inspect the spool

```sh
dirspool status spool
```

The report groups entries into **Pending**, **In progress**, and **Completed**. It shows task counts, recorded waiting or cleanup diagnostics, retry deadlines, and outbox outcomes. It reads the spool without taking the worker lock or changing any records. It reports recorded state, not whether the worker or a process is still alive.

## Matrix jobs

```yaml
command: [sh, -c, 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"']
env: {OMP_NUM_THREADS: "1"}
matrix:
  dimensions:
    MODE: [fast, slow]
    SEED: ["1", "2"]
  exclude: [{MODE: slow, SEED: "2"}]
```

This produces `MODE=fast+SEED=1`, `MODE=fast+SEED=2`, and `MODE=slow+SEED=1`. All tasks share the project files, command, and declared resources. Each task gets its own work directory, logs, and result. Worker environment values are overlaid by `env` (whose values must be strings) and variant variables; `DIRSPOOL_VARIANT` is a JSON object with string values. Dimension and environment names must be valid shell variable names, may not use the reserved `DIRSPOOL_` prefix, and may not overlap each other. A failed variant does not stop siblings. When all tasks are terminal, a job with any failures has outcome `failed` and reports the number of failed tasks.

Matrix values are strings and pass through unchanged. Quote values like `"1"` or `"true"` so YAML reads them as strings. Each `include` or `exclude` entry is a selector: it ANDs its dimensions, ORs a list of acceptable strings for a dimension, and treats omitted dimensions as wildcards. Absent or empty `include` selects the whole product; otherwise any matching inclusion selects a candidate. Exclusions always win. Selectors match by exact string equality and cannot add combinations. Duplicate values collapse; unknown selector values and zero-task selections are rejected.

Expansion is capped at 32 dimensions, 4,096 candidates before filtering, 256 selectors per list, and 4 MiB of resolved variant keys and values.

Task IDs join `NAME=value` pairs in sorted name order with `+`. Lowercase ASCII letters, digits, `.`, `_`, and `-` in values stay literal; other UTF-8 bytes use uppercase `%HH` escapes. Escaping uppercase letters keeps values distinct on case-insensitive filesystems. IDs longer than 255 bytes become `sha256-` followed by the lowercase hex digest of the complete encoded ID. The worker saves the resolved task list once and admits tasks in lexicographic ID order within each job.

## Resource reservations

Set worker limits on the command line:

```sh
dirspool run spool --until-empty --max-tasks 8 --max-cpu 8 --max-memory 28GiB
```

Without overrides, the task-slot and CPU limits default to the logical CPUs available to the worker; memory defaults to 80% of detected physical RAM, not a container quota. Dirspool prints the selected backend and its scheduler limits at startup.

A project can declare resources for each task and separate limits across all of its running tasks:

```yaml
command: [sh, -c, 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"']
resources:
  cpu: 2
  memory: 4GiB
limits:
  concurrency: 4
  cpu: 6
  memory: 16GiB
```

CPU is a positive whole number, not core affinity. Memory is a positive integer in bytes; suffixes `B`, `KiB`, `MiB`, `GiB`, and `TiB` are supported. Omitted resources default to one CPU and 1 GiB and are saved in the resolved manifest. Each running attempt also consumes one task slot.

Job caps must be positive when set. Omitted caps add no restriction beyond worker limits. In this example at most three tasks fitting the worker can run at once: their six CPUs reach the job's CPU cap before its slot or memory cap. The resolved job caps are saved in the immutable manifest.

The worker considers jobs in registered directory-name order. It admits tasks only when they fit both the remaining worker budget and the remaining job budget. If an older job cannot admit another task, a later job can use the spare worker capacity. Reservations are held through workload cleanup and result persistence. A new job is rejected if even one task cannot fit within the full worker budget and its own caps. If a previously resolved, queued job no longer fits after worker limits are lowered, it stays queued with a diagnostic and the drain exits nonzero; restart with sufficient limits to run it.

## Linux cgroup v2 enforcement

```sh
dirspool run spool --cgroup-parent /sys/fs/cgroup/path/to/parent
```

Linux selects `cgroupv2` automatically; you can also spell it out with `--backend=cgroupv2`. Without `--cgroup-parent`, Dirspool uses the worker's current cgroup. If that cgroup has no controllers enabled for children, as is typical for a login shell, pass a parent explicitly. The parent must allow Dirspool to create cgroups and have the `cpu` and `memory` controllers enabled for children. Under the spool lock, Dirspool recovers old attempts before checking that it can configure, launch into, and remove a test cgroup. If that check fails, it exits without accepting submissions or starting attempts. It does not change the parent's settings or fall back to POSIX.

Dirspool creates a fresh cgroup for each attempt and configures it before any job code runs. It sets a CPU bandwidth limit, not CPU affinity, and a memory limit rounded up to a page; it does not set a separate swap limit. Ancestor limits can be stricter. Once the entry point exits, or on timeout, cancellation, or shutdown, the worker kills remaining processes in the cgroup subtree and verifies it is empty. It removes child cgroups without crossing mounts and removes the attempt cgroup only after saving the result. If removal fails but the workload is confirmed stopped, Dirspool reports a warning and releases the reservations. Descendants that start new POSIX process groups or sessions are still covered as long as they remain in the cgroup. This is resource enforcement for trusted workloads, not a security sandbox.

## Timeouts and automatic retries

```yaml
command: [sh, -c, 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"']
timeout: 12h
retries: 2
retry_delay: 30s
```

`timeout` is a wall-clock duration for each attempt, starting at command launch. Time spent queued, in `retry-wait`, or preparing the attempt does not count. Omit it or set it to `0` for unlimited runtime. On expiry, POSIX gives the process group a short `SIGTERM` grace period before forcing cleanup; cgroup v2 kills the cgroup directly. A cleaned-up timeout is recorded with `reason: "timeout"` and counts as a failure even if the command handles `SIGTERM` by exiting zero. Worker shutdown instead records `interrupted`.

`retries: 2` permits two additional attempts **per task** after the first. Both fields default to zero. `retry_delay` is a nonnegative Go duration such as `250ms`, `30s`, or `2h`. Failures whose cleanup is confirmed, including a cleanly interrupted attempt, consume the same retry budget. A task fails once it runs out of attempts; a successful attempt is never automatically retried.

Retries reuse the same `work/` directory, with separate logs and a result for each numbered attempt. The failed attempt's `result.json` includes `retry_at` when another attempt is allowed. This is the earliest start time, not a reservation: the task holds no capacity while in `retry-wait` and may have to wait longer for admission. Once eligible, it competes in its original job and task order. The worker uses the recorded time across restarts without restarting the delay.

A successful `--until-empty` drain waits until all work is terminal and all outcomes have been published, even if the only remaining work is a delayed retry. Shutdown or an unrecoverable condition, such as a blocked attempt, ends the drain with a nonzero exit status instead.

## Cancel a job

```sh
dirspool cancel spool JOB_ID
```

Use the job ID from `processing/`. The command saves a durable request in the project's `.dirspool/cancel.json`, even if the worker is stopped. A receipt means the request was saved, not that the job has stopped. Repeating the request is harmless, and an already-published outcome stays unchanged.

When the worker observes the request, it cancels queued tasks and retries without starting a new attempt, and stops running attempts. Completed task results are preserved. If any task is cancelled, the job's outbox outcome is `cancelled` once all tasks are terminal. Cancellation never triggers a retry. If cleanup cannot be verified, the worker reports blocked work instead of publishing a completion.

## Run a completed job again

```sh
dirspool retry spool JOB_ID
```

Use the job ID from `outbox/`. The command copies the linked project as it exists now, leaves `job.yaml` unchanged, and atomically submits the copy under a fresh name in `inbox/`. It can do this while the worker is stopped. Rejected submissions cannot be retried this way.

This runs the whole job again, including every matrix variant. The copy omits the project's `.dirspool/`, so it carries no work directories, checkpoints, logs, results, or cancellation request. The original project and outbox entry stay unchanged. Unlike an automatic retry, this starts a new job rather than resuming an existing task.

## Recovery

The worker locks the spool for its lifetime. It moves an accepted project, commits its immutable manifest, and records an attempt intent with a unique execution ID and backend before launch. For cgroup v2 this includes the attempt cgroup path. It saves the result only after workload cleanup. When all tasks are terminal, the worker atomically renames the prepared entry into `outbox/`; that rename is the completion commit, not a second job status file. If interrupted before the rename, the next worker finishes the publication using the recorded results without rerunning the command. It leaves already-published entries alone.

For cgroup v2, the worker commits `cgroup.json` alongside `intent.json` before launch. It binds that execution ID to the Linux boot and the kernel handle of the actual cgroup. After a hard crash, the workload can keep running under its CPU and memory limits until a worker restarts; its wall-clock timeout is not enforced while no worker is running. On the same boot, restart with the original cgroup parent. A matching cgroup is killed and checked for emptiness before the worker records `interrupted` and applies the retry policy. The original exit status is unknown. A new-format intent without a binding means no command was launched; the worker does not touch any cgroup at that path.

Startup recovery runs under the spool lock before intake or admission. An unfinished POSIX attempt, an older cgroup intent with only a path, or a cgroup whose identity or cleanup cannot be verified stays `blocked`. The worker still recovers other verifiable workloads, then exits nonzero without accepting submissions or starting attempts. There is not yet a command to clear a blocked attempt.

SIGINT and SIGTERM stop admission and interrupt active attempts. POSIX process groups do not enforce resources or contain descendants that deliberately leave the group. The entry point must wait for any children whose work should count as part of the attempt.

See [AGENTS.md](AGENTS.md) for the garden layout and development conventions.
