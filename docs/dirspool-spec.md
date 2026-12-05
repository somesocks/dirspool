# dirspool — implementation specification

## 1. Purpose and scope

Dirspool is a filesystem-native, resource-aware local compute spooler. Users submit complete project directories or standalone job files; an independent worker queues and executes their tasks, including Cartesian parameter sweeps. It is a foreground CLI utility, not a distributed scheduler. Multiple machines may run independent instances and receive projects via SSH, SFTP or rsync.

Target Linux and macOS. No database, broker, central coordinator, network listener, mandatory client, systemd dependency, container management, priority scheduling, or embedded expression language. Boot provisioning and disk encryption are outside this project's scope. Assume trusted submitters; resource enforcement is not a security sandbox.

## 2. CLI and worker configuration

`dirspool run SPOOL` creates the spool directories and runs the worker in the foreground. When idle, it waits for new submissions without releasing the spool lock. Job failures and rejected submissions are recorded as outcomes; they do not stop the worker. Shutdown and errors that make it unsafe to continue, such as unverified workload cleanup, stop the worker with a nonzero exit status. Inbox and outbox I/O failures do not stop unrelated execution.

With `--until-empty`, the worker exits successfully once no nonterminal work remains and all outcomes have been published. A delayed retry counts as outstanding work even if nothing is running. Exit status reports whether the worker drained the spool, not whether all jobs succeeded or all submissions were accepted.

```sh
dirspool run ./spool
dirspool run ./spool --until-empty --max-tasks 8 --max-cpu 8 --max-memory 28GiB
dirspool run ./spool --backend=cgroupv2 --cgroup-parent /path/to/cgroup # Linux
dirspool run ./spool --backend=posix # accounting only
dirspool validate ./project
dirspool status ./spool
dirspool cancel ./spool JOB_ID
dirspool retry ./spool JOB_ID
```

POSIX is the default backend on Linux and macOS. It accounts for reservations without enforcing them. On Linux, select `--backend=cgroupv2` explicitly to enforce CPU and memory limits. Worker CPU and task-slot limits default to the logical CPUs available to the worker. The memory budget defaults to 80% of detected physical RAM, not a container quota. CLI flags override these worker limits; validate and report the effective limits at startup. Job defaults are one CPU and 1 GiB per task, no extra job-wide caps, no retries, zero retry delay, and unlimited runtime.

`dirspool validate SUBMISSION` checks a project directory or `NAME.job.yaml` file using the same rules as intake, including job resource caps. On success it reports the resolved task count, including matrix filters. It does not modify the submission, execute its command, or check a specific worker’s capacity or spool collisions.

`dirspool status SPOOL` is a read-only view of the existing spool. It reports pending submissions, unfinished jobs and their task counts, and completed outbox outcomes. Show recorded reasons for waiting, retry deadlines, blocked cleanup, and rejections when available. It works with or without a running worker, does not acquire the worker lock, and does not create, repair, or publish records. The view is not an atomic snapshot of all jobs.

Worker YAML configuration is deferred.

## 3. Filesystem submission and identity

```text
spool/
  inbox/                  # complete submissions awaiting intake
  processing/<id>/        # local project path while execution is unfinished
  outbox/<id>/            # committed completion
    status.json           # outcome, task counts or rejection reason
    project/              # completed project or rejected submission
```

Prepare a submission outside the visible inbox, finish all writes, then atomically rename it into `inbox/` on the inbox filesystem. A submission is a project directory or a regular file named `NAME.job.yaml`. Wrap a standalone file as `job.yaml` in a new project directory; do not bring in neighboring files. Finish interrupted wrapping before accepting new inbox entries. A user-managed `staging/` directory is optional, not part of the spool protocol. No READY marker. Do not copy directly into `inbox/` or overwrite an existing submission.

`inbox/.dirspool/` is reserved for Dirspool’s intake state. Do not put submissions or other user files there. A worker claims a submission by atomically renaming it to a new private path under `inbox/.dirspool/<worker-id>/outgoing/<claim-token>/`. Only the worker whose rename succeeds owns the submission. If rename returns an error, inspect the payload at that private destination before deciding whether the claim succeeded. The original inbox name may already be in use again. The worker renames a claim that is safe to remove to its `inbox/.dirspool/<worker-id>/trash/` before deleting it. Restart finishes that deletion without importing the claim again.

The worker considers submissions present at startup and those arriving while it is active. It assigns an ID when claiming the submission by rename on the inbox filesystem. That ID stays the same if intake resumes after a restart.

The ID is `YYYY.MM.DD-HH.MM.SS-<name>`, using claim time in UTC truncated to seconds. It does not depend on file timestamps. Use the directory name or the file name without the `.job.yaml` suffix. For example: `2026.01.20-12.24.59-simulation`. An ID collision with a processing job or a job queued for delivery leaves the submission in `inbox/`. Intake does not check the outbox. If an ID is already present there, delivery reports the conflict and preserves both the queued project and the existing outbox entry. Admit accepted projects in lexicographic ID order; same-second jobs sort by name. No counters or priorities.

The inbox, processing directory, and outbox may be on separate filesystems. `processing/` must be on a local filesystem. `processing/.dirspool/` is reserved for shared worker state, including the lock, local intake staging, and delivery queue. It must be on the processing filesystem. After claiming a submission, move it to `processing/.dirspool/incoming/` by no-replace rename. If the rename crosses mounts, copy it instead. Validate before committing the project to `processing/<id>/` by no-replace rename. Retire the claim only after the local commit is durable. Do not start that project or deliver its rejection until claim retirement is durable. If the inbox is inaccessible, continue executing and delivering already accepted work. A continuous worker retries intake and resolves interrupted claims before taking new ones. `--until-empty` drains known work and exits nonzero if it cannot verify that the inbox drained. Persist the resolved manifest before launching any task. The project path stays stable across attempts, not after execution finishes. Users must not edit shared inputs while a job is active.

If using separate mounts, mount them at `SPOOL/inbox`, `SPOOL/processing`, and `SPOOL/outbox` before starting the worker. Do not unmount or replace them during use or recovery. Multiple workers can mount the same inbox and outbox, but each must have its own local processing directory. Under the processing lock, generate a random Base32 worker ID once and durably store it in `processing/.dirspool/worker-id`. Restart with the same processing directory to reuse that ID and recover only its claims. Do not copy a worker ID to another processing directory. Claimed work is not automatically taken over if a worker goes offline. `status` shows the shared visible inbox and outbox, plus the selected worker’s claims and local work; `cancel` targets a job in that worker’s processing directory.

The shared filesystems must provide atomic renames and durable file and directory updates across clients. Local processing also requires no-replace rename. Keep transfer staging on the destination filesystem. Moves preserve inode identity. When a transfer requires a copy, it preserves regular file contents, permission bits and modification times, directory permissions and modification times, and symbolic link targets. Copies do not preserve inode identity, hard-link relationships, owners, ACLs or extended attributes. Special files and mounts nested inside projects are not transferable.

An invalid submission never runs. Queue its project for delivery, then deliver it to `outbox/<id>/` with outcome `rejected`, a readable reason in `status.json`, and the submitted project in `project/`. For a standalone file, preserve the submitted file as `project/job.yaml`. Report the reason and queued location. Reject any submission containing a preexisting `.dirspool` entry; do not read or replace that entry. Retire the inbox claim after the local outtake handoff is durable. A rejected project never becomes a runnable entry in `processing/`.

## 4. Job definition

Every project contains `job.yaml`. Only `command` is required. Example:

```yaml
command: [sh, -c, 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"']
resources:
  cpu: 2
  memory: 4GiB
limits:
  concurrency: 4
  cpu: 6
  memory: 16GiB
retries: 2
retry_delay: 30s
timeout: 12h
env:
  OMP_NUM_THREADS: "2"
matrix:
  dimensions:
    TEMPERATURE: ["100", "200", "300", "400"]
    PRESSURE: ["1", "2", "3"]
    SOLVER: [explicit, implicit]
  include:
    - {TEMPERATURE: ["100", "200"]}
    - {SOLVER: implicit}
  exclude:
    - {TEMPERATURE: "400", PRESSURE: "3"}
```

`resources` applies to each task; `limits` applies to all concurrent tasks of this job. Omitted resources use the task defaults; omitted job limits impose no additional cap. CPU and concurrency are positive whole numbers; CPU is a reservation, not core affinity. Memory is a positive integer in bytes, optionally suffixed with `B`, `KiB`, `MiB`, `GiB`, or `TiB`. Reject invalid commands, invalid environment names or non-string environment values, negative retry counts or durations, duplicate mapping keys, and requests that cannot fit at intake. Ignore unknown job fields. Resolve defaults before execution.

Commands are argv arrays, executed without an implicit shell. The task starts in its work directory. Project-relative script arguments are not automatically rewritten; use an explicit shell entry point as above or use absolute paths obtained from the environment.

## 5. Matrices

No matrix means one task. Otherwise generate the Cartesian product of explicit dimension values, then filter:

- A selector is a mapping of dimension names to a string or list of acceptable strings.
- Within a selector, dimensions are ANDed; values within a dimension are ORed; omitted dimensions are wildcards.
- Inclusion selectors are ORed. Absent or empty inclusions select the entire product.
- Exclusion selectors are ORed and always win. Rules never add values or combinations.
- Reject unknown dimensions or values; deduplicate combinations. Reject a matrix selecting zero tasks with a clear diagnostic.

Example above yields 17 tasks (24 candidates, 18 included, 1 excluded). All tasks share the same command, resource requirements and retry policy. Conditional overrides, numerical generators, dynamic matrices, and templating are out of scope.

Dimension names must be valid environment variable names. Each dimension has a nonempty list of strings. Quote values such as `"1"` or `"true"` so YAML reads them as strings. Selectors match by exact string equality. Pass variant values unchanged as environment variables. Reject collisions with explicit `env` keys or reserved `DIRSPOOL_*` names.

The single-task ID is `default`. Matrix IDs join `NAME=value` pairs in sorted dimension-name order with `+`. Lowercase ASCII letters, digits, `.`, `_`, and `-` in values stay literal; other UTF-8 bytes use uppercase `%HH` escapes. IDs over 255 bytes become `sha256-` followed by the lowercase hex digest of the complete encoded ID. Limit matrices to 32 dimensions, 4,096 candidates before filtering, 256 selectors per list, and 4 MiB of resolved variant keys and values.

## 6. Execution filesystem contract

```text
processing/2026.01.20-12.24.59-simulation/
  job.yaml
  run.sh
  input/
  .dirspool/
    manifest.json
    status.json           # pending or in_progress; absent after completion
    tasks/
      SEED=42/
        status.json
        work/
        attempts/
          0001/
            intent.json
            stdout.log
            stderr.log
            result.json
```

Project files are shared; do not copy them per task. Each task has a persistent independent working directory, initially empty. All attempts reuse it; never automatically clean it, including on failure, cancellation or success. The application decides how to resume or overwrite its own outputs. Each attempt has separate logs and metadata. No dedicated checkpoint abstraction.

Run natively with ordinary host permissions, as an unprivileged account. No mandatory sandbox; the job may establish its own environment. Shared inputs are read-only by convention, not enforced by dirspool. Inherit worker environment, overlay job environment and variant variables, and inject reserved metadata:

- `DIRSPOOL_JOB_ID`, `DIRSPOOL_TASK_ID`, `DIRSPOOL_VARIANT`, `DIRSPOOL_ATTEMPT` (1-based)
- `DIRSPOOL_PROJECT_DIR`, `DIRSPOOL_TASK_DIR`, `DIRSPOOL_WORK_DIR`, `DIRSPOOL_ATTEMPT_DIR` (absolute paths)

Current directory is `DIRSPOOL_WORK_DIR`. Capture stdout/stderr directly into attempt logs. Never run two attempts of the same task simultaneously.

## 7. Scheduling and reservations

Use nonpreemptive FIFO first-fit, ordered by project ID. For each job in order, launch eligible tasks in lexicographic task-ID order until none fit; then consider later jobs. Reconsider from the oldest job whenever capacity changes. This is not predictive HPC backfilling: later tasks may delay earlier tasks that need more resources. No round-robin or priorities.

Reserve each running task's declared CPU, memory, and one slot before launch. Admission must satisfy the worker-wide limits and any job CPU, memory, and concurrency limits together. Account for declared reservations, not measured usage. Do not overcommit. Keep reservations through confirmed cleanup and durable result persistence, including on launch failure. Delayed retries hold no reservations. If a previously accepted task does not fit the current worker limits, leave it queued with a diagnostic rather than rejecting it. A one-shot drain exits nonzero if such work remains; a continuous worker stays available for other jobs.

Only one worker may run a spool at a time. A second worker must fail before initializing the execution backend or processing submissions. A worker exit or crash must not leave the spool permanently locked.

## 8. Execution backends

Backend selection is worker-level: `--backend=posix` (the default) or `--backend=cgroupv2` (Linux only). `--cgroup-parent` requires `--backend=cgroupv2`. If the selected backend cannot launch jobs, recover any verifiable existing workloads and fail startup before intake. Never silently use a different backend.

### POSIX (Linux/macOS)

Launch the entry point in a dedicated process group. The direct entry point defines the attempt lifetime and must wait for children whose work counts toward it. Capture the entry point's status and clean up remaining group members before committing a result. On timeout, job cancellation, or worker shutdown, send `SIGTERM` to the group and give the entry point a bounded grace period to exit. Terminate any remaining group members and verify cleanup before releasing reservations. CPU and memory reservations are accounting only. Descendants can leave the group, and cleanup cannot reliably be established after a worker crash. Assume cooperative workloads.

### cgroup v2 (Linux)

Dirspool creates and configures a cgroup for each attempt under `--cgroup-parent`, or under the worker's current cgroup when omitted. The parent must support creating and launching into child cgroups with both CPU and memory controls. Dirspool does not reconfigure the parent. The command starts inside its cgroup with limits derived from the task request. CPU usage above quota is throttled; hitting the page-rounded memory limit can lead to OOM. No separate swap limit is set. Worker and job caps still govern admission, and limits imposed by ancestor cgroups still apply.

When the entry point exits, or on timeout, cancellation, or shutdown, kill remaining processes in the cgroup subtree and confirm the whole subtree is empty before committing a result. Remove child cgroups and the attempt cgroup without crossing any mounts. Remove the attempt cgroup only after the result is durable. If a directory cannot be removed but the original subtree is confirmed empty, report a warning without invalidating the result. If emptiness cannot be confirmed, block the attempt. A new POSIX process group or session does not exempt a descendant from cgroup cleanup. Do not treat this backend as a security sandbox.

## 9. Lifecycle, retries and control

The job lifecycle has three states:

| State | Meaning |
| --- | --- |
| `pending` | No attempt intent has been saved and there is no completed outcome. A project can be pending in `processing/` while waiting for capacity. |
| `in_progress` | An attempt intent has been saved or the project is in local outtake, but the outcome is not yet published. This includes retry delays, blocked cleanup, and delivery retries. |
| `completed` | The outcome has been committed in `outbox/`. A rejection is delivered without an attempt. |

Task states are `queued`, `running`, `retry-wait`, `blocked`, `succeeded`, `failed`, and `cancelled`. An unfinished job's `processing/<id>/.dirspool/status.json` contains its lifecycle state and counts by task state. One failed task does not stop other matrix tasks. An accepted job is ready to publish when every task is terminal. Its outcome is `succeeded` if all tasks succeeded, `cancelled` if any task was cancelled, and `failed` otherwise. The outbox records `job_id`, `state: completed`, `outcome`, task counts when applicable, and a message when relevant. Do not write a separate completed job status in `processing/`.

Attempts are historical records. `timeout` is a nonnegative wall-clock duration per attempt, starting when the command launches; time spent queued, preparing, or waiting to retry does not count. Omission or `0` means unlimited. Write durations with units, for example `250ms`, `30s`, or `12h`. After confirmed cleanup, record `reason: timeout` on expiry, even if a signal handler exits zero. Worker shutdown records `interrupted` instead.

`retries: N` permits N additional attempts per task. Unsuccessful attempts with confirmed cleanup, including timeouts and clean interruptions, consume the same budget. `retry_delay` is a fixed nonnegative duration, with no backoff. Persist the earliest next start as `retry_at` in the failed attempt result when another try is allowed. Honor that deadline across restarts without resetting the delay. Eligible retries compete in the original job and task order, reuse the work directory, and get their own numbered attempt directory.

SIGINT and SIGTERM stop admission and interrupt running attempts. The worker confirms cleanup, saves results, and exits nonzero; pending tasks remain queued. Unverifiable cleanup blocks a task rather than making it eligible to retry.

`dirspool cancel SPOOL JOB_ID` saves a durable request in `processing/<id>/.dirspool/cancel.json` without requiring a running worker. The receipt acknowledges the saved request, not stopped processes. Repeated requests are harmless; a job that has already finished execution cannot be cancelled, including while it awaits delivery.

When the worker observes the request, queued tasks and delayed retries become `cancelled` without a new attempt. A running attempt stopped by the request records `reason: cancelled` after confirmed cleanup; it is not retried. Finished attempts keep their own outcomes. If no remaining work is cancelled, the job keeps its normal outcome. A blocked task prevents outbox publication even when other tasks were cancelled. Jobs not yet in `processing/` cannot be cancelled by this command.

`dirspool retry SPOOL JOB_ID` accepts a completed job from `outbox/`, regardless of whether it succeeded, failed, or was cancelled. A rejection has no runnable project and is not eligible. Copy the outbox project's current files, including `job.yaml` unchanged, but omit the project-root `.dirspool/`. Stage the copy on the inbox filesystem and submit it by atomic rename under a new name. The original project and its outbox entry are unchanged.

Manual retry requires no running worker. The new submission goes through normal intake, gets a new job ID, and runs the entire job with fresh work directories and its own retry budget. There is no task selection or checkpoint resume. Hold, pause, dependencies, and preparation/finalization hooks are out of scope for now.

## 10. Persistence and recovery

The resolved manifest and attempt history are durable records. Task status and unfinished job status are projections. Metadata updates must not expose partially written records. Atomic visibility alone is not a power-loss guarantee.

Persist `intent.json` with the unique execution identity before launch. Write `result.json` only after confirming the workload stopped, with the variant, attempt number, timestamps, termination reason, and any known exit code, signal, CPU time, and peak memory. No exactly-once guarantee for arbitrary scripts.

For cgroup v2, write the intent before creating the attempt cgroup. Persist the actual cgroup identity in `cgroup.json` before launching any command. The identity binds the execution ID to the current Linux boot and the kernel handle of the directory. An intent written under this protocol with no binding means no command launched and does not authorize acting on the planned path.

An abrupt crash does not stop cgroup workloads immediately. On restart, run a recovery pass under the spool lock before intake or admission. To reclaim an unfinished cgroup, restart with `--backend=cgroupv2` and the original cgroup parent. Reclaim it only when its saved identity matches. Confirm the workload stopped, record an `interrupted` result without guessing an exit status, then apply the normal retry policy. Leave an attempt blocked when its identity or cleanup cannot be verified; this includes unfinished POSIX attempts and older path-only cgroup intents. Never signal an unverified PID or cgroup. Continue recovering other verifiable workloads even after encountering a blocker; if any remain, exit nonzero without accepting submissions or starting attempts.

Once execution is settled, the worker moves the entire project into its private queue at `processing/.dirspool/outgoing/<id>/project/` by atomic rename under the spool lock. That queue holds the project and its outcome until delivery. It is not a second completion record, and its jobs use no task reservations.

Delivery prepares the public wrapper in private outtake and moves it directly into the outbox when a no-replace rename is possible. Across mounts, it copies the project, including outputs, logs and metadata, into `outbox/.dirspool/<worker-id>/incoming/`. In both cases the atomic rename into `outbox/<id>/` is the completion commit. `project/` is a directory, not a link. Across mounts, ordinary directory rename protects already published completions because they are nonempty directories. Do not create empty placeholders under `outbox/`: an ordinary rename could replace one created concurrently. If delivery copied the project, move the local outtake entry to `processing/.dirspool/trash/` for deletion only after the commit is durable. A conflict with another completion must preserve that completion and the queued source.

Delivery failures leave the project in outtake and do not stop admission, running tasks, or delivery of other jobs. New jobs can be accepted and run even when the outbox is inaccessible. A continuous worker reports the failure and retries delivery periodically. `--until-empty` attempts each queued delivery, drains the other work, and exits nonzero if any delivery failed. Fix a transient problem such as a full outbox and let the worker retry. For a permanent problem, stop the worker and repair the outtake project or move the entire outtake entry aside to preserve it. Do not move or delete an outbox entry while its local outtake entry remains; removing it early can cause redelivery.

Shutdown can defer delivery but must preserve settled attempt records. On restart, resume outtake delivery without rerunning any settled job. If the completion is already committed, verify it belongs to the queued delivery and finish retiring the local copy. A partially removed retired copy is never used for delivery. Older symlink-based completions remain readable and retain their local targets. If an upgrade finds an unfinished publication staged by an older worker, finish it with that version before upgrading.

## 11. Acceptance tests

- A minimal job runs from a fresh spool with the default backend on Linux and macOS, without configuring cgroups or installing a service.
- Preflight is read-only and agrees with intake on validity and resolved task count for both directory submissions and standalone job files. A worker can still reject a valid job that exceeds its effective limits.
- Standalone files keep their identity and contents when wrapped. Restart after an interrupted wrap does not lose the file or register the same submission twice.
- A continuous worker started on an empty spool handles successive submissions after going idle, holds the lock while waiting, and honors shutdown. `--until-empty` exits when the spool is drained.
- Status reports inbox submissions, unfinished work, and committed outcomes without changing the spool or interfering with a running worker. A finished attempt without an outbox entry is not reported as a completed job.
- Partially uploaded staging projects never execute; atomic submission works while scheduler is stopped.
- Claim-time IDs for directories and standalone files, same-second name ordering, no-overwrite collisions, and stable IDs and project paths across retries.
- `pending` and `in_progress` never appear in the outbox. Terminal jobs publish their entire project and leave `processing/`; rejected submissions leave the inbox and retain their original files and a readable reason.
- Same-filesystem intake and delivery move projects without copying. Intake, completion, and manual retry also work across separate filesystems. Interrupted transfers finish without exposing partial projects or running the same job twice.
- Two workers racing for one shared submission produce one claim. A worker continues taking new submissions while the other is offline, without recovering that worker’s claim or cleaning its trash.
- A restart after a durable result or interrupted rejection transfer finishes delivery without rerunning attempts or rewriting committed outbox entries. One failed delivery leaves its local outtake entry intact without blocking unrelated work, and prevents a successful one-shot drain.
- Matrix Cartesian product, selector AND/OR semantics, exclusions winning, no inclusions, invalid selectors, zero-result rejection, deterministic IDs and environment injection.
- Multiple tasks share inputs but write independent work directories; automatic retry preserves work files and separates logs.
- Manual retry copies a completed job back to the inbox without worker state, reruns the full matrix, and leaves original results intact. An unpublished job, a rejection, or a failed copy cannot produce a submission.
- FIFO first-fit accounts for task requests without exceeding worker or job budgets. Impossible requests are reported; there is no priority behavior.
- Success, failure, timeout, and interruption follow the retry policy; no overlapping attempts. Queue time does not consume timeout; delayed retries survive restart and keep the worker draining.
- Cancellation works while a job is running or while the worker is stopped. Cancelled tasks do not launch or retry, finished results are preserved, and other jobs can still drain.
- Direct child exit cleans up remaining workload; reservation release occurs only after cleanup.
- Linux cgroup v2 enforces task limits from command launch and cleans up descendants even after they start a new POSIX session. An unusable backend fails startup without falling back.
- After a hard crash, cgroup recovery records the interruption and confirms cleanup before retry. A replacement at the same path stays untouched and blocks admission, but other verifiable workloads are recovered.
- POSIX targets Linux and macOS. Duplicate workers are rejected, and abrupt worker termination with unverifiable cleanup blocks the affected task rather than signalling an unverified process or rerunning the attempt.
- SIGINT/SIGTERM cleanly stop scheduling and terminate workloads; queued work resumes on restart.
