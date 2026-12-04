# Dirspool

Dirspool is a filesystem-based job queue manager for Linux and macOS. Jobs are submitted by placing a directory containing `job.yaml` or a standalone `NAME.job.yaml` file in the Dirspool inbox. Dirspool runs queued jobs and publishes their outcomes to the outbox. Jobs support resource limits, configurable retries, and parameter matrices.

## Install

Check [GitHub Releases](https://github.com/somesocks/dirspool/releases) for prebuilt binaries, or [build from source](#build-from-source).

## Quickstart

```sh
mkdir -p hello spool/inbox
cat > hello/job.yaml <<'YAML'
command:
  - echo
  - hello
YAML
mv hello spool/inbox/
dirspool run spool --until-empty
dirspool status spool
```

The job and all resources should be fully prepared before moving it into the inbox.

## How Dirspool works

The worker takes `hello` from the inbox, gives it a job ID based on the time it was claimed, and puts it in `processing/`. It runs the job when its resource requests fit. Once the job finishes, the worker queues the project for delivery to the outbox, including its outputs and logs:

```text
spool/
  inbox/
  processing/
  outbox/
    2026.01.20-12.24.59-hello/
      status.json
      project/
        job.yaml
        .dirspool/
          tasks/default/attempts/0001/stdout.log
```

If the inbox is unavailable, the worker pauses intake and keeps running accepted jobs. If delivery fails, the worker keeps the project locally and other jobs keep running. Retrying delivery doesn’t rerun the job. The outbox holds the completed project itself, not a link back to the worker. You can mount separate filesystems at `spool/inbox` and `spool/outbox`; keep `processing/` and the worker’s state on the same local filesystem.

## Job definition

Submit a standalone `NAME.job.yaml` file or bundle `job.yaml` with any scripts and inputs in a directory. Dirspool wraps standalone files in a job directory at intake. Here’s a job that includes a script:

```text
simulation/
  job.yaml
  run.sh
```

```yaml
command:
  - sh
  - -c
  - 'exec sh "$DIRSPOOL_PROJECT_DIR/run.sh"'
env:
  OMP_NUM_THREADS: "1"
resources:
  cpu: 1
  memory: 512MiB
limits:
  concurrency: 2
  cpu: 2
  memory: 1GiB
timeout: 2h
retries: 2
retry_delay: 30s
matrix:
  dimensions:
    MODE:
      - fast
      - slow
    SEED:
      - "1"
      - "2"
      - "3"
  include:
    - SEED:
        - "1"
        - "2"
  exclude:
    - MODE: slow
      SEED: "2"
```

- **`command`** is the only required field. It’s a list of the program and its arguments, not a shell command string. Each task starts in its own work directory; use `DIRSPOOL_PROJECT_DIR` to find the submitted files.
- **`env`** sets environment variables for every task. Values must be strings.
- **`resources`** requests CPU and memory per task (default: one CPU and 1 GiB). **`limits`** caps concurrency, total CPU, or total memory across the job’s running tasks.
- **`timeout`** limits each attempt’s runtime. **`retries`** sets the number of additional attempts per task, and **`retry_delay`** sets the minimum wait before a retry. By default there’s no timeout and no retry.
- **`matrix`** runs one task per selected combination of dimension values, or one task if omitted. Dimensions become environment variables; quote numeric-looking values so YAML reads them as strings. Each selector matches all dimensions it lists and accepts either one string or a list of strings per dimension. If `include` is omitted or empty, all combinations are eligible; `exclude` always wins. The example runs `fast` with seeds `1` and `2`, and `slow` with seed `1`.

## Command reference

| Command | What it does |
| --- | --- |
| `dirspool run SPOOL` | Run the worker in the foreground and wait for submissions. Add `--until-empty` to drain the spool and exit. |
| `dirspool validate SUBMISSION` | Check a job directory or `NAME.job.yaml` file without running it. |
| `dirspool status SPOOL` | Show pending jobs, active jobs, and completed outcomes. |
| `dirspool cancel SPOOL JOB_ID` | Request cancellation of an accepted job. |
| `dirspool retry SPOOL JOB_ID` | Resubmit a completed job as a new job. |

The default POSIX backend accounts for CPU and memory reservations but does not enforce them. On Linux, use `--backend=cgroupv2` to opt in to [cgroup v2 enforcement](docs/dirspool-spec.md#cgroup-v2-linux).

See the [CLI reference](docs/dirspool-spec.md#2-cli-and-worker-configuration) for flags and defaults.

## Build from source

Install [Dryad](https://github.com/somesocks/dryad), then run these commands from the repository root:

```sh
dryad run build --scope=dev
dryad sprout run ./dyd/sprouts/components/dirspool \
  --scope=none --variant=arch=host+os=host+output=build -- --help
```

Replace `--help` with the Dirspool arguments you want to run.
