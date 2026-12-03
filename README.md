# Dirspool

Dirspool is a filesystem-based job queue manager for Linux and macOS. Jobs are submitted by placing a directory containing a `job.yaml` file in the Dirspool inbox. Dirspool runs queued jobs and publishes their outcomes to the outbox. Jobs support resource limits, configurable retries, and parameter matrices.

## Install

Check [GitHub Releases](https://github.com/somesocks/dirspool/releases) for prebuilt binaries, or [build from source](#build-from-source).

## Quickstart

```sh
mkdir -p hello spool/inbox
printf '%s\n' 'command: [echo, hello]' > hello/job.yaml
mv hello spool/inbox/
dirspool run spool --until-empty
dirspool status spool
```

The job and all resources should be fully prepared before moving it into the inbox. See the [job definition](docs/dirspool-spec.md#4-job-definition) for configuring your own jobs.

## Command reference

| Command | What it does |
| --- | --- |
| `dirspool run SPOOL` | Run the worker in the foreground and wait for submissions. Add `--until-empty` to drain the spool and exit. |
| `dirspool validate PROJECT` | Check a project before submitting it, without running it. |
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
