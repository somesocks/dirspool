# AGENTS.md

Dirspool is a filesystem-native local compute spooler for Linux and macOS. It is written in Go and organized as a Dryad garden. Keep it a foreground CLI with filesystem state, not a service with a database or network API.

## Garden layout

The garden has tool and library roots, a component root, and independent end-to-end test roots:

| Root | Purpose |
| --- | --- |
| `dyd/roots/tools/go` | Pinned Go SDK, selected for the build host's OS and architecture. |
| `dyd/roots/libraries/dirspool-job-schema` | Dhall source for the `job.yaml` input shape. The Go codec is generated at build time and used by both Go build variants; don't check it in. |
| `dyd/roots/components/dirspool` | The single Go module lives in `dyd/assets/`. The `output=build` variant produces the CLI; `output=tests` produces host-native Go test runners. |
| `dyd/roots/tests/dirspool-*` | One end-to-end scenario per root, with the test script at `dyd/assets/test`. Each depends on the host CLI build; do not use `go run`. Use a separate temporary spool for each execution test. |
| `dyd/roots/deployments/release` | Collects the four target CLI builds and their checksums. |

Keep the CLI, job definitions, spool state, scheduler, and execution backends in the same Go module. Use Go packages under `dyd/assets/internal/` for code boundaries; add Dryad roots only for independently built artifacts.

## Build and test

Use the `dev` scope under `dyd/shed/scopes/dev/`:

- `dryad run build --scope=dev` builds the host CLI.
- `dryad run test --scope=dev` runs Go tests and discovers all `dyd/roots/tests/dirspool-*` end-to-end roots.

Use `dryad run build --scope=release` to assemble release artifacts locally. The CLI's `dyd/traits/version` is the release version; keep the build independent of Git tags and publishing.

The pinned Dhall binary supports Linux amd64 and macOS amd64/arm64 build hosts. Linux arm64 is a cross-build target.

Use the SDK declared by the garden rather than assuming `go` is on `PATH`. Root build scripts read inputs from `DYD_STEM` and write outputs to `DYD_BUILD`. Edit source under `dyd/roots/`; do not edit or commit generated `dyd/heap/` or `dyd/sprouts/`, or commit the local `dyd/shed/scopes/default` symlink. Pass `--scope=none` when a Dryad command should ignore the active scope.

## Execution invariants

- Use Gatehouse-style typed, context-aware Go tasks to compose finite operations. Do not use a task fan-out helper to admit workloads: one scheduler loop owns FIFO first-fit admission and all worker and job reservations.
- Persist attempt intent before launch. Report completion and release reservations only after the backend confirms cleanup. A failed attempt is an outcome, not a reason to cancel peer tasks. If recovery cannot establish that the previous workload stopped, do not launch another attempt for that task.
- Keep accepted project paths under `processing/` stable across attempts. When execution settles, atomically hand off the entire project to the local, private `processing/.dirspool/outgoing/` queue. Delivery failures must not stop task admission or delivery of other jobs. Never rerun a job to retry delivery.
- Inbox, processing, and outbox may be separate mounts. Keep shared worker state, including the lock, under `processing/.dirspool/`. Use `outgoing/` for private sources, `incoming/` for destination staging, and `trash/` for sources safe to delete. Scope shared transfer state under `.dirspool/<worker-id>/`; workers recover only their own claims. Stage transfers on the destination filesystem, publish by atomic rename without replacing a completed result, and retire the source only after a durable commit. An outbox commit is the sole completion record; do not enqueue a project for delivery while there is delayed or blocked work.
- Keep platform-specific process supervision behind an explicit backend boundary. POSIX resource reservations are accounting only; Linux cgroup v2 can enforce CPU and memory limits. Never silently fall back from the requested backend.
