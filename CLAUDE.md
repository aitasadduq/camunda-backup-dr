# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project
Camunda Backup & Disaster Recovery Controller — a Go service that manages multi-instance Camunda backups with scheduled/manual triggers, retention policies, S3 storage, and Elasticsearch snapshot integration.

## Stack
- Go 1.23
- Standard library HTTP server (no framework)
- AWS SDK v2 for S3
- Elasticsearch REST API (direct HTTP calls)
- File-based config (JSON) + S3 for backup state
- Deployed via Docker/Kubernetes/Helm

## Structure
- `cmd/server/` — entry point, wires all components, graceful shutdown (30s timeout)
- `internal/api/` — HTTP handlers, routes, middleware stack (recovery → logging → CORS → CSRF → content-type), embedded web UI
- `internal/orchestrator/` — backup workflow orchestration (parallel/sequential modes)
- `internal/scheduler/` — cron-based scheduling with concurrent backup prevention
- `internal/camunda/` — Camunda instance management and HTTP client with retry/backoff
- `internal/storage/` — file storage (config/logs) and S3 storage (backup data) behind interfaces
- `internal/elasticsearch/` — ES snapshot creation and status checking
- `internal/retention/` — keep-last-N policy, incomplete backup handling, manual deletion
- `internal/reconcile/` — orphaned backup detection: cross-references controller metadata against Zeebe, the component APIs and the ES snapshot repository; report-only (deletion lives in `internal/retention`)
- `internal/notify/` — per-instance outbound notifications: the user-described HTTP request sent when one of that instance's backups succeeds or fails
- `internal/utils/` — structured logging, `AppError` type, circuit breaker, alerting
- `internal/models/` — `CamundaInstance`, `BackupExecution`, `BackupHistory`
- `internal/config/` — env-var-driven configuration with defaults and validation
- `pkg/types/` — shared constants (`BackupStatus`, `ComponentStatus`, `TriggerType`, component names)
- `web/` — embedded HTML/CSS/JS dashboard
- `deployments/` — Dockerfile, docker-compose, k8s manifests, Helm chart
- `docs/` — API, deployment, error-handling, troubleshooting guides
- `planning/` — architecture docs and implementation checklist

## Commands
- Dev: `docker compose -f deployments/docker-compose.yaml up`
- Build: `make build` (output: `build/backup-controller`)
- Run: `make run`
- Test: `make test`
- Test single: `go test ./internal/api/... -run TestHandlerName -v`
- Test integration: `make test-integration` (requires ES/S3 running)
- Test e2e: `make test-e2e`
- Test all: `make test-all`
- Lint: `make lint`
- Format: `make fmt`
- Deps: `make deps`

## Verification
After every change, run in this order:
1. `make build` — fix compile errors
2. `make test` — fix failing tests
3. `make lint` — fix lint errors (if golangci-lint installed)

## Conventions
- Interface-based design: all external dependencies (FileStorage, S3Storage, CamundaManager) use interfaces for testability
- Custom `AppError` type with error codes, HTTP status mapping, and `Unwrap()` chaining — see `internal/utils/apperror.go`
- Structured contextual loggers: `BackupLogger` (with backup ID), `ContextLogger` (with operation/component/instance) — see `internal/utils/logger.go`
- Adapter pattern in `main.go`: `backupExecutorAdapter` bridges orchestrator to scheduler
- Per-instance credential overrides via env vars: `ELASTICSEARCH_PASSWORD_<INSTANCE_ID>`, `S3_SECRETKEY_<INSTANCE_ID>` (hyphens → underscores, uppercased)
- Credentials can also be entered in the UI; they go to `internal/secrets` (`$DATA_DIR/secrets.json`, 0600), never to `config.json`. Resolution order is instance env var > UI-stored secret > global default, wired via `config.SetSecretProvider`
- `web/css/tailwind.css` is a pre-built, purged bundle and there is no Node toolchain here — new markup must reuse utility classes already present in that file, or add rules to the hand-written `web/css/styles.css`
- A notification is described entirely by the user — method, endpoint, body, and the body field the controller writes its message into. Body and message field are both optional, but a body that is given must be a JSON object whether or not the message field names a place inside it — validating it only when something is written into it made a trailing comma save fine and then fail the moment the field was filled in. With no message field the body is sent byte for byte, preserving key order; with neither one the request carries no body at all. `on_success` fires for COMPLETED; `on_failure` fires for FAILED *and* INCOMPLETE, since an interrupted backup left artifacts nobody asked for. It is sent from a defer in `ExecuteBackup`, so every terminal path notifies exactly once, including the ones that fail before a component runs; the defer is registered first so it runs last, after the last-backup status is persisted and the backup slot is released — a slow webhook must not hold the slot or make the post-backup sweep think a backup is still in flight. A notification that cannot be delivered is logged and dropped — the backup is already finished and its recorded result never depends on the endpoint answering
- The release tag is the only place the version is written. `config.ControllerVersion` is a `var` stamped with `-ldflags -X` (Dockerfile `ARG VERSION`, `make build`), and the Helm chart's `version`/`appVersion` are placeholders the release workflow fills with `helm package`. Never bump either by hand, and keep `ControllerVersion` a string variable with a constant initialiser or `-X` silently stops applying. See `docs/deployment.md` → Releasing
- S3 is the authoritative source of backup existence and restore eligibility; file storage only holds config and logs
- Deleting a backup means deleting it everywhere — ES snapshot, every component backup, the controller's S3 record, the log file. The record goes last and only if every artifact is gone, so a partial failure never silently creates an orphan. This holds on BOTH paths: manual deletion (`retention.Manager.DeleteBackup`, which returns `ErrBackupArtifactsRemain`) and unattended retention (`pruneByStatus`, `pruneFailedBackups`, `cleanupIncompleteBackups`, which keep the record and retry next cycle)
- The backup record's `Components` map is the authority on what a backup wrote. The orchestrator seeds it with every *enabled* component before any of them runs, so a component absent from the map was disabled at backup time and owns no artifact — never purge absent components. A record with no components at all is unidentifiable and is refused rather than deleted
- Tests use table-driven patterns, mock interfaces, `httptest.Server` for external services, and `testEnv` struct with deferred cleanup
- Build tags: `//go:build integration` for ES/S3 tests, `//go:build e2e` for end-to-end tests
- The reconciler is report-only and never deletes; every conclusion drawn from an artifact being *absent* must be gated on that source having been reachable (see `internal/reconcile/classify.go`)
- Deleting an orphan is a separate, explicit act carried out by `retention.Manager.DeleteOrphan`, never by the reconciler. An orphan has no record, so the *latest report* is the authority for what it left behind, and the report is read server-side — a client never names the artifacts to delete
- That authority is bounded, and each bound is a refusal rather than a best effort: a partial sweep, a sweep older than `maxReportAge`, a component endpoint that has moved since the sweep, an unestablishable owner (another instance holding the same ID, or a shared repository/endpoint), any backup in flight, and any backup ID or snapshot name that is not addressable as a single URL path segment. Adding a source or an artifact kind means deciding which of these it needs
- `elasticsearch.BuildSnapshotName` is the single definition of the controller's snapshot name, and `ClassifySnapshot` recognises controller snapshots through it — the controller claims exactly the names it writes. Never hardcode another tool's naming (e.g. `camunda_zeebe_records_backup_<id>` from Camunda's manual procedure) as controller-owned. Another job's snapshots become manageable only when the operator declares its prefix per instance (`ELASTICSEARCH_EXTERNAL_SNAPSHOT_PREFIXES_<ID>`, no global default) — they are then `OwnerExternal` / `A6_EXTERNAL_BACKUP`, never `OwnerController`, and a shared repository always refuses their deletion; undeclared, they stay `A4_FOREIGN_SNAPSHOT`
- A sweep may be limited to a `reconcile.Window` of backup-ID dates (nil = all time). It is a statement about IDs, not wall-clock time, and everything outside it is *not assessed* — `collect` filters every list in the evidence to it before any rule runs, the report records it, and `orphanArtifactsFor` refuses an ID outside it (`ErrOrphanOutsideWindow`). Zeebe is listed per day (`GET {endpoint}/{YYYYMMDD}*`), Elasticsearch falls back to per-day name patterns when its full listing fails, and other components have no per-day form (Operate does not accept a prefix). A per-day listing counts as reachable only if *every* request succeeded and stops at the first failure (`camunda.ForEachBounded`); never infer the days to query from IDs seen elsewhere, since that cannot find an artifact only the failing source holds. A repository listed by day holds only snapshots a known prefix claims (`evidence.snapshotsByDay`, `SourceStatus.Note`), so nothing may be concluded from what it lacks about the repository as a whole — `A4` is not reported for it. A stored window is validated when the report is loaded
- The on-demand sweep runs on the server's lifetime context (`Handlers.SetLifetimeContext`), not the request's, so a dropped connection cannot cancel it and store a report full of "context canceled"; the UI recovers by polling the stored report. A sweep cancelled by shutdown stores nothing (`Reconcile` returns `context.Canceled`), so the last report survives; a deadline running out still stores its partial report
- Deletion reads `BackupIssue.AllSnapshotNames`, never `SnapshotNames`. The latter is de-duplicated for display and omits snapshots another finding already explains; deleting from it leaves those behind while reporting success
- The tracked/orphan choice is made by probing for the record (`Handlers.isTracked`), never by pattern-matching an error out of a call that has side effects — `DeleteBackup` reports not-found both before it touches anything and again after every artifact is gone
- `force` means "drop the controller's record despite surviving artifacts". It is meaningless for an orphan, which has no record — never offer it there
- Reason codes in `internal/reconcile/reasons.go` are a public API contract — their string values must stay stable, and every code needs a catalogue entry with remediation text
- For the orphan taxonomy and its false-positive guards, see `docs/orphaned-backups.md`
- For open findings not yet fixed, see `docs/known-issues.md` — check it before assuming a rough edge is news, and delete the entry when you fix it
- For architecture details, see `planning/architecture-ait-updated.md`
- For implementation status, see `planning/checklist.md`

## Don't
- Don't store credentials in config JSON or logs — use environment variables, or the `internal/secrets` store for UI-entered values
- Don't allow concurrent backups (scheduled or manual) — the scheduler and orchestrator enforce this via `atomic.Bool`
- Don't delete the most recent successful backup during retention cleanup — retention manager has safety guards for this
- Don't delete a backup's metadata record before its artifacts; that is exactly how orphans are created. A component answering 404 counts as deleted, an unreachable one does not
- Don't delete a backup that is still RUNNING — it races the orchestrator, which would rewrite the record and finish creating artifacts after their deletion. `force` does not override this
- Don't infer a component's participation from the instance's current config; read it from the backup record. Config can change after a backup is taken
- Don't bypass the `AppError` system for HTTP error responses — use `ToHTTPError()` to convert errors to consistent JSON responses
- Don't add an external database — all state is file-based (config/logs on PVC) or in S3 (backup data/history)
- Don't skip middleware ordering — it must be: recovery → logging → CORS → CSRF → content-type
- Don't let the reconciler delete anything, and don't report a backup as missing from a source that could not be enumerated — an unreachable component is not evidence of absence, and it is not licence to delete either: an orphan deletion skips sources the sweep could not reach and lets the next sweep report them again
- Don't let a bulk delete become all-or-nothing or collapse to one status code. Deletions span several systems, so report the outcome per backup — which were deleted, and why each survivor did not

## gstack
Use the `/browse` skill from gstack for all web browsing. Never use `mcp__claude-in-chrome__*` tools.

Available skills: `/office-hours`, `/plan-ceo-review`, `/plan-eng-review`, `/plan-design-review`, `/design-consultation`, `/review`, `/ship`, `/browse`, `/qa`, `/qa-only`, `/design-review`, `/setup-browser-cookies`, `/retro`, `/investigate`, `/document-release`, `/codex`, `/careful`, `/freeze`, `/guard`, `/unfreeze`, `/gstack-upgrade`

## Handoff
Project state, history, open questions and the owner's working preferences are in `AGENTS.md`. Read it at the start of a session, and update it when you finish a piece of work that changes them.
