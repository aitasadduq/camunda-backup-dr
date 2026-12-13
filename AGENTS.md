# AGENTS.md — Camunda Backup & DR Controller

Handoff for any AI agent (Claude Code, Codex, Cursor, others) picking up this repository. Read this, then `CLAUDE.md`, before changing anything. `CLAUDE.md` holds the binding code conventions and "Don't" rules; this file holds the state, history, open threads and how the owner works. Where the two overlap, `CLAUDE.md` wins on code rules.

## 1. What this is

A Go service that schedules and runs backups of several Camunda 8 instances (Zeebe, Operate, Tasklist, Optimize plus an Elasticsearch snapshot of `zeebe-record*`), keeps their history in S3, applies retention, detects and deletes orphaned backups, and sends per-instance notifications. It has an embedded web UI and ships as a Docker image and Helm chart. It is open source (public repo `aitasadduq/camunda-backup-dr`, MIT `LICENSE`) and is run by the owner against the production Camunda instances of two Saudi government products, Hajj and Umrah, where he works as an SRE (Elm Company, via Astek).

Owner: Anas (GitHub `aitasadduq`). He decides scope, releases and anything that touches production.

## 2. Status snapshot (as of 2026-11-18, latest activity found; checked 2026-12-13)

- `main` is at `5a5b779` (merge of PR #43, 2026-11-18). No open PRs, no open issues.
- Releases: `v1.0.0` (2026-04-07), `v1.1.0` (2026-09-14), `v1.2.0` (2026-11-17), `v1.3.0` (2026-11-18). The `v1.3.0` release workflow run succeeded. It was published as a final release, not as `v1.3.0-rc1` (an agent had suggested an rc first; the owner published the final tag).
- Not known: whether `v1.3.0` is deployed to Hajj/Umrah yet, and whether the Elasticsearch per-day listing has been exercised against a real cluster. The last agent session said it had never run against one.
- No agent work on this repo was found after 2026-11-18.

## 3. Context an agent needs

- Stack: Go 1.23 (go.mod and CI), standard-library HTTP server, AWS SDK v2 (S3; also used against OCI Object Storage's S3-compatible API), direct Elasticsearch REST calls, file-based config/logs on a PVC, S3 as source of truth for backup existence. No database, by design.
- Production environment (for reasoning only; never put hostnames, IPs, bucket or repository names, or credentials in the repo): Camunda 8 on OKE (Oracle Kubernetes Engine), deployed with Helm/ArgoCD. The owner also runs older Python CronJobs that back up Hajj/Umrah; their Elasticsearch snapshots are named `camunda_zeebe_records_backup_<id>` and share repositories with the controller. That is why the "external backup" feature exists (section 4).
- Memory notes (owner's claude.ai memory, stated by him, dated 2026-08-26): backups every 30 min per instance, staggered 15 min; hourly partial Elasticsearch restore; on-demand full failover restore; full restore measured at about 6 min (Hajj) and about 18 min (Umrah) after optimisation; closing Elasticsearch indices instead of deleting them before a restore made restores largely incremental. Some of this describes the CronJob-based setup, not necessarily this controller (inferred, 60%).
- Planned Camunda upgrade 8.7 to 8.10 (one minor version at a time) for Hajj/Umrah, from Oct 2026 chats. A Camunda backup restores only on the exact version that made it, and 8.8 merges Zeebe gateway/Operate/Tasklist into the Orchestration Cluster. The controller's component endpoints may need work for 8.8+ (inferred, 70%; nothing in the repo addresses 8.8 yet).
- The owner has said in chats he may use this project as the open-source "front door" for a future Camunda-operations product or services business (Nov 2026). He explored AGPL + commercial dual licensing with CLAs (memory, Aug 2026). The licence today is MIT. Do not change licensing without him.

## 4. Decisions made and why

- S3 is authoritative; file storage holds only config, logs and `secrets.json`. No external DB.
- Version lives only in the release tag (commit `653369e`, 2026-11-17, the commit tagged v1.2.0). `config.ControllerVersion` is stamped with `-ldflags -X`; Helm `version`/`appVersion` are filled at release. Never bump by hand. The old "bump version markers" PR (#40) style is retired.
- Delete-everywhere invariant (PR #37, 2026-08-27): a backup is deleted from every system, record last, on both manual and retention paths.
- Orphan detection is report-only (PR #36, 2026-08-24); deletion of orphans is a separate explicit act bounded by the latest report (PR #38, 2026-09-10). Ten critical findings from the PR #38 review were fixed 2026-09-10.
- Notifications are fully user-described HTTP requests, sent once from a defer in `ExecuteBackup` (PR #39, 2026-09-14).
- PR #41 (closed unmerged, 2026-11-17) tried to make the controller claim `camunda_zeebe_records_backup_<id>` snapshots as its own and to infer per-day queries from IDs seen in other sources. It was replaced by PR #42: another job's snapshots become manageable only when the operator declares the prefix per instance (`ELASTICSEARCH_EXTERNAL_SNAPSHOT_PREFIXES_<ID>`), classified `OwnerExternal`/`A6_EXTERNAL_BACKUP`, and never inferred. The reasons are written as rules in `CLAUDE.md` (inferred link between the two PRs, 85%, from timing and the CLAUDE.md rules).
- PR #42 review (2026-11-17) found six issues; all six were fixed in `23d938b` (in-progress external backups are never reported as orphans; listing requests share `HTTPClient.GetListing` with no retry on listing timeout/408/504; correct timeout attribution; `DeleteOrphan` re-classifies under current naming; one classification per sweep).
- PR #43 (2026-11-18): scans by date range (`reconcile.Window`), External tab in UI, per-day Zeebe and Elasticsearch listing, sweeps on server lifetime context. The owner asked that `ELASTICSEARCH_EXTERNAL_SNAPSHOT_PREFIXES_<ID>` accept several comma-separated prefixes, each checked separately; that is implemented.

## 5. Conventions and the owner's preferences

- Follow `CLAUDE.md` exactly (interfaces, `AppError`, middleware order, reconcile rules, reason codes are a public contract, Tailwind bundle is pre-built so reuse existing classes).
- Verification after every change: `make build`, `make test`, `make lint`. CI also runs `helm lint`.
- Branch per change, PR to `main`, owner merges. Agent branches have been named `claude/<topic>`. Commit style: Conventional Commits (`feat(reconcile): ...`, `fix: ...`), body explains why, ends with a `Co-Authored-By` trailer.
- Reviews: the owner asks for code reviews of PRs (`/code-review` skill; gstack `/review` is also configured in `CLAUDE.md`). Expected output: findings ranked most severe first with `file:line`, confidence where unsure, then "what is your suggested fix" as a follow-up, then fixes pushed to the same PR branch. New unfixed review findings go in `docs/known-issues.md`.
- Browsing: `CLAUDE.md` says use gstack `/browse`, never `mcp__claude-in-chrome__*`.
- How he wants answers: no flattery openers; correct a wrong premise first; give confidence percentages when unsure; do not cave to pushback without new information; cite published sources, never invent them; end important answers with one line "The question you should have asked: ...".
- Releases are published by the owner (agents in cloud sessions could not create releases). Tell him the exact `gh release create vX.Y.Z --target main --generate-notes` command and what the workflow will do.

## 6. Work done so far

- Phases 1 to 12 of the original plan are done (see git history from 2026-02 to 2026-04, `todo.md` covers only phases 1–2).
- Features since v1.0.0: base path for reverse proxy, exporter pause/resume, alerts with per-alert filtering, Helm chart, per-instance ES snapshot repository override, UI credential entry (`internal/secrets`), orphan detection and deletion (single and bulk), outbound notifications, external backup jobs, component listing timeouts, date-range scans.
- Docs that are current: `docs/api.md`, `docs/deployment.md` (incl. Releasing), `docs/error-handling.md`, `docs/orphaned-backups.md`, `docs/troubleshooting.md`, `docs/known-issues.md`.
- Commands that work: see `CLAUDE.md` Commands and the `Makefile` (`make build|test|test-integration|test-e2e|lint|tailwind`). Local stack: `docker compose -f deployments/docker-compose.yaml --profile all up --build` (profiles `minio`, `es`, `zeebe`, `all`).
- Release pipeline: `.github/workflows/release.yaml` on a published release `vX.Y.Z[-suffix]` builds multi-arch image `aitasadduq/camunda-backup-controller:<tag>` and `:latest` on Docker Hub, checks `-version`, attaches the packaged chart. Needs repo secrets `DOCKERHUB_USERNAME`, `DOCKERHUB_TOKEN`.

## 7. Open questions / unresolved threads

1. What backup ID format and timezone does the Hajj/Umrah CronJob use? A declared external prefix matches only when exactly 14 digits (`YYYYMMDDHHMMSS`) follow it, and the date window is in UTC. If the CronJob differs, external-backup management silently finds nothing. Raised in the PR #42 review session (2026-11-17); no answer found. Owner decides / must check.
2. Has `v1.3.0` been deployed and tested on Hajj/Umrah (date-range scan, External tab, per-day Elasticsearch listing)? Unknown. Owner.
3. `docs/known-issues.md` lists 24+ open informational findings (I1–I26), including no API authentication (I6), SSRF only checked at save time (I25), plaintext notification URLs (I26), and no lock between manual deletion and retention (I3). None scheduled. Owner decides priority.
4. Camunda 8.8+ compatibility of component endpoints, given the planned upgrade (inferred need, 70%). Owner.
5. Stale branches on the remote (30+ old feature branches, `fix/prod-orphan-reconcile-issues` from closed PR #41, `claude/optional-docker-services-rvKB7` from a March session that was never merged). Do not delete without the owner.

## 8. Next steps (priority order, suggested)

1. Ask the owner whether v1.3.0 is deployed and whether scans on Hajj/Umrah behave; fix whatever that shows.
2. Get the answer to open question 1 and, if the CronJob IDs differ, decide with him whether to support another ID format.
3. Work down `docs/known-issues.md`, starting with correctness items I1–I5, then security I6/I25/I26. Delete each entry when fixed.
4. Refresh the stale `README.md` (see pitfalls) and `todo.md`, only if the owner wants it.

## 9. Key files, links, sources

- Repo: https://github.com/aitasadduq/camunda-backup-dr (default branch `main`).
- Entry point `cmd/server/main.go`; reconcile logic `internal/reconcile/` (`classify.go`, `collect.go`, `reasons.go`); deletion `internal/retention/manager.go`; listing `internal/camunda/client.go`, `internal/elasticsearch/list.go`; UI `web/index.html`, `web/js/app.js`.
- Helm chart `deployments/helm/camunda-backup-controller`.
- Agent sessions (Claude Code): "PR#41 code review" (`session_01HhxgecgV8TyaGugbQmjBE2`, 2026-11-16 to 11-18; actually did the PR #42 fixes, PR #43 build/review/fixes and v1.3.0 release guidance), "PR #42 code review" (`session_01Hhxgec69tbDsGRA22DBZD3`, 2026-11-17), "Notification requests from controller" (`session_014MGvPx2YVULnuHrGQiyRYp`, Sept 2026, PR #39), "Orphaned backup detection missing in Docker" (`session_01TMiNYcjfe87CqnF7aJXbb1`, Sept 2026), "Add optional support programs to Docker Compose" (`session_016NoxqX3dvb6C2Asp1e8uyS`, March 2026), "fix-golang-lint-errors" (`session_01B9J71x1SPTwENX5HyV8qWz`, March 2026).
- Related claude.ai chats: "Camunda Backup Controller project" (LinkedIn post about v1.0.0), "Elasticsearch snapshot naming and sequencing" (2026-11-17), "Making Operate update step non-blocking" (the Python CronJob), "Camunda upgrade with Helm and Argo CD" (8.7 to 8.10 plan).
- Owner memory: `/account/areas/camunda-backup-dr-controller.md`, `/account/areas/camunda-zeebe-ops.md`.

## 10. Known pitfalls

- `CLAUDE.md` points to `planning/architecture-ait-updated.md` and `planning/checklist.md`, but `planning/` is gitignored and absent from the repo (tracked as known issue I12). Do not go looking for it.
- `README.md` is stale: it references `docs/architecture.md`, `checklistv2.md`, `configs/` and `internal/backup/`, none of which exist, and says "Phase 13: Deployment (NEXT)". Trust `CLAUDE.md` and `docs/` over the README.
- A 9.8 MB binary named `server` has been tracked at the repo root since 2026-02-09. It is not the build output (`build/` is ignored). Do not commit a new one.
- About 9 tests in `internal/storage` fail when run as root (file-permission tests); they also fail on `main`. Run tests as a normal user or treat those as pre-existing.
- `scripts/` has pre-existing `go vet` errors, so `make test` excludes it.
- Never infer which days to query from IDs seen in other sources, and never treat an unreachable source as evidence of absence (see `CLAUDE.md`).
- A `-X` ldflag stops applying silently if `ControllerVersion` becomes a const or gets a non-constant initialiser.
- Deleting an Elasticsearch snapshot that is IN_PROGRESS aborts it; anything that deletes must respect in-flight state.

## 11. Unverified or possibly stale

- Deployment state of v1.3.0 in production: unknown (0% verified).
- Restore timings and schedule figures come from memory dated 2026-08-26 and may describe the CronJob setup (60%).
- Link between PR #41's closure and the PR #42 design: 85%.
- Camunda 8.8+ impact on the controller: inferred, 70%.

## 12. How to resume

1. Read `CLAUDE.md`, then `docs/known-issues.md` and `docs/orphaned-backups.md`.
2. `git fetch origin && git log --oneline -15 origin/main`; check `gh pr list` and `gh release list` for anything after 2026-11-18.
3. `make build && make test && make lint` (as a non-root user) to confirm a green baseline.
4. Ask the owner the two questions in section 7 (deployment status of v1.3.0; CronJob backup ID format/timezone) before starting new reconcile work.
5. Work on a new `claude/<topic>` branch and open a PR; never push to `main`, never publish releases yourself.
