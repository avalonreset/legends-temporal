# Changelog

## 0.2.1 (2026-12-19)

- Bump `legends-temporal bootstrap compose` image pins from `temporalio/server:1.32.2`, `temporalio/admin-tools:1.32.2`, and `temporalio/ui:2.58.1` to `temporalio/server:1.32.4`, `temporalio/admin-tools:1.32.4`, and `temporalio/ui:2.61.0` (staying on the `1.32.x` database schema track while picking up `CreateSchedule` retry hardening, Go/`x/net`/echo security patches, schedule catchup formatting, workflow refresh retries, and the UI Workflow Execution Chain view).
- Add `"paused": "Paused"` to `workflows.STATUS_ALIASES` (`workflow list --status paused` and `temporal_workflow_list`) and verify hermetic test suite parity on `temporalio 1.38.0` alongside `1.37.0` and `1.36.1`.
- Detect Temporal UI `>=2.61.0` loopback `Host`-header HTTP `403` rejections (`"host not allowed"`) in `client.ui_status` so `doctor --live` flags a `WARN` with a `TEMPORAL_UI_ALLOWED_HOSTS` hint instead of masking it as `PASS` (while preserving `ok: true` for auth-protected HTTP `401`/`403` proxies), and document `TEMPORAL_UI_ALLOWED_HOSTS` in `docs/TROUBLESHOOTING.md`.
- Keep the `temporal` CLI `>=1.10.1` floor (`1.10.2+` recommended for `temporal config` TOML subsection preservation and CVE fixes).
- Include `archive_on_finish` and `_schedule` extras support in Python job inventories.
- Expand `legends-temporal audit` drift detection to diff full wire payload, overlap/jitter/catchup policies, pause state, and `memo.title` (keeping `args` length-only in diff text), and synchronize schedule `memo` metadata during `schedule apply` updates.
- Harden `ssh_systemd` host and unit validation, `_pinned_get` IPv6/TLS/query handling, and `WorkflowExecutionStatus` `PAUSED` upgrade diagnostics on `temporalio < 1.38.0`.

## 0.2.0 (2026-12-02)

- Upgrade `legends-temporal bootstrap compose` from stale `temporalio/auto-setup:1.26.2` and `temporalio/ui:2.34.0` to `temporalio/server:1.32.2`, `temporalio/admin-tools:1.32.2` (with an idempotent `temporal-schema-setup` init service and `temporal-admin-tools` namespace command), and `temporalio/ui:2.58.1` (includes Chrome 158+ Web UI CSP fix `#4126` and meets the Temporal Server `>=1.28` floor required by official `temporalio/temporal-mcp`).
- Add `temporal` CLI minimum version detection (`>=1.10.1` for Chrome 158+ Web UI compatibility) with upgrade/install hints in `legends-temporal doctor` and `legends-temporal bootstrap local`.
- Cap Python SDK dependency to `temporalio>=1.8,<2` in `pyproject.toml`, enforce the `<2` major ceiling in `doctor`, and verify compatibility on `temporalio 1.37.0` (in addition to `1.36.1`).
- Add optional official `temporal.toml` envconfig profile discovery in `legends_temporal.config` via `temporalio.envconfig.ClientConfig` (`TEMPORAL_CONFIG_FILE` / `TEMPORAL_PROFILE`) as a non-breaking fallback below `~/.legends-temporal/config.json` house profiles and `TEMPORAL_*` environment variables, keeping inline API keys out of `config show` output.
- Add machine-readable `routes.json` at the repository root covering all 35 CLI commands and 10 stdio MCP tools with `$0` cost and mutation metadata.
- Add hermetic time-skipping tests using `WorkflowEnvironment.start_time_skipping` alongside unit tests for bootstrap image pins, CLI version detection, `temporal.toml` fallback precedence, and `routes.json` parity.
- Refresh `docs/AGENT-RECIPE.md`, `docs/INTEGRATIONS.md`, `README.md`, and `CITATION.cff` to document official `temporalio/temporal-mcp v0.0.8` (read-only default, `allow_writes: true` gate, `1.28+` server floor) alongside `legends-temporal`'s built-in stdio MCP and CLI, and sync the vendored `cto-legends` router skill pin (`ff90a8bd2348`).

## 0.1.2 (2026-11-22)

- Sync vendored `cto-legends` router skill pin (`69ddc4f68faa`), enforce LF line endings via `.gitattributes`, and standardize release artifact checksums.

## 0.1.1 (2026-11-21)

- Add first-class `cto-legends` ecosystem module scheduling (`--module <legends-module>` on `schedule create` and `timer in`, `"kind": "module"` in declarative JSON/YAML schedules, and `module` in MCP `temporal_timer_schedule`), compiling any installed `cto-legends` module call into the 11-field `ScriptJob` wire contract (`python -m cto_legends run <module> -- <args>`).
- Add `legends-temporal audit` (and MCP tool `temporal_schedule_audit`) for offline declarative schedule validation (5-field cron syntax, IANA timezones, overlap vs. timeout pile-up detection, and secret/shell-sleep argument scanning) and live cluster audits (cross-checking every schedule's `workflow_queue` and `exec_queue` against live task-queue pollers to catch orphaned queues with 0 active workers, paused schedules, missed catchup windows, and 3-way inventory drift: `in_sync`, `missing_on_server`, `untracked_on_server`, `spec_drifted`).
- Add `legends-temporal bootstrap local|compose|systemd` (and MCP tool `temporal_bootstrap_plan`) to launch SQLite-persisted local Temporal dev servers (`--db-filename` enforced so schedules survive restarts), generate hardened self-hosted PostgreSQL 16 + Temporal + UI Docker Compose stacks bound strictly to `127.0.0.1` or an explicit private IP (refusing `0.0.0.0`), and generate Linux `systemd` worker and daily `pg_dump` backup units.
- Expand the attachable Empire knowledge pack (`knowledge/temporal/pack.json`) to 7 notes with `07-why-not-cron-or-built-in-agent-schedulers.md`.

## 0.1.0 (2026-11-21)

First public release of `legends-temporal`, agent-operated control of any Temporal cluster.

- CLI `legends-temporal` / `python -m legends_temporal` with `doctor`,
  `namespace`, `queue`, `schedule`, `timer`, `workflow`, `job`, `worker`, `mcp`,
  `agents`, `config` and `resources` commands, JSON output and stable exit codes.
- Profiles: flags, env (`TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`,
  `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`), named and detected profiles, portable
  `localhost:7233` default. TLS, mTLS and API-key (Temporal Cloud) connections.
- `ScriptJob` workflow and worker with a stable 11-field payload, split control
  and exec task queues, failure log and configurable notices.
- Job builders for scripts, inline code, argv commands, env-held webhooks and
  agent session turns.
- Schedules from flags, JSON or YAML definition files, or an existing Python
  job inventory; idempotent apply, trigger, pause, unpause, backfill, delete.
- Durable one-shot timers with a delay grammar (`90s`, `15m`, `1h30m`, `2d`).
- `workflow history --diagnose`: verdict, exit code, worker, output tail,
  failure log and notice status, timeline and hint.
- Queue poller health, namespace and cluster info, optional UI and SSH unit
  checks in `doctor --live`.
- Stdio MCP server with read tools and a confirm-gated timer tool.
- Knowledge pack `knowledge/temporal` (6 notes, `legends.knowledge-pack/v1`).
