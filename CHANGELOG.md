# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Host-neutral session ownership leases, fenced wake dispatch, and wake guards (`session attach|heartbeat|rebind|detach|stop|clear-stop`, `wake claim|defer|mark-dispatching|release-unsent|report|confirm|turn-settled|recover|diagnostics`, `config set-bound-adapter|set-wake-surface-policy`, `--as-bound-adapter`, plus matching `agent-wake wire` `cli_direct` ops) backed by SQLite schema v3 auto-migration, zero-TOCTOU `WakeAdapter` / `FakeHost` / `FakeClock` abstractions, fail-closed `interrupted` operator recovery, passive-by-default D2 draft-blind policy with operator-configured opt-in, persistent `session_stopped`, service-side confirmation/dispatch timeouts, and redacted diagnostics ([#40](https://github.com/rwjblue/agent-wake/pull/40)).
- Portable agent skill (`skills/agent-wake/SKILL.md`), local stdio MCP server (`agent-wake mcp`, supporting MCP `2026-07-28` `server/discover` and `2025-11-25`..`2024-11-05` `initialize`) with launch-bound consumer/session scope (`AGENT_WAKE_BOUND_*` / `--as-bound-caller`) and full inbox/timer parity (`agent_wake_status`, `agent_wake_inbox_{snapshot,list,show,ack}`, `agent_wake_timers_{schedule,list,show,cancel}`), and portable capability documentation (`docs/mcp.md`) ([#39](https://github.com/rwjblue/agent-wake/pull/39)).
- Durable one-shot reminder timers (`timers schedule`, `timers list`, `timers show`, `timers cancel` plus `wire` `cli_direct` ops) and a portable per-profile scheduler (`scheduler run`, `scheduler start`, `scheduler stop`, `scheduler tick`, `scheduler status`) with SQLite schema v2 auto-migration, idempotent `request_id` scheduling, atomic cancel-vs-fire settlement, grace/expiry downgrade rules, bounded single-use `resume_if_closed` grants, and `scheduler.lock` election ([#38](https://github.com/rwjblue/agent-wake/pull/38)).
- Durable local inbox CLI (`agent-wake`) backed by private per-profile SQLite (`WAL`, `BEGIN IMMEDIATE`) supporting `init`, `status`, `events publish` (flags or `--stdin`), `events snapshot`, `events list`/`inbox`, `events show`, `events ack`, `wire` (`cli_direct` v1 JSON), `config`, and `store` backup/restore/prune commands ([#37](https://github.com/rwjblue/agent-wake/pull/37)).
- RFC 8785 (JCS) canonicalization with SHA-256 deduplication over immutable `{ event, requested_policy, target_scope }`, 30-day minimum dedupe retention (`dedupe_retained_since`) with expired-retry quarantine, persisted `store_incarnation_id` fencing on mutations, per-delivery `wake_status` and session-pinned isolation, local-config caller authority, and static opaque wake notices ([#37](https://github.com/rwjblue/agent-wake/pull/37)).
