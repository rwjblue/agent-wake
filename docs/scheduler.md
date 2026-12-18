# Agent Wake Portable One-Shot Timer Scheduler

**Status:** Frozen for AW-09 ([`rwjblue/agent-wake#19`](https://github.com/rwjblue/agent-wake/issues/19))  
**Protocol contract:** [`docs/protocol.md`](protocol.md) §6.3

Agent Wake executes durable one-shot reminders without keeping an AI agent, model turn, or shell command running while waiting. A reminder is persisted in SQLite (tables `timers` and `resume_grants`, introduced in `schema_version: 2`; current store schema is `5`), the scheduling CLI exits immediately, and a single lightweight scheduler process per wake profile owns deadline evaluation and closed-session resume dispatch.

---

## 1. Deadline Ownership and Single-Scheduler Election

- **One resident scheduler loop per wake profile:** `agent-wake scheduler run` (or `agent-wake scheduler start` for detached local testing) acquires an exclusive `flock(2)` on `<profile_dir>/scheduler.lock` (retrying briefly on transient shared read-probe contention).
- **Contender exclusion:** A second resident scheduler starting against the same profile fails immediately with typed error `lease_held_by_other`. Holding `scheduler.lock` never blocks direct CLI SQLite transactions (`timers schedule`, `timers list`, `timers show`, `timers cancel`, `events snapshot`, `events inbox`, `events show`, `events ack`) or one-shot `agent-wake scheduler tick` sweeps, which all coordinate atomically via SQLite `BEGIN IMMEDIATE`.
- **Wakeups without polling storms:**
  1. On startup, the scheduler immediately runs a recovery sweep (`tick_due_timers`) for any timers that became due or expired while offline.
  2. Between sweeps, the scheduler binds a private `0o600` Unix datagram socket at `<profile_dir>/scheduler.wake.sock` and sleeps in `poll(2)` until the earlier of `next_fire_at - now` or `poll_interval_ms` (default `1000 ms`, clamped to `50..=60000 ms`).
  3. `timers schedule` and `timers cancel` send a best-effort non-blocking 1-byte datagram nudge to `scheduler.wake.sock` after committing so newly scheduled short-horizon timers wake the loop immediately.
  4. The bounded `poll_interval_ms` cap guarantees automatic recovery after system sleep/wake or wall-clock adjustments even if the socket nudge is unavailable (for example, if a long temporary path exceeds `SUN_LEN`).
- **No per-reminder OS jobs or shell commands:** Agent Wake never generates per-reminder `launchd` plists, `systemd` timer units, `cron` entries, or shell scripts, and explicitly rejects command fields (`command`, `shell`, `exec`, `argv`, `script`, `cmd`) at the schedule boundary. Reminders emit only opaque data events (`producer_namespace: "agent-wake:scheduler"`, `idempotency_key: "timer:<occurrence_id>"`) into the local SQLite inbox.

---

## 2. Atomic Settlement, Grace Windows, and Clock Jumps

Each due or expired timer settles in its own `BEGIN IMMEDIATE` SQLite transaction using a conditional state transition:

```sql
UPDATE timers SET state = ?, settled_at = ?, ... WHERE timer_id = ? AND state = 'scheduled'
```

Because `timers cancel` executes the same conditional `UPDATE` inside `BEGIN IMMEDIATE` (guarded by `expected_store_incarnation_id`), a cancel-versus-fire race resolves to exactly one durable outcome:

- **Cancel wins:** timer moves `scheduled -> canceled`, any active `resume_grant_id` is revoked (`timer_canceled`), and zero deliveries are emitted.
- **Fire wins:** timer moves `scheduled -> fired`, one delivery + dedupe receipt is committed atomically in the same transaction, and the losing `timers cancel` receives `timer_already_settled` with `{ timer_id, occurrence_id, state: "fired", settled_at, delivery_id }`.

Deadlines are evaluated against UTC wall clock (`fire_at <= grace_until <= expires_at`) with inclusive boundaries:

| Condition | Transition | Emitted Delivery | Resume Grant |
| --- | --- | --- | --- |
| `now < fire_at` | Remains `scheduled` | None | Unchanged |
| `expires_at IS NOT NULL && now > expires_at` | `scheduled -> expired` | None (`0` deliveries) | Revoked (`timer_expired`) |
| `fire_at <= now <= grace_until` | `scheduled -> fired` | `effective_policy = requested_policy` (or `wake_if_open` with `downgrade_reason: "resume_grant_revoked"` if a `resume_if_closed` grant was revoked, e.g., after store restore) | Remains `active` until consumed or expired |
| `now > grace_until` (and not expired) | `scheduled -> fired` | `inbox_only` if requested `inbox_only`; `wake_if_open` if `allow_late_open_wake: true` and requested `wake_if_open`/`resume_if_closed`; otherwise `notify`. Sets `downgrade_reason: "late_beyond_grace"` whenever `effective_policy != requested_policy`. | Revoked (`late_beyond_grace`) |

- **Backward clock jumps before `fire_at`:** the timer waits until wall clock reaches `fire_at`.
- **Backward clock jumps after `fired` / `canceled` / `expired`:** terminal states never re-fire.
- **Forward clock jumps / laptop sleep:** evaluated strictly by the table above on the next wake tick or scheduler restart.

---

## 3. Crash and Restart Recovery

- **Clean shutdown (`SIGTERM` / `SIGINT` or `agent-wake scheduler stop`):** cancels any in-flight supervised resume workers (signaling their process groups and reaping cleanly), joins active worker threads, removes `scheduler.wake.sock`, writes `daemon-phase.json` with `phase: "offline"`, and releases `scheduler.lock`.
- **Closed-session resume dispatch & detached attach sweeps:** On each loop iteration, the resident scheduler dispatches eligible `resume_if_closed` deliveries on per-session background workers (one active worker per session, without blocking timer ticks) and sweeps expired detached interactive launches (`resume_detached_launches` past `attach_deadline_at`) to `timed_out`, leaving the underlying delivery unread in the inbox (`docs/protocol.md` §6.4). One-shot `agent-wake scheduler tick` also sweeps expired detached launches and expired `resume_grants`.
- **Unclean crash (`SIGKILL`):** the OS kernel releases `scheduler.lock` immediately. Read-only `status`, `events snapshot`, and `scheduler status` cross-check `scheduler.lock` against `daemon-phase.json`, reporting `daemon_phase: "offline"` and `lock_held: false` even if `daemon-phase.json` was left behind.
- **Restart recovery:** the next `agent-wake scheduler run` (or manual `agent-wake scheduler tick`) sweeps any timers that crossed `fire_at` or `expires_at` while down and never duplicates already-fired occurrences.
- **Backup/restore safety:** restoring a backup rotates `store_incarnation_id` and revokes any active `resume_grants` so restored copies cannot replay stale closed-session resume grants. Any timer that was still `scheduled` in the restored snapshot will fire in the new incarnation with `resume_if_closed` downgraded to `wake_if_open` (`downgrade_reason: "resume_grant_revoked"`).
- **Row-level corruption isolation:** if a single `timers` row contains corrupt column data (for example invalid JSON in `payload_details_json`), the scheduler logs and skips that row without mutating it so healthy timers behind it still fire and the resident loop does not crash-loop or spin.

---

## 4. Platform Supervision and Login/Sleep Limits

For always-on personal workstation reminders, supervise **one** `agent-wake scheduler run` process per wake profile using the host's native user service manager rather than spawning background daemons from CLI reads.

### macOS (`launchd` User LaunchAgent)

Run a single `LaunchAgent` plist (e.g., `~/Library/LaunchAgents/dev.agent-wake.scheduler.default.plist`) pointing at `agent-wake --profile default scheduler run` with `KeepAlive: true` and `RunAtLoad: true`.

- **Login limit:** a user `LaunchAgent` runs only while the user is logged into a macOS GUI/Aqua session. If the user logs out completely, the scheduler stops until the next login, at which point startup recovery evaluates any missed deadlines under the grace/expiry rules above.
- **Sleep limit:** macOS does not wake a sleeping laptop for a user `LaunchAgent` timer unless the user separately configures hardware wake (`pmset`). When the Mac wakes from sleep, the bounded `poll_interval_ms` recheck detects the wall-clock jump within one second and applies the grace (`900 s` default) or `expires_at` policy cleanly.

### Linux (`systemd --user`)

Run a single user unit (e.g., `~/.config/systemd/user/agent-wake-scheduler@.service`) executing `agent-wake --profile %i scheduler run` with `Restart=on-failure`.

- **Login limit:** by default, `systemd --user` stops all user services when the user's last login session ends. To keep reminders firing across SSH/desktop logouts on a Linux workstation or server, enable lingering once for your user account:

```bash
loginctl enable-linger "$USER"
```

- **Sleep limit:** like macOS, a suspended machine does not execute timers while asleep; on resume, the scheduler catches up within `poll_interval_ms` and enforces `grace_until` / `expires_at` without launching stale closed-session resumes.
