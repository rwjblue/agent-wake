# Agent Wake

Harness-independent, local-first durable inbox and event delivery service for AI coding agents.

- **Protocol contract:** [`docs/protocol.md`](docs/protocol.md) (`protocol_version: 1`)
- **Client capability matrix:** [`docs/capabilities.md`](docs/capabilities.md)
- **Protocol wire fixtures:** [`fixtures/protocol/README.md`](fixtures/protocol/README.md)
- **Changelog:** [`CHANGELOG.md`](CHANGELOG.md)

## Requirements

- Rust `1.100.1` (`rust-toolchain.toml` / `mise.toml`; bundles SQLite via `rusqlite`).
- Install pinned tooling with `mise install` (or `rustup`).

## Five-Command Walkthrough (Disposable State)

No resident daemon, model, vendor login, or GitHub dependency is required. Every CLI command executes short SQLite transactions (`WAL`, `BEGIN IMMEDIATE`) against a private `0o700` state directory.

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"

# 1. Publish an event via stdin (producer exits immediately after durable commit)
cat <<'EOF' | cargo run --quiet -- --producer deploy-watcher events publish --stdin --json
{
  "consumer_id": "inbox:ops",
  "idempotency_key": "deploy:staging-v42",
  "policy": "wake_if_open",
  "event": {
    "kind": "rollout_complete",
    "occurred_at": "2026-12-15T21:10:00Z",
    "subject_ref": "deploy:staging-v42",
    "summary": "Staging rollout completed",
    "details": { "revision": "v42", "external_ref": "opaque:rollout-42" }
  }
}
EOF

# 2. Read-only snapshot & oldest-first inbox list in an unrelated process (never ACKs)
cargo run --quiet -- events snapshot --consumer inbox:ops --json
cargo run --quiet -- events list --consumer inbox:ops --json

# 3. Inspect full metadata and untrusted event payload (still unread)
cargo run --quiet -- events show --consumer inbox:ops 1 --json

# 4. Explicitly acknowledge delivery #1 fenced by store_incarnation_id
STORE_INC="$(cargo run --quiet -- events snapshot --consumer inbox:ops --json | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')"
cargo run --quiet -- events ack --consumer inbox:ops --expected-store-incarnation "$STORE_INC" 1 --json

# 5. Verify unread_count is 0 while cursor remains 1 (never regresses)
cargo run --quiet -- events snapshot --consumer inbox:ops --json
```

Remove the disposable directory when finished: `rm -rf "$AGENT_WAKE_STATE_DIR"`.

Exit codes: `0` on success (`--help`/`--version` included), `1` on any argument or typed protocol error (with a single `protocol_version: 1` JSON object on stdout when `--json` or `wire` is used). Run `agent-wake status --check` to execute an explicit `PRAGMA quick_check` integrity scan on an existing store.

## Local Checks

Run the same single check command that CI executes:

```bash
./scripts/check.sh
# or with mise:
mise run check
```

This runs:
- `cargo fmt --all -- --check`
- `cargo clippy --locked --all-targets -- -D warnings`
- `cargo test --locked`
