# Agent Wake

commit-message-default: auto

Install the pinned Rust (`1.100.1`) and Node.js (`22.24.0`) toolchains with `mise install` (or `rustup` + Node `>= 22.19.0`).
Run `./scripts/check.sh` (or `mise run check`) to execute the exact checks run
in CI (`cargo fmt --all -- --check`, `cargo clippy --locked --all-targets -- -D warnings`,
`cargo test --locked`, `cargo build --locked`, `npm run typecheck`, `npm run build:pi`,
`npm run verify:pi`, `npm run test:pi`, and `npm run test:conformance`).

Use disposable `--state-dir` / `AGENT_WAKE_STATE_DIR` roots for local testing.
Do not modify user-level profiles, push release tags, or publish packages without
explicit approval.

See [`docs/protocol.md`](docs/protocol.md) for the frozen v1 local inbox contract
and [`README.md`](README.md) for the disposable five-command walkthrough.
