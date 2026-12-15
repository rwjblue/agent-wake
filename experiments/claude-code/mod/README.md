# wake-probe

Minimal Claude Code Mod plugin used by the Agent Wake AW-03 investigation to probe same-chat idle wake, composer draft guards, permission-wait detection, session rebinding across `/branch`, `/resume`, and `/clear`, Escape drop handling, cross-session peer messaging, and versioned `$.store` compare-and-swap leases.

## Usage

Validate and run the offline test suite (no Anthropic login or network required):

```bash
claude plugin validate --strict experiments/claude-code/mod
claude plugin test experiments/claude-code/mod
```
