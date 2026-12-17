# Changelog

All notable user-visible changes to the Agent Wake Claude Code plugin are
documented here.

## Unreleased

- Initial native Claude Code CLI plugin (`packages/claude-code`) attaching
  interactive terminal sessions to the unchanged `agent-wake` core with
  single-owner leasing, draft/waiting/Stop guards, `session.load` rebind across
  `/branch`, `/resume`, and `/clear`, host-turn confirmation, bound model tools
  (`mcp__agent-wake__*`), and `/agent-wake` operator commands.
