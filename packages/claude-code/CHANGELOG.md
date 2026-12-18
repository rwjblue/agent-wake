# Changelog

All notable user-visible changes to the Agent Wake Claude Code plugin are
documented here.

## Unreleased

- Automatically register interactive Claude Code sessions and terminal surface context (`rex`, `tmux`, `zellij`, `ghostty`) with `agent-wake resume register` and add `/agent-wake schedule --resume` (`resume_if_closed`) so due reminders can reopen a closed Claude Code tab via a detached surface launcher, deliver the wake once, and leave the tab open ([#45](https://github.com/rwjblue/agent-wake/pull/45)).
- Initial native Claude Code CLI plugin (`packages/claude-code`) attaching
  interactive terminal sessions to the unchanged `agent-wake` core with
  single-owner leasing, draft/waiting/Stop guards, `session.load` rebind across
  `/branch`, `/resume`, and `/clear`, host-turn confirmation, bound model tools
  (`mcp__agent-wake__*`), and `/agent-wake` operator commands ([#44](https://github.com/rwjblue/agent-wake/pull/44)).
