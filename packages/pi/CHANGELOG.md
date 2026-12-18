# Changelog

All notable changes to `@rwjblue/pi-agent-wake` are documented in this file.

## Unreleased

- Capture tmux `#{session_id}` and `#{session_name}` at registration time via `tmux display-message` (instead of relying on unset `TMUX_SESSION`) so closed tmux panes reopen in their originally captured tmux session ([#47](https://github.com/rwjblue/agent-wake/pull/47)).
- Automatically capture terminal surface context (`rex`, `tmux`, `zellij`, `ghostty`) during `resume.register` and immediately deliver the triggering wake when reopened into a live interactive tab via a `detached` resume launcher (`detached_resume_delivery_ids`) ([#45](https://github.com/rwjblue/agent-wake/pull/45)).
- Reopen closed saved Pi chats once for operator-authorized `/agent-wake schedule --resume` reminders when a local launcher is configured (`agent-wake config set-resume-launcher ... --stdin-mode keep_open`), while deferring whenever any managed Pi view is still open or busy and failing closed (closing the view without writing `.jsonl`) if you open a chat while a resumed wake turn is actively running. Unmanaged `pi --no-extensions` sessions remain outside the managed lock boundary ([#43](https://github.com/rwjblue/agent-wake/pull/43)).
- Add the native Pi extension package (`@rwjblue/pi-agent-wake`) providing session-bound schedule, list, cancel, inbox, and acknowledgment controls plus idle same-chat wakes backed by `agent-wake` session leases and wake confirmation ([#41](https://github.com/rwjblue/agent-wake/pull/41)).
