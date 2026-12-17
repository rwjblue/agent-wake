# Changelog

All notable changes to `@rwjblue/pi-agent-wake` are documented in this file.

## Unreleased

- Reopen closed saved Pi chats once for operator-authorized `/agent-wake schedule --resume` reminders when a local launcher is configured (`agent-wake config set-resume-launcher ... --stdin-mode keep_open`), while deferring whenever any managed Pi view is still open or busy and failing closed (closing the view without writing `.jsonl`) if you open a chat while a resumed wake turn is actively running. Unmanaged `pi --no-extensions` sessions remain outside the managed lock boundary.
- Add the native Pi extension package (`@rwjblue/pi-agent-wake`) providing session-bound schedule, list, cancel, inbox, and acknowledgment controls plus idle same-chat wakes backed by `agent-wake` session leases and wake confirmation.
