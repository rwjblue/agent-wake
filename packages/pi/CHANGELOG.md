# Changelog

All notable changes to `@rwjblue/pi-agent-wake` are documented in this file.

## Unreleased

- Add native closed-session resume support (`packages/pi/lock.ts`, `/agent-wake schedule --resume`, automatic `resume.register`, cooperative multi-view SQLite `DELETE`-mode `SHARED` live writer locking, and single-use `resume_handoff` execution in headless `pi --mode rpc`) so operator-authorized `resume_if_closed` reminders can reopen an exact saved Pi chat once without creating a second writer.
- Add the native Pi extension package (`@rwjblue/pi-agent-wake`) providing session-bound schedule, list, cancel, inbox, and acknowledgment controls plus idle same-chat wakes backed by `agent-wake` session leases and wake confirmation.
