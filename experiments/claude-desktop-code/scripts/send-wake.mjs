#!/usr/bin/env node
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

function defaultProbeDir() {
  return (process.env.AGENT_WAKE_PROBE_DIR || path.join(os.tmpdir(), 'aw20-desktop-probe')).replace(/\/+$/, '')
}

function parseFlags(args) {
  const out = {}
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i]
    if (arg.startsWith('--')) {
      const key = arg.slice(2)
      const next = args[i + 1]
      if (!next || next.startsWith('--')) {
        out[key] = true
      } else {
        out[key] = next
        i += 1
      }
    }
  }
  return out
}

function readJsonDir(dir) {
  if (!fs.existsSync(dir)) return []
  return fs
    .readdirSync(dir)
    .filter(f => f.endsWith('.json'))
    .sort()
    .map(file => {
      try {
        return JSON.parse(fs.readFileSync(path.join(dir, file), 'utf8'))
      } catch {
        return { file, parseError: true }
      }
    })
}

function usage() {
  console.log(`Usage: node scripts/send-wake.mjs <command> [options]

Commands:
  sessions [--dir <path>]
      List discovered probe sessions and their active/surface/state snapshots.

  send --session <id> --text <message> [--mode wake|notify|next-turn-context] [--event-id <id>] [--as-user] [--dir <path>]
      Write one synthetic wake event to <dir>/inbox/<session>.json.
      Note: --as-user is probe-only for comparing Desktop UI framing; never copy asUser into a production adapter.

  receipts [--dir <path>]
      Print delivery receipts recorded under <dir>/receipts/.

  events --session <id> [--dir <path>]
      Print the NDJSON lifecycle trace for <session>.

  clean [--dir <path>]
      Delete the disposable probe directory.
`)
}

const [command, ...rest] = process.argv.slice(2)
const flags = parseFlags(rest)
const probeDir = (typeof flags.dir === 'string' ? flags.dir : defaultProbeDir()).replace(/\/+$/, '')

if (!command || command === 'help' || command === '--help' || command === '-h' || flags.help) {
  usage()
  process.exit(0)
}

if (command === 'sessions') {
  const sessions = readJsonDir(path.join(probeDir, 'sessions'))
  console.log(JSON.stringify({ probeDir, count: sessions.length, sessions }, null, 2))
  process.exit(0)
}

if (command === 'send') {
  const sessionId = typeof flags.session === 'string' ? flags.session.trim() : ''
  const text = typeof flags.text === 'string' ? flags.text : ''
  const mode = typeof flags.mode === 'string' ? flags.mode : 'wake'
  const eventId =
    typeof flags['event-id'] === 'string' && flags['event-id'].trim()
      ? flags['event-id'].trim()
      : `aw20-${Date.now()}`

  if (!sessionId || !text) {
    console.error('Error: send requires --session <id> and --text <message>')
    process.exit(2)
  }
  if (!['wake', 'notify', 'next-turn-context'].includes(mode)) {
    console.error(`Error: unsupported --mode "${mode}"`)
    process.exit(2)
  }

  const inboxDir = path.join(probeDir, 'inbox')
  fs.mkdirSync(inboxDir, { recursive: true })
  const payload = {
    eventId,
    targetSessionId: sessionId,
    mode,
    text,
    ...(flags['as-user'] === true ? { asUser: true } : {}),
    sentAt: new Date().toISOString(),
  }
  const targetFile = path.join(inboxDir, `${sessionId}.json`)
  const tmpFile = `${targetFile}.tmp-${process.pid}`
  fs.writeFileSync(tmpFile, JSON.stringify(payload, null, 2) + '\n', 'utf8')
  fs.renameSync(tmpFile, targetFile)
  console.log(JSON.stringify({ ok: true, targetFile, payload }, null, 2))
  process.exit(0)
}

if (command === 'receipts') {
  const receipts = readJsonDir(path.join(probeDir, 'receipts'))
  console.log(JSON.stringify({ probeDir, count: receipts.length, receipts }, null, 2))
  process.exit(0)
}

if (command === 'events') {
  const sessionId = typeof flags.session === 'string' ? flags.session.trim() : ''
  if (!sessionId) {
    console.error('Error: events requires --session <id>')
    process.exit(2)
  }
  const filePath = path.join(probeDir, 'events', `${sessionId}.jsonl`)
  if (!fs.existsSync(filePath)) {
    console.error(`No event log found at ${filePath}`)
    process.exit(1)
  }
  process.stdout.write(fs.readFileSync(filePath, 'utf8'))
  process.exit(0)
}

if (command === 'clean') {
  fs.rmSync(probeDir, { recursive: true, force: true })
  console.log(JSON.stringify({ ok: true, removed: probeDir }))
  process.exit(0)
}

console.error(`Unknown command: ${command}`)
usage()
process.exit(2)
