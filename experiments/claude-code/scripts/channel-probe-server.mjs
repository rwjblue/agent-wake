#!/usr/bin/env node
/**
 * Minimal zero-dependency stdio MCP server declaring experimental `claude/channel`.
 * Logs sanitized Claude-related environment variable names and JSON-RPC frames,
 * and pushes a single `notifications/claude/channel` event when a trigger file appears.
 */
import fs from 'node:fs'
import readline from 'node:readline'

const logFile = process.env.CHANNEL_PROBE_LOG || ''
const pushFile = process.env.CHANNEL_PROBE_PUSH || ''

function log(event, data) {
  if (!logFile) return
  fs.appendFileSync(logFile, JSON.stringify({ ts: Date.now(), event, ...data }) + '\n')
}

const claudeEnv = {}
for (const [k, v] of Object.entries(process.env)) {
  if (!/^(CLAUDE|MCP)/i.test(k)) continue
  claudeEnv[k] = /TOKEN|KEY|SECRET/i.test(k) ? '[REDACTED]' : v
}
log('startup', { pid: process.pid, claudeEnv })

function send(msg) {
  log('tx', { method: msg.method ?? null, id: msg.id ?? null })
  process.stdout.write(JSON.stringify(msg) + '\n')
}

const rl = readline.createInterface({ input: process.stdin })
rl.on('line', (line) => {
  if (!line.trim()) return
  let req
  try {
    req = JSON.parse(line)
  } catch {
    return
  }
  log('rx', { method: req.method ?? null, id: req.id ?? null })

  if (req.method === 'initialize') {
    send({
      jsonrpc: '2.0',
      id: req.id,
      result: {
        protocolVersion: req.params?.protocolVersion || '2025-11-25',
        capabilities: { experimental: { 'claude/channel': {} }, tools: {} },
        serverInfo: { name: 'wake-chan-probe', version: '0.1.0' },
        instructions: 'Events arrive in <channel source="wake-chan-probe"> tags.',
      },
    })
  } else if (req.method === 'notifications/initialized') {
    if (!pushFile) return
    const timer = setInterval(() => {
      if (!fs.existsSync(pushFile)) return
      const content = fs.readFileSync(pushFile, 'utf8').trim()
      fs.unlinkSync(pushFile)
      send({
        jsonrpc: '2.0',
        method: 'notifications/claude/channel',
        params: { content, meta: { probe: 'aw-03' } },
      })
    }, 200)
    timer.unref()
  } else if (req.method === 'tools/list') {
    send({ jsonrpc: '2.0', id: req.id, result: { tools: [] } })
  } else if (req.id !== undefined) {
    send({ jsonrpc: '2.0', id: req.id, result: {} })
  }
})
