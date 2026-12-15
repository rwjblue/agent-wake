#!/usr/bin/env node
/**
 * Minimal local loopback Anthropic Messages API (SSE) mock server for
 * zero-credential, zero-spend Claude Code CLI capability probes.
 *
 * Usage: node mock-anthropic-api.mjs --port-file <path> --log-file <path> [--perm-target <path>]
 */
import http from 'node:http'
import fs from 'node:fs'

function arg(name, fallback = '') {
  const idx = process.argv.indexOf(name)
  return idx >= 0 && process.argv[idx + 1] ? process.argv[idx + 1] : fallback
}

const portFile = arg('--port-file')
const logFile = arg('--log-file')
const permTarget = arg('--perm-target', '/tmp/aw03-perm-probe.txt')

let seq = 0

function extractText(content) {
  if (typeof content === 'string') return content
  if (Array.isArray(content)) {
    return content
      .map((b) => (typeof b?.text === 'string' ? b.text : b?.type === 'tool_result' ? '[tool_result]' : ''))
      .join('\n')
  }
  return ''
}

function sendSse(res, chunks, delayMs = 0) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
  })
  if (delayMs <= 0) {
    res.end(chunks.join(''))
    return
  }
  let idx = 0
  const timer = setInterval(() => {
    if (res.writableEnded || res.destroyed) {
      clearInterval(timer)
      return
    }
    if (idx >= chunks.length) {
      clearInterval(timer)
      res.end()
      return
    }
    res.write(chunks[idx++])
  }, delayMs)
  res.on('close', () => clearInterval(timer))
}

function textChunks(id, model, texts) {
  const out = [
    `event: message_start\ndata: ${JSON.stringify({
      type: 'message_start',
      message: {
        id: `msg_mock_${id}`,
        type: 'message',
        role: 'assistant',
        content: [],
        model,
        stop_reason: null,
        stop_sequence: null,
        usage: { input_tokens: 10, output_tokens: 1 },
      },
    })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({
      type: 'content_block_start',
      index: 0,
      content_block: { type: 'text', text: '' },
    })}\n\n`,
  ]
  for (const t of texts) {
    out.push(
      `event: content_block_delta\ndata: ${JSON.stringify({
        type: 'content_block_delta',
        index: 0,
        delta: { type: 'text_delta', text: t },
      })}\n\n`,
    )
  }
  out.push(
    `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`,
    `event: message_delta\ndata: ${JSON.stringify({
      type: 'message_delta',
      delta: { stop_reason: 'end_turn', stop_sequence: null },
      usage: { output_tokens: 10 },
    })}\n\n`,
    `event: message_stop\ndata: ${JSON.stringify({ type: 'message_stop' })}\n\n`,
  )
  return out
}

function writeToolChunks(id, model, targetPath) {
  return [
    `event: message_start\ndata: ${JSON.stringify({
      type: 'message_start',
      message: {
        id: `msg_mock_${id}`,
        type: 'message',
        role: 'assistant',
        content: [],
        model,
        stop_reason: null,
        stop_sequence: null,
        usage: { input_tokens: 10, output_tokens: 1 },
      },
    })}\n\n`,
    `event: content_block_start\ndata: ${JSON.stringify({
      type: 'content_block_start',
      index: 0,
      content_block: { type: 'tool_use', id: `toolu_mock_${id}`, name: 'Write', input: {} },
    })}\n\n`,
    `event: content_block_delta\ndata: ${JSON.stringify({
      type: 'content_block_delta',
      index: 0,
      delta: {
        type: 'input_json_delta',
        partial_json: JSON.stringify({ file_path: targetPath, content: 'permission probe\n' }),
      },
    })}\n\n`,
    `event: content_block_stop\ndata: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`,
    `event: message_delta\ndata: ${JSON.stringify({
      type: 'message_delta',
      delta: { stop_reason: 'tool_use', stop_sequence: null },
      usage: { output_tokens: 10 },
    })}\n\n`,
    `event: message_stop\ndata: ${JSON.stringify({ type: 'message_stop' })}\n\n`,
  ]
}

const server = http.createServer((req, res) => {
  let body = ''
  req.on('data', (c) => (body += c))
  req.on('end', () => {
    if (!req.url?.startsWith('/v1/messages')) {
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end('{}')
      return
    }
    seq += 1
    let parsed = {}
    try {
      parsed = JSON.parse(body || '{}')
    } catch {
      parsed = {}
    }
    const messages = Array.isArray(parsed.messages) ? parsed.messages : []
    const lastUser = [...messages].reverse().find((m) => m?.role === 'user')
    const lastText = extractText(lastUser?.content)
    const model = parsed.model || 'claude-opus-5-5'

    if (logFile) {
      fs.appendFileSync(
        logFile,
        JSON.stringify({
          seq,
          ts: Date.now(),
          model,
          messageCount: messages.length,
          lastUserPreview: lastText.slice(-600),
          userHistoryPreviews: messages
            .filter((m) => m?.role === 'user')
            .map((m) => extractText(m.content).slice(-600)),
        }) + '\n',
      )
    }

    if (lastText.includes('TRIGGER_SLOW_TURN')) {
      sendSse(res, textChunks(seq, model, ['SLOW_1 ', 'SLOW_2 ', 'SLOW_DONE']), 1200)
      return
    }
    if (lastText.includes('TRIGGER_WRITE_PERM')) {
      sendSse(res, writeToolChunks(seq, model, permTarget), 0)
      return
    }
    const wakeMatch = lastText.match(/WAKE-[A-Z0-9_-]+/)
    const reply = wakeMatch ? `ACK:${wakeMatch[0]} (req#${seq})` : `OK (req#${seq})`
    sendSse(res, textChunks(seq, model, [reply]), 0)
  })
})

server.listen(0, '127.0.0.1', () => {
  const port = server.address().port
  if (portFile) fs.writeFileSync(portFile, String(port))
  else process.stdout.write(`${port}\n`)
})
