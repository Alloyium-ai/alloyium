import { expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ENCRYPTED_DIRECT_PLACEHOLDER, type PortalMessage } from '../src/portal/a2a_portal_messages.ts'

// Run the actual boot, journal loader and HTTP handlers in a fresh process.
// The observer connects only after loadHistory completes. Use that as the
// readiness signal without requiring a bus or exposing the test listener.
const boot = `
  import { mock } from 'bun:test'
  import * as nats from 'nats'
  const serve = Bun.serve
  let server
  Bun.serve = options => server = serve({ ...options, hostname: '127.0.0.1', port: 0 })
  mock.module('nats', () => ({
    ...nats,
    connect: async () => {
      process.send(server.port)
      return { subscribe: () => [], drain: async () => {} }
    },
  }))
  await import('./a2a_portal.ts')
`

test('portal restart restores only matching verified direct replies and keeps journal flags private', async () => {
  const ts = '2026-07-10T21:39:08.000Z'
  const observation = (id: string): PortalMessage => ({
    id, ts, t: Date.parse(ts), kind: 'dm', channel: '@a2a-portal', from: 'docs', to: 'a2a-portal',
    type: 'reply', thread: 'review', corr: 'request-1', body: ENCRYPTED_DIRECT_PLACEHOLDER,
  })
  const reply = { ...observation('verified'), body: 'Verified reply' }
  const sensitive = { ...observation('redaction'), body: 'Bearer fixture' }
  const first = { ...observation('duplicate'), body: 'First observation' }
  const passive = observation('passive')
  const unverified = observation('unverified')
  const standalone = { ...observation('standalone'), body: 'Verified without a prior observation' }
  const other = { ...observation('other'), channel: '@other', to: 'other' }
  const mismatches = [
    { from: 'another' }, { to: 'another' }, { ts: '2026-07-10T21:39:09.000Z' },
    { type: 'msg' }, { thread: 'another' }, { corr: 'another' }, { kind: 'topic' },
  ]
  const originals = mismatches.map((_, i) => observation('mismatch-' + i))
  const journal = [
    observation(reply.id), { ...reply, verifiedDirect: true }, observation(reply.id),
    observation(sensitive.id), { ...sensitive, verifiedDirect: true },
    first, { ...first, body: 'Unrelated duplicate' }, { ...first, body: 'No placeholder', verifiedDirect: true },
    passive,
    unverified, { ...unverified, body: 'Unverified plaintext' }, { ...unverified, body: 'Invalid marker', verifiedDirect: 'true' },
    { ...standalone, verifiedDirect: true },
    other, { ...other, body: 'Wrong inbox', verifiedDirect: true },
    ...originals.flatMap((original, i) => [
      original, { ...original, ...mismatches[i], body: 'Mismatched reply', verifiedDirect: true },
    ]),
  ]
  const root = mkdtempSync(join(tmpdir(), 'portal-history-'))
  const store = join(root, 'messages.jsonl')
  const ready = Promise.withResolvers<number>()
  const timer = setTimeout(() => ready.reject(new Error('Portal startup timed out')), 10_000)
  try {
    await Bun.write(store, journal.map(row => JSON.stringify(row)).join('\n') + '\n')
    const child = Bun.spawn([process.execPath, '--no-env-file', '-e', boot], {
      cwd: join(import.meta.dir, '..'),
      env: {
        HOME: root, XDG_STATE_HOME: root, A2A_PORTAL_STORE: store, A2A_PORTAL_SEND_ENABLED: '0',
        A2A_ACI_DB: ':memory:', A2A_PORTAL_EVENT_DB: ':memory:',
        A2A_PORTAL_INBOX_API_TOKEN: '', A2A_PORTAL_INBOX_OPERATOR_TOKEN_FILE: join(root, 'unused'),
      },
      ipc(port) { ready.resolve(port) },
      stdout: 'ignore', stderr: 'pipe',
    })
    child.exited.then(async code => ready.reject(new Error(`Portal exited (${code}): ${await new Response(child.stderr).text()}`)))
    try {
      const port = await ready.promise
      const expected = [reply, sensitive, first, passive, unverified, standalone, ...originals]
      for (const path of ['/api/dm/docs', '/api/channels/@a2a-portal', '/api/channels/@other']) {
        const res = await fetch(`http://127.0.0.1:${port}${path}`, { signal: AbortSignal.timeout(2000) })
        expect(res.status).toBe(200)
        const data = await res.json()
        expect(JSON.stringify(data)).not.toContain('verifiedDirect')
        const messages = path.endsWith('@other') ? [other] : expected
        expect(data.total).toBe(messages.length)
        expect(new Set(data.messages.map((m: PortalMessage) => m.id)).size).toBe(data.messages.length)
        expect(data.messages).toEqual(messages)
      }
      const stop = new AbortController()
      const stream = await fetch('http://127.0.0.1:' + port + '/api/events?limit=100', { signal: AbortSignal.any([stop.signal, AbortSignal.timeout(5000)]) })
      expect(stream.status).toBe(200)
      let text = ''
      const decoder = new TextDecoder()
      for await (const chunk of stream.body!) {
        text += decoder.decode(chunk, { stream: true })
        if (text.includes('event: portal.snapshot.v1') && text.includes('\n\n', text.indexOf('event: portal.snapshot.v1'))) break
      }
      stop.abort()
      const snapshot = JSON.parse(text.split('event: portal.snapshot.v1\ndata: ')[1].split('\n')[0])
      const find = (id: string) => snapshot.payload.messages.find((m: PortalMessage) => m.id === id)
      expect(find(reply.id).body).toBe(reply.body)
      expect(find(sensitive.id).body).toBe('[REDACTED]')
      expect(find(unverified.id).body).toBe(ENCRYPTED_DIRECT_PLACEHOLDER)
      expect(text).not.toContain('verifiedDirect')
    } finally {
      child.kill()
      await child.exited
    }
  } finally {
    clearTimeout(timer)
    rmSync(root, { recursive: true, force: true })
  }
}, 20_000)
