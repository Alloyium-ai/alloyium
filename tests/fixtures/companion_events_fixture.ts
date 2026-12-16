import { randomBytes } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { senderPolicy } from './companion_send_fixture.ts'
import { COMPANION_INBOUND_EVENT } from '../../src/companion/companion_events_policy.ts'
import { CompanionEvents } from '../../src/companion/companion_events.ts'
import { openEventStore } from '../../src/companion/companion_events_store.ts'
import type { WebhookPost } from '../../src/companion/companion_webhook.ts'

export function eventsPolicy() {
  const policy = senderPolicy()
  policy.tools.push({ name: 'a2a-inbox-messages' })
  policy.events = { names: [COMPANION_INBOUND_EVENT], default_ttl_ms: 10000, min_ttl_ms: 100, max_ttl_ms: 60000,
    allow_no_expiry: true, verification_cache_ms: 1000, rotation_ms: 500, poll_ms: 25, timeout_ms: 1000,
    max_attempts: 3, retry_min_ms: 100, retry_max_ms: 400, preview_max_bytes: 16384, callback_response_max_bytes: 16384,
    resolver_url: 'https://cloudflare-dns.com/dns-query' }
  return policy
}

export async function eventsFixture(postOverride?: WebhookPost) {
  const directory = await mkdtemp(join(tmpdir(), 'mcp.events.'))
  const dbPath = join(directory, 'inbox.sqlite3'), keyPath = join(directory, 'state.key')
  const policy = eventsPolicy(), calls: any[] = []; let now = Date.now()
  const post: WebhookPost = postOverride ?? (async (_url, headers, body, _timeout, _resolver, beforeSend) => {
    await beforeSend?.(); const value = JSON.parse(body); calls.push({ headers, value, body })
    return { status: 200, body: JSON.stringify(value.type === 'verification' ? { challenge: value.challenge } : {}) }
  })
  let store = await openEventStore(dbPath, keyPath)
  let events = new CompanionEvents(policy.peer_id, store, async () => policy, post, () => now)
  const params = { name: COMPANION_INBOUND_EVENT, arguments: {}, delivery: { mode: 'webhook', url: 'https://callback.example.com/mcp-events/1',
    secret: `whsec_${randomBytes(32).toString('base64')}` }, cursor: null }
  const incoming = (id: string, changed: Record<string, unknown> = {}) => store.inbox.store({ recipient: policy.peer_id, envelope: {
    id, from: 'future-agent-33', to: policy.peer_id, type: 'reply', corr: 'request-1', ts: new Date(now).toISOString(),
    body: 'The complete job result. token=authorized-data. Unicode: résumé.', ...changed } as any })
  return { directory, policy, params, incoming, calls, get events() { return events }, get store() { return store },
    advance(ms: number) { now += ms }, async restart() {
      await events.stop(); store = await openEventStore(dbPath, keyPath)
      events = new CompanionEvents(policy.peer_id, store, async () => policy, post, () => now)
    }, async close() { await events.stop(); await rm(directory, { recursive: true, force: true }) } }
}
