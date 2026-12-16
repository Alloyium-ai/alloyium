import { RedisClient } from 'bun'
import { describe, expect, test } from 'bun:test'
import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { connect } from 'nats'
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import { publicBusConfigured, publicBusDeadline, publicBusEndpoint, publicBusFixtureConfig } from '../scripts/public-bus-config.ts'
import { A2AInboxStore } from '../src/transport/a2a_inbox_store.ts'
import { createVerdictSender } from '../scripts/forgejo-event-consumer.ts'
import { handleVerdictEvent } from '../src/forgejo/forgejo_verdict_handler.ts'
import { bindingKey, conflictMarkerKey, unboundBlockerKey, intentKey, ownerClaimKey, transportMessageId, VerdictBindings, VerdictIntents } from '../src/forgejo/forgejo_verdict_delivery.ts'
import { changesRequestedEnvelope, HEAD_SHA, verdictHarness, verdictSettingsFixture } from './_forgejo_event_consumer_fixtures.ts'

// Owned by private Forgejo integration CI. Reuses the disposable bus endpoints only.
describe.skipIf(!publicBusConfigured(process.env))('Forgejo verdict inbox delivery', () => {
  test('a signed verdict reaches only its originating owner and survives an inbox reopen', async () => {
    const config = publicBusFixtureConfig()
    const run = randomUUID().replaceAll('-', '')
    const prefix = `alloyium.a2a.${run}.`
    const stream = `VERDICTS_${run}`
    const pubkeyKeyPrefix = `verdict-ci:${run}:pubkey:`
    const keys: string[] = []
    const nats = await connect({ servers: publicBusEndpoint(process.env.PUBLIC_BUS_NATS_URL, 'nats:'),
      waitOnFirstConnect: false, resolve: false, timeout: config.connectTimeoutMs })
    const redis = new RedisClient(publicBusEndpoint(process.env.PUBLIC_BUS_REDIS_URL, 'redis:'),
      { connectionTimeout: config.connectTimeoutMs })
    const dir = mkdtempSync(join(tmpdir(), 'verdict-owner-inbox-'))
    const environment = 'test-' + run.slice(0, 20)
    const repo = 'example-team/oneshot-sandbox'
    const call = (cmd: string, args: string[]) => redis.send(cmd, args)
    const bindings = new VerdictBindings({ call })
    const intents = new VerdictIntents({ call })
    const h = await verdictHarness()
    const peers: A2AChannel[] = []
    const owners = [`owner-a-${run}`, `owner-b-${run}`]
    const delivered = owners.map(() => Promise.withResolvers<void>())
    const messageIds: string[] = []
    try {
      for (const [index, id] of [`notifier-${run}`, ...owners].entries()) {
        const pair = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
        const pubkey = pubkeyKeyPrefix + id
        keys.push(pubkey)
        await redis.set(pubkey, Buffer.from(await crypto.subtle.exportKey('raw', pair.publicKey)).toString('base64'))
        const peer = new A2AChannel(async () => { delivered[index - 1]?.resolve() }, {
          enabled: true, agentId: id, sharedNats: nats, sharedRedis: redis, prefix, stream, pubkeyKeyPrefix,
          devNoAuth: false, skipCreds: true, sigAlg: 'ed25519', signingKey: pair.privateKey,
          signingKeyPath: '', inboxDbPath: join(dir, id + '.sqlite'),
        })
        peers.push(peer)
        await publicBusDeadline(peer.start(), config.deliveryTimeoutMs)
        expect(peer.isStarted()).toBe(true)
      }
      const deps = { ...h.deps, bindings, intents, sender: createVerdictSender(peers[0]) }
      const settings = verdictSettingsFixture({ environment })
      for (const [i, owner] of owners.entries()) {
        const pr = 7 + i, reviewId = 11 + i
        const intent = { environment, repo, pr, reviewId, head: HEAD_SHA, verdict: 'REQUEST_CHANGES' as const, revision: 1 }
        keys.push(bindingKey(environment, repo, pr), ownerClaimKey(environment, repo, pr), intentKey(intent))
        expect(await bindings.register(environment, {
          repo, pr, ticket: String(pr), originAgentId: owner, source: 'direct', actor: owner,
        })).toBe('registered')
        const message = await h.message(changesRequestedEnvelope({ id: reviewId }, { number: pr }))
        expect((await handleVerdictEvent(message, 1, settings, deps)).code).toBe('verdict_sent')
        expect((await handleVerdictEvent(message, 2, settings, deps)).code).toBe('verdict_duplicate')
        messageIds.push(transportMessageId(intent))
      }
      await publicBusDeadline(Promise.all(delivered.map(d => d.promise)), config.deliveryTimeoutMs)
      for (const [i, owner] of owners.entries()) {
        expect(peers[i + 1].counts().inbox_persisted).toBe(1)
        const db = new A2AInboxStore(join(dir, owner + '.sqlite'))
        try {
          expect(db.read(owner, messageIds[i])?.body).toContain('REQUEST_CHANGES')
          expect(db.read(owner, messageIds[1 - i])).toBeNull()
        } finally { db.close() }
      }
      // Exercise the Redis Lua scripts themselves, including retention past the history cap.
      const pr = 7
      for (let reviewId = 20; reviewId <= 36; reviewId++) {
        await bindings.recordReceipt(environment, repo, pr, { verdict: 'APPROVED', reviewId, head: HEAD_SHA,
          to: owners[0], messageId: 'receipt-' + reviewId, deliveredAt: new Date().toISOString() })
      }
      const stored = await bindings.resolve(environment, repo, pr)
      expect(stored?.kind === 'binding' && stored.record.receipts.map(r => r.reviewId))
        .toEqual(Array.from({length: 16}, (_, i) => 21 + i))
      expect(await bindings.register(environment, { repo, pr, ticket: String(pr),
        originAgentId: owners[1], source: 'direct', actor: owners[1] })).toBe('conflict')
      const conflict = await bindings.resolve(environment, repo, pr)
      expect(conflict?.kind === 'conflict' && conflict.candidates.map(c => c.originAgentId)).toEqual(owners)
      const blocker = await intents.read(unboundBlockerKey(environment, repo, pr))
      expect(JSON.parse(String(blocker?.detail)).map((c: {originAgentId: string}) => c.originAgentId)).toEqual(owners)
      keys.push(conflictMarkerKey(environment, repo, pr), unboundBlockerKey(environment, repo, pr))
    } finally {
      for (const peer of peers) await peer.stop()
      try {
        const manager = await nats.jetstreamManager()
        if ((await manager.streams.list().next()).some(entry => entry.config.name === stream)) await manager.streams.delete(stream)
        if (keys.length) await redis.send('DEL', keys)
      } finally {
        redis.close()
        await nats.close()
        rmSync(dir, { recursive: true, force: true })
      }
    }
  }, 30_000)
})
