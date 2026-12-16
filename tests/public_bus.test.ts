import { RedisClient } from 'bun'
import { afterAll, beforeAll, describe, expect, test } from 'bun:test'
import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { connect, type NatsConnection } from 'nats'
import { A2AChannel, inboxSubject, signEnvelope, type Envelope } from '../src/transport/a2a-channel.ts'
import { publicBusConfigured, publicBusDeadline, publicBusEndpoint, publicBusFixtureConfig } from '../scripts/public-bus-config.ts'

// Private full discovery has no public fixture endpoints. An explicit fixture
// endpoint enables this test and an unavailable bus then fails, rather than skips.
const configured = publicBusConfigured(process.env)

describe.skipIf(!configured)('public signed A2A bus', () => {
  let redis: RedisClient | undefined
  let nats: NatsConnection | undefined
  const channels: A2AChannel[] = []
  const keys: string[] = []
  const run = randomUUID().replaceAll('-', '')
  // UUID hex fits the protocol's namespace token bound without a label prefix.
  const prefix = `alloyium.a2a.${run}.`
  const stream = `PUBLIC_${run}`
  const pubkeyKeyPrefix = `public-ci:${run}:pubkey:`

  afterAll(async () => {
    try {
      for (const channel of channels) await channel.stop()
      if (nats) {
        const manager = await nats.jetstreamManager()
        const streams = await manager.streams.list().next()
        if (streams.some(entry => entry.config.name === stream)) await manager.streams.delete(stream)
      }
      if (redis && keys.length) await redis.send('DEL', keys)
    } finally {
      redis?.close()
      await nats?.close()
    }
  })

  beforeAll(async () => {
    const config = publicBusFixtureConfig()
    const natsUrl = publicBusEndpoint(process.env.PUBLIC_BUS_NATS_URL, 'nats:')
    const redisUrl = publicBusEndpoint(process.env.PUBLIC_BUS_REDIS_URL, 'redis:')
    // Fail the first attempt. Disable NATS's DNS pre-resolution so hostname
    // lookup occurs inside the transport timeout rather than before its timer.
    nats = await connect({ servers: natsUrl, waitOnFirstConnect: false, resolve: false, timeout: config.connectTimeoutMs })
    redis = new RedisClient(redisUrl, { connectionTimeout: config.connectTimeoutMs })
    expect(await publicBusDeadline(redis.send('PING', []), config.connectTimeoutMs)).toBe('PONG')
  })

  test('fresh identities reject tampered signatures and deliver an authenticated request and reply', async () => {
    const config = publicBusFixtureConfig()
    const natsUrl = publicBusEndpoint(process.env.PUBLIC_BUS_NATS_URL, 'nats:')
    const redisUrl = publicBusEndpoint(process.env.PUBLIC_BUS_REDIS_URL, 'redis:')
    const requestDelivered = Promise.withResolvers<void>()
    const replyDelivered = Promise.withResolvers<void>()
    const received: Array<{ content: string; from?: string; type?: string }> = []
    const senderId = `sender-${run}`
    const receiverId = `receiver-${run}`
    const signingKeys = new Map<string, CryptoKey>()
    for (const agentId of [senderId, receiverId]) {
      const signing = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
      signingKeys.set(agentId, signing.privateKey)
      const publicKey = await crypto.subtle.exportKey('raw', signing.publicKey)
      const publicKeyRecord = `${pubkeyKeyPrefix}${agentId}`
      keys.push(publicKeyRecord)
      await redis.set(publicKeyRecord, Buffer.from(publicKey).toString('base64'))
      const channel = new A2AChannel(async (content, attrs) => {
        received.push({ content, from: attrs.from, type: attrs.type })
        if (content === 'public request') requestDelivered.resolve()
        if (content === 'public reply') replyDelivered.resolve()
      }, {
        enabled: true, agentId, natsUrl, redisUrl, prefix, stream, pubkeyKeyPrefix,
        // The test network needs no transport credential; message auth is on.
        devNoAuth: false, skipCreds: true, sigAlg: 'ed25519',
        signingKey: signing.privateKey, signingKeyPath: '',
        inboxDbPath: ':memory:',
      })
      channels.push(channel)
      await publicBusDeadline(channel.start(), config.deliveryTimeoutMs)
    }
    // This envelope is structurally valid and signed by a provisioned sender.
    // Changing its body after signing isolates inbound signature enforcement.
    const forged: Envelope = {
      v: 1, id: randomUUID(), from: senderId, to: receiverId, type: 'request',
      ts: new Date().toISOString(), body: 'authentic body', alg: 'ed25519',
    } // v=1 is the A2A protocol version, not a tunable.
    forged.sig = await signEnvelope(forged, 'ed25519', signingKeys.get(senderId)!)
    forged.body = 'tampered request'
    await nats.jetstream().publish(inboxSubject(prefix, receiverId), new TextEncoder().encode(JSON.stringify(forged)))
    const verificationDeadline = performance.now() + config.deliveryTimeoutMs
    while (channels[1]!.counts().badsig === 0 && !received.some(message => message.content === forged.body)
      && performance.now() < verificationDeadline) {
      await Bun.sleep(config.pollIntervalMs)
    }
    expect(channels[1]!.counts().badsig).toBe(1)
    expect(received.some(message => message.content === forged.body)).toBe(false)

    const result = await channels[0]!.callTool('a2a_send', {
      to: receiverId, body: 'public request', type: 'request',
    })
    const request = JSON.parse(result.content[0]!.text)
    expect(request).toMatchObject({ ok: true })
    await publicBusDeadline(requestDelivered.promise, config.deliveryTimeoutMs)
    expect(received.find(message => message.content === 'public request')).toMatchObject({
      from: senderId, type: 'request',
    })
    const reply = await channels[1]!.callTool('a2a_send', {
      to: senderId, body: 'public reply', type: 'reply', corr: request.id,
    })
    expect(JSON.parse(reply.content[0]!.text)).toMatchObject({ ok: true })
    await publicBusDeadline(replyDelivered.promise, config.deliveryTimeoutMs)
    expect(received.find(message => message.content === 'public reply')).toMatchObject({
      from: receiverId, type: 'reply',
    })
  }, publicBusFixtureConfig().testTimeoutMs)

  test('R11: queued request and accepted-job terminal survive sender rotation on a cold receiver', async () => {
    const config = publicBusFixtureConfig()
    const dir = mkdtempSync(join(tmpdir(), 'sender-rotation-'))
    const senderId = `rotating-${run}`, receiverId = `cold-${run}`
    const path = join(dir, 'current.seed'), revisedPath = join(dir, 'revised.seed')
    const pairs = await Promise.all([crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']),
      crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify'])]) as CryptoKeyPair[]
    for (const [index, file] of [path, revisedPath].entries()) {
      writeFileSync(file, Buffer.from(await crypto.subtle.exportKey('pkcs8', pairs[index]!.privateKey)).subarray(-32), { mode: 0o600 })
    }
    const transport = { transportAuth: 'none' as const, refreshMs: config.testTimeoutMs,
      signingIdentity: { path, requestTimeoutMs: config.connectTimeoutMs, decryptionKeyring: { maxPreviousKeys: 3, historyFiles: [] } },
      staticWorker: { maxQueue: 1, ttlSeconds: 600 } }
    const sender = new A2AChannel(async () => {}, { enabled: true, agentId: senderId,
      natsUrl: publicBusEndpoint(process.env.PUBLIC_BUS_NATS_URL, 'nats:'),
      redisUrl: publicBusEndpoint(process.env.PUBLIC_BUS_REDIS_URL, 'redis:'),
      prefix, stream, pubkeyKeyPrefix, signingKeyPath: path, transportAuth: 'none',
      inboxDbPath: ':memory:', readPublicTransport: async () => transport })
    channels.push(sender)
    keys.push(`${pubkeyKeyPrefix}${senderId}`, `${pubkeyKeyPrefix}${senderId}:signing-reference`,
      `${pubkeyKeyPrefix}${senderId}:verification-history`)
    const received: string[] = []
    const receiver = new A2AChannel(async content => { received.push(content) }, { enabled: true, agentId: receiverId,
      sharedNats: nats!, sharedRedis: redis!, prefix, stream, pubkeyKeyPrefix,
      readPublicVerificationTimeoutMs: async () => config.connectTimeoutMs,
      signingKey: pairs[1]!.privateKey, signingKeyPath: '', skipCreds: true, inboxDbPath: ':memory:' })
    channels.push(receiver)
    const manager = await nats!.jetstreamManager()
    const durable = `claude-a2a-${receiverId}`
    const send = async (body: string, terminal = false) => {
      const result = terminal ? await sender.sendTerminalReply({ to: receiverId, body, corr: 'accepted-job' })
        : await sender.callTool('a2a_send', { to: receiverId, type: 'request', body })
      const parsed = JSON.parse(result.content[0].text)
      expect(parsed).toMatchObject({ ok: true })
      return parsed
    }
    const waitFor = async (predicate: () => boolean | Promise<boolean>) => {
      const deadline = performance.now() + config.deliveryTimeoutMs
      while (!await predicate() && performance.now() < deadline) await Bun.sleep(config.pollIntervalMs)
      expect(await predicate()).toBe(true)
    }
    try {
      await sender.start()
      expect(sender.isStarted()).toBe(true)
      await sender.markWorkerReady()
      // Create a durable with no reader: JetStream must actually retain both messages.
      await manager.consumers.add(stream, { durable_name: durable, filter_subject: inboxSubject(prefix, receiverId),
        ack_policy: 'explicit' as any, deliver_policy: 'all' as any })
      const request = await send('queued request')
      const archived = await manager.streams.getMessage(stream, { seq: request.seq })
      const oldEnvelope = JSON.parse(new TextDecoder().decode(archived.data)) as Envelope
      expect(await sender.queueWorkerJob('accepted-job')).toEqual({ ok: true })
      expect(await sender.startWorkerJob('accepted-job')).toBe(true)
      await send('queued terminal', true)
      await sender.finishWorkerJob('accepted-job', 'completed', true)
      expect(sender.getWorkerLifecycle()).toMatchObject({ state: 'idle', last_terminal: { delivered: true } })
      expect((await manager.consumers.info(stream, durable)).num_pending).toBe(2)
      console.log('R11 before rotation: queued=2; lifecycle=idle; last_terminal.delivered=true')
      transport.signingIdentity.path = revisedPath
      await sender.refreshPublicTransport()
      await receiver.start()
      await waitFor(() => received.length === 2)
      expect(received).toEqual(['queued request', 'queued terminal'])
      expect(receiver.counts()).toMatchObject({ badsig: 0, inbox_persisted: 2 })
      // Verifying a new-key message must not discard old-key verification ability.
      await send('new key')
      await waitFor(() => received.length === 3)
      expect(receiver.counts().badsig).toBe(0)
      expect(await (receiver as any).verifyInbound(oldEnvelope, { stream, sequence: request.seq })).toBe('ok')
      // Both epoch-aware and legacy signatures with an old key are barred from
      // NEW publication, even when the attacker backdates ts or claims a sequence.
      for (const versioned of [true, false]) {
        const forbidden = { ...oldEnvelope, id: randomUUID(), ts: '2026-10-07T00:00:00Z',
          body: 'retired new send', attrs: { sequence: String(request.seq) } }
        if (!versioned) delete forbidden.key_version
        forbidden.sig = await signEnvelope(forbidden, 'ed25519', pairs[0]!.privateKey)
        await nats!.jetstream().publish(inboxSubject(prefix, receiverId), new TextEncoder().encode(JSON.stringify(forbidden)))
      }
      await waitFor(() => receiver.counts().badsig === 2)
      await waitFor(async () => {
        const info = await manager.consumers.info(stream, durable)
        return info.num_pending === 0 && info.num_ack_pending === 0
      })
      expect(received).toEqual(['queued request', 'queued terminal', 'new key'])
      expect(receiver.counts().inbox_persisted).toBe(3)
      console.log('R11 real JetStream: queued request/terminal persisted; cold and warm verification passed; retired new sends rejected; pending=0; ack_pending=0')
    } finally {
      await sender.stop()
      await receiver.stop()
      rmSync(dir, { recursive: true, force: true })
    }
  }, publicBusFixtureConfig().testTimeoutMs)

})
