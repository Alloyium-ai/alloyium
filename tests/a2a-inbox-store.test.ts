import { describe, expect, test } from 'bun:test'
import { Database } from 'bun:sqlite'
import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { A2AChannel, signEnvelope, verifyEnvelope } from '../src/transport/a2a-channel.ts'
import { A2AInboxStore, A2A_INBOX_SCHEMA_VERSION, migrateA2AInboxDb } from '../src/transport/a2a_inbox_store.ts'
import { PendingTimeoutError } from '../src/transport/uds_frame.ts'

const env = (id: string, to: string, over: Record<string, unknown> = {}) => ({
  v: 1,
  id,
  from: 'sender-a',
  to,
  type: 'request',
  ts: '2026-06-23T12:00:00.000Z',
  thread: 'thread-1',
  body: 'hello',
  attrs: { k: 'v' },
  ...over,
})

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

async function waitFor(fn: () => boolean, ms = 1000, step = 10): Promise<boolean> {
  const deadline = Date.now() + ms
  while (Date.now() < deadline) {
    if (fn()) return true
    await Bun.sleep(step)
  }
  return fn()
}

async function receiveDirect(ch: A2AChannel, envelope: ReturnType<typeof env>): Promise<boolean> {
  const raw = new TextEncoder().encode(JSON.stringify(envelope))
  return (ch as any).handleInbound(raw, `alloyium.a2a.agent.${envelope.to}.inbox`, 'direct')
}

describe('signed direct self messages', () => {
  test('the dedicated receiver retains signed msg, request and reply bodies and keeps topic echo suppression', async () => {
    const store = new A2AInboxStore(new Database(':memory:'))
    const keys = await crypto.subtle.generateKey('Ed25519', true, ['sign', 'verify']) as CryptoKeyPair
    let authorized = true, authorizations = 0, injections = 0
    const channel = new A2AChannel(async () => { injections++ }, { agentId: 'companion-nodeb-1', sigAlg: 'ed25519',
      devNoAuth: false, allowSignedDirectSelfMessages: true, inboxStore: store, inboxInjectPaused: true,
      beforeDirectReceive: async () => { authorizations++; if (!authorized) throw new Error('fixture owner revoked') } })
    const runtime = channel as any
    runtime.verifyInbound = async (value: any) => await verifyEnvelope(value, keys.publicKey, 'ed25519') ? 'ok' : 'bad'
    const body = '界'.repeat(9000)
    try {
      for (const type of ['msg', 'request', 'reply']) {
        const message = env(`self-${type}`, 'companion-nodeb-1', { from: 'companion-nodeb-1', type, body,
          ts: new Date().toISOString(), alg: 'ed25519', ...(type === 'reply' ? { corr: 'self-request' } : {}) }) as any
        message.sig = await signEnvelope(message, 'ed25519', keys.privateKey)
        expect(await receiveDirect(channel, message)).toBe(true)
        const retained = store.read('companion-nodeb-1', message.id)!
        expect(retained.body === body).toBe(true)
        expect(retained).toMatchObject({ from_agent: 'companion-nodeb-1', to_agent: 'companion-nodeb-1', msg_type: type,
          corr: type === 'reply' ? 'self-request' : null, injected: 0 })
      }
      const topic = env('self-topic', 'topic:fixture', { from: 'companion-nodeb-1', type: 'msg', body,
        ts: new Date().toISOString(), alg: 'ed25519' }) as any
      topic.sig = await signEnvelope(topic, 'ed25519', keys.privateKey)
      expect(await runtime.handleInbound(Buffer.from(JSON.stringify(topic)), 'alloyium.a2a.topic.fixture', 'topic')).toBe(true)
      expect(channel.counts().self).toBe(1)
      expect(injections).toBe(0)
      expect(authorizations).toBe(6)
      const invalid = env('self-badsig', 'companion-nodeb-1', { from: 'companion-nodeb-1', type: 'msg',
        ts: new Date().toISOString(), alg: 'ed25519', sig: topic.sig }) as any
      expect(await receiveDirect(channel, invalid)).toBe(true)
      expect(store.read('companion-nodeb-1', invalid.id)).toBeNull()
      expect(channel.counts().badsig).toBe(1)
      const misrouted = env('self-misroute', 'other-peer', { from: 'companion-nodeb-1', type: 'msg',
        ts: new Date().toISOString(), alg: 'ed25519' }) as any
      misrouted.sig = await signEnvelope(misrouted, 'ed25519', keys.privateKey)
      expect(await runtime.handleInbound(Buffer.from(JSON.stringify(misrouted)), 'alloyium.a2a.agent.companion-nodeb-1.inbox', 'direct')).toBe(true)
      expect(store.read('companion-nodeb-1', misrouted.id)).toBeNull()
      expect(channel.counts().misroute).toBe(1)
      const revoked = env('self-revoked', 'companion-nodeb-1', { from: 'companion-nodeb-1', type: 'msg',
        ts: new Date().toISOString(), alg: 'ed25519' }) as any
      revoked.sig = await signEnvelope(revoked, 'ed25519', keys.privateKey)
      authorized = false
      expect(await receiveDirect(channel, revoked)).toBe(false)
      expect(store.read('companion-nodeb-1', revoked.id)).toBeNull()
    } finally { await channel.stop(); store.close() }
  })

  test('the flag cannot allow unsigned or HMAC self sends', async () => {
    for (const options of [{ devNoAuth: true }, { sigAlg: 'hmac' as const }]) {
      const channel = new A2AChannel(async () => {}, { agentId: 'companion-nodeb-1', allowSignedDirectSelfMessages: true, ...options })
      ;(channel as any).started = true
      expect(JSON.parse((await channel.callTool('a2a_send', { to: 'companion-nodeb-1', type: 'msg', body: 'fixture',
        allowSignedDirectSelfMessages: true })).content[0].text))
        .toEqual({ ok: false, error: 'self_send' })
      await channel.stop()
    }
  })
})

describe('native inbox consumer delivery verification', () => {
  function fixture(mode: 'compatible' | 'denied' | 'upgraded' | 'ambiguous' | 'unreadable' | 'unapplied') {
    const channel = new A2AChannel(async () => {}, { agentId: 'companion-nodeb-1', inboxMaxDeliver: -1,
      inboxNakBackoffMs: 25, transportAuth: 'none' })
    const internal = channel as any
    const config = { filter_subject: 'alloyium.a2a.agent.companion-nodeb-1.inbox', deliver_policy: 'all', ack_policy: 'explicit',
      max_deliver: mode === 'compatible' ? -1 : 5, max_ack_pending: internal.inboxMaxAckPending,
      ack_wait: internal.inboxAckWaitMs * 1000000 }
    const calls = { info: 0, update: 0, consumed: false }
    internal.nc = { async jetstreamManager() { return { consumers: {
      async info() {
        calls.info++
        if (calls.info > 1 && mode === 'unreadable') throw new Error('fixture consumer readback unavailable')
        return { config: { ...config }, ack_floor: { stream_seq: 42 } }
      },
      async update() {
        calls.update++
        if (mode === 'upgraded' || mode === 'ambiguous' || mode === 'unreadable') config.max_deliver = -1
        if (mode === 'denied' || mode === 'ambiguous' || mode === 'unreadable') throw new Error('fixture consumer update denied')
        return { config: { ...config } }
      },
      async add() { throw new Error('fixture must preserve the existing durable') },
      async delete() { throw new Error('fixture must preserve the existing durable') },
    } } } }
    internal.js = { consumers: { async get() { return { async consume() {
      calls.consumed = true; return { stop() {}, async *[Symbol.asyncIterator]() {} }
    } } } } }
    return { internal, calls, config }
  }

  test('refuses the exact failed-update finite-consumer regression', async () => {
    const { internal, calls, config } = fixture('denied')
    await expect(internal.subscribeInbox()).rejects.toThrow('a2a_inbox_consumer_tuning_unverified')
    expect(calls).toEqual({ info: 2, update: 1, consumed: false }); expect(config.max_deliver).toBe(5)
  })
  test('uses a verified compatible consumer without mutation', async () => {
    const { internal, calls } = fixture('compatible'); await internal.subscribeInbox()
    expect(calls).toEqual({ info: 1, update: 0, consumed: true })
  })
  test.each(['upgraded', 'ambiguous'] as const)('verifies an in-place %s update before consumption', async mode => {
    const { internal, calls, config } = fixture(mode); await internal.subscribeInbox()
    expect(calls).toEqual({ info: 2, update: 1, consumed: true }); expect(config.max_deliver).toBe(-1)
  })
  test('refuses an ambiguous update when readback fails', async () => {
    const { internal, calls } = fixture('unreadable')
    await expect(internal.subscribeInbox()).rejects.toThrow('fixture consumer readback unavailable')
    expect(calls.consumed).toBe(false); expect(calls.update).toBe(1)
  })
  test('refuses a successful update response without compatible readback', async () => {
    const { internal, calls } = fixture('unapplied')
    await expect(internal.subscribeInbox()).rejects.toThrow('a2a_inbox_consumer_tuning_unverified')
    expect(calls.consumed).toBe(false); expect(calls.info).toBe(2)
  })
})

describe('A2AInboxStore', () => {
  test('stores direct inbox messages idempotently, scoped by recipient, and acks', () => {
    const store = new A2AInboxStore(':memory:')
    expect(store.store({ recipient: 'agent-b', envelope: env('m1', 'agent-b') }).inserted).toBe(true)
    expect(store.store({ recipient: 'agent-b', envelope: env('m1', 'agent-b') }).inserted).toBe(false)
    expect(store.store({ recipient: 'agent-c', envelope: env('m1', 'agent-c') }).inserted).toBe(true)
    store.store({ recipient: 'agent-b', envelope: env('m-filter', 'agent-b', { type: 'reply', corr: 'req-1', body: '{"schema":"codex.job.completed.v1","job_id":"job-1"}' }) })

    expect(store.list({ recipient: 'agent-b' }).messages).toHaveLength(2)
    expect(store.list({ recipient: 'agent-c' }).messages).toHaveLength(1)
    expect(store.list({ recipient: 'agent-b', type: 'reply' }).messages.map((m) => m.env_id)).toEqual(['m-filter'])
    expect(store.list({ recipient: 'agent-b', corr: 'req-1', bodyContains: 'job-1' }).messages.map((m) => m.env_id)).toEqual(['m-filter'])
    expect(store.list({ recipient: 'agent-b', jobId: 'job-1' }).messages.map((m) => m.env_id)).toEqual(['m-filter'])
    expect(store.list({ recipient: 'agent-b', schema: 'codex.job.completed.v1' }).messages.map((m) => m.env_id)).toEqual(['m-filter'])
    expect(store.read('agent-b', 'm1')?.body).toBe('hello')
    expect(store.read('agent-b', 'm1')?.injected).toBe(0)
    expect(store.read('agent-b', 'm1')).toMatchObject({ inject_attempts: 0, inject_dead: 0, inject_dead_at: null })
    expect(store.pendingInjection('agent-b').map((m) => m.env_id).sort()).toEqual(['m-filter', 'm1'])

    const failed = store.recordInjectFailure('agent-b', 'm1', 'Error: temporary')
    expect(failed).toMatchObject({ inject_attempts: 1, last_inject_error: 'Error: temporary', inject_dead: 0 })

    const injected = store.markInjected('agent-b', 'm1', '2026-06-23T12:00:30.000Z')
    expect(injected?.injected).toBe(1)
    expect(injected?.injected_at).toBe('2026-06-23T12:00:30.000Z')
    expect(injected).toMatchObject({ inject_attempts: 0, last_inject_error: null, inject_dead: 0, inject_dead_at: null })
    expect(store.pendingInjection('agent-b').map((m) => m.env_id)).toEqual(['m-filter'])

    const acked = store.ack('agent-b', 'm1', '2026-06-23T12:01:00.000Z')
    expect(acked?.handled).toBe(1)
    expect(acked?.handled_at).toBe('2026-06-23T12:01:00.000Z')
    expect(store.list({ recipient: 'agent-b', handled: false }).messages).toHaveLength(1)
    expect(store.list({ recipient: 'agent-b', handled: true }).messages).toHaveLength(1)
    store.close()
  })

  test('persists messages across store restart', () => {
    const dir = mkdtempSync(join(tmpdir(), 'a2a-inbox-store-'))
    const dbPath = join(dir, 'inbox.sqlite3')
    try {
      const first = new A2AInboxStore(dbPath)
      first.store({ recipient: 'agent-b', envelope: env('m2', 'agent-b', { body: 'durable' }) })
      first.close()

      const second = new A2AInboxStore(dbPath)
      expect(second.read('agent-b', 'm2')?.body).toBe('durable')
      second.close()
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test('direct receive is wait/list visible within 2s while session injection is blocked', async () => {
    const store = new A2AInboxStore(':memory:')
    const blocked = deferred()
    let injectStarted = 0
    const ch = new A2AChannel(async () => {
      injectStarted++
      await blocked.promise
    }, { enabled: false, agentId: 'agent-b', devNoAuth: true, inboxStore: store, inboxInjectRetryBaseMs: 5, inboxInjectRetryMaxMs: 20 })
    ;(ch as any).started = true
    try {
      const waitStartedAt = Date.now()
      const wait = ch.callTool('a2a-inbox-messages', {
        action: 'wait',
        from: 'sender-a',
        timeout_ms: 2000,
        poll_ms: 25,
      })
      const receiveStartedAt = Date.now()
      await expect(receiveDirect(ch, env('m-blocked', 'agent-b', { body: 'blocked inject' }))).resolves.toBe(true)
      expect(Date.now() - receiveStartedAt).toBeLessThan(200)

      const parsed = JSON.parse((await wait).content[0].text)
      expect(Date.now() - waitStartedAt).toBeLessThan(2000)
      expect(parsed).toMatchObject({ ok: true, self: 'agent-b', timed_out: false })
      expect(parsed.messages).toHaveLength(1)
      expect(parsed.messages[0]).toMatchObject({ id: 'm-blocked', body: 'blocked inject', injected: false })
      expect(store.read('agent-b', 'm-blocked')?.injected).toBe(0)
      expect(await waitFor(() => injectStarted === 1)).toBe(true)

      blocked.resolve()
      expect(await waitFor(() => store.read('agent-b', 'm-blocked')?.injected === 1)).toBe(true)
    } finally {
      await ch.stop()
      store.close()
    }
  })

  test('pending direct inbox rows replay exactly once across session restart during a stalled inject', async () => {
    const store = new A2AInboxStore(':memory:')
    const never = new Promise<void>(() => {})
    let stalledAttempts = 0
    const ch1 = new A2AChannel(async () => {
      stalledAttempts++
      await never
    }, { enabled: false, agentId: 'agent-b', devNoAuth: true, inboxStore: store, inboxInjectRetryBaseMs: 5, inboxInjectRetryMaxMs: 20 })
    ;(ch1 as any).started = true
    try {
      await expect(receiveDirect(ch1, env('m-restart', 'agent-b', { body: 'survive restart' }))).resolves.toBe(true)
      expect(await waitFor(() => stalledAttempts === 1)).toBe(true)
      expect(store.read('agent-b', 'm-restart')?.injected).toBe(0)
      await ch1.stop()

      const injectedIds: string[] = []
      const ch2 = new A2AChannel(async (_content, attrs) => {
        injectedIds.push(attrs.id)
      }, { enabled: false, agentId: 'agent-b', devNoAuth: true, inboxStore: store, inboxInjectRetryBaseMs: 5, inboxInjectRetryMaxMs: 20 })
      ;(ch2 as any).started = true
      try {
        ;(ch2 as any).scheduleInboxInjectScan('reattach-test')
        expect(await waitFor(() => store.read('agent-b', 'm-restart')?.injected === 1)).toBe(true)
        expect(injectedIds).toEqual(['m-restart'])
        expect(store.pendingInjection('agent-b').map((m) => m.env_id)).toEqual([])
      } finally {
        await ch2.stop()
      }
    } finally {
      await ch1.stop()
      store.close()
    }
  })

  test('inject queue full still persists and later drains pending rows from the durable store', async () => {
    const store = new A2AInboxStore(':memory:')
    const firstBlocked = deferred()
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      injectedIds.push(attrs.id)
      if (attrs.id === 'm-q1') await firstBlocked.promise
    }, {
      enabled: false,
      agentId: 'agent-b',
      devNoAuth: true,
      inboxStore: store,
      inboxInjectQueueMax: 1,
      inboxInjectRetryBaseMs: 5,
      inboxInjectRetryMaxMs: 20,
    })
    ;(ch as any).started = true
    try {
      await expect(receiveDirect(ch, env('m-q1', 'agent-b', { body: 'q1' }))).resolves.toBe(true)
      expect(await waitFor(() => injectedIds.includes('m-q1'))).toBe(true)

      await expect(receiveDirect(ch, env('m-q2', 'agent-b', { body: 'q2' }))).resolves.toBe(true)
      await expect(receiveDirect(ch, env('m-q3', 'agent-b', { body: 'q3' }))).resolves.toBe(true)
      expect(store.list({ recipient: 'agent-b', limit: 10 }).messages.map((m) => m.env_id).sort()).toEqual(['m-q1', 'm-q2', 'm-q3'])
      expect(ch.counts().inbox_queue_full).toBeGreaterThanOrEqual(1)

      firstBlocked.resolve()
      expect(await waitFor(() => store.pendingInjection('agent-b').length === 0, 1000, 10)).toBe(true)
      expect(injectedIds).toEqual(['m-q1', 'm-q2', 'm-q3'])
    } finally {
      await ch.stop()
      store.close()
    }
  })

  test('migrates legacy inbox rows with indexed body metadata columns', () => {
    const db = new Database(':memory:')
    db.exec(`
      CREATE TABLE a2a_inbox_message (
        env_id TEXT NOT NULL,
        recipient TEXT NOT NULL,
        from_agent TEXT NOT NULL,
        to_agent TEXT NOT NULL,
        msg_type TEXT NOT NULL,
        thread TEXT,
        corr TEXT,
        ts TEXT NOT NULL,
        delivered_at TEXT NOT NULL,
        subject TEXT,
        body TEXT NOT NULL,
        attrs_json TEXT,
        raw_envelope TEXT NOT NULL,
        handled INTEGER NOT NULL DEFAULT 0 CHECK (handled IN (0,1)),
        handled_at TEXT,
        PRIMARY KEY (recipient, env_id)
      );
      INSERT INTO a2a_inbox_message (
        env_id, recipient, from_agent, to_agent, msg_type, thread, corr, ts,
        delivered_at, subject, body, attrs_json, raw_envelope
      ) VALUES (
        'm-legacy', 'agent-b', 'sender-a', 'agent-b', 'reply', 'thread-1', 'req-1',
        '2026-06-23T12:00:00.000Z', '2026-06-23T12:00:00.000Z', NULL,
        '{"schema":"codex.job.completed.v1","job_id":"job-legacy"}', NULL, '{}'
      );
      INSERT INTO a2a_inbox_message (
        env_id, recipient, from_agent, to_agent, msg_type, thread, corr, ts,
        delivered_at, subject, body, attrs_json, raw_envelope
      ) VALUES (
        'm-text', 'agent-b', 'sender-a', 'agent-b', 'msg', 'thread-1', NULL,
        '2026-06-23T12:00:00.000Z', '2026-06-23T12:00:01.000Z', NULL,
        'not json', NULL, '{}'
      );
    `)
    try {
      const store = new A2AInboxStore(db)
      const migrated = store.read('agent-b', 'm-legacy')
      expect(migrated?.body_schema).toBe('codex.job.completed.v1')
      expect(migrated?.body_job_id).toBe('job-legacy')
      expect(store.read('agent-b', 'm-text')?.body_job_id).toBeNull()
      expect(migrated?.injected).toBe(1)
      expect(migrated?.injected_at).toBe('2026-06-23T12:00:00.000Z')
      expect(migrated?.injected_assumed).toBe(1)
      expect(migrated).toMatchObject({ inject_attempts: 0, last_inject_error: null, inject_dead: 0, inject_dead_at: null })
      expect(store.read('agent-b', 'm-text')?.injected).toBe(1)
      expect(store.pendingInjection('agent-b')).toEqual([])
      expect(store.list({ recipient: 'agent-b', jobId: 'job-legacy' }).messages.map((m) => m.env_id)).toEqual(['m-legacy'])
      expect(store.list({ recipient: 'agent-b', schema: 'codex.job.completed.v1' }).messages.map((m) => m.env_id)).toEqual(['m-legacy'])

      store.store({ recipient: 'agent-b', envelope: env('m-new', 'agent-b'), deliveredAt: '2026-06-23T12:00:02.000Z' })
      expect(store.read('agent-b', 'm-new')?.injected).toBe(0)
      expect(store.pendingInjection('agent-b').map((m) => m.env_id)).toEqual(['m-new'])

      const indexes = db.prepare("PRAGMA index_list('a2a_inbox_message')").all() as Array<{ name: string }>
      expect(indexes.map((row) => row.name)).toContain('a2a_inbox_recipient_body_job_id_idx')
      expect(indexes.map((row) => row.name)).toContain('a2a_inbox_recipient_body_schema_idx')
      expect(indexes.map((row) => row.name)).toContain('a2a_inbox_recipient_injected_idx')
      expect(db.prepare('PRAGMA user_version').get()).toEqual({ user_version: A2A_INBOX_SCHEMA_VERSION })
    } finally {
      db.close()
    }
  })

  test('legacy migrated history stays out of startup replay until JetStream redelivery reopens it', async () => {
    const db = new Database(':memory:')
    db.exec(`
      CREATE TABLE a2a_inbox_message (
        env_id TEXT NOT NULL,
        recipient TEXT NOT NULL,
        from_agent TEXT NOT NULL,
        to_agent TEXT NOT NULL,
        msg_type TEXT NOT NULL,
        thread TEXT,
        corr TEXT,
        ts TEXT NOT NULL,
        delivered_at TEXT NOT NULL,
        subject TEXT,
        body TEXT NOT NULL,
        attrs_json TEXT,
        raw_envelope TEXT NOT NULL,
        handled INTEGER NOT NULL DEFAULT 0 CHECK (handled IN (0,1)),
        handled_at TEXT,
        PRIMARY KEY (recipient, env_id)
      );
      INSERT INTO a2a_inbox_message (
        env_id, recipient, from_agent, to_agent, msg_type, thread, corr, ts,
        delivered_at, subject, body, attrs_json, raw_envelope
      ) VALUES (
        'm-redeliver', 'agent-b', 'sender-a', 'agent-b', 'msg', NULL, NULL,
        '2026-06-23T12:00:00.000Z', '2026-06-23T12:00:00.000Z',
        'alloyium.a2a.agent.agent-b.inbox', 'legacy maybe not injected', NULL, '{}'
      );
      INSERT INTO a2a_inbox_message (
        env_id, recipient, from_agent, to_agent, msg_type, thread, corr, ts,
        delivered_at, subject, body, attrs_json, raw_envelope
      ) VALUES (
        'm-collide', 'agent-b', 'sender-a', 'agent-b', 'msg', NULL, NULL,
        '2026-06-23T12:00:00.000Z', '2026-06-23T12:00:01.000Z',
        'alloyium.a2a.agent.agent-b.inbox', 'legacy collide', NULL, '{}'
      );
    `)
    const store = new A2AInboxStore(db)
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      injectedIds.push(attrs.id)
    }, { enabled: false, agentId: 'agent-b', devNoAuth: true, inboxStore: store, inboxInjectRetryBaseMs: 5, inboxInjectRetryMaxMs: 20 })
    ;(ch as any).started = true
    try {
      expect(store.read('agent-b', 'm-redeliver')).toMatchObject({ injected: 1, injected_assumed: 1 })
      expect(store.pendingInjection('agent-b')).toEqual([])

      ;(ch as any).scheduleInboxInjectScan('startup-test')
      await Bun.sleep(50)
      expect(injectedIds).toEqual([])

      await expect(receiveDirect(ch, env('m-redeliver', 'agent-b', {
        type: 'msg',
        body: 'different payload with same legacy id',
        thread: undefined,
        attrs: undefined,
      }))).resolves.toBe(true)
      await Bun.sleep(50)
      expect(injectedIds).toEqual([])
      expect(store.read('agent-b', 'm-redeliver')).toMatchObject({ injected: 1, injected_assumed: 1 })

      await expect(receiveDirect(ch, env('m-collide', 'agent-b', {
        type: 'msg',
        body: 'different payload with colliding id',
        thread: undefined,
        attrs: undefined,
      }))).resolves.toBe(true)
      await Bun.sleep(50)
      expect(injectedIds).toEqual([])
      expect(store.read('agent-b', 'm-collide')).toMatchObject({ injected: 1, injected_assumed: 1 })

      await expect(receiveDirect(ch, env('m-redeliver', 'agent-b', {
        type: 'msg',
        body: 'legacy maybe not injected',
        thread: undefined,
        attrs: undefined,
      }))).resolves.toBe(true)
      expect(await waitFor(() => injectedIds.includes('m-redeliver'))).toBe(true)
      expect(store.read('agent-b', 'm-redeliver')).toMatchObject({ injected: 1, injected_assumed: 0 })
    } finally {
      await ch.stop()
      store.close()
    }
  })

  test('direct inbox row that expires before async replay is dropped without session injection', async () => {
    const store = new A2AInboxStore(':memory:')
    const base = Date.parse('2026-06-23T12:00:00.000Z')
    let now = base
    let gateOpen = false
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      injectedIds.push(attrs.id)
    }, {
      enabled: false,
      agentId: 'agent-b',
      devNoAuth: true,
      inboxStore: store,
      now: () => now,
      inboxInjectRetryBaseMs: 5,
      inboxInjectRetryMaxMs: 20,
    })
    ;(ch as any).started = true
    ;(ch as any).inboxGate = () => gateOpen
    try {
      await expect(receiveDirect(ch, env('m-ttl', 'agent-b', {
        ts: new Date(base).toISOString(),
        ttl_ms: 1000,
        body: 'expires before replay',
      }))).resolves.toBe(true)
      expect(await waitFor(() => store.read('agent-b', 'm-ttl')?.injected === 0)).toBe(true)

      now = base + 1501
      gateOpen = true
      ;(ch as any).scheduleInboxInjectScan('ttl-expired-test')

      expect(await waitFor(() => store.read('agent-b', 'm-ttl')?.injected === 1)).toBe(true)
      expect(injectedIds).toEqual([])
      expect(ch.counts().expired).toBe(1)
      expect(store.pendingInjection('agent-b')).toEqual([])
    } finally {
      await ch.stop()
      store.close()
    }
  })

  for (const retryDuringReceive of [false, true]) {
    test(`retry backoff parks newer rows and durable FIFO retries the older row first (retry during receive: ${retryDuringReceive})`, async () => {
      const store = new A2AInboxStore(':memory:')
      const attempts: string[] = []
      let retryAllowed = true
      let closedGateChecks = 0
      let holdReceiveForRetry = false
      const ch = new A2AChannel(async (_content, attrs) => {
        attempts.push(attrs.id)
        if (attrs.id === 'm-old' && attempts.filter((id) => id === 'm-old').length === 1) {
          // Hold delivery until the parked rows are inspected, even if scheduling is slow.
          retryAllowed = false
          throw new Error('transient inject failure')
        }
      }, {
        enabled: false,
        agentId: 'agent-b',
        devNoAuth: true,
        inboxStore: store,
        inboxInjectRetryBaseMs: 150,
        inboxInjectRetryMaxMs: 150,
        beforeDirectReceive: async () => {
          if (!holdReceiveForRetry) return
          holdReceiveForRetry = false
          const checksBeforeReceive = closedGateChecks
          // Keep receive pending until a real retry visits the closed gate and reschedules.
          expect(await waitFor(() => closedGateChecks > checksBeforeReceive &&
            Boolean((ch as any).inboxInjectRetryTimer) &&
            !(ch as any).inboxInjectWorkerActive, 5000)).toBe(true)
        },
      })
      ;(ch as any).started = true
      ;(ch as any).inboxGate = () => {
        if (!retryAllowed) closedGateChecks++
        return retryAllowed
      }
      try {
        await expect(receiveDirect(ch, env('m-old', 'agent-b', { body: 'old' }))).resolves.toBe(true)
        expect(await waitFor(() =>
          store.read('agent-b', 'm-old')?.inject_attempts === 1 &&
          Boolean((ch as any).inboxInjectRetryTimer), 5000)).toBe(true)
        expect(attempts).toEqual(['m-old'])
        expect(store.read('agent-b', 'm-old')).toMatchObject({ injected: 0, inject_attempts: 1, inject_dead: 0 })
        holdReceiveForRetry = retryDuringReceive

        await expect(receiveDirect(ch, env('m-new', 'agent-b', { body: 'new' }))).resolves.toBe(true)
        // A retry can replace its timer and clear the memory queue during receive.
        // Inspect durable state and an idle worker with a scheduled backoff instead.
        expect(await waitFor(() => Boolean((ch as any).inboxInjectRetryTimer) &&
          !(ch as any).inboxInjectWorkerActive &&
          (ch as any).inboxInjectBackoffMs === 150 &&
          store.read('agent-b', 'm-old')?.inject_attempts === 1 &&
          store.read('agent-b', 'm-new')?.inject_attempts === 0, 5000)).toBe(true)
        expect(attempts).toEqual(['m-old'])
        expect(store.read('agent-b', 'm-new')).toMatchObject({ injected: 0, inject_attempts: 0, inject_dead: 0 })
        expect(store.pendingInjection('agent-b').map((row) => row.env_id)).toEqual(['m-old', 'm-new'])

        retryAllowed = true
        expect(await waitFor(() => store.pendingInjection('agent-b').length === 0, 5000)).toBe(true)
        expect(store.read('agent-b', 'm-old')).toMatchObject({ injected: 1, inject_attempts: 0, inject_dead: 0 })
        expect(store.read('agent-b', 'm-new')).toMatchObject({ injected: 1, inject_attempts: 0, inject_dead: 0 })
        expect(attempts).toEqual(['m-old', 'm-old', 'm-new'])
      } finally {
        await ch.stop()
        store.close()
      }
    }, 15000)
  }

  test('paused inbox injection persists rows and replays only after resume', async () => {
    const store = new A2AInboxStore(':memory:')
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      injectedIds.push(attrs.id)
    }, {
      enabled: false,
      agentId: 'agent-b',
      devNoAuth: true,
      inboxStore: store,
      inboxInjectPaused: true,
      inboxInjectRetryBaseMs: 25,
      inboxInjectRetryMaxMs: 25,
    })
    ;(ch as any).started = true
    try {
      await expect(receiveDirect(ch, env('m-paused', 'agent-b', { body: 'paused until ready' }))).resolves.toBe(true)
      await Bun.sleep(50)
      expect(injectedIds).toEqual([])
      expect(store.read('agent-b', 'm-paused')).toMatchObject({ injected: 0, inject_attempts: 0, inject_dead: 0 })

      ch.resumeInboxInject('uds-session-ready-test')
      expect(await waitFor(() => store.read('agent-b', 'm-paused')?.injected === 1, 1000, 10)).toBe(true)
      expect(injectedIds).toEqual(['m-paused'])
      expect(store.pendingInjection('agent-b')).toEqual([])
    } finally {
      await ch.stop()
      store.close()
    }
  })

  const retryableInjectFailures: Array<{ name: string; error: () => Error }> = [
    {
      name: 'UDS drain timeout',
      error: () => {
        const err = new Error('writer.drain timed out after 5ms')
        err.name = 'UdsDrainTimeoutError'
        ;(err as any).code = 'UDS_DRAIN_TIMEOUT'
        return err
      },
    },
    {
      name: 'pre-initialize session close',
      error: () => new Error('session closed before initialize'),
    },
    {
      name: 'delivery inflight full',
      error: () => new Error('delivery inflight full'),
    },
  ]

  for (const scenario of retryableInjectFailures) {
    test(`retryable ${scenario.name} dead-letters after bounded attempts and does not block a later row`, async () => {
      const store = new A2AInboxStore(':memory:')
      const attempts: string[] = []
      const injectedIds: string[] = []
      const poisonedId = `m-retryable-${scenario.name.replace(/[^a-z]+/gi, '-').toLowerCase()}`
      const ch = new A2AChannel(async (_content, attrs) => {
        attempts.push(attrs.id)
        if (attrs.id === poisonedId) throw scenario.error()
        injectedIds.push(attrs.id)
      }, {
        enabled: false,
        agentId: 'agent-b',
        devNoAuth: true,
        inboxStore: store,
        inboxInjectRetryBaseMs: 10,
        inboxInjectRetryMaxMs: 10,
        inboxInjectMaxAttempts: 2,
      })
      ;(ch as any).started = true
      try {
        await expect(receiveDirect(ch, env(poisonedId, 'agent-b', { body: scenario.name }))).resolves.toBe(true)
        expect(await waitFor(() => attempts.length === 1 && attempts[0] === poisonedId)).toBe(true)
        expect(store.read('agent-b', poisonedId)).toMatchObject({
          injected: 0,
          inject_attempts: 1,
          inject_dead: 0,
        })

        await expect(receiveDirect(ch, env('m-after-retryable', 'agent-b', { body: 'after retryable failure' }))).resolves.toBe(true)
        expect(await waitFor(() => store.read('agent-b', poisonedId)?.inject_dead === 1, 1000, 10)).toBe(true)
        expect(await waitFor(() => store.read('agent-b', 'm-after-retryable')?.injected === 1, 1000, 10)).toBe(true)

        expect(attempts).toEqual([poisonedId, poisonedId, 'm-after-retryable'])
        expect(injectedIds).toEqual(['m-after-retryable'])
        expect(store.read('agent-b', poisonedId)).toMatchObject({
          injected: 1,
          inject_attempts: 2,
          inject_dead: 1,
        })
        expect(store.pendingInjection('agent-b')).toEqual([])
        expect(ch.counts().inbox_inject_dead).toBe(1)
      } finally {
        await ch.stop()
        store.close()
      }
    })
  }

  test('delivery ACK timeout is bounded and does not wedge newer rows', async () => {
    const store = new A2AInboxStore(':memory:')
    const attempts: string[] = []
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      attempts.push(attrs.id)
      if (attrs.id === 'm-ack-timeout') throw new PendingTimeoutError(attrs.id, 1)
      injectedIds.push(attrs.id)
    }, {
      enabled: false,
      agentId: 'agent-b',
      devNoAuth: true,
      inboxStore: store,
      inboxInjectRetryBaseMs: 10,
      inboxInjectRetryMaxMs: 10,
      inboxInjectMaxAttempts: 2,
    })
    ;(ch as any).started = true
    try {
      await expect(receiveDirect(ch, env('m-ack-timeout', 'agent-b', { body: 'ack timeout' }))).resolves.toBe(true)
      expect(await waitFor(() => attempts.length === 1 && attempts[0] === 'm-ack-timeout')).toBe(true)

      await expect(receiveDirect(ch, env('m-after-timeout', 'agent-b', { body: 'after timeout' }))).resolves.toBe(true)
      expect(await waitFor(() => store.read('agent-b', 'm-after-timeout')?.injected === 1, 1000, 10)).toBe(true)

      expect(attempts).toEqual(['m-ack-timeout', 'm-ack-timeout', 'm-after-timeout'])
      expect(injectedIds).toEqual(['m-after-timeout'])
      expect(store.read('agent-b', 'm-ack-timeout')).toMatchObject({
        injected: 1,
        inject_attempts: 2,
        inject_dead: 1,
      })
      expect(store.pendingInjection('agent-b').map((row) => row.env_id)).toEqual([])
      expect(ch.counts().inbox_inject_dead).toBe(1)
    } finally {
      await ch.stop()
      store.close()
    }
  })

  test('expired pending row is dropped before a closed inject gate and does not block a later valid row', async () => {
    const store = new A2AInboxStore(':memory:')
    const base = Date.parse('2026-06-23T12:00:00.000Z')
    let now = base + 2000
    let gateOpen = false
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      injectedIds.push(attrs.id)
    }, {
      enabled: false,
      agentId: 'agent-b',
      devNoAuth: true,
      inboxStore: store,
      now: () => now,
      inboxInjectRetryBaseMs: 150,
      inboxInjectRetryMaxMs: 150,
    })
    ;(ch as any).started = true
    ;(ch as any).inboxGate = () => gateOpen
    try {
      store.store({
        recipient: 'agent-b',
        envelope: env('m-expired-gated', 'agent-b', {
          ts: new Date(base).toISOString(),
          ttl_ms: 1000,
          body: 'already expired',
        }),
        deliveredAt: new Date(base).toISOString(),
      })
      ;(ch as any).scheduleInboxInjectScan('expired-gated-test')

      expect(await waitFor(() => store.read('agent-b', 'm-expired-gated')?.injected === 1, 100, 5)).toBe(true)
      expect(injectedIds).toEqual([])
      expect(ch.counts().expired).toBe(1)

      await expect(receiveDirect(ch, env('m-valid-after-expired', 'agent-b', {
        ts: new Date(now).toISOString(),
        ttl_ms: 1000,
        body: 'valid later',
      }))).resolves.toBe(true)
      await Bun.sleep(50)
      expect(injectedIds).toEqual([])
      expect(store.read('agent-b', 'm-valid-after-expired')?.injected).toBe(0)

      gateOpen = true
      ;(ch as any).scheduleInboxInjectScan('valid-after-expired-test')
      expect(await waitFor(() => store.read('agent-b', 'm-valid-after-expired')?.injected === 1, 1000, 10)).toBe(true)
      expect(injectedIds).toEqual(['m-valid-after-expired'])
      expect(store.pendingInjection('agent-b')).toEqual([])
    } finally {
      await ch.stop()
      store.close()
    }
  })

  test('poison inbox row dead-letters after bounded attempts and does not block newer rows', async () => {
    const store = new A2AInboxStore(':memory:')
    const attempts: string[] = []
    const injectedIds: string[] = []
    const ch = new A2AChannel(async (_content, attrs) => {
      attempts.push(attrs.id)
      if (attrs.id === 'm-poison') throw new Error('poison inject failure')
      injectedIds.push(attrs.id)
    }, {
      enabled: false,
      agentId: 'agent-b',
      devNoAuth: true,
      inboxStore: store,
      inboxInjectRetryBaseMs: 75,
      inboxInjectRetryMaxMs: 75,
      inboxInjectMaxAttempts: 2,
    })
    ;(ch as any).started = true
    try {
      await expect(receiveDirect(ch, env('m-poison', 'agent-b', { body: 'poison' }))).resolves.toBe(true)
      expect(await waitFor(() => attempts.length === 1 && attempts[0] === 'm-poison')).toBe(true)
      expect(store.read('agent-b', 'm-poison')).toMatchObject({ injected: 0, inject_attempts: 1, inject_dead: 0 })

      await expect(receiveDirect(ch, env('m-after-poison', 'agent-b', { body: 'after poison' }))).resolves.toBe(true)
      await Bun.sleep(25)
      expect(attempts).toEqual(['m-poison'])
      expect(store.read('agent-b', 'm-after-poison')).toMatchObject({ injected: 0, inject_attempts: 0, inject_dead: 0 })

      expect(await waitFor(() => store.read('agent-b', 'm-poison')?.inject_dead === 1, 1000, 10)).toBe(true)
      expect(await waitFor(() => store.read('agent-b', 'm-after-poison')?.injected === 1, 1000, 10)).toBe(true)
      expect(attempts).toEqual(['m-poison', 'm-poison', 'm-after-poison'])
      expect(injectedIds).toEqual(['m-after-poison'])
      expect(store.read('agent-b', 'm-poison')).toMatchObject({
        injected: 1,
        inject_attempts: 2,
        inject_dead: 1,
        last_inject_error: 'Error: poison inject failure',
      })
      expect(store.pendingInjection('agent-b')).toEqual([])
      expect(ch.counts().inbox_inject_dead).toBe(1)
    } finally {
      await ch.stop()
      store.close()
    }
  })

  const seedLegacyInbox = (db: Database) => {
    // Legacy schema: no body_schema/body_job_id columns yet.
    db.exec(`
      CREATE TABLE a2a_inbox_message (
        env_id TEXT NOT NULL,
        recipient TEXT NOT NULL,
        from_agent TEXT NOT NULL,
        to_agent TEXT NOT NULL,
        msg_type TEXT NOT NULL,
        thread TEXT,
        corr TEXT,
        ts TEXT NOT NULL,
        delivered_at TEXT NOT NULL,
        subject TEXT,
        body TEXT NOT NULL,
        attrs_json TEXT,
        raw_envelope TEXT NOT NULL,
        handled INTEGER NOT NULL DEFAULT 0 CHECK (handled IN (0,1)),
        handled_at TEXT,
        PRIMARY KEY (recipient, env_id)
      );
    `)
    const insert = db.prepare(`
      INSERT INTO a2a_inbox_message (
        env_id, recipient, from_agent, to_agent, msg_type, thread, corr, ts,
        delivered_at, subject, body, attrs_json, raw_envelope
      ) VALUES (?, 'agent-b', 'sender-a', 'agent-b', 'msg', NULL, NULL,
        '2026-06-23T12:00:00.000Z', ?, NULL, ?, NULL, '{}')
    `)
    // Rows whose metadata legitimately stays NULL forever: plain text, valid JSON
    // without the fields, and invalid JSON. These are the rows the pre-fix backfill
    // re-touched on every open.
    const legacyBodies: Array<{ id: string; body: string }> = []
    for (let i = 0; i < 20; i++) legacyBodies.push({ id: `m-text-${i}`, body: `not json ${i}` })
    for (let i = 0; i < 5; i++) legacyBodies.push({ id: `m-nometa-${i}`, body: '{"foo":"bar"}' })
    for (let i = 0; i < 3; i++) legacyBodies.push({ id: `m-badjson-${i}`, body: '{not valid' })
    legacyBodies.forEach((row, i) =>
      insert.run(row.id, new Date(Date.parse('2026-06-23T12:00:00.000Z') + i * 1000).toISOString(), row.body),
    )
    insert.run('m-good', '2026-06-23T13:00:00.000Z', '{"schema":"codex.job.completed.v1","job_id":"job-legacy"}')
    return legacyBodies.length + 1
  }

  test('body metadata backfill is one-shot (user_version gated): re-migrating an already-migrated db re-updates zero rows', () => {
    const db = new Database(':memory:')
    try {
      const rowCount = seedLegacyInbox(db)

      // First migration backfills the two metadata columns for every pre-existing
      // row (all NULL), so it must report a non-zero delta.
      const firstDelta = migrateA2AInboxDb(db).metadataBackfill
      expect(firstDelta).toBeGreaterThan(0)
      expect(firstDelta).toBe(rowCount * 2)

      // Re-running the migration on the already-migrated db re-updates ZERO rows —
      // legitimately-NULL rows are never re-touched.
      expect(migrateA2AInboxDb(db).metadataBackfill).toBe(0)
      expect(migrateA2AInboxDb(db).metadataBackfill).toBe(0)

      // The one-shot backfill still populated metadata correctly.
      expect(db.prepare("SELECT body_schema, body_job_id FROM a2a_inbox_message WHERE env_id = 'm-good'").get())
        .toEqual({ body_schema: 'codex.job.completed.v1', body_job_id: 'job-legacy' })
      expect(db.prepare("SELECT body_job_id FROM a2a_inbox_message WHERE env_id = 'm-text-0'").get())
        .toEqual({ body_job_id: null })
    } finally {
      db.close()
    }
  })

  test('reopening an already-migrated inbox db on disk re-updates zero rows', () => {
    const dir = mkdtempSync(join(tmpdir(), 'a2a-inbox-reopen-'))
    const dbPath = join(dir, 'inbox.sqlite3')
    try {
      const legacy = new Database(dbPath, { create: true })
      seedLegacyInbox(legacy)
      legacy.close()

      // First open (build the store) backfills the metadata columns on disk.
      const first = new A2AInboxStore(dbPath)
      expect(first.read('agent-b', 'm-good')?.body_job_id).toBe('job-legacy')
      expect(first.read('agent-b', 'm-good')?.body_schema).toBe('codex.job.completed.v1')
      expect(first.read('agent-b', 'm-text-0')?.body_job_id).toBeNull()
      first.close()

      // Reopen the SAME already-migrated DB on a fresh connection: the one-shot
      // backfill re-updates ZERO rows (no WAL churn on every process restart).
      const reopen = new Database(dbPath)
      expect(migrateA2AInboxDb(reopen).metadataBackfill).toBe(0)
      reopen.close()
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  }, 30000)

  test('disabled channel does not create a default inbox database', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'a2a-inbox-lazy-'))
    const dbPath = join(dir, 'a2a-inbox.sqlite3')
    try {
      const ch = new A2AChannel(async () => {}, { enabled: false, inboxDbPath: dbPath })
      expect(existsSync(dbPath)).toBe(false)
      await ch.start()
      expect(existsSync(dbPath)).toBe(false)
      await ch.stop()
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test('list surfaces a job_id/schema reply past the newest page (>=60 newer messages)', () => {
    const store = new A2AInboxStore(':memory:')
    const recipient = 'agent-b'
    const base = Date.parse('2026-06-23T12:00:00.000Z')
    const iso = (offsetMs: number) => new Date(base + offsetMs).toISOString()

    // The correlated reply is the OLDEST message (delivered first).
    store.store({
      recipient,
      deliveredAt: iso(0),
      envelope: env('m-reply', recipient, {
        type: 'reply',
        corr: 'req-1',
        body: JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'job-1', verdict: 'pass' }),
      }),
    })

    // 60 NEWER, non-matching messages bury it well past a newest-50 page.
    for (let i = 1; i <= 60; i++) {
      store.store({
        recipient,
        deliveredAt: iso(i * 1000),
        envelope: env(`m-noise-${i}`, recipient, { type: 'msg', body: 'noise' }),
      })
    }

    // Default limit (50) → the reply is NOT on the newest page (the regression).
    const newestPage = store.list({ recipient }).messages
    expect(newestPage).toHaveLength(50)
    expect(newestPage.map((m) => m.env_id)).not.toContain('m-reply')

    // SQL job_id filter selects it regardless of newer-message count.
    expect(store.list({ recipient, jobId: 'job-1' }).messages.map((m) => m.env_id)).toEqual(['m-reply'])

    // Same for schema.
    expect(store.list({ recipient, schema: 'codex.job.completed.v1' }).messages.map((m) => m.env_id)).toEqual(['m-reply'])

    // Non-matching job_id returns nothing.
    expect(store.list({ recipient, jobId: 'job-does-not-exist' }).messages).toHaveLength(0)

    store.close()
  })

  test('inbox tool list surfaces a buried job_id reply end-to-end (no longer a no-op)', async () => {
    const store = new A2AInboxStore(':memory:')
    const ch = new A2AChannel(async () => {}, { enabled: false, agentId: 'agent-b', inboxStore: store })
    ;(ch as any).started = true
    const base = Date.parse('2026-06-23T12:00:00.000Z')
    const iso = (offsetMs: number) => new Date(base + offsetMs).toISOString()
    try {
      store.store({
        recipient: 'agent-b',
        deliveredAt: iso(0),
        envelope: env('m-reply', 'agent-b', {
          from: 'worker-a',
          type: 'reply',
          corr: 'req-1',
          body: JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'job-1', verdict: 'pass' }),
        }),
      })
      for (let i = 1; i <= 60; i++) {
        store.store({
          recipient: 'agent-b',
          deliveredAt: iso(i * 1000),
          envelope: env(`m-noise-${i}`, 'agent-b', { type: 'msg', body: 'noise' }),
        })
      }

      const res = await ch.callTool('a2a-inbox-messages', { action: 'list', job_id: 'job-1' })
      const parsed = JSON.parse(res.content[0].text)
      expect(parsed.ok).toBe(true)
      expect(parsed.messages.map((m: any) => m.id)).toEqual(['m-reply'])

      const schemaRes = await ch.callTool('a2a-inbox-messages', { action: 'list', schema: 'codex.job.completed.v1' })
      const schemaParsed = JSON.parse(schemaRes.content[0].text)
      expect(schemaParsed.ok).toBe(true)
      expect(schemaParsed.messages.map((m: any) => m.id)).toEqual(['m-reply'])

      // Invalid job_id is now validated on list, not silently ignored.
      const bad = await ch.callTool('a2a-inbox-messages', { action: 'list', job_id: '' })
      expect(JSON.parse(bad.content[0].text)).toMatchObject({ ok: false, error: 'bad_job_id' })
    } finally {
      store.close()
    }
  })

  test('inbox tool wait returns a delayed correlated JSON worker result', async () => {
    const store = new A2AInboxStore(':memory:')
    const ch = new A2AChannel(async () => {}, { enabled: false, agentId: 'agent-b', inboxStore: store })
    ;(ch as any).started = true
    try {
      const wait = ch.callTool('a2a-inbox-messages', {
        action: 'wait',
        from: 'worker-a',
        type: 'reply',
        corr: 'req-123',
        schema: 'codex.job.completed.v1',
        job_id: 'job-123',
        timeout_ms: 1000,
        poll_ms: 25,
      })
      setTimeout(() => {
        store.store({
          recipient: 'agent-b',
          envelope: env('m-wait', 'agent-b', {
            from: 'worker-a',
            type: 'reply',
            corr: 'req-123',
            body: JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'job-123', verdict: 'pass' }),
          }),
        })
      }, 50)

      const parsed = JSON.parse((await wait).content[0].text)
      expect(parsed).toMatchObject({ ok: true, self: 'agent-b', timed_out: false })
      expect(parsed.messages).toHaveLength(1)
      expect(parsed.messages[0]).toMatchObject({ id: 'm-wait', from: 'worker-a', corr: 'req-123' })
    } finally {
      store.close()
    }
  })

  test('inbox tool wait surfaces an already-stored buried job_id/schema reply', async () => {
    const store = new A2AInboxStore(':memory:')
    const ch = new A2AChannel(async () => {}, { enabled: false, agentId: 'agent-b', inboxStore: store })
    ;(ch as any).started = true
    const base = Date.parse('2026-06-23T12:00:00.000Z')
    const iso = (offsetMs: number) => new Date(base + offsetMs).toISOString()
    try {
      store.store({
        recipient: 'agent-b',
        deliveredAt: iso(0),
        envelope: env('m-wait-buried', 'agent-b', {
          from: 'worker-a',
          type: 'reply',
          corr: 'req-123',
          body: JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'job-buried', verdict: 'pass' }),
        }),
      })
      for (let i = 1; i <= 60; i++) {
        store.store({
          recipient: 'agent-b',
          deliveredAt: iso(i * 1000),
          envelope: env(`m-wait-noise-${i}`, 'agent-b', { type: 'msg', body: 'noise' }),
        })
      }

      const parsed = JSON.parse((await ch.callTool('a2a-inbox-messages', {
        action: 'wait',
        from: 'worker-a',
        type: 'reply',
        job_id: 'job-buried',
        timeout_ms: 25,
        poll_ms: 25,
      })).content[0].text)
      expect(parsed).toMatchObject({ ok: true, self: 'agent-b', timed_out: false })
      expect(parsed.messages.map((m: any) => m.id)).toEqual(['m-wait-buried'])

      const schemaParsed = JSON.parse((await ch.callTool('a2a-inbox-messages', {
        action: 'wait',
        from: 'worker-a',
        type: 'reply',
        schema: 'codex.job.completed.v1',
        timeout_ms: 25,
        poll_ms: 25,
      })).content[0].text)
      expect(schemaParsed).toMatchObject({ ok: true, self: 'agent-b', timed_out: false })
      expect(schemaParsed.messages.map((m: any) => m.id)).toEqual(['m-wait-buried'])
    } finally {
      store.close()
    }
  })
})
