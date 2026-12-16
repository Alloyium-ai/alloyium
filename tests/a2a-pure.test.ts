// A2A pure unit tests — no NATS/Redis/process. Envelope canonicalization and
// the ed25519 / HMAC sign+verify primitives (spec §6, §6.3, §15).
import { test, expect, describe } from 'bun:test'
import {
  A2AChannel, canonical, signEnvelope, verifyEnvelope, verifyCanonical, signCanonical,
  importEd25519Seed, importEd25519Pub, type Envelope,
  validateSendArgs, TokenBucket, inboxSubject, topicSubject, assertA2ASubject,
  buildA2AAttrs, isValidInbound,
  DIRECT_ENC_ALG, decryptDirectEnvelopeBody, ed25519PublicToX25519Raw,
  encryptDirectEnvelopeBody, importX25519PrivateFromEd25519Seed,
  workerExecutionPolicyFromEnv,
} from '../src/transport/a2a-channel.ts'
import {
  WORKER_EXECUTION_POLICY_SCHEMA,
  buildPeerProtocolDescriptor,
  missingFeatures,
  normalizeFeatureList,
  parsePeerProtocolDescriptor,
  sanitizeWorkerExecutionPolicy,
  type WorkerAdmissionMetadata,
} from '../src/transport/peer_protocol.ts'
import { WorkerLifecycleTracker } from '../src/workers/worker_lifecycle.ts'

const base = (over: Partial<Envelope> = {}): Envelope => ({
  v: 1, id: 'id1', from: 'scout-1', to: 'analyst-2', type: 'msg',
  ts: '2026-06-12T17:05:00Z', body: 'hello', ...over,
})

describe('canonical serialization (§6.3)', () => {
  test('fixed field order; omitted corr/ttl_ms render empty', () => {
    expect(canonical(base())).toBe('1|id1|scout-1|analyst-2|msg||2026-06-12T17:05:00Z||hello')
  })
  test('corr present (reply) and ttl_ms present', () => {
    expect(canonical(base({ type: 'reply', corr: 'r9', ttl_ms: 600000 })))
      .toBe('1|id1|scout-1|analyst-2|reply|r9|2026-12'.replace('2026-12', '2026-06-12T17:05:00Z') + '|600000|hello')
  })
  test('alg, thread and attrs are excluded from the canonical form', () => {
    const a = canonical(base({ alg: 'ed25519', thread: 'T', attrs: { k: 'v' } }))
    const b = canonical(base({ alg: 'hmac' }))
    expect(a).toBe(b)
    expect(a).toBe(canonical(base()))
  })
  test('encrypted metadata extends canonical form without changing plaintext envelopes', () => {
    const plain = canonical(base())
    const enc = canonical(base({
      body: 'ciphertext',
      enc: {
        alg: DIRECT_ENC_ALG,
        kid: 'kid',
        epk: Buffer.from(new Uint8Array(32)).toString('base64'),
        salt: Buffer.from(new Uint8Array(16)).toString('base64'),
        iv: Buffer.from(new Uint8Array(12)).toString('base64'),
      },
    }))
    expect(plain).toBe('1|id1|scout-1|analyst-2|msg||2026-06-12T17:05:00Z||hello')
    expect(enc).not.toBe(plain)
    expect(enc).toContain(DIRECT_ENC_ALG)
  })
  test('body containing | and \\ is escaped so it cannot forge a field boundary', () => {
    // body = a | b \ c
    const c = canonical(base({ body: 'a|b\\c' }))
    expect(c.endsWith('a\\|b\\\\c')).toBe(true)
    // the only UNescaped '|' are the 8 field separators
    expect(c.replace(/\\\|/g, '').replace(/\\\\/g, '').split('|').length - 1).toBe(8)
  })
})

describe('direct encryption helpers', () => {
  async function freshMaterial() {
    const kp = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
    const rawPub = new Uint8Array(await crypto.subtle.exportKey('raw', kp.publicKey))
    const pkcs8 = new Uint8Array(await crypto.subtle.exportKey('pkcs8', kp.privateKey))
    const seed = pkcs8.slice(pkcs8.length - 32)
    return { rawPub, seed, pubB64: Buffer.from(rawPub).toString('base64') }
  }

  test('ed25519 seed/public conversion agrees over X25519', async () => {
    const m = await freshMaterial()
    const staticPriv = await importX25519PrivateFromEd25519Seed(m.seed)
    const staticPub = await crypto.subtle.importKey('raw', ed25519PublicToX25519Raw(m.rawPub), { name: 'X25519' }, false, [])
    const eph = await crypto.subtle.generateKey({ name: 'X25519' }, true, ['deriveBits']) as CryptoKeyPair
    const a = new Uint8Array(await crypto.subtle.deriveBits({ name: 'X25519', public: staticPub }, eph.privateKey, 256))
    const ephPub = await crypto.subtle.importKey('raw', new Uint8Array(await crypto.subtle.exportKey('raw', eph.publicKey)), { name: 'X25519' }, false, [])
    const b = new Uint8Array(await crypto.subtle.deriveBits({ name: 'X25519', public: ephPub }, staticPriv, 256))
    expect(Buffer.from(a).equals(Buffer.from(b))).toBe(true)
  })

  test('encrypt/decrypt direct body and bind metadata with AES-GCM AAD', async () => {
    const recipient = await freshMaterial()
    const env = base({ id: 'enc-1', from: 'scout-1', to: 'analyst-2', thread: 'T', attrs: { z: 'last', a: 'first' } })
    const encrypted = await encryptDirectEnvelopeBody(env, env.body, recipient.pubB64)
    const wire = { ...env, body: encrypted.body, enc: encrypted.enc }
    expect(wire.body).not.toBe('hello')
    expect(await decryptDirectEnvelopeBody(wire, recipient.seed)).toBe('hello')
    await expect(decryptDirectEnvelopeBody({ ...wire, thread: 'T2' }, recipient.seed)).rejects.toThrow()
  })
})

describe('ed25519 sign/verify', () => {
  async function freshKeys() {
    const kp = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
    const rawPub = new Uint8Array(await crypto.subtle.exportKey('raw', kp.publicKey))
    return { priv: kp.privateKey, pub: await importEd25519Pub(rawPub) }
  }

  test('round-trip: a signed envelope verifies under the matching pubkey', async () => {
    const { priv, pub } = await freshKeys()
    const e = base()
    e.alg = 'ed25519'; e.sig = await signEnvelope(e, 'ed25519', priv)
    expect(e.sig.length).toBeGreaterThan(0)
    expect(await verifyEnvelope(e, pub, 'ed25519')).toBe(true)
  })
  test('tamper with any signed field → verify fails', async () => {
    const { priv, pub } = await freshKeys()
    const e = base(); e.alg = 'ed25519'; e.sig = await signEnvelope(e, 'ed25519', priv)
    expect(await verifyEnvelope({ ...e, body: 'hello!' }, pub, 'ed25519')).toBe(false)
    expect(await verifyEnvelope({ ...e, from: 'mallory' }, pub, 'ed25519')).toBe(false)
    expect(await verifyEnvelope({ ...e, to: 'someone-else' }, pub, 'ed25519')).toBe(false)
  })
  test('wrong pubkey → verify fails', async () => {
    const { priv } = await freshKeys()
    const other = await freshKeys()
    const e = base(); e.alg = 'ed25519'; e.sig = await signEnvelope(e, 'ed25519', priv)
    expect(await verifyEnvelope(e, other.pub, 'ed25519')).toBe(false)
  })
  test('missing sig → verify is false (fail closed)', async () => {
    const { pub } = await freshKeys()
    expect(await verifyEnvelope(base(), pub, 'ed25519')).toBe(false)
  })
  test('verifyEnvelope rejects an alg that differs from the expected one (anti-downgrade)', async () => {
    const { priv, pub } = await freshKeys()
    const e = base(); e.alg = 'ed25519'; e.sig = await signEnvelope(e, 'ed25519', priv)
    expect(await verifyEnvelope(e, pub, 'hmac')).toBe(false)      // expected hmac, envelope says ed25519
    expect(await verifyEnvelope({ ...e, alg: undefined }, pub, 'ed25519')).toBe(false) // missing alg
  })
  test('importEd25519Seed round-trips: seed-derived key signs, raw pubkey verifies', async () => {
    const kp = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
    const pkcs8 = new Uint8Array(await crypto.subtle.exportKey('pkcs8', kp.privateKey))
    const seed = pkcs8.slice(pkcs8.length - 32) // last 32 bytes of the PKCS8 wrapper
    const rawPub = new Uint8Array(await crypto.subtle.exportKey('raw', kp.publicKey))
    const signKey = await importEd25519Seed(seed)
    const e = base(); e.alg = 'ed25519'; e.sig = await signEnvelope(e, 'ed25519', signKey)
    expect(await verifyEnvelope(e, await importEd25519Pub(rawPub), 'ed25519')).toBe(true)
  })
  test('importEd25519Seed rejects a non-32-byte seed', async () => {
    await expect(importEd25519Seed(new Uint8Array(16))).rejects.toThrow()
  })
})

describe('HMAC sign/verify', () => {
  test('round-trip with the shared secret', async () => {
    const e = base(); e.alg = 'hmac'; e.sig = await signEnvelope(e, 'hmac', 'sekret')
    expect(await verifyEnvelope(e, 'sekret', 'hmac')).toBe(true)
  })
  test('wrong secret → verify fails', async () => {
    const e = base(); e.alg = 'hmac'; e.sig = await signEnvelope(e, 'hmac', 'sekret')
    expect(await verifyEnvelope(e, 'not-it', 'hmac')).toBe(false)
  })
  test('verifyCanonical is length-safe against a malformed signature', async () => {
    expect(await verifyCanonical('hmac', 'k', 'data', 'not-base64-but-short')).toBe(false)
  })
  test('unknown algorithm: signCanonical throws, verifyCanonical returns false', async () => {
    await expect(signCanonical('bogus' as any, 'k', 'data')).rejects.toThrow()
    expect(await verifyCanonical('bogus' as any, 'k', 'data', 'AAAA')).toBe(false)
  })
})

describe('validateSendArgs — pipeline V2–V6 (§7.5)', () => {
  const ctx = { agentId: 'scout-1', maxSendBytes: 16 }
  const ok = (a: any) => validateSendArgs(a, ctx)
  test('V2 bad recipient shapes', () => {
    for (const to of ['', 'UPPER', 'a.b', 'topic:', 'has space', 'topic:UP']) {
      expect(ok({ to, body: 'x' })).toEqual({ error: 'bad_recipient' })
    }
  })
  test('V3 self-send rejected', () => {
    expect(ok({ to: 'scout-1', body: 'x' })).toEqual({ error: 'self_send' })
  })
  test('V4 body must be a string and within the byte cap (reject, not truncate)', () => {
    expect(ok({ to: 'b', body: 123 })).toEqual({ error: 'bad_body' }) // wrong type, not size
    expect(ok({ to: 'b', body: 'x'.repeat(16) })).not.toHaveProperty('error') // exactly at cap
    expect(ok({ to: 'b', body: 'x'.repeat(17) })).toEqual({ error: 'body_too_large' })
  })
  test('ttl/attrs strictness', () => {
    expect(ok({ to: 'b', body: 'x', ttl_ms: 1e309 })).toEqual({ error: 'bad_ttl' }) // non-finite
    expect(ok({ to: 'b', body: 'x', ttl_ms: 500 })).toEqual({ error: 'bad_ttl' })   // below floor
    expect(ok({ to: 'b', body: 'x', attrs: { k: 5 } as any })).toEqual({ error: 'bad_attrs' }) // non-string value
    expect(ok({ to: 'b', body: 'x', attrs: ['nope'] as any })).toEqual({ error: 'bad_attrs' }) // array
  })
  test('V5 corr/type matrix', () => {
    expect(ok({ to: 'b', body: 'x', type: 'reply' })).toEqual({ error: 'bad_corr' })       // reply needs corr
    expect(ok({ to: 'b', body: 'x', type: 'msg', corr: 'r' })).toEqual({ error: 'bad_corr' }) // non-reply forbids corr
    expect(ok({ to: 'b', body: 'x', type: 'reply', corr: 'r' })).toMatchObject({ type: 'reply' })
    expect(ok({ to: 'b', body: 'x', type: 'bogus' })).toEqual({ error: 'bad_type' })
  })
  test('V6 reserved attrs rejected, plain attrs allowed', () => {
    expect(ok({ to: 'b', body: 'x', attrs: { from: 'mallory' } })).toEqual({ error: 'reserved_attr' })
    expect(ok({ to: 'b', body: 'x', attrs: { note: 'ok' } })).toMatchObject({ to: 'b' })
  })
  test('msg_id is not a public send argument (ticket 14643): a raw-args caller can never choose the envelope id', () => {
    // The deterministic transport identity is private to the verified internal verdict-publishing
    // seam (sendInformational). validateSendArgs never admits a caller-supplied msg_id: whatever
    // a raw-args caller passes, the validated args carry no message identity at all.
    const base = ok({ to: 'b', body: 'x' })
    expect(base).toMatchObject({ to: 'b' })
    expect(base && !('msg_id' in (base as object))).toBe(true)
    for (const value of ['verdict-0123456789abcdef', 5, 'has space', '', 'x'.repeat(129), 'inj\nect']) {
      const parsed = ok({ to: 'b', body: 'x', msg_id: value })
      expect(parsed && !('msg_id' in (parsed as object))).toBe(true)
      expect(parsed).toMatchObject({ to: 'b' })
    }
  })
  test('accepts a direct recipient and a topic recipient', () => {
    expect(ok({ to: 'analyst-2', body: 'x' })).toMatchObject({ isTopic: false, target: 'analyst-2' })
    expect(ok({ to: 'topic:room', body: 'x' })).toMatchObject({ isTopic: true, target: 'room' })
  })
  test('accepts direct encryption and feature-gate send options', () => {
    expect(ok({ to: 'b', body: 'x', direct_encryption: 'off' })).toMatchObject({ directEncryption: 'off' })
    expect(ok({ to: 'b', body: 'x', requires_features: ['a2a.envelope.v1'] })).toMatchObject({ requiresFeatures: ['a2a.envelope.v1'] })
    expect(ok({ to: 'b', body: 'x', direct_encryption: 'plain' })).toEqual({ error: 'bad_direct_encryption' })
    expect(ok({ to: 'b', body: 'x', requires_features: ['not a token'] })).toEqual({ error: 'bad_requires_features' })
    expect(ok({ to: 'topic:room', body: 'x', requires_features: ['a2a.envelope.v1'] })).toEqual({ error: 'bad_requires_features' })
  })
})

describe('peer protocol descriptors', () => {
  test('normalizes feature tokens and rejects malformed tokens', () => {
    expect(normalizeFeatureList(['mcp.a2a.tools.v1', 'mcp.a2a.tools.v1', 'a2a.envelope.v1'])).toEqual(['a2a.envelope.v1', 'mcp.a2a.tools.v1'])
    expect(normalizeFeatureList(['bad token'])).toBeNull()
  })

  test('builds, parses, and computes missing feature tokens', () => {
    const desc = buildPeerProtocolDescriptor({
      agentId: 'agent-1',
      features: ['mcp.a2a.tools.v1', 'a2a.envelope.v1'],
      runtime: { kind: 'shim-session', mcp_path: 'shim', host: 'nodeb', pid: 123 },
      maxSendBytes: 8192,
      startedAt: '2026-06-28T10:00:00.000Z',
      lastSeen: '2026-06-28T10:00:30.000Z',
      ttlS: 90,
      protocolVersion: '1.0.11',
      productVersion: 'release-01.06.29+test',
      app: {
        name: 'alloyium',
        version: 'release-01.06.29+test',
        revision: 'abc1234',
        image: { name: 'alloyium-codex-gw:abc1234', tag: 'abc1234' },
      },
    })
    const parsed = parsePeerProtocolDescriptor(JSON.stringify(desc))
    expect(parsed).toMatchObject({
      schema: 'a2a.peer.protocol.v1',
      agent_id: 'agent-1',
      protocol_version: '1.0.11',
      app: { name: 'alloyium', version: 'release-01.06.29+test', revision: 'abc1234', image: { tag: 'abc1234' } },
    })
    expect(parsed?.features).toContain('a2a.envelope.v1')
    expect(missingFeatures(parsed, ['a2a.envelope.v1', 'shim.delivered.v1'])).toEqual(['shim.delivered.v1'])
    expect(parsePeerProtocolDescriptor(JSON.stringify({ ...desc, features: ['BAD'] }))).toBeNull()
  })
})

describe('managed worker execution-policy presence', () => {
  const readyAdmission = {
    ready: true,
    cwd_source: 'launch-worktree',
    reason: 'ready',
    cwd_ref: 'cwd-policy-default',
    default_state: 'one',
    generation: 1,
  } as const
  const codexEnv = {
    ALLOYIUM_WORKER_POLICY_ID: 'sample-gpu-v1',
    CODEX_GW_MODEL: 'gpt-5.6-sol',
    CODEX_GW_EFFORT: 'max',
    CODEX_GW_REQUESTED_MODEL: 'gpt-5.6-sol',
    CODEX_GW_EFFECTIVE_MODEL: 'gpt-5.6-sol',
    CODEX_GW_REQUESTED_EFFORT: 'max',
    CODEX_GW_EFFECTIVE_EFFORT: 'max',
    CODEX_CLI_VERSION: '0.144.0',
    CODEX_GW_ALLOW_WRITE: '1',
    CODEX_GW_CODEX_SANDBOX: 'danger-full-access',
    CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX: 'danger-full-access',
    CODEX_GW_APPROVAL_POLICY: 'never',
    NVIDIA_VISIBLE_DEVICES: 'all',
    NVIDIA_DRIVER_CAPABILITIES: 'all',
  }

  test('separates static policy eligibility from live admission capacity', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv, readyAdmission)
    expect(policy).toEqual({
      schema: WORKER_EXECUTION_POLICY_SCHEMA,
      policy_id: 'sample-gpu-v1',
      provider: 'codex',
      requested_model: 'gpt-5.6-sol',
      effective_model: 'gpt-5.6-sol',
      requested_effort: 'max',
      effective_effort: 'max',
      cli_version: '0.144.0',
      allow_write: true,
      requested_sandbox: 'danger-full-access',
      effective_sandbox: 'danger-full-access',
      workspace_write_sandbox: 'danger-full-access',
      approval_policy: 'never',
      gpu: { visible: true, visible_devices: 'all', driver_capabilities: ['all'] },
      admission: readyAdmission,
      eligible_for_jobs: true,
    })

    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-presence-test',
      workerExecutionPolicy: policy,
    })
    const presence = JSON.parse((channel as any).presenceValue('2026-07-09T12:00:00.000Z'))
    expect(presence.execution_policy).toEqual(policy)
    expect(presence).toMatchObject({
      policy_eligible: true,
      can_accept_jobs: false,
      lifecycle: { state: 'starting', runtime_ready: false, queue_count: 0, active_count: 0 },
    })
    await channel.markWorkerReady()
    expect(JSON.parse((channel as any).presenceValue('2026-07-09T12:00:01.000Z'))).toMatchObject({
      can_accept_jobs: true,
      lifecycle: { state: 'idle', runtime_ready: true, can_accept_jobs: true },
    })
    expect(await channel.queueWorkerJob('presence-job')).toEqual({ ok: true })
    expect(JSON.parse((channel as any).presenceValue('2026-07-09T12:00:02.000Z'))).toMatchObject({
      can_accept_jobs: false,
      lifecycle: { state: 'queued', queue_count: 1, active_count: 0 },
    })
    expect(await channel.startWorkerJob('presence-job')).toBe(true)
    expect(JSON.parse((channel as any).presenceValue('2026-07-09T12:00:03.000Z'))).toMatchObject({
      can_accept_jobs: false,
      lifecycle: { state: 'running', queue_count: 0, active_count: 1 },
    })
    await channel.finishWorkerJob('presence-job', 'completed', true)
    expect(JSON.parse((channel as any).presenceValue('2026-07-09T12:00:04.000Z'))).toMatchObject({
      can_accept_jobs: true,
      lifecycle: { state: 'idle', active_count: 0, last_terminal: { outcome: 'completed', delivered: true } },
    })
    expect((channel as any).currentFeatureTokens()).toEqual(expect.arrayContaining([
      'a2a.worker.cancel.v1',
      'a2a.worker.lifecycle.v1',
      'codex.cwd-ref.v1',
    ]))
  })

  test('dynamic cwd readiness recovers advertised capacity after registration', async () => {
    let admission: WorkerAdmissionMetadata = { ready: false, cwd_source: 'launch-worktree', reason: 'cwd-not-registered' }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-readiness-recovery',
      workerExecutionPolicyProvider: () => workerExecutionPolicyFromEnv(codexEnv, admission),
    })
    await channel.markWorkerReady()
    expect(JSON.parse((channel as any).presenceValue('2026-07-11T12:00:00.000Z'))).toMatchObject({
      can_accept_jobs: false,
      execution_policy: { admission: { ready: false, cwd_source: 'launch-worktree', reason: 'cwd-not-registered' } },
    })
    admission = readyAdmission
    expect(JSON.parse((channel as any).presenceValue('2026-07-11T12:00:01.000Z'))).toMatchObject({
      can_accept_jobs: true,
      execution_policy: { admission: { ready: true, cwd_source: 'launch-worktree', reason: 'ready' } },
    })
  })

  test('peer capabilities never reconstruct capacity without cwd admission', async () => {
    const lifecycle = new WorkerLifecycleTracker({ policyEligible: true })
    lifecycle.markReady()
    const policy = workerExecutionPolicyFromEnv(codexEnv, {
      ready: false,
      cwd_source: 'gateway-default',
      reason: 'cwd-not-registered',
      cwd_ref: 'cwd-unavailable-default',
      default_state: 'one',
      generation: 1,
    })
    const peerId = 'cwd-unavailable-peer'
    const channel = new A2AChannel(async () => {}, { enabled: false, agentId: 'capacity-reader' })
    const rawPresence = JSON.stringify({ execution_policy: policy, lifecycle: lifecycle.snapshot() })
    ;(channel as any).redis = {
      get: async (key: string) => key.endsWith(peerId) ? rawPresence : null,
      send: async (command: string, args: string[] = []) => {
        if (command === 'SCAN') return ['0', [`alloyium:a2a:presence:${peerId}`]]
        if (command === 'MGET') {
          return args.map((key: string) =>
            key.startsWith('alloyium:a2a:presence:') && key.endsWith(peerId) ? rawPresence : null)
        }
        return null
      },
    }

    const result = JSON.parse((await (channel as any).peerCapabilities({ agent_id: peerId })).content[0].text)
    expect(result).toMatchObject({
      ok: true,
      can_accept_jobs: false,
      lifecycle: { state: 'idle', can_accept_jobs: true },
      execution_policy: { admission: { ready: false, reason: 'cwd-not-registered' } },
    })
    // The default roster is compact; the capacity fields live in the detail call.
    const roster = JSON.parse((await (channel as any).peers()).content[0].text)
    expect(roster.peers).toContainEqual(expect.objectContaining({ id: peerId }))
    expect(Object.keys(roster.peers[0]).sort()).toEqual(['encryption', 'id', 'name', 'version'])
    const detail = JSON.parse((await (channel as any).peerDetail({ agent_ids: [peerId] })).content[0].text)
    expect(detail.peers).toContainEqual(expect.objectContaining({
      id: peerId,
      can_accept_jobs: false,
      lifecycle: expect.objectContaining({ state: 'idle', can_accept_jobs: true }),
      execution_policy: expect.objectContaining({
        admission: expect.objectContaining({ ready: false, reason: 'cwd-not-registered' }),
      }),
    }))
  })

  test('publishes Claude requested/effective policy with the same unrestricted floor', () => {
    expect(workerExecutionPolicyFromEnv({
      ALLOYIUM_WORKER_POLICY_ID: 'sample-gpu-v1',
      CLAUDE_GW_MODEL: 'opus',
      CLAUDE_GW_EFFORT: 'high',
      CLAUDE_CLI_VERSION: '2.1.191',
      NVIDIA_VISIBLE_DEVICES: 'all',
      NVIDIA_DRIVER_CAPABILITIES: 'all',
    })).toMatchObject({
      provider: 'claude',
      requested_model: 'opus',
      effective_model: 'opus',
      requested_effort: 'high',
      effective_effort: 'high',
      cli_version: '2.1.191',
      allow_write: true,
      requested_sandbox: 'danger-full-access',
      effective_sandbox: 'danger-full-access',
      approval_policy: 'never',
      gpu: { visible: true, visible_devices: 'all', driver_capabilities: ['all'] },
      admission: { ready: true, cwd_source: 'provider-managed', reason: 'ready' },
      eligible_for_jobs: true,
    })
  })

  test('fails local admission closed when lifecycle publication cannot be proven', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    let failWrites = false
    const redis = {
      get: async () => null,
      send: async (cmd: string) => {
        if (failWrites) throw new Error('redis_write_failed')
        return cmd === 'EVAL' ? 1 : 'OK'
      },
    }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-publish-failure-test',
      workerExecutionPolicy: policy,
    })
    ;(channel as any).redis = redis
    ;(channel as any).presenceClaimed = true
    await channel.markWorkerReady()
    expect(channel.getWorkerLifecycle()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    failWrites = true
    expect(await channel.queueWorkerJob('must-not-run')).toEqual({ ok: false, reason: 'lifecycle-publish-failed' })
    expect(channel.getWorkerLifecycle()).toMatchObject({
      state: 'error', queue_count: 0, active_count: 0, runtime_ready: false,
      can_accept_jobs: false, reason: 'lifecycle-publish-failed',
    })
    expect(channel.getWorkerLifecycle()?.last_terminal).toBeUndefined()
    failWrites = false
    ;(channel as any).presenceClaimed = true
    ;(channel as any).started = true
    await (channel as any).heartbeat()
    expect(channel.getWorkerLifecycle()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true })
  })

  test('failed queued publication durably releases the rejected reservation before restart', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    let evalCount = 0
    let durable: any
    const writes: Array<{ state: string, queue_count: number, reason?: string }> = []
    const redis = {
      get: async () => null,
      send: async (cmd: string, args: string[]) => {
        if (cmd !== 'EVAL') return 'OK'
        evalCount++
        const lifecycle = JSON.parse(args[5]!)
        writes.push({ state: lifecycle.state, queue_count: lifecycle.queue_count, reason: lifecycle.reason })
        if (evalCount === 2) throw new Error('transient_queued_publish_failure')
        durable = lifecycle
        return 1
      },
    }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-rejected-reservation-cleanup-test',
      workerExecutionPolicy: policy,
    })
    ;(channel as any).redis = redis
    ;(channel as any).presenceClaimed = true
    await channel.markWorkerReady()

    expect(await channel.queueWorkerJob('never-accepted')).toEqual({ ok: false, reason: 'lifecycle-publish-failed' })
    expect(channel.getWorkerLifecycle()).toMatchObject({
      state: 'error', queue_count: 0, active_count: 0, runtime_ready: false,
      can_accept_jobs: false, reason: 'lifecycle-publish-failed',
    })
    expect(durable).toMatchObject({ state: 'error', queue_count: 0, active_count: 0, reason: 'lifecycle-publish-failed' })
    expect(writes).toEqual([
      { state: 'idle', queue_count: 0, reason: 'ready' },
      { state: 'queued', queue_count: 1, reason: 'job-queued' },
      { state: 'queued', queue_count: 1, reason: 'lifecycle-publish-failed' },
      { state: 'error', queue_count: 0, reason: 'lifecycle-publish-failed' },
    ])

    const restarted = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    expect(restarted.recover(durable)).toBe('recoverable-error')
    expect(restarted.snapshot()).toMatchObject({ state: 'starting', queue_count: 0, active_count: 0 })
    expect(restarted.snapshot().reason).not.toBe('restart-active-work-lost')
    expect(restarted.snapshot().last_terminal).toBeUndefined()
  })

  // The channel is the only thing between the gateway (which classifies) and the tracker
  // (which acts on the classification). If it drops the fault, the whole fix is inert in production
  // while every tracker unit test still passes.
  test('a terminal fault reaches the tracker and selects the backoff kind', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    const mkChannel = (agentId: string) => {
      const channel = new A2AChannel(async () => {}, { enabled: false, agentId, workerExecutionPolicy: policy })
      ;(channel as any).redis = { get: async () => null, send: async (cmd: string) => (cmd === 'EVAL' ? 1 : 'OK') }
      ;(channel as any).presenceClaimed = true
      return channel
    }

    const quota = mkChannel('policy-terminal-fault-environment-test')
    await quota.markWorkerReady()
    await quota.queueWorkerJob('quota-job'); await quota.startWorkerJob('quota-job')
    await quota.finishWorkerJob('quota-job', 'failed', true, 'environment')
    expect(quota.getWorkerLifecycle()).toMatchObject({
      state: 'error', can_accept_jobs: false, reason: 'environment-failure-backoff',
      last_terminal: { outcome: 'failed', delivered: true, fault: 'environment' },
    })
    expect(quota.getWorkerLifecycle()?.retry_at).toBeDefined()

    const broken = mkChannel('policy-terminal-fault-runtime-test')
    await broken.markWorkerReady()
    await broken.queueWorkerJob('broken-job'); await broken.startWorkerJob('broken-job')
    await broken.finishWorkerJob('broken-job', 'failed', true)
    expect(broken.getWorkerLifecycle()).toMatchObject({ state: 'error', reason: 'runtime-failure-backoff', can_accept_jobs: false })
    expect(broken.getWorkerLifecycle()?.retry_at).toBeDefined()
  })

  // the record that once needed A2A_WORKER_CLEAR_LATCHED_ERROR now reopens on restart.
  test('a formerly latched record reopens through the channel restart path with no flag', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    const latched = {
      schema: 'alloyium.worker.lifecycle.v1',
      state: 'error', reason: 'failed',
      state_since: '2026-08-16T14:52:02.946Z', updated_at: '2026-08-16T14:52:02.946Z',
      terminal_at: '2026-08-16T14:52:02.946Z', ready_at: '2026-08-16T14:30:00.000Z',
      policy_eligible: true, runtime_ready: true, can_accept_jobs: false,
      queue_count: 0, active_count: 0, max_queue: 1, max_active: 1,
      cleanup: { policy: 'preserve', reuse_intent: 'preserve', reusable: true, retire_after_terminal: false, renewal: 'idle-after-success' },
      last_terminal: { outcome: 'failed', at: '2026-08-16T14:52:02.946Z', delivered: false, job_ref: 'job:0330f74172e1c4e1' },
      delivery_debt: { outcome: 'failed', at: '2026-08-16T14:52:02.946Z', delivered: false, job_ref: 'job:0330f74172e1c4e1' },
    }
    const redis = {
      get: async (key: string) => (key.includes(':lifecycle:') ? JSON.stringify(latched) : null),
      send: async (cmd: string, args: string[] = []) => (cmd === 'EVAL' ? (String(args[0]).includes('HGETALL') ? '[]' : 1) : 'OK'),
    }
    const previous = process.env.A2A_WORKER_CLEAR_LATCHED_ERROR
    try {
      delete process.env.A2A_WORKER_CLEAR_LATCHED_ERROR
      const channel = new A2AChannel(async () => {}, { enabled: false, agentId: 'policy-latched-error-reopens-test', workerExecutionPolicy: policy })
      ;(channel as any).redis = redis
      ;(channel as any).presenceClaimed = true
      await (channel as any).recoverWorkerLifecycle()
      await channel.markWorkerReady()
      expect(channel.getWorkerLifecycle()).toMatchObject({
        state: 'idle', can_accept_jobs: true,
        delivery_debt: { outcome: 'failed', delivered: false, job_ref: 'job:0330f74172e1c4e1' },
      })
    } finally {
      if (previous === undefined) delete process.env.A2A_WORKER_CLEAR_LATCHED_ERROR
      else process.env.A2A_WORKER_CLEAR_LATCHED_ERROR = previous
    }
  })

  test('paused queued publication plus concurrent drain ends durably drained without ghost work', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    let evalCount = 0
    let pauseStarted!: () => void
    const paused = new Promise<void>((resolve) => { pauseStarted = resolve })
    let resumeQueued!: () => void
    const queuedGate = new Promise<void>((resolve) => { resumeQueued = resolve })
    let durable: any
    const writes: Array<{ state: string, queue_count: number }> = []
    const redis = {
      get: async () => null,
      send: async (cmd: string, args: string[]) => {
        if (cmd !== 'EVAL') return 'OK'
        evalCount++
        const lifecycle = JSON.parse(args[5]!)
        if (evalCount === 2) {
          pauseStarted()
          await queuedGate
        }
        durable = lifecycle
        writes.push({ state: lifecycle.state, queue_count: lifecycle.queue_count })
        return 1
      },
    }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-queue-drain-cleanup-race-test',
      workerExecutionPolicy: policy,
    })
    ;(channel as any).redis = redis
    ;(channel as any).presenceClaimed = true
    await channel.markWorkerReady()

    const admission = channel.queueWorkerJob('drain-race-job')
    await paused
    const drain = channel.drainWorker('operator')
    await Promise.resolve()
    resumeQueued()

    expect(await admission).toEqual({ ok: false, reason: 'lifecycle-publish-failed' })
    await drain
    expect(channel.getWorkerLifecycle()).toMatchObject({
      state: 'draining', queue_count: 0, active_count: 0, can_accept_jobs: false,
      reason: 'operator',
    })
    expect(channel.getWorkerLifecycle()?.last_terminal).toBeUndefined()
    expect(durable).toMatchObject({
      state: 'draining', queue_count: 0, active_count: 0, can_accept_jobs: false,
      reason: 'operator',
    })
    // The already-serialized draining/1 publication may land first, but the
    // revision-bound cleanup is ordered after it and is the final guarded
    // write; no execution/terminal transition occurs.
    expect(writes).toEqual([
      { state: 'idle', queue_count: 0 },
      { state: 'queued', queue_count: 1 },
      { state: 'draining', queue_count: 1 },
      { state: 'draining', queue_count: 0 },
    ])
  })

  test('transient drain-key GET failure degrades idle admission and later heartbeat self-heals', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    let failReads = false
    const redis = {
      get: async () => {
        if (failReads) throw new Error('redis_read_failed')
        return null
      },
      send: async (cmd: string) => cmd === 'EVAL' ? 1 : 'OK',
    }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-drain-read-failure-test',
      workerExecutionPolicy: policy,
    })
    ;(channel as any).redis = redis
    ;(channel as any).presenceClaimed = true
    await channel.markWorkerReady()
    expect(channel.getWorkerLifecycle()).toMatchObject({ state: 'idle', can_accept_jobs: true })
    failReads = true
    expect(await channel.queueWorkerJob('must-stay-closed')).toEqual({ ok: false, reason: 'lifecycle-error' })
    expect(channel.getWorkerLifecycle()).toMatchObject({
      state: 'error', queue_count: 0, active_count: 0, runtime_ready: false,
      can_accept_jobs: false, reason: 'drain-control-unavailable',
    })
    expect(channel.getWorkerLifecycle()?.last_terminal).toBeUndefined()
    failReads = false
    ;(channel as any).presenceClaimed = true
    ;(channel as any).started = true
    await (channel as any).heartbeat()
    expect(channel.getWorkerLifecycle()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true })
  })

  test('worker heartbeat refreshes the lifecycle lease with presence ownership', async () => {
    const writes: Array<{ keys: string[]; ttl: string }> = []
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-lifecycle-lease-test',
      workerExecutionPolicy: workerExecutionPolicyFromEnv(codexEnv)!,
    })
    ;(channel as any).redis = {
      get: async () => null,
      send: async (cmd: string, args: string[]) => {
        if (cmd === 'EVAL') writes.push({ keys: args.slice(2, 4), ttl: args[6] })
        return cmd === 'EVAL' ? 1 : 'OK'
      },
    }
    ;(channel as any).presenceClaimed = true
    ;(channel as any).started = true
    await channel.markWorkerReady()
    writes.length = 0
    await (channel as any).heartbeat()
    expect(writes).toHaveLength(1)
    expect(writes[0].keys[1]).toEndWith('lifecycle:policy-lifecycle-lease-test')
    expect(Number(writes[0].ttl)).toBeGreaterThan(0)
  })

  test('transient lifecycle GET failure waits for a proven persisted state before restart recovery', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    const persisted = new WorkerLifecycleTracker({ policyEligible: true, cleanupPolicy: 'preserve' })
    persisted.markReady(); persisted.degradeControlPlane('lifecycle-publish-failed')
    let lifecycleReadFails = true
    const redis = {
      get: async (key: string) => {
        if (key.includes('lifecycle:')) {
          if (lifecycleReadFails) throw new Error('redis_lifecycle_read_failed')
          return JSON.stringify(persisted.snapshot())
        }
        return null
      },
      send: async (cmd: string) => cmd === 'EVAL' ? 1 : 'OK',
    }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-lifecycle-read-failure-test',
      workerExecutionPolicy: policy,
    })
    ;(channel as any).redis = redis
    ;(channel as any).presenceClaimed = true
    await (channel as any).recoverWorkerLifecycle()
    await channel.markWorkerReady()
    expect(channel.getWorkerLifecycle()).toMatchObject({
      state: 'error', runtime_ready: false, can_accept_jobs: false, reason: 'restart-state-unavailable',
    })
    lifecycleReadFails = false
    ;(channel as any).started = true
    await (channel as any).heartbeat()
    expect(channel.getWorkerLifecycle()).toMatchObject({ state: 'idle', runtime_ready: true, can_accept_jobs: true })
  })

  test('presence ownership loss immediately removes worker admission capacity', async () => {
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-presence-loss-test',
      workerExecutionPolicy: workerExecutionPolicyFromEnv(codexEnv)!,
    })
    ;(channel as any).redis = {
      get: async () => null,
      send: async (cmd: string) => cmd === 'EVAL' ? 0 : 'OK',
    }
    ;(channel as any).presenceClaimed = true
    await channel.markWorkerReady()
    expect(channel.getWorkerLifecycle()).toMatchObject({ state: 'error', runtime_ready: false, can_accept_jobs: false })
    expect((channel as any).presenceClaimed).toBe(false)
  })

  test('serialized queue publication cannot admit after an earlier ownership loss', async () => {
    const policy = workerExecutionPolicyFromEnv(codexEnv)!
    let evalCount = 0
    let pauseStarted!: () => void
    const paused = new Promise<void>((resolve) => { pauseStarted = resolve })
    let resolvePaused!: (value: number) => void
    const pausedEval = new Promise<number>((resolve) => { resolvePaused = resolve })
    const publishedStates: string[] = []
    const redis = {
      get: async () => null,
      send: async (cmd: string, args: string[]) => {
        if (cmd !== 'EVAL') return 'OK'
        evalCount++
        const lifecycle = JSON.parse(args[5]!)
        publishedStates.push(lifecycle.state)
        if (evalCount === 2) {
          pauseStarted()
          return await pausedEval
        }
        return 1
      },
    }
    const channel = new A2AChannel(async () => {}, {
      enabled: false,
      agentId: 'policy-serialized-ownership-race-test',
      workerExecutionPolicy: policy,
    })
    ;(channel as any).redis = redis
    ;(channel as any).presenceClaimed = true
    await channel.markWorkerReady()

    const predecessor = (channel as any).publishWorkerLifecycle() as Promise<boolean>
    await paused
    const queuedPromise = channel.queueWorkerJob('race-job')
    // Let drain synchronization finish and append the queue publication behind
    // the deliberately paused predecessor before ownership is revoked.
    await Promise.resolve()
    await Promise.resolve()
    resolvePaused(0)

    expect(await predecessor).toBe(false)
    const queued = await queuedPromise
    expect(queued).toEqual({ ok: false, reason: 'presence-ownership-lost' })
    expect((channel as any).presenceClaimed).toBe(false)
    expect((channel as any).workerLifecycle.queuedReservation('race-job')).toBeUndefined()
    // Presence loss closes admission without declaring work dead: no terminal.
    expect(channel.getWorkerLifecycle()).toMatchObject({
      state: 'error', runtime_ready: false, can_accept_jobs: false,
      queue_count: 0, active_count: 0, reason: 'lifecycle-publish-failed',
    })
    expect(channel.getWorkerLifecycle()?.last_terminal).toBeUndefined()
    // The queued callback is superseded and performs no stale/error write after
    // the ownership-losing EVAL; only ready + predecessor reached Redis.
    expect(evalCount).toBe(2)
    expect(publishedStates).toEqual(['idle', 'idle'])
  })

  test('fails static policy eligibility closed for every execution downgrade', () => {
    const variants = [
      { ...codexEnv, CODEX_GW_ALLOW_WRITE: '0' },
      { ...codexEnv, CODEX_GW_CODEX_SANDBOX: 'workspace-write' },
      { ...codexEnv, CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX: 'workspace-write' },
      { ...codexEnv, CODEX_GW_APPROVAL_POLICY: 'on-request' },
      { ...codexEnv, CODEX_CLI_VERSION: '' },
      { ...codexEnv, CODEX_GW_ROLE: 'session' },
    ]
    for (const env of variants) expect(workerExecutionPolicyFromEnv(env, readyAdmission)?.eligible_for_jobs).toBe(false)
    expect(workerExecutionPolicyFromEnv(codexEnv)).toMatchObject({
      eligible_for_jobs: true,
      admission: { ready: false, cwd_source: 'none', reason: 'not-checked' },
    })
  })

  // Operator decisions 2026-11-18 and 2026-11-21: workers do not use a GPU. The GPU claim is
  // reported for operators and never changes job eligibility (Docker CDI reports `void`).
  test('reports the GPU claim and keeps every GPU state eligible', () => {
    const { NVIDIA_VISIBLE_DEVICES: _devices, NVIDIA_DRIVER_CAPABILITIES: _capabilities, ...noGpuEnv } = codexEnv
    expect(workerExecutionPolicyFromEnv(noGpuEnv, readyAdmission)).toMatchObject({
      eligible_for_jobs: true,
      gpu: { visible: false, visible_devices: null, driver_capabilities: [] },
    })
    expect(workerExecutionPolicyFromEnv({ ...noGpuEnv, NVIDIA_VISIBLE_DEVICES: 'void', NVIDIA_DRIVER_CAPABILITIES: 'all' }, readyAdmission)).toMatchObject({
      eligible_for_jobs: true,
      gpu: { visible: false, visible_devices: 'void', driver_capabilities: ['all'] },
    })
    const gpuStates: Record<string, string>[] = [
      { NVIDIA_VISIBLE_DEVICES: 'banana' },
      { NVIDIA_VISIBLE_DEVICES: 'none' },
      { NVIDIA_VISIBLE_DEVICES: '0', NVIDIA_DRIVER_CAPABILITIES: 'compute,utility' },
      { NVIDIA_VISIBLE_DEVICES: 'all', NVIDIA_DRIVER_CAPABILITIES: 'compute' },
    ]
    for (const gpu of gpuStates) {
      expect(workerExecutionPolicyFromEnv({ ...noGpuEnv, ...gpu }, readyAdmission)?.eligible_for_jobs, JSON.stringify(gpu)).toBe(true)
    }
  })

  test('sanitizes fleet-visible strings and omits non-worker processes', () => {
    const policy = sanitizeWorkerExecutionPolicy({
      ...workerExecutionPolicyFromEnv(codexEnv, readyAdmission),
      requested_model: 'gpt-5.6-sol\nBRAIN_API_TOKEN=secret',
      cli_version: '0.144.0\nsecret',
      gpu: { visible_devices: 'all\nsecret', driver_capabilities: ['all', 'bad value'] },
      admission: { ready: true, cwd_source: '/workspace/private/repo', reason: 'ready' },
      can_accept_jobs: true,
    })
    expect(policy).toMatchObject({
      requested_model: null,
      cli_version: null,
      gpu: { visible: false, visible_devices: null, driver_capabilities: [] },
      eligible_for_jobs: false,
      admission: { ready: false, cwd_source: 'none', reason: 'not-checked' },
    })
    expect(JSON.stringify(policy)).not.toContain('BRAIN_API_TOKEN')
    expect(JSON.stringify(policy)).not.toContain('secret')
    expect(sanitizeWorkerExecutionPolicy({
      ...workerExecutionPolicyFromEnv(codexEnv),
      eligible_for_jobs: false,
      can_accept_jobs: true,
    })?.eligible_for_jobs).toBe(false)
    expect(workerExecutionPolicyFromEnv({ ALLOYIUM_WORKER_POLICY_ID: 'sample-gpu-v1' })).toBeUndefined()
  })
})

describe('TokenBucket — V7 rate limiting', () => {
  test('the public send tool cannot request the trusted terminal reserve', async () => {
    const channel = new A2AChannel(async () => {}, { enabled: true, agentId: 'tool-reserve-probe', devNoAuth: true })
    const calls: Array<{ reserveTerminal: unknown; type: unknown }> = []
    const probe = channel as any
    probe.started = true
    probe.send = async (args: Record<string, unknown>, reserveTerminal?: boolean) => {
      calls.push({ reserveTerminal, type: args.type })
      return { content: [{ text: '{"ok":true}' }] }
    }
    await channel.callTool('a2a_send', {
      to: 'peer', type: 'reply', corr: 'unknown-cancel', body: 'cancel rejected', reserveTerminal: true,
    })
    await channel.sendTerminalReply({ to: 'peer', corr: 'known-job', body: 'completed' })
    expect(calls).toEqual([
      { reserveTerminal: false, type: 'reply' },
      { reserveTerminal: true, type: 'reply' },
    ])
  })

  test('the trusted terminal method retains the startup gate', async () => {
    const channel = new A2AChannel(async () => {}, { enabled: false, agentId: 'stopped-reply-probe', devNoAuth: true })
    const result = await channel.sendTerminalReply({ to: 'peer', body: 'done', corr: 'request-id' })
    expect(JSON.parse(result.content[0].text)).toMatchObject({ ok: false, error: 'a2a_disabled' })
  })
  test('drains capacity then refuses, refills over time', () => {
    let t = 0
    const b = new TokenBucket(3, 60, () => t) // 60/min = 1/sec
    expect([b.take(), b.take(), b.take()]).toEqual([true, true, true])
    expect(b.take()).toBe(false)
    t = 1000; expect(b.take()).toBe(true)  // +1 token after 1s
    expect(b.take()).toBe(false)
  })
  test('peek does not consume', () => {
    const b = new TokenBucket(1, 60, () => 0)
    expect(b.peek()).toBe(true)
    expect(b.peek()).toBe(true)
    expect(b.take()).toBe(true)
    expect(b.peek()).toBe(false)
  })

  test('direct replies keep a bounded reserve after stream traffic drains the global bucket', () => {
    let now = 0
    const channel = new A2AChannel(async () => {}, {
      enabled: true, agentId: 'reply-reserve-probe', devNoAuth: true,
      ratePerMin: 2, ratePerPeerPerMin: 2, now: () => now,
    })
    const allow = (peer: string, directReply: boolean) => (channel as any).rateOk(peer, directReply)
    expect(allow('topic:stream', false)).toBe(true)
    expect(allow('topic:stream', false)).toBe(true)
    expect(allow('topic:stream', false)).toBe(false)
    expect(allow('topic:other', false)).toBe(false)
    expect(allow('peer-a', true)).toBe(true)
    expect(allow('peer-b', true)).toBe(false)
    now = 60_000
    expect(allow('topic:stream', false)).toBe(true)
    expect(allow('topic:stream', false)).toBe(true)
    expect(allow('peer-b', true)).toBe(true)
  })

  test('a direct reply still obeys the per-recipient limit', () => {
    const channel = new A2AChannel(async () => {}, {
      enabled: true, agentId: 'reply-peer-probe', devNoAuth: true,
      ratePerMin: 1, ratePerPeerPerMin: 1, now: () => 0,
    })
    const allow = (peer: string, directReply: boolean) => (channel as any).rateOk(peer, directReply)
    expect(allow('topic:stream', false)).toBe(true)
    expect(allow('peer-a', true)).toBe(true)
    expect(allow('peer-a', true)).toBe(false)
  })
})

describe('V8 subject construction always passes the allowlist', () => {
  test('inbox/topic subjects built from validated tokens are accepted', () => {
    expect(() => assertA2ASubject(inboxSubject('alloyium.a2a.', 'analyst-2'))).not.toThrow()
    expect(() => assertA2ASubject(topicSubject('alloyium.a2a.', 'ramp-room'))).not.toThrow()
  })
  test('with a custom (test) prefix, the same subjects validate under that prefix', () => {
    const p = 'alloyium.a2a.it.'
    expect(() => assertA2ASubject(inboxSubject(p, 'x'), p)).not.toThrow()
    expect(() => assertA2ASubject(topicSubject(p, 'x'), p)).not.toThrow()
  })
  test('with the legacy Alloyium prefix, the same subjects validate under that prefix', () => {
    const p = 'alloyium.a2a.'
    expect(() => assertA2ASubject(inboxSubject(p, 'x'), p)).not.toThrow()
    expect(() => assertA2ASubject(topicSubject(p, 'x'), p)).not.toThrow()
  })
})

describe('buildA2AAttrs — structural keys are unspoofable (T-S6)', () => {
  const env = base({ from: 'scout-1', to: 'analyst-2', type: 'request', id: 'mid-1', thread: 'T1', corr: 'c1',
    attrs: { feed: 'fake', from: 'mallory', to: 'victim', subject: 'SPOOF', type: 'evil', id: 'forged', notifId: 'poison', note: 'keepme' } })
  const a = buildA2AAttrs(env, 'alloyium.a2a.agent.analyst-2.inbox', 'direct')
  test('the structural attrs reflect the envelope, not the attrs payload', () => {
    expect(a.feed).toBe('a2a')
    expect(a.kind).toBe('direct')
    expect(a.subject).toBe('alloyium.a2a.agent.analyst-2.inbox')
    expect(a.from).toBe('scout-1')
    expect(a.to).toBe('analyst-2')
    expect(a.type).toBe('request')
    expect(a.id).toBe('mid-1')
  })
  test('non-structural attrs survive; thread/corr promoted', () => {
    expect(a.note).toBe('keepme')
    expect(a.notifId).toBeUndefined()
    expect(a.thread).toBe('T1')
    expect(a.corr).toBe('c1')
  })
})

describe('isValidInbound — structural acceptance (§8.3 step 1)', () => {
  const good = base()
  test('accepts a well-formed envelope', () => { expect(isValidInbound({ ...good })).toBe(true) })
  test('rejects wrong version / missing fields / bad type', () => {
    expect(isValidInbound({ ...good, v: 2 })).toBe(false)
    expect(isValidInbound({ ...good, id: undefined })).toBe(false)
    expect(isValidInbound({ ...good, type: 'bogus' })).toBe(false)
    expect(isValidInbound({ ...good, type: 'reply' })).toBe(false) // reply needs corr
    expect(isValidInbound({ ...good, ttl_ms: 'soon' })).toBe(false)
    expect(isValidInbound('not an object')).toBe(false)
  })
})
