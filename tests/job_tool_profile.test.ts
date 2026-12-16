import { expect, test } from 'bun:test'
import { generateKeyPairSync, randomBytes } from 'node:crypto'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio'
import { RedisClient } from 'bun'
import { connect } from 'nats'
import { A2ACore, type A2ACoreOpts } from '../a2a_core.ts'
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import { BrainTools } from '../src/knowledge/brain_tools.ts'
import { KaiTools } from '../src/knowledge/kai_tools.ts'
import { parseJobToolProfile, resolveJobToolProfile } from '../src/agents/job_tool_profile.ts'
import { RuntimeConfigResolver } from '../src/runtime/runtime_config_plane.ts'
import { startUdsAcceptor } from '../src/transport/uds_acceptor.ts'
import { UdsServerTransport } from '../src/transport/uds_transport.ts'
import { plane, snapshot } from './_brain_setup.ts'
import { FakeBrain } from './_fake_brain.ts'

const key = 'a2a.agent.tool_profile'
const peer = 'test-job-profile'
const tools = ['a2a_skill_get', 'a2a_skill_save', 'a2a_recall', 'a2a_brain_get', 'a2a_remember']
const profile = {
  tools, note_sources: ['test-job-notes', 'test-job-notes-alt'], note_supersedes: false,
  max_skill_saves_per_session: 1, max_note_saves_per_session: 1,
}
const row = (value: unknown, agentId = peer) => ({ key, value, target_pattern: `agent:${agentId}` })
const similarOff = { key: 'a2a.skills.similar_mode', value: 'off' }
const denied = { ok: false, error: 'tool_not_in_profile' }
const capped = { ok: false, error: 'session_save_limit' }
const note = (title: string, extras = {}) => ({ title, body: 'A test note for the job tool profile.', ...extras })
const skill = (name: string) => ({
  name,
  body: '# Example procedure\n\n## When to use\nUse this procedure in a test.\n\n## Steps\nRead the fixture.\n\n'
    + '## Script\nRun the example.\n\n## Proof\nCheck the result.\n\n## Limits\nUse only test data.',
})
const payload = (result: any) => JSON.parse(result.content[0].text)
const names = (catalog: Array<{ name: string }>) => catalog.map(tool => tool.name)

function makePlane(value: unknown, agentId = peer) {
  const config = plane([row(value, agentId), similarOff])
  return { config, resolver: new RuntimeConfigResolver({ read: () => config.resolver.readConfiguration() }) }
}

function isolatedCore(opts: A2ACoreOpts, dir: string): A2ACore {
  const previous = process.env.A2A_CORE_INBOX_ROOT
  process.env.A2A_CORE_INBOX_ROOT = join(dir, 'inboxes')
  try { return new A2ACore(opts) }
  finally {
    if (previous === undefined) delete process.env.A2A_CORE_INBOX_ROOT
    else process.env.A2A_CORE_INBOX_ROOT = previous
  }
}

test('validates exact targets, the five tool names, source lists and both save limits', () => {
  expect(parseJobToolProfile(profile)).toEqual({
    tools, notePolicy: { sources: profile.note_sources, supersedes: false }, skillPolicy: { allowCorrect: true },
    maxSkillSaves: 1, maxNoteSaves: 1,
  })
  // allow_skill_correct is optional: absent means allowed, and an explicit boolean is kept.
  expect(parseJobToolProfile({ ...profile, allow_skill_correct: false })?.skillPolicy).toEqual({ allowCorrect: false })
  expect(parseJobToolProfile({ ...profile, allow_skill_correct: true })?.skillPolicy).toEqual({ allowCorrect: true })
  const scoped = snapshot([row(null, '*'), row(profile)])
  expect(resolveJobToolProfile(scoped, peer)?.tools).toEqual(tools)
  // The wildcard row applies to every identity the plane can match, exactly as resolveConfigEntry
  // does: an unmatched-by-exact row id hits the wildcard row, so an invalid value denies (null),
  // not the old exact-only undefined.
  expect(resolveJobToolProfile(scoped, `${peer}-other`)).toBeNull()
  expect(resolveJobToolProfile(snapshot([{ ...row(profile), subject_pattern: 'another-peer' }]), peer)).toBeUndefined()
  expect(parseJobToolProfile({ ...profile, tools: [], max_note_saves_per_session: 0 })).toMatchObject({ tools: [], maxNoteSaves: 0 })
  for (const field of ['max_skill_saves_per_session', 'max_note_saves_per_session']) {
    expect(parseJobToolProfile({ ...profile, [field]: Number.MAX_SAFE_INTEGER })).not.toBeNull()
    for (const value of [-1, 1.5, '1', Number.MAX_SAFE_INTEGER + 1]) {
      expect(parseJobToolProfile({ ...profile, [field]: value })).toBeNull()
    }
  }
  for (const value of [
    null, {}, [], { ...profile, extra: true }, { ...profile, tools: ['a2a_send'] }, { ...profile, tools: [tools[0], tools[0]] },
    { ...profile, tools: undefined }, { ...profile, note_sources: [] }, { ...profile, note_sources: ['*'] },
    { ...profile, note_sources: ['test-a', 'test-a'] }, { ...profile, note_supersedes: 'false' },
    { ...profile, allow_skill_correct: 'false' }, { ...profile, allow_skill_correct: 1 },
  ]) expect(parseJobToolProfile(value)).toBeNull()
})

test('a published row for a plane-unevaluable identity denies instead of failing open', () => {
  // '-batch' matches the session grammar AGENT_ID_RE (leading hyphen allowed) but not the
  // plane TOKEN_RE, so bindDirectRequester cannot bind it. Pre-fix this threw,
  // and the caller's catch-all logged read_failed and returned undefined: the gate failed open
  // for a provisioned identity with an operator-published row.
  const unevaluable = '-batch'
  // Published row targeting the exact identity: deny, the invalid-row shape (null), never undefined.
  expect(resolveJobToolProfile(snapshot([row(profile, unevaluable)]), unevaluable)).toBeNull()
  expect(resolveJobToolProfile(snapshot([row(null, unevaluable)]), unevaluable)).toBeNull()
  // Distinguish a verified absence from a failed projection read.
  expect(resolveJobToolProfile(snapshot([row(profile)]), unevaluable)).toBeUndefined()
  expect(resolveJobToolProfile(snapshot([]), unevaluable)).toBeUndefined()
})

function mcpRequest(send: (value: any) => void | Promise<void>) {
  let id = 0
  const pending = new Map<number, ReturnType<typeof Promise.withResolvers<any>>>()
  return {
    accept(message: any) {
      const waiter = pending.get(message.id)
      if (!waiter) return
      pending.delete(message.id)
      if (message.error) waiter.reject(new Error(message.error.message))
      else waiter.resolve(message.result)
    },
    fail(error: Error) {
      for (const request of pending.values()) request.reject(error)
      pending.clear()
    },
    async request(method: string, params: Record<string, unknown> = {}) {
      const requestId = ++id
      const waiter = Promise.withResolvers<any>()
      pending.set(requestId, waiter)
      try {
        await send({ jsonrpc: '2.0', id: requestId, method, params })
        return await waiter.promise
      } finally { pending.delete(requestId) }
    },
    async initialize() {
      await this.request('initialize', {
        protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'job-tool-profile-test', version: '1' },
      })
      await send({ jsonrpc: '2.0', method: 'notifications/initialized' })
    },
    async list() { return names((await this.request('tools/list')).tools) },
    async call(name: string, args = {}) { return payload(await this.request('tools/call', { name, arguments: args })) },
  }
}

async function mockCore(value: unknown = profile) {
  const { config, resolver } = makePlane(value)
  const brain = new FakeBrain()
  const dir = await mkdtemp(join(tmpdir(), 'job-tool-profile-mock-'))
  const core = isolatedCore({ devNoAuth: true, runtimeConfigResolver: resolver }, dir)
  Object.assign(core, {
    started: true, nc: {}, ncPublish: {}, ncControl: {}, js: {},
    redis: { get: async () => null, send: async () => null },
    brain: new BrainTools({
      brainUrl: 'http://brain.test', source: 'test-default', skillSource: 'test-skills',
      readSources: ['test-*'], writeSources: ['test-*'], fetchImpl: brain.fetch, runtimeConfigResolver: resolver,
    }),
    kai: new KaiTools(), vault: { listTools: () => [], handles: () => false },
  })
  let epoch = 0
  const sessions: Array<{ agentId: string; epoch: number }> = []
  return {
    core, brain, config,
    async open(agentId = peer) {
      const enc = new TextEncoder()
      const dec = new TextDecoder()
      const wire = mcpRequest(message => transport.feedMcp(enc.encode(JSON.stringify(message))))
      const transport = new UdsServerTransport({
        enqueueMcp: (bytes: Uint8Array) => wire.accept(JSON.parse(dec.decode(bytes))),
        drain: async () => {}, enqueueCtrl: () => {},
      } as any)
      const start = A2AChannel.prototype.start
      const isStarted = A2AChannel.prototype.isStarted
      A2AChannel.prototype.start = async () => {}
      A2AChannel.prototype.isStarted = () => true
      const sessionEpoch = ++epoch
      try {
        expect(await core.addUdsSession(agentId, {
          epoch: sessionEpoch, transport, ctxInject: async () => {}, externalSign: async () => { throw new Error('unexpected sign') },
        }, { toolOnly: true })).toMatchObject({ ok: true, agentId })
      } finally {
        A2AChannel.prototype.start = start
        A2AChannel.prototype.isStarted = isStarted
      }
      sessions.push({ agentId, epoch: sessionEpoch })
      await wire.initialize()
      return wire
    },
    async close() {
      for (const session of sessions) await core.removeSession(session.agentId, session.epoch)
      await rm(dir, { recursive: true, force: true })
    },
  }
}

test('core and UDS list and call enforce the current profile, and no row preserves the full catalog', async () => {
  const f = await mockCore()
  try {
    const job = await f.open()
    const otherId = `${peer}-other`
    const other = await f.open(otherId)
    expect(await job.list()).toEqual(tools)
    expect(names(await f.core.listTools(peer))).toEqual(tools)
    expect(names(await f.core.listToolsLive(peer))).toEqual(tools)
    const fullCatalog = await other.list()
    expect(fullCatalog).toEqual(names(await f.core.listToolsLive(otherId)))
    expect(fullCatalog).toEqual(expect.arrayContaining([...tools, 'a2a_send', 'a2a_peers']))
    expect(await job.call('a2a_peers', { agentId: otherId })).toEqual(denied)
    expect(payload(await f.core.callTool(peer, 'a2a_peers'))).toEqual(denied)
    expect((await other.call('a2a_peers')).error).not.toBe(denied.error)

    f.config.set([row({ ...profile, tools: ['a2a_recall'] })])
    expect(await job.list()).toEqual(['a2a_recall'])
    expect(await job.call('a2a_remember', note('Removed tool'))).toEqual(denied)

    f.config.set([row({ ...profile, tools: ['a2a_recall', 'a2a_peers'] })])
    expect(await job.list()).toEqual([])
    expect(await f.core.listTools(peer)).toEqual([])
    expect(await f.core.listToolsLive(peer)).toEqual([])
    expect(await job.call('a2a_recall', { query: 'anything' })).toEqual(denied)
    expect(await other.list()).toEqual(fullCatalog)

    f.config.set([])
    expect(await job.list()).toEqual(fullCatalog)
    f.config.fail()
    // An unreadable projection is not an invalid row: the gate stays silent and the
    // no-row session reaches the existing checks.
    expect(await job.list()).toEqual(fullCatalog)
    expect(payload(await f.core.callTool(peer, 'a2a_peers')).error).not.toBe(denied.error)
  } finally { await f.close() }
})

test('a failed projection read cannot expand a restricted catalog', async () => {
  const f = await mockCore()
  try {
    const job = await f.open()
    expect(await job.list()).toEqual(tools)

    // projection_invalid (signature/verification failure) and projection_rollback are failed
    // integrity checks: evidence of tampering, not absence of configuration. The gate denies
    // every tool for the id, the same shape an invalid row answers.
    for (const reason of ['projection_invalid', 'projection_rollback'] as const) {
      f.config.fail(reason)
      expect(await job.list()).toEqual([])
      expect(names(await f.core.listTools(peer))).toEqual([])
      expect(names(await f.core.listToolsLive(peer))).toEqual([])
      expect(await job.call('a2a_remember', note('Denied by integrity failure'))).toEqual(denied)
      expect(payload(await f.core.callTool(peer, 'a2a_peers'))).toEqual(denied)
      f.config.recover()
      expect(await job.list()).toEqual(tools)
    }

    const other = await f.open(`${peer}-other`)
    const fullCatalog = await other.list()
    for (const reason of ['no_projection', 'redis_unavailable'] as const) {
      f.config.fail(reason)
      expect(await job.list()).toEqual([])
      expect(payload(await f.core.callTool(peer, 'a2a_peers'))).toEqual(denied)
      expect(await other.list()).toEqual(fullCatalog)
      f.config.recover()
      expect(await job.list()).toEqual(tools)
    }
  } finally { await f.close() }
})

test('an id with no row falls through to the existing launch authorization', async () => {
  const f = await mockCore()
  try {
    // No profile row: the gate stays silent, the launch tool stays on the catalog,
    // and the call reaches the existing launch authorization (the original configuration).
    f.config.set([])
    const job = await f.open()
    expect(await job.list()).toContain('a2a_launch_codex_agent')
    const result = await job.call('a2a_launch_codex_agent', { agent_id: 'child-worker', dry_run: true })
    expect(result).toMatchObject({ ok: false, error: 'unauthorized' })
    expect(result.error).not.toBe(denied.error)
  } finally { await f.close() }
})

test('a verified no-row session keeps the existing authorization answer through a failed integrity read', async () => {
  const f = await mockCore()
  try {
    // The session's first verified read proves it has no row (14395): a later failed
    // integrity read must not preempt the existing authorization, which answers
    // `unauthorized` fail closed. The review 10053 denial stays for identities with a
    // verified row or no verified read history.
    f.config.set([])
    const job = await f.open()
    expect(await job.list()).toContain('a2a_launch_codex_agent')
    f.config.fail('projection_invalid')
    const result = await job.call('a2a_launch_codex_agent', { agent_id: 'child-worker', dry_run: true })
    expect(result).toMatchObject({ ok: false, error: 'unauthorized' })
    expect(result.error).not.toBe(denied.error)
    expect(payload(await f.core.callTool(peer, 'a2a_peers')).error).not.toBe(denied.error)

    // A session with no verified read history stays denied: the deleted-pointer
    // protection of review 10053 cannot be skipped on an unverified identity.
    const fresh = `${peer}-unverified`
    const unverified = await f.open(fresh)
    expect(names(await f.core.listTools(fresh))).toEqual([])
    expect(payload(await f.core.callTool(fresh, 'a2a_peers'))).toEqual(denied)
    expect(await unverified.list()).toEqual([])
    f.config.recover()
    expect(await unverified.list()).toContain('a2a_launch_codex_agent')
  } finally { await f.close() }
})

test('wildcard and prefix target rows apply and count toward the fail-closed deny (review 10166)', () => {
  // (a) A prefix row applies to a matching evaluable id: the plane's patternMatches rule
  // decides applicability, so the identity is restricted per the row instead of keeping the
  // full catalog with undefined.
  const scoped = snapshot([row({ ...profile, tools: ['a2a_recall'] }, 'worker-*')])
  expect(resolveJobToolProfile(scoped, 'worker-one')?.tools).toEqual(['a2a_recall'])
  expect(resolveJobToolProfile(scoped, 'batch-one')).toBeUndefined()
  // (b) A plane-unevaluable id behind a wildcard or prefix row denies: the row counts toward
  // the fail-closed check instead of the pre-filter skipping it and the gate failing open.
  expect(resolveJobToolProfile(snapshot([row(profile, '*')]), '-batch')).toBeNull()
  expect(resolveJobToolProfile(snapshot([row(null, '-*')]), '-batch')).toBeNull()
})

test('a plane-unevaluable identity with a published row is denied through the core, not silently admitted', async () => {
  const f = await mockCore()
  try {
    // The core gate must answer the invalid-row denial ([] + tool_not_in_profile) for a
    // leading-hyphen identity whose row is published, instead of the pre-fix silent
    // read_failed fall-through to the full catalog.
    f.config.set([row(profile, '-batch')])
    const job = await f.open('-batch')
    expect(await job.list()).toEqual([])
    expect(names(await f.core.listTools('-batch'))).toEqual([])
    expect(names(await f.core.listToolsLive('-batch'))).toEqual([])
    expect(await job.call('a2a_remember', note('Denied by fail-closed profile'))).toEqual(denied)
    expect(payload(await f.core.callTool('-batch', 'a2a_peers'))).toEqual(denied)
    // The same unevaluable identity with no published row keeps the silent no-row behaviour.
    f.config.set([])
    expect(await job.list()).toEqual(expect.arrayContaining([...tools, 'a2a_send', 'a2a_peers']))
  } finally { await f.close() }
})

test('a profile with allow_skill_correct false refuses the skill correction path through the core', async () => {
  const f = await mockCore({ ...profile, allow_skill_correct: false, max_skill_saves_per_session: 5 })
  try {
    const job = await f.open()
    const before = f.brain.pages.size
    const corrected = await job.call('a2a_skill_save', { ...skill('x'), corrects: 'agent-other/x' })
    expect(corrected).toEqual({ ok: false, error: 'corrects_not_allowed' })
    expect(f.brain.pages.size).toBe(before)
    // The create path stays open for the same restricted identity.
    expect(await job.call('a2a_skill_save', skill('own-skill'))).toMatchObject({ ok: true })
    // The default profile (no allow_skill_correct key) reaches the normal correction flow.
    f.config.set([row({ ...profile, max_skill_saves_per_session: 5 }), similarOff])
    const other = await f.open()
    const normal = await other.call('a2a_skill_save', { ...skill('x'), corrects: 'agent-other/x' })
    expect(normal.error).toBe('not_found')
  } finally { await f.close() }
})

test('simultaneous sessions have separate skill and note save caps and share the cap across entry points', async () => {
  const f = await mockCore()
  try {
    const first = await f.open()
    const second = await f.open()
    const concurrent = await Promise.all([
      first.call('a2a_remember', note('First note')),
      first.call('a2a_remember', note('Concurrent note')),
    ])
    expect(concurrent.filter(result => result.ok)).toEqual([expect.objectContaining({ source: profile.note_sources[0] })])
    expect(concurrent.filter(result => !result.ok)).toEqual([capped])
    expect(payload(await f.core.callTool(peer, 'a2a_remember', note('Direct call')))).toEqual(capped)
    expect(await first.call('a2a_skill_save', skill('first-skill'))).toMatchObject({ ok: true })
    expect(await first.call('a2a_skill_save', skill('over-limit'))).toEqual(capped)
    expect(await second.call('a2a_remember', note('Second note', { source: profile.note_sources[1] })))
      .toMatchObject({ ok: true, source: profile.note_sources[1] })
    expect(await second.call('a2a_skill_save', skill('second-skill'))).toMatchObject({ ok: true })
    f.config.set([row({ ...profile, max_note_saves_per_session: 0, max_skill_saves_per_session: 0 })])
    const third = await f.open()
    expect(await third.call('a2a_skill_save', skill('zero-limit'))).toEqual(capped)
    expect(await third.call('a2a_remember', note('Zero limit'))).toEqual(capped)
    expect(f.brain.pages.size).toBe(4)
  } finally { await f.close() }
})

test('a lost write response still consumes a save from the session', async () => {
  const f = await mockCore()
  try {
    const job = await f.open()
    f.brain.failNext(call => call.method === 'POST' && call.path === '/api/pages', { kind: 'commit-then-network' })
    expect(await job.call('a2a_remember', note('Lost response'))).toMatchObject({ ok: false })
    expect(await job.call('a2a_remember', note('Retry after lost response'))).toEqual(capped)
    expect(f.brain.pages.size).toBe(1)
  } finally { await f.close() }
})

test('a tunnel reads its own signed configuration and keeps its existing tool restrictions', async () => {
  const f = await mockCore()
  const { config, resolver: tunnelResolver } = makePlane(profile)
  config.set([])
  const catalog = [{ name: 'a2a_peers' }]
  let calls = 0
  const tunnel = {
    catalog: async () => ({ tools: catalog }),
    call: async () => {
      calls++
      return { content: [{ type: 'text', text: '{"ok":true}' }] }
    },
  }
  const core = f.core as any
  core.sessions.set(peer, { agentId: peer, tunnel, tunnelResolver })
  try {
    expect(await f.core.listTools(peer)).toEqual(catalog)
    expect(await f.core.listToolsLive(peer)).toEqual(catalog)
    expect(payload(await f.core.callTool(peer, 'a2a_peers'))).toEqual({ ok: true })

    for (const value of [profile, null]) {
      config.set([row(value)])
      expect(await f.core.listTools(peer)).toEqual([])
      expect(await f.core.listToolsLive(peer)).toEqual([])
      expect(payload(await f.core.callTool(peer, 'a2a_peers'))).toEqual(denied)
      expect(payload(await f.core.callTool(peer, 'a2a_recall', { query: 'forbidden' }))).toEqual(denied)
    }
    expect(calls).toBe(1)
  } finally { await f.close() }
})

function requiredEnv(key: string): string {
  const value = process.env[key]
  if (!value) throw new Error(`live job tool profile test requires ${key}`)
  return value
}

function localBus(name: string, protocol: string): string {
  const value = requiredEnv(name)
  const url = new URL(value)
  if (url.protocol !== protocol || !['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname) || url.username || url.password) {
    throw new Error(`live job tool profile test requires an isolated local ${name}`)
  }
  return value
}

test.skipIf(process.env.BRAIN_LIVE_TEST !== '1')('real a2a-shim and core UDS enforce the profile against dev Brain', async () => {
  const natsUrl = localBus('NATS_URL', 'nats:')
  const redisUrl = localBus('REDIS_URL', 'redis:')
  const brainUrl = requiredEnv('BRAIN_URL')
  const shim = requiredEnv('A2A_SHIM_BIN')
  const nonce = randomBytes(6).toString('hex')
  const jobId = `test-job-${nonce}`
  const legacyId = `test-legacy-${nonce}`
  const noteSource = `test-job-notes-${nonce}`
  const skillSource = `test-job-skills-${nonce}`
  const { resolver } = makePlane({ ...profile, note_sources: [noteSource], max_note_saves_per_session: 5 }, jobId)
  const dir = await mkdtemp(join(tmpdir(), 'job-profile-'))
  const socket = join(dir, 'core.sock')
  const agentIds = [jobId, legacyId]
  const pubkeyKey = (id: string) => `alloyium:a2a:pubkey:${id}`
  const stream = `ALLOYIUM_A2A_JOB_PROFILE_${nonce.toUpperCase()}`
  const adapters: StdioClientTransport[] = []
  const opts: A2ACoreOpts = {
    natsUrl, redisUrl, stream, prefix: `alloyium.a2a.jobprofile${nonce}.`, devNoAuth: true,
    runtimeConfigResolver: resolver, sessionDefaults: { devNoAuth: true },
  }
  const core = isolatedCore(opts, dir)
  const redis = new RedisClient(redisUrl)
  let acceptor: Awaited<ReturnType<typeof startUdsAcceptor>> | undefined
  let nc: Awaited<ReturnType<typeof connect>> | undefined
  let started = false
  try {
    for (const agentId of agentIds) {
      const { privateKey, publicKey } = generateKeyPairSync('ed25519')
      const seed = Buffer.from(privateKey.export({ format: 'jwk' }).d!, 'base64url')
      const pubkey = Buffer.from(publicKey.export({ format: 'jwk' }).x!, 'base64url')
      await writeFile(join(dir, agentId), seed, { mode: 0o600 })
      await redis.set(pubkeyKey(agentId), pubkey.toString('base64'))
    }
    nc = await connect({ servers: natsUrl })
    await core.start()
    started = true
    // The core owns the Brain connection. The shim receives only its temporary signing seed.
    Object.assign(core, { brain: new BrainTools({
      brainUrl, source: noteSource, skillSource, readSources: [noteSource, skillSource], writeSources: [noteSource, skillSource],
      environment: 'dev', environments: ['dev', 'shared'], runtimeConfigResolver: resolver,
    }) })
    acceptor = await startUdsAcceptor({ core, redis, socketPath: socket, socketDir: dir })
    const open = async (agentId: string) => {
      const adapter = new StdioClientTransport({ command: shim, env: {
        A2A_AGENT_ID: agentId, A2A_SIGNING_KEY: join(dir, agentId), A2A_CORE_SOCK: socket, A2A_TOOL_ONLY: '1',
      }, stderr: 'ignore' })
      adapters.push(adapter)
      const wire = mcpRequest(message => adapter.send(message))
      adapter.onmessage = message => wire.accept(message)
      adapter.onerror = error => wire.fail(error)
      adapter.onclose = () => wire.fail(new Error('a2a-shim closed before completing the request'))
      await adapter.start()
      await wire.initialize()
      return wire
    }
    const job = await open(jobId)
    const legacy = await open(legacyId)
    expect(await job.list()).toEqual(tools)
    expect(await legacy.list()).toEqual(names(await core.listToolsLive(legacyId)))
    expect(await legacy.list()).toEqual(expect.arrayContaining([...tools, 'a2a_send', 'a2a_peers']))
    expect(await job.call('a2a_peers')).toEqual(denied)
    expect(await job.call('a2a_remember', note('Wrong source', { source: skillSource })))
      .toEqual({ ok: false, error: 'source_not_allowed' })
    for (const field of ['supersedes', 'superseded_by']) {
      expect(await job.call('a2a_remember', note('Denied relation', { [field]: ['notes/example'] })))
        .toEqual({ ok: false, error: 'bad_args' })
    }
    for (const i of [1, 2]) {
      expect(await job.call('a2a_remember', note(`Live scoped note ${i}`))).toMatchObject({ ok: true, source: noteSource })
    }
    expect(await job.call('a2a_remember', note('Over limit'))).toEqual(capped)
    expect(await job.call('a2a_skill_save', skill('first-live-skill'))).toMatchObject({ ok: true, source: skillSource })
    expect(await job.call('a2a_skill_save', skill('over-live-limit'))).toEqual(capped)
    const second = await open(jobId)
    expect(await second.call('a2a_remember', note('Second live session'))).toMatchObject({ ok: true, source: noteSource })
    expect(await second.call('a2a_skill_save', skill('second-live-skill'))).toMatchObject({ ok: true, source: skillSource })
  } finally {
    for (const adapter of adapters.reverse()) await adapter.close()
    await acceptor?.close()
    if (started) {
      await core.stop()
      await (await nc!.jetstreamManager()).streams.delete(stream)
    }
    await nc?.drain()
    for (const agentId of agentIds) {
      await redis.del(pubkeyKey(agentId))
      await redis.del(`alloyium:a2a:org:core-epoch:${agentId}`)
    }
    redis.close()
    await rm(dir, { recursive: true, force: true })
  }
}, 40_000)
