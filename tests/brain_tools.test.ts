// brain_tools tests. Live round-trips are opt-in (BRAIN_LIVE_TEST=1) and must
// use isolated test-* sources so a normal unit-test run never mutates the brain.
//   1. a2a_remember → a2a_recall → a2a_brain_get  (note save / RAG / fetch)
//   2. a2a_skill_save → a2a_skill_get             (procedural memory)
//   3. fail-soft: a dead BRAIN_URL returns {ok:false,error} and NEVER throws.
//
// Plus pure assertions (listTools shape / name routing) that need no network.
//
// Run: bun test tests/brain_tools.test.ts
import { test, expect, describe } from 'bun:test'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { BrainTools, scopeAllows } from '../src/knowledge/brain_tools.ts'
import { SKILL_POLICY_NUMBERS } from '../src/knowledge/skill_policy.ts'
import { FakeBrain } from './_fake_brain.ts'
import { NOTES, setup } from './_brain_setup.ts'

const BRAIN_URL = process.env.BRAIN_URL ?? 'http://127.0.0.1:8787'
const nonce = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`
const LIVE_TEST = process.env.BRAIN_LIVE_TEST === '1'
const liveDescribe = LIVE_TEST ? describe : describe.skip
const LIVE_SOURCE = process.env.BRAIN_LIVE_TEST_SOURCE ?? `test-braintools-${nonce}`
const LIVE_SKILL_SOURCE = process.env.BRAIN_LIVE_TEST_SKILL_SOURCE ?? `test-skills-${nonce}`
const NOTE_CALLER = { agentId: 'agent-a' }
if (LIVE_TEST && (![LIVE_SOURCE, LIVE_SKILL_SOURCE].every((value) => /^test[-_]/.test(value)))) {
  throw new Error('live BrainTools tests require isolated test-* sources')
}

// Unwrap an MCP ToolResult into its JSON payload.
function payload(r: { content: { text: string }[]; isError?: boolean }): any {
  return JSON.parse(r.content[0].text)
}

describe('BrainTools — pure (no network)', () => {
  const bt = new BrainTools({ brainUrl: 'http://brain.example.internal' })
  test('listTools registers the five brain tools and four portable catalog tools', () => {
    const names = bt.listTools().map((t: any) => t.name).sort()
    expect(names).toEqual(['a2a_brain_get', 'a2a_concept_get', 'a2a_concept_save', 'a2a_recall', 'a2a_remember', 'a2a_shared_get', 'a2a_shared_list', 'a2a_skill_get', 'a2a_skill_save'])
  })
  test('remember exposes role metadata but no caller-supplied authority or author', () => {
    const { properties } = bt.listTools().find((tool) => tool.name === 'a2a_remember').inputSchema
    for (const field of ['title', 'owner_role']) {
      expect(properties[field].type).toBe('string')
      expect(properties[field]).not.toHaveProperty('maxLength')
    }
    expect(properties).not.toHaveProperty('authority')
    expect(properties).not.toHaveProperty('author')
    expect(properties).not.toHaveProperty('author_host')
  })
  test('handles() owns only the brain tool names', () => {
    expect(bt.handles('a2a_remember')).toBe(true)
    expect(bt.handles('a2a_send')).toBe(false)
  })
  test('unknown tool fails soft (does not throw)', async () => {
    const r = await bt.callTool('a2a_bogus', {})
    expect(r.isError).toBe(true)
    expect(payload(r).error).toBe('unknown_tool')
  })
  test('missing required args fail soft', async () => {
    expect(payload(await bt.callTool('a2a_remember', { title: 'x' })).error).toContain('body required')
    expect(payload(await bt.callTool('a2a_recall', {})).error).toContain('query required')
  })
})

describe('BrainTools — scoped authority and concurrency', () => {
  test('profiled note writes use the first source and enforce exact sources and supersession rules', async () => {
    const brain = new FakeBrain()
    const bt = new BrainTools({
      brainUrl: 'http://brain.example.internal', source: 'test-default', skillSource: 'test-skills',
      writeSources: ['test-*'], fetchImpl: brain.fetch,
    })
    const jobNotePolicy = { sources: ['test-job-notes', 'test-job-alt', 'outside-core-scope'], supersedes: false }
    const job = { ...NOTE_CALLER, jobNotePolicy }
    const remember = async (title: string, args = {}, caller = job) =>
      payload(await bt.callTool('a2a_remember', { title, body: 'Example note.', ...args }, caller))

    for (const source of ['test-default', 'test-job-notes-other', ' test-job-notes', '', null, 42]) {
      expect(await remember('Scoped source', { source })).toEqual({ ok: false, error: 'source_not_allowed' })
    }
    for (const field of ['supersedes', 'superseded_by']) {
      for (const value of [['notes/example'], [], null]) {
        expect(await remember('No supersession', { [field]: value })).toEqual({ ok: false, error: 'bad_args' })
      }
    }
    expect(brain.calls).toHaveLength(0)
    expect((await remember('Core scope', { source: 'outside-core-scope' })).error)
      .toBe('source_not_allowed: outside-core-scope')
    expect(await remember('Default source')).toMatchObject({ ok: true, source: 'test-job-notes', authority: 'unverified' })
    expect(await remember('Other source', { source: 'test-job-alt' })).toMatchObject({ ok: true, source: 'test-job-alt' })
    expect(await remember('Allowed relation', { supersedes: ['notes/example'] }, {
      ...job, jobNotePolicy: { ...jobNotePolicy, supersedes: true },
    })).toMatchObject({ ok: true })
    expect(brain.pages.get(brain.key('test-job-notes', 'notes/allowed-relation'))?.supersedes).toEqual(['notes/example'])
    expect(payload(await bt.callTool('a2a_remember', { title: 'Legacy', body: 'Example note.' }, NOTE_CALLER)))
      .toMatchObject({ ok: true, source: 'test-default' })
  })

  test('recall is source/environment scoped and returns authority metadata', async () => {
    let requestBody: any
    const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
      requestBody = JSON.parse(String(init?.body))
      return new Response(JSON.stringify([{
        source_id: 'dev-agent',
        slug: 'notes/current',
        type: 'note',
        title: 'Current',
        snippet: 'current guidance',
        score: 0.9,
        created_at: '2026-01-01T00:00:00Z',
        updated_at: '2026-01-02T00:00:00Z',
        environment: 'dev',
        status: 'active',
        authority: 'verified',
        freshness: 'fresh',
        supersedes: ['notes/old'],
        superseded_by: [],
        is_superseded: false,
        body_sha256: 'abc',
        body_etag: '"sha256:abc"',
        body_bytes: 42,
      }]), { status: 200 })
    }) as typeof fetch
    const bt = new BrainTools({
      brainUrl: 'http://brain.example.internal',
      source: 'dev-agent',
      skillSource: 'dev-skills',
      environment: 'dev',
      environments: ['dev', 'shared'],
      readSources: ['dev-agent', 'dev-shared'],
      writeSources: ['dev-agent'],
      fetchImpl,
    })

    const result = payload(await bt.callTool('a2a_recall', { query: 'current guidance', format: 'json' }))
    expect(result.ok).toBe(true)
    expect(requestBody.source_ids).toEqual(['dev-agent'])
    expect(requestBody.environments).toEqual(['dev', 'shared'])
    expect(requestBody.statuses).toEqual(['active'])
    expect(requestBody.include_stale).toBe(false)
    expect(requestBody.include_superseded).toBe(false)
    expect(result.hits[0]).toMatchObject({
      source: 'dev-agent',
      environment: 'dev',
      status: 'active',
      authority: 'verified',
      freshness: 'fresh',
      created_at: '2026-01-01T00:00:00Z',
      updated_at: '2026-01-02T00:00:00Z',
    })
  })

  test('disallowed source and environment are rejected before fetch', async () => {
    let calls = 0
    const fetchImpl = (async () => {
      calls += 1
      return new Response('[]', { status: 200 })
    }) as typeof fetch
    const bt = new BrainTools({
      brainUrl: 'http://brain.example.internal',
      source: 'dev-agent',
      environment: 'dev',
      environments: ['dev'],
      readSources: ['dev-agent'],
      writeSources: ['dev-agent'],
      fetchImpl,
    })

    expect(payload(await bt.callTool('a2a_recall', {
      query: 'secret', source: 'prod-agent',
    })).error).toBe('source_not_allowed: prod-agent')
    expect(payload(await bt.callTool('a2a_remember', {
      title: 'Wrong env', body: 'x', environment: 'prod',
    }, NOTE_CALLER)).error).toBe('environment_not_allowed: prod')
    expect(calls).toBe(0)
  })

  test('new remember is create-only and embeds durable managed frontmatter', async () => {
    const calls: { url: string; init?: RequestInit }[] = []
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      calls.push({ url, init })
      if (url.endsWith('/api/sources')) return new Response('{"ok":true}', { status: 200 })
      if (url.endsWith('/metadata')) return new Response('{"detail":"missing"}', { status: 404 })
      return new Response(JSON.stringify({
        body_etag: '"sha256:new"',
        page: {
          source_id: 'dev-agent', slug: 'notes/safe', environment: 'dev',
          status: 'active', authority: 'unverified', body_etag: '"sha256:new"',
          updated_at: '2026-01-01T00:00:00Z',
        },
      }), { status: 200 })
    }) as typeof fetch
    const bt = new BrainTools({
      brainUrl: 'http://brain.example.internal',
      source: 'dev-agent',
      environment: 'dev',
      environments: ['dev'],
      readSources: ['dev-agent'],
      writeSources: ['dev-agent'],
      fetchImpl,
    })

    const result = payload(await bt.callTool('a2a_remember', {
      title: 'Safe', body: '# Body', slug: 'notes/safe', tags: ['decision'], owner_role: 'implementer',
      author: 'forged-agent', author_host: 'forged-host',
    }, { agentId: 'agent-a', host: 'core-host' }))
    expect(result.ok).toBe(true)
    expect(result.body_etag).toBe('"sha256:new"')
    const write = calls.find((call) => call.url.endsWith('/api/pages'))!
    expect(new Headers(write.init?.headers).get('if-none-match')).toBe('*')
    expect(calls.some((call) => call.url.endsWith('/metadata'))).toBe(false)
    const page = JSON.parse(String(write.init?.body))
    expect(page.environment).toBe('dev')
    expect(page.authority).toBe('unverified')
    expect(page.frontmatter).toMatchObject({ author: 'agent-a', author_host: 'core-host', owner_role: 'implementer' })
    expect(page.body).toContain('brain_environment: "dev"')
    expect(page.body).toContain('brain_authority: "unverified"')
    expect(page.body).toContain('author: "agent-a"\n')
    expect(page.body).toContain('author_host: "core-host"\n')
    expect(page.body).toContain('owner_role: "implementer"\n')
    expect(page.body).toContain('# Body')
  })

  test('an existing note requires an explicit matching ETag to replace it', async () => {
    const { call, brain } = setup()
    const slug = 'notes/safe'
    const original = brain.seed({ source_id: NOTES, slug, type: 'note', body: 'original', authority: 'verified' })
    const caller = { agentId: 'agent-other' }
    const update = { title: 'Safe', slug, body: 'updated' }
    expect(await call('a2a_remember', update, caller)).toMatchObject({
      ok: false, error: 'conflict', current: { body_etag: original.body_etag, authority: 'verified' },
    })
    expect(brain.get(NOTES, slug)).toEqual(original)
    expect(await call('a2a_remember', { ...update, expected_body_etag: '*' }, caller)).toMatchObject({ ok: false, isError: true })
    expect(brain.writes()).toHaveLength(1)
    const read = await call('a2a_brain_get', { source: NOTES, slug }, caller)
    expect(read.body_etag).toBe(original.body_etag)
    expect(await call('a2a_remember', { ...update, expected_body_etag: read.body_etag }, caller)).toMatchObject({
      ok: true, authority: 'unverified',
    })
    expect(brain.writes()[1].headers['if-match']).toBe(original.body_etag)
    expect(brain.get(NOTES, slug)?.body).toEndWith('\n\nupdated')
    expect(brain.get(NOTES, slug)?.frontmatter.author).toBe('agent-other')
  })

  test('remember rejects the removed authority argument before Brain I/O', async () => {
    const { call, brain } = setup()
    expect(await call('a2a_remember', {
      title: 'Note', body: 'A decision', authority: 'authoritative',
    }, { agentId: 'agent-a' })).toMatchObject({ ok: false, error: 'bad_args: unknown field authority', isError: true })
    expect(brain.calls).toHaveLength(0)
  })

  test('remember refuses to write without an authenticated author', async () => {
    const { call, brain } = setup()
    const args = { title: 'Note', body: 'A decision', author: 'fake-author' }
    for (const caller of [undefined, { agentId: '' }, { agentId: 'invalid author' }]) {
      expect(await call('a2a_remember', args, caller)).toEqual({ ok: false, error: 'unauthenticated', isError: true })
    }
    expect(brain.calls).toHaveLength(0)
  })

  test.each([
    ['title', SKILL_POLICY_NUMBERS.noteTitleMaxChars],
    ['owner_role', SKILL_POLICY_NUMBERS.noteOwnerRoleMaxChars],
  ] as const)('remember checks trimmed %s against the current policy', async (field, { key, def: limit }) => {
    const { call, brain, plane } = setup()
    const args = { title: 'Note', body: 'A decision', slug: 'notes/metadata' }
    const caller = { agentId: 'agent-a' }
    const atLimit = '📝'.repeat(limit)
    const overLimit = '📝'.repeat(limit + 1)
    expect(await call('a2a_remember', { ...args, [field]: overLimit }, caller)).toMatchObject({
      ok: false, error: `bad_args: ${field} must be at most ${limit} characters`, isError: true,
    })
    expect(brain.calls).toHaveLength(0)
    expect(await call('a2a_remember', { ...args, [field]: ` ${atLimit} \n` }, caller)).toMatchObject({ ok: true })
    expect(brain.writes()[0].body.frontmatter[field]).toBe(atLimit)

    plane.set([{ key, value: limit + 1 }])
    expect(await call('a2a_remember', { ...args, slug: 'notes/metadata-expanded', [field]: overLimit }, caller)).toMatchObject({ ok: true })
    expect(brain.writes()[1].body.frontmatter[field]).toBe(overLimit)
  })

  test('precondition failure returns a structured conflict without overwrite', async () => {
    const fetchImpl = (async (input: RequestInfo | URL) => {
      if (String(input).endsWith('/api/sources')) return new Response('{"ok":true}', { status: 200 })
      return new Response(JSON.stringify({
        error: 'precondition_failed',
        detail: 'current body_sha256 does not match If-Match',
        source_id: 'dev-agent', slug: 'notes/safe', body_etag: '"sha256:current"',
        updated_at: '2026-01-02T00:00:00Z', status: 'active', authority: 'verified',
      }), { status: 412 })
    }) as typeof fetch
    const bt = new BrainTools({
      brainUrl: 'http://brain.example.internal',
      source: 'dev-agent', environment: 'dev', environments: ['dev'],
      readSources: ['dev-agent'], writeSources: ['dev-agent'], fetchImpl,
    })

    const result = await bt.callTool('a2a_remember', {
      title: 'Safe', body: 'stale update', slug: 'notes/safe',
      expected_body_etag: `"sha256:${'a'.repeat(64)}"`,
    }, NOTE_CALLER)
    expect(result.isError).toBe(true)
    expect(payload(result)).toMatchObject({
      ok: false,
      error: 'conflict',
      current: { body_etag: '"sha256:current"', updated_at: '2026-01-02T00:00:00Z' },
    })
  })

  test('token file is read per request and direct token takes precedence', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'braintools-token-'))
    const tokenFile = join(dir, 'token')
    writeFileSync(tokenFile, 'file-one\n', { mode: 0o600 })
    const seen: string[] = []
    const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
      seen.push(new Headers(init?.headers).get('authorization') ?? '')
      return new Response('[]', { status: 200 })
    }) as typeof fetch
    try {
      const fromFile = new BrainTools({
        brainUrl: 'http://brain.example.internal',
        source: 'dev-agent', environment: 'dev', environments: ['dev'],
        readSources: ['dev-agent'], apiToken: '', apiTokenFile: tokenFile, fetchImpl,
      })
      await fromFile.callTool('a2a_recall', { query: 'one' })
      writeFileSync(tokenFile, 'file-two\n', { mode: 0o600 })
      await fromFile.callTool('a2a_recall', { query: 'two' })
      const direct = new BrainTools({
        brainUrl: 'http://brain.example.internal',
        source: 'dev-agent', environment: 'dev', environments: ['dev'],
        readSources: ['dev-agent'], apiToken: 'direct', apiTokenFile: tokenFile, fetchImpl,
      })
      await direct.callTool('a2a_recall', { query: 'three' })
      expect(seen).toEqual(['Bearer file-one', 'Bearer file-two', 'Bearer direct'])
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe('BrainTools — source prefix rules', () => {
  test('scopeAllows admits *, an exact value, and a longer value with a rule prefix', () => {
    const rules = new Set(['alloyium-dev', 'quant-*'])
    expect(scopeAllows(rules, 'alloyium-dev')).toBe(true)
    expect(scopeAllows(rules, 'quant-eval')).toBe(true)
    expect(scopeAllows(rules, 'quant-ops')).toBe(true)
    expect(scopeAllows(new Set(['*']), 'anything')).toBe(true)
  })

  test('scopeAllows refuses a bare prefix, another prefix, and a malformed rule', () => {
    const rules = new Set(['quant-*'])
    expect(scopeAllows(rules, 'quant-')).toBe(false)
    expect(scopeAllows(rules, 'quantum')).toBe(false)
    expect(scopeAllows(rules, 'ml-quant-eval')).toBe(false)
    expect(scopeAllows(new Set(['quant-**']), 'quant-eval')).toBe(false)
    expect(scopeAllows(new Set(['q*nt-*']), 'quant-eval')).toBe(false)
  })

  test('scopeAllows applies the shared spec 6.4 pattern grammar to a rule prefix', () => {
    // patternMatches admits a prefix only when it is a safe reference.
    expect(scopeAllows(new Set(['-quant*']), '-quant-eval')).toBe(false)
    expect(scopeAllows(new Set(['quant eval*']), 'quant eval-x')).toBe(false)
  })

  test('a prefix rule admits recall and remember; other sources stay denied before fetch', async () => {
    let calls = 0
    const fetchImpl = (async () => {
      calls += 1
      return new Response('[]', { status: 200 })
    }) as typeof fetch
    const bt = new BrainTools({
      brainUrl: 'http://brain.example.internal',
      source: 'alloyium-dev',
      environment: 'dev',
      environments: ['dev'],
      readSources: ['alloyium-dev', 'quant-*'],
      writeSources: ['alloyium-dev', 'quant-*'],
      fetchImpl,
    })

    expect(payload(await bt.callTool('a2a_recall', { query: 'x', source: 'quantum' })).error)
      .toBe('source_not_allowed: quantum')
    expect(payload(await bt.callTool('a2a_remember', { title: 'T', body: 'x', source: 'polymarket' }, NOTE_CALLER)).error)
      .toBe('source_not_allowed: polymarket')
    expect(calls).toBe(0)

    const recall = payload(await bt.callTool('a2a_recall', { query: 'x', source: 'quant-eval', format: 'json' }))
    expect(recall.error ?? '').not.toContain('source_not_allowed')
    const remember = payload(await bt.callTool('a2a_remember', { title: 'T', body: 'x', source: 'quant-ops' }, NOTE_CALLER))
    expect(remember.error ?? '').not.toContain('source_not_allowed')
    expect(calls).toBeGreaterThan(0)
  })
})

describe('BrainTools — a * allowlist', () => {
  test('a * read and write allowlist admits recall, get, and remember on any source', async () => {
    const brain = new FakeBrain()
    const bt = new BrainTools({
      brainUrl: 'http://brain.test', source: 'alloyium-dev', skillSource: 'skills',
      environment: 'dev', environments: ['dev'], readSources: ['*'], writeSources: ['*'],
      fetchImpl: brain.fetch,
    })

    for (const source of ['quant-eval', 'polymarket']) {
      const saved = payload(await bt.callTool('a2a_remember', { title: 'Star note', body: `body of ${source}`, source }, NOTE_CALLER))
      expect(saved.ok).toBe(true)
      expect(brain.get(source, 'notes/star-note')?.body).toContain(`body of ${source}`)
      const got = payload(await bt.callTool('a2a_brain_get', { source, slug: 'notes/star-note' }))
      expect(got.ok).toBe(true)
      expect(got.markdown).toContain(`body of ${source}`)
    }
    const recall = payload(await bt.callTool('a2a_recall', { query: 'star', sources: ['quant-eval', 'polymarket'], format: 'json' }))
    expect(recall.error ?? '').not.toContain('source_not_allowed')
    expect(brain.writes().map((call) => call.body.source_id)).toEqual(['quant-eval', 'polymarket'])
  })
})

describe('BrainTools — fail-soft against a dead brain', () => {
  // Port 1 refuses fast; short timeout keeps the test snappy.
  const dead = new BrainTools({ brainUrl: 'http://127.0.0.1:1', timeoutMs: 1500 })
  test('a2a_remember on a dead brain returns {ok:false,error}, no throw', async () => {
    const r = await dead.callTool('a2a_remember', { title: `dead-${nonce}`, body: 'x' }, NOTE_CALLER)
    const p = payload(r)
    expect(r.isError).toBe(true)
    expect(p.ok).toBe(false)
    expect(p.error).toMatch(/brain_unavailable/)
  })
  test('a2a_recall on a dead brain returns {ok:false,error}, no throw', async () => {
    const p = payload(await dead.callTool('a2a_recall', { query: 'anything' }))
    expect(p.ok).toBe(false)
    expect(p.error).toMatch(/brain_unavailable/)
  })
  test('a2a_skill_save on a dead brain returns {ok:false,error}, no throw', async () => {
    const p = payload(await dead.callTool('a2a_skill_save', { name: `dead-${nonce}`, body: 'x' }, { agentId: 'agent-a' }))
    expect(p.ok).toBe(false)
    expect(p.error).toBe('brain_unavailable')
    expect(p.detail).toMatch(/brain_unavailable/)
  })
})

liveDescribe('BrainTools — live round-trips against the brain', () => {
  const bt = new BrainTools({
    brainUrl: BRAIN_URL, apiToken: process.env.TRIAL_BEARER,
    timeoutMs: 8000,
    source: LIVE_SOURCE,
    skillSource: LIVE_SKILL_SOURCE,
    environment: 'test',
    environments: ['test'],
    readSources: [LIVE_SOURCE, LIVE_SKILL_SOURCE],
    writeSources: [LIVE_SOURCE, LIVE_SKILL_SOURCE],
  })
  const title = `BrainTools roundtrip ${nonce}`
  // A distinctive sentence so both FTS and embeddings can find it.
  const body = `# Roundtrip test ${nonce}\n\nThe a2a bus trust model is advisory-only; this marker is ${nonce}.`
  let savedSlug = ''
  let savedSource = ''

  test('a2a_remember saves a note', async () => {
    const p = payload(await bt.callTool('a2a_remember', { title, body, tags: ['braintools-test'] }, NOTE_CALLER))
    expect(p.ok).toBe(true)
    expect(typeof p.slug).toBe('string')
    expect(p.url).toContain('/md/')
    savedSlug = p.slug
    savedSource = p.source
  })

  test('a2a_recall finds the saved note', async () => {
    // hybrid = FTS exact-match on the nonce + embedding similarity → reliable hit.
    const p = payload(await bt.callTool('a2a_recall', { query: `bus trust model ${nonce}`, mode: 'hybrid', limit: 5, source: savedSource, format: 'json' }))
    expect(p.ok).toBe(true)
    expect(p.count).toBeGreaterThan(0)
    const slugs = p.hits.map((h: any) => h.slug)
    expect(slugs).toContain(savedSlug)
    const hit = p.hits.find((h: any) => h.slug === savedSlug)
    expect(hit.source).toBe(savedSource)
    expect(typeof hit.score).toBe('number')
  })

  test('a2a_brain_get fetches the markdown', async () => {
    const p = payload(await bt.callTool('a2a_brain_get', { source: savedSource, slug: savedSlug }))
    expect(p.ok).toBe(true)
    expect(p.markdown).toContain(nonce)
  })

  test('a2a_brain_get on a missing slug → not_found', async () => {
    const p = payload(await bt.callTool('a2a_brain_get', { source: savedSource, slug: `notes/does-not-exist-${nonce}` }))
    expect(p.ok).toBe(false)
    expect(p.error).toBe('not_found')
  })
})

liveDescribe('BrainTools — live skillpack round-trip', () => {
  const bt = new BrainTools({
    brainUrl: BRAIN_URL, apiToken: process.env.TRIAL_BEARER,
    timeoutMs: 8000,
    source: LIVE_SOURCE,
    skillSource: LIVE_SKILL_SOURCE,
    environment: 'test',
    environments: ['test', 'shared'], // skills are written to the shared environment
    readSources: [LIVE_SOURCE, LIVE_SKILL_SOURCE],
    writeSources: [LIVE_SOURCE, LIVE_SKILL_SOURCE],
  })
  const skillName = `braintools-skill-${nonce}`
  const skillBody = `## Procedure\n\n1. Recall before re-deriving.\n2. Marker ${nonce}.`
  // Skill saves need the authenticated caller that the core supplies.
  const caller = { agentId: 'braintools-test' }

  test('a2a_skill_save stores a skillpack', async () => {
    const p = payload(await bt.callTool('a2a_skill_save', { name: skillName, body: skillBody, tags: ['retro'] }, caller))
    expect(p.ok).toBe(true)
    expect(p.backend).toBe('brain-notepad')
    expect(p.name).toBe(skillName)
  })

  test('a2a_skill_get returns the stored skillpack', async () => {
    const p = payload(await bt.callTool('a2a_skill_get', { name: skillName }, caller))
    expect(p.ok).toBe(true)
    expect(p.body).toContain(nonce)
    expect(p.tags).toContain('retro')
    expect(p.backend).toBe('brain-notepad')
  })

  test('a2a_skill_get on a missing name → not_found', async () => {
    const p = payload(await bt.callTool('a2a_skill_get', { name: `nope-${nonce}` }, caller))
    expect(p.ok).toBe(false)
    expect(p.error).toBe('not_found')
  })
})
