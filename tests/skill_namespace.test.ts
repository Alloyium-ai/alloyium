import { skillSettings } from '../portable/settings.ts'
// Skill namespaces, owner categories and name checks (tickets 13677, 13678).
// Every behaviour test drives the real entry point, BrainTools.callTool, against the in-memory
// fake of the brain page API (tests/_fake_brain.ts). The same cases run against a real brain in
// tests/skill_namespace_live.test.ts.
import { describe, expect, spyOn, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import type { SkillCaller } from '../src/knowledge/brain_tools.ts'
import { dispatchBrainTool, skillBroadcastInput } from '../src/knowledge/brain_dispatch.ts'
import * as secretPatterns from '../src/access/secret_patterns.ts'
import { DEFAULT_SKILL_POLICY, SKILL_POLICY_KEYS, SKILL_POLICY_NUMBERS, readSkillPolicy, sanitizeSkillPolicy } from '../src/knowledge/skill_policy.ts'
import {
  normalizeSkillName, parseSkillRef, refOfPageRef, refOfSlug, resolveSkillOwner, sanitizeSkillTags, skillKey,
  stripManagedFrontmatter,
} from '../src/knowledge/skill_namespace.ts'
import { SKILL_ERROR_CODES, collapseByName, dropSuperseded, skillSummaryLine } from '../src/knowledge/skill_tools.ts'
import { SRC, plane, setup } from './_brain_setup.ts'

const A: SkillCaller = { agentId: 'agent-a', host: 'nodeb' }
const B: SkillCaller = { agentId: 'agent-b' }
const C: SkillCaller = { agentId: 'agent-c' }
const BODY = '## When to use\nReview one Forgejo pull request at a frozen head.\n\n## Steps\n1. Read the diff.'
const OTHER_BODY = '## When to use\nDeploy a digest-pinned image with compose.\n\n## Steps\n1. Pull the digest.'

describe('skill namespace grammar (pure)', () => {
  test('a name normalizes to lower-case hyphen words; prefix and date suffix are removed', () => {
    expect(normalizeSkillName('Code Review', 64)).toEqual({ ok: true, value: { name: 'code-review', normalizedFrom: 'Code Review' } })
    expect(normalizeSkillName('skillpacks-forgejo-review-20261110', 64)).toEqual({ ok: true, value: { name: 'forgejo-review', normalizedFrom: 'skillpacks-forgejo-review-20261110' } })
    expect(normalizeSkillName('code-review', 64)).toEqual({ ok: true, value: { name: 'code-review' } })
    expect(normalizeSkillName('../..', 64).ok).toBe(false)
    expect(normalizeSkillName('a'.repeat(65), 64).ok).toBe(false)
    expect(normalizeSkillName('x'.repeat(300), 64)).toEqual({ ok: false, detail: 'name is over 256 characters' })
  })

  test('a ref is exact: look-alikes, extra segments and traversal are refused', () => {
    expect(parseSkillRef('fleet/code-review', 64)).toEqual({ ok: true, value: { category: 'fleet', name: 'code-review' } })
    expect(parseSkillRef('legacy/forgejo_review', 64)).toEqual({ ok: true, value: { category: 'legacy', name: 'forgejo_review' } })
    for (const bad of ['Fleet/x', 'fleet /x', 'ｆleet/x', '../x', 'a//b', 'a/b/c', '/x', 'x/', 'agent.a/x', '-a/x', 'unowned/x', 'a/X', `a/${'x'.repeat(65)}`, `${'a'.repeat(65)}/x`]) {
      expect(parseSkillRef(bad, 64).ok).toBe(false)
    }
  })

  test('a slug maps to a ref only in the two skill forms', () => {
    expect(refOfSlug('skillpacks/code-review')).toEqual({ category: 'legacy', name: 'code-review' })
    expect(refOfSlug('skillpacks/agent-a/x')).toEqual({ category: 'agent-a', name: 'x' })
    expect(refOfSlug('skillpacks/fleet/x')).toEqual({ category: 'fleet', name: 'x' })
    expect(refOfSlug('skillpacks/legacy/x')).toBeUndefined()
    expect(refOfSlug('skillpacks/a/b/c')).toBeUndefined()
    expect(refOfSlug('notes/x')).toBeUndefined()
    expect(refOfPageRef('skills:skillpacks/x', SRC)).toEqual({ category: 'legacy', name: 'x' })
    expect(refOfPageRef('alloyium-dev:skillpacks/x', SRC)).toBeUndefined()
  })

  test('the owner is the agent id unless a pool rule prefix matches; reserved owners are refused', () => {
    const rules = [{ prefix: 'eval-pi-', owner: 'eval-pool' }]
    expect(resolveSkillOwner('eval-pi-2', rules)).toEqual({ ok: true, owner: 'eval-pool' })
    expect(resolveSkillOwner('eval-pi', rules)).toEqual({ ok: true, owner: 'eval-pi' })
    expect(resolveSkillOwner('agent-1', [])).toEqual({ ok: true, owner: 'agent-1' })
    expect(resolveSkillOwner('fleet', [])).toEqual({ ok: false, error: 'owner_reserved' })
    expect(resolveSkillOwner('-x', [])).toEqual({ ok: false, error: 'owner_invalid' })
  })

  test('core tags replace caller tags; universal is kept only for fleet', () => {
    const opts = { maxTags: 8, maxTagChars: 64, author: 'agent-a', owner: 'agent-a', host: 'nodeb' }
    expect(sanitizeSkillTags(['Model:x', 'universal', 'author:agent-1', 'owner:fleet', 'verified:r1', 'host:evil', 'promoted-from:x/y'], { ...opts, fleet: false }))
      .toEqual({ ok: true, value: { tags: ['model:x', 'author:agent-a', 'owner:agent-a', 'host:nodeb'], removed: ['universal', 'author:agent-1', 'owner:fleet', 'verified:r1', 'host:evil', 'promoted-from:x/y'] } })
    expect(sanitizeSkillTags(['universal'], { ...opts, fleet: true })).toMatchObject({ ok: true, value: { removed: [] } })
    expect(sanitizeSkillTags(Array.from({ length: 9 }, (_, i) => `t${i}`), { ...opts, fleet: false }).ok).toBe(false)
    expect(sanitizeSkillTags(['x'.repeat(65)], { ...opts, fleet: false }).ok).toBe(false)
    expect(sanitizeSkillTags('x', { ...opts, fleet: false }).ok).toBe(false)
  })

  test('the name key is stable, distinct per name and one FTS token', () => {
    expect(skillKey('code-review')).toBe(skillKey('code-review'))
    expect(skillKey('code-review')).not.toBe(skillKey('code-reviews'))
    expect(skillKey('code-review')).toMatch(/^sk[0-9a-f]{32}$/)
  })

  test('only the managed block is stripped from a body', () => {
    expect(stripManagedFrontmatter('---\nkind: "skillpack"\nskill_ref: "a/x"\n---\n\nbody')).toBe('body')
    expect(stripManagedFrontmatter('---\nscope: global\n---\nbody')).toBe('---\nscope: global\n---\nbody')
  })

  test('a correction hides an equal or lower page, never a higher one', () => {
    const page = (category: string, authority: string, supersedes: { category: string; name: string }[] = []) =>
      ({ ref: { category, name: 'x' }, status: 'active', authority, supersedes })
    const legacy = page('legacy', 'unverified')
    const fleet = page('fleet', 'verified')
    const fix = page('agent-b', 'unverified', [{ category: 'legacy', name: 'x' }, { category: 'fleet', name: 'x' }])
    expect(dropSuperseded([legacy, fleet, fix]).map((p) => p.ref.category)).toEqual(['fleet', 'agent-b'])
  })

  test('rows of one name collapse: fleet, then own, then newest', () => {
    const row = (category: string, updated_at: string) => ({ ref: { category, name: 'x' }, slug: `skillpacks/${category}/x`, status: 'active', authority: 'unverified', updated_at, supersedes: [], superseded_by: [], frontmatter: {} })
    expect(collapseByName([row('agent-b', '2'), row('agent-a', '1')], 'agent-a')).toEqual([{ page: row('agent-a', '1'), also: 1 }])
    expect(collapseByName([row('agent-b', '1'), row('agent-c', '3')], 'agent-a')[0].page.ref.category).toBe('agent-c')
    expect(collapseByName([row('agent-a', '9'), row('fleet', '1')], 'agent-a')[0].page.ref.category).toBe('fleet')
  })

  test('a summary is the first line under When to use, scrubbed and capped', () => {
    expect(skillSummaryLine(BODY, 160)).toBe('Review one Forgejo pull request at a frozen head.')
    expect(skillSummaryLine('# T\nFirst prose line.', 5)).toBe('First')
  })
})

describe('skill policy (configuration plane)', () => {
  test('every numeric default is inside its bounds and every key is in a brain tool namespace', () => {
    const namespace = /^a2a\.(?:skills|notes|recall|brain_get)\.[a-z_]+$/
    for (const field of Object.values(SKILL_POLICY_NUMBERS)) {
      expect(field.key).toMatch(namespace)
      expect(field.def).toBeGreaterThanOrEqual(field.min)
      expect(field.def).toBeLessThanOrEqual(field.max)
    }
    for (const key of Object.values(SKILL_POLICY_KEYS)) expect(key).toMatch(namespace)
    expect(DEFAULT_SKILL_POLICY.recallFormat).toBe('text')
    expect(DEFAULT_SKILL_POLICY.requiredSections).toEqual(['When to use', 'Steps', 'Script', 'Proof', 'Limits'])
    expect(DEFAULT_SKILL_POLICY.curators).toEqual([])
    expect(DEFAULT_SKILL_POLICY.ownerRules).toEqual([])
    expect(DEFAULT_SKILL_POLICY.similarMode).toBe('confirm')
    expect(DEFAULT_SKILL_POLICY.similarThreshold).toBe(0.78)
  })

  test('invalid values keep the default and are reported', () => {
    const { policy, rejected } = sanitizeSkillPolicy({
      similarThreshold: 2, similarMode: 'loud', curators: ['agent-1', 'Bad Id'], ownerRules: [{ prefix: 'x-', owner: 'fleet' }],
      maxBodyBytes: 10, writeEnvironment: '../prod', recallLimit: 4,
    })
    expect(policy).toMatchObject({ similarThreshold: 0.78, similarMode: 'confirm', curators: [], ownerRules: [], maxBodyBytes: 65_536, writeEnvironment: 'shared', recallLimit: 4 })
    expect(rejected.sort()).toEqual(['a2a.skills.curators', 'a2a.skills.max_body_bytes', 'a2a.skills.owner_rules', 'a2a.skills.similar_mode', 'a2a.skills.similar_threshold', 'a2a.skills.write_environment'])
  })

  test('the documented defaults and bounds are the code defaults and bounds', () => {
    const doc = readFileSync(new URL('../docs/skill-namespaces.md', import.meta.url), 'utf8')
    for (const field of Object.values(SKILL_POLICY_NUMBERS)) {
      expect(doc).toContain(`| \`${field.key}\` | \`${field.def}\` | ${field.min} to ${field.max} |`)
    }
  })

  test('an invalid plane value is logged once per revision', async () => {
    const lines: string[] = []
    const original = console.error
    console.error = (line: string) => { lines.push(String(line)) }
    try {
      const p = plane([{ key: 'a2a.skills.recall_limit', value: 999 }])
      await readSkillPolicy(p.resolver, 'agent-a')
      await readSkillPolicy(p.resolver, 'agent-b')
    } finally {
      console.error = original
    }
    expect(lines.filter((line) => line.includes('skill_policy_value_rejected key=a2a.skills.recall_limit'))).toHaveLength(1)
  })

  test('the reader: no plane = defaults, plane = values, plane down = unavailable', async () => {
    expect((await readSkillPolicy(null, 'agent-a')).source).toBe('defaults')
    const p = plane([{ key: 'a2a.skills.curators', value: ['agent-1'] }])
    expect(await readSkillPolicy(p.resolver, 'agent-a')).toMatchObject({ source: 'plane', revision: 3, policy: { curators: ['agent-1'] } })
    expect((await readSkillPolicy(p.resolver, 'Not An Id')).source).toBe('defaults')
    p.fail()
    expect(await readSkillPolicy(p.resolver, 'agent-a')).toMatchObject({ source: 'unavailable', policy: { curators: [] } })
  })
})

describe('a2a_skill_save: owner category, create-only, update, correction (13677)', () => {
  test('schema proof: the save tool has no owner or author input and refuses unknown fields', async () => {
    const { bt, save, brain } = setup()
    const tool = bt.listTools().find((t: any) => t.name === 'a2a_skill_save')
    expect(tool.inputSchema.additionalProperties).toBe(false)
    expect(tool.inputSchema.properties.owner).toBeUndefined()
    expect(tool.inputSchema.properties.author).toBeUndefined()
    expect(await save({ name: 'x', body: BODY, owner: 'fleet' }, A)).toMatchObject({ ok: false, error: 'bad_args', detail: 'unknown field: owner' })
    expect(brain.calls).toHaveLength(0)
  })

  test('a save with no authenticated caller fails closed before any brain call', async () => {
    const { save, brain } = setup()
    expect(await save({ name: 'x', body: BODY })).toMatchObject({ ok: false, error: 'unauthenticated', isError: true })
    expect(await save({ name: 'x', body: BODY }, { agentId: 'Agent A' })).toMatchObject({ ok: false, error: 'unauthenticated' })
    expect(await save({ name: 'x', body: BODY }, { agentId: '' })).toMatchObject({ ok: false, error: 'unauthenticated' })
    expect(brain.calls).toHaveLength(0)
  })

  test('case 1: A creates x in its own category, create-only, with durable managed frontmatter', async () => {
    const { save, brain } = setup()
    const r = await save({ name: 'x', body: BODY, tags: ['model:qwen', 'universal'] }, A)
    expect(r).toMatchObject({ ok: true, ref: 'agent-a/x', name: 'x', owner: 'agent-a', author: 'agent-a', slug: 'skillpacks/agent-a/x', created: true, authority: 'unverified', tags_removed: ['universal'] })
    expect(r.tags).toEqual(['model:qwen', 'author:agent-a', 'owner:agent-a', 'host:nodeb'])
    const write = brain.writes()[0]
    expect(write.headers['if-none-match']).toBe('*')
    const page = brain.get(SRC, 'skillpacks/agent-a/x')!
    expect(page.body).toStartWith('---\nkind: "skillpack"\nname: "x"\nskill_ref: "agent-a/x"\n')
    expect(page.body).toContain(`skill_key: "${skillKey('x')}"`)
    expect(page.body).toContain('brain_environment: "shared"')
    expect(page.body.endsWith(BODY)).toBe(true)
    expect(page.environment).toBe('shared')
  })

  test('case 2 and 3: the same name again is exists (other text) or unchanged (same text)', async () => {
    const { save, brain } = setup()
    const first = await save({ name: 'x', body: BODY }, A)
    const again = await save({ name: 'x', body: OTHER_BODY }, A)
    expect(again).toMatchObject({ ok: false, error: 'exists', candidates: [{ ref: 'agent-a/x', relation: 'own', body_etag: first.body_etag, summary: 'Review one Forgejo pull request at a frozen head.' }] })
    expect(again.next).toEqual([
      { action: 'use', call: 'a2a_skill_get', args: { name: 'agent-a/x' } },
      { action: 'update', call: 'a2a_skill_save', args: { name: 'x', expected_body_etag: first.body_etag, body: '<complete new text>' } },
    ])
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, unchanged: true, ref: 'agent-a/x', body_etag: first.body_etag })
    expect(brain.writes()).toHaveLength(1)
  })

  test('case 4: B saves the name of A\'s skill: exists in another category, with use and correct', async () => {
    const { save, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    const r = await save({ name: 'x', body: OTHER_BODY }, B)
    expect(r).toMatchObject({ ok: false, error: 'exists', candidates: [{ ref: 'agent-a/x', relation: 'other', match: 'exact' }] })
    expect(r.detail).toContain('A different procedure needs a different name.')
    expect(r.next).toEqual([
      { action: 'use', call: 'a2a_skill_get', args: { name: 'agent-a/x' } },
      { action: 'correct', call: 'a2a_skill_save', args: { name: 'x', corrects: 'agent-a/x', body: '<complete corrected text>' } },
    ])
    expect(brain.get(SRC, 'skillpacks/agent-b/x')).toBeUndefined()
  })

  test('a legacy flat skill and a fleet skill block a create of the same name; fleet is named first', async () => {
    const { save, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/code-review', body: BODY })
    expect(await save({ name: 'code-review', body: OTHER_BODY }, A)).toMatchObject({ error: 'exists', candidates: [{ ref: 'legacy/code-review', relation: 'legacy' }] })
    brain.seed({ source_id: SRC, slug: 'skillpacks/fleet/code-review', body: BODY, authority: 'verified' })
    const r = await save({ name: 'code-review', body: OTHER_BODY }, A)
    expect(r.candidates.map((c: any) => c.ref)).toEqual(['fleet/code-review', 'legacy/code-review'])
    expect(r.next[1].args.corrects).toBe('fleet/code-review')
  })

  test('the name check names the correction, not the legacy page that it hides', async () => {
    const { save, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/code-review', body: BODY })
    await save({ name: 'code-review', body: OTHER_BODY, corrects: 'legacy/code-review' }, B)
    const r = await save({ name: 'code-review', body: BODY + '\nmine' }, A)
    expect(r).toMatchObject({ ok: false, error: 'exists' })
    expect(r.candidates.map((c: any) => c.ref)).toEqual(['agent-b/code-review'])
    expect(r.next[1].args.corrects).toBe('agent-b/code-review')
  })

  test('probe: a name that slugifies to an existing skill is exists, and names the normalization', async () => {
    const { save, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/code-review', body: BODY })
    expect(await save({ name: 'Code_Review', body: OTHER_BODY }, A)).toMatchObject({ error: 'exists', candidates: [{ ref: 'legacy/code-review' }] })
    expect(await save({ name: 'skillpacks-deploy-image-20261110', body: OTHER_BODY }, A)).toMatchObject({ ok: true, ref: 'agent-a/deploy-image', name_normalized_from: 'skillpacks-deploy-image-20261110' })
  })

  test('case 5: B updates A\'s skill with A\'s etag: not_owner with the correct call', async () => {
    const { save } = setup()
    const first = await save({ name: 'x', body: BODY }, A)
    const viaBare = await save({ name: 'x', body: OTHER_BODY, expected_body_etag: first.body_etag }, B)
    expect(viaBare).toMatchObject({ ok: false, error: 'not_owner', candidates: [{ ref: 'agent-a/x' }], next: [{ action: 'correct', args: { corrects: 'agent-a/x' } }] })
    const viaRef = await save({ name: 'agent-a/x', body: OTHER_BODY, expected_body_etag: first.body_etag }, B)
    expect(viaRef).toMatchObject({ ok: false, error: 'not_owner', next: [{ action: 'correct', args: { name: 'x', corrects: 'agent-a/x' } }] })
    expect(await save({ name: 'legacy/x', body: OTHER_BODY }, B)).toMatchObject({ ok: false, error: 'not_owner' })
  })

  test('case 6: B corrects A\'s skill: a new page in B\'s category supersedes it; A\'s page is unchanged', async () => {
    const { save, call, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    const before = brain.get(SRC, 'skillpacks/agent-a/x')!.body_sha256
    const r = await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, B)
    expect(r).toMatchObject({ ok: true, ref: 'agent-b/x', corrects: 'agent-a/x', created: true })
    expect(r.tags[0]).toBe('correction')
    expect(brain.get(SRC, 'skillpacks/agent-b/x')!.supersedes).toEqual(['skills:skillpacks/agent-a/x'])
    expect(brain.get(SRC, 'skillpacks/agent-a/x')!.body_sha256).toBe(before)
    const recall = await call('a2a_recall', { format: 'json', query: 'deploy digest pinned image compose' }, C)
    expect(recall.skills.map((s: any) => s.ref)).toEqual(['agent-b/x'])
    expect(recall.skills[0].corrects).toBe('agent-a/x')
    expect(await save({ name: 'y', body: OTHER_BODY, corrects: 'agent-a/x' }, C)).toMatchObject({ error: 'bad_args' })
    expect(await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/nope' }, C)).toMatchObject({ error: 'bad_args' })
    expect(await save({ name: 'nope', body: OTHER_BODY, corrects: 'agent-a/nope' }, C)).toMatchObject({ error: 'not_found' })
  })

  test('the owner updates with the current etag; case 7: a stale etag is conflict with the current etag', async () => {
    const { save, brain } = setup()
    const first = await save({ name: 'x', body: BODY }, A)
    const second = await save({ name: 'x', body: OTHER_BODY, expected_body_etag: first.body_etag }, A)
    expect(second).toMatchObject({ ok: true, updated: true, ref: 'agent-a/x' })
    expect(brain.writes()[1].headers['if-match']).toBe(first.body_etag)
    const stale = await save({ name: 'x', body: BODY + '\nmore', expected_body_etag: first.body_etag }, A)
    expect(stale).toMatchObject({ ok: false, error: 'conflict', current: { body_etag: second.body_etag } })
    expect(stale.next[1]).toEqual({ action: 'update', call: 'a2a_skill_save', args: { name: 'x', expected_body_etag: second.body_etag, body: '<complete new text>' } })
    expect(await save({ name: 'x', body: BODY, expected_body_etag: 'not-an-etag' }, A)).toMatchObject({ error: 'bad_args' })
  })

  test('an update keeps the corrects target of a correction page', async () => {
    const { save, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    const fix = await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, B)
    expect(await save({ name: 'x', body: OTHER_BODY + '\nChanged.', expected_body_etag: fix.body_etag }, B)).toMatchObject({ ok: true, corrects: 'agent-a/x' })
    expect(brain.get(SRC, 'skillpacks/agent-b/x')!.body).toContain('corrects: "agent-a/x"')
  })

  test('probe: two saves race on one name: one wins, the other gets exists', async () => {
    const { save, brain } = setup()
    const [one, two] = await Promise.all([save({ name: 'race', body: BODY }, A), save({ name: 'race', body: OTHER_BODY }, A)])
    expect([one.ok, two.ok].sort()).toEqual([false, true])
    expect([one, two].find((r) => !r.ok)).toMatchObject({ error: 'exists', candidates: [{ ref: 'agent-a/race', relation: 'own' }] })
    expect(brain.writes()).toHaveLength(2)
    expect(brain.get(SRC, 'skillpacks/agent-a/race')!.body.endsWith(one.ok ? BODY : OTHER_BODY)).toBe(true)
  })

  test('probe: the brain fails once mid-save (commit, then timeout); the retry is unchanged', async () => {
    const { save, brain } = setup()
    brain.failNext((c) => c.path === '/api/pages' && c.method === 'POST', { kind: 'commit-then-network' })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: false, error: 'brain_unavailable', isError: true })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, unchanged: true })
  })

  test('a brain read failure is brain_unavailable and writes nothing', async () => {
    const { save, brain } = setup()
    brain.failNext((c) => c.path.endsWith('/metadata'), { kind: 'http', status: 500 })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: false, error: 'brain_unavailable' })
    brain.failNext((c) => c.path === '/api/sources', { kind: 'network' })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: false, error: 'brain_unavailable' })
    expect(brain.writes()).toHaveLength(0)
  })

  test('probe: an over-limit body is too_large before any brain call; the limit is configuration', async () => {
    const { save, brain, plane } = setup([{ key: skillSettings.bodyBytes, value: 1_024 }, { key: 'a2a.skills.similar_mode', value: 'off' }])
    expect(await save({ name: 'x', body: 'é'.repeat(513) }, A)).toMatchObject({ ok: false, error: 'too_large', detail: 'body is 1026 bytes; the limit is 1024' })
    expect(brain.calls).toHaveLength(0)
    plane.set([{ key: skillSettings.bodyBytes, value: 4_096 }, { key: 'a2a.skills.similar_mode', value: 'off' }])
    expect(await save({ name: 'x', body: 'é'.repeat(513) }, A)).toMatchObject({ ok: true })
  })

  test('a skill body over the live byte limit is refused before secret scanning', async () => {
    const { key, min: limit } = SKILL_POLICY_NUMBERS.maxBodyBytes
    const { save, brain } = setup([{ key, value: limit }])
    const scanner = spyOn(secretPatterns, 'matchedSecretClass')
    const fixture = 'sk-' + 'dummyFixtureOnly12345'
    const atLimit = fixture.padEnd(limit, '.')
    try {
      expect(await save({ name: 'example', body: `${atLimit}é` }, A)).toMatchObject({
        ok: false, error: 'too_large', detail: `body is ${limit + Buffer.byteLength('é')} bytes; the limit is ${limit}`,
      })
      expect(scanner).not.toHaveBeenCalled()
      expect(await save({ name: 'example', body: atLimit }, A)).toMatchObject({ ok: false, error: 'secret_detected' })
      expect(scanner).toHaveBeenCalledTimes(1)
      expect(brain.calls).toHaveLength(0)
    } finally {
      scanner.mockRestore()
    }
  })

  test('bad names, refs and fields are refused with stable codes and no brain call', async () => {
    const { save, brain } = setup()
    expect(await save({ name: '!!!', body: BODY }, A)).toMatchObject({ error: 'bad_name' })
    expect(await save({ name: 'a/b/c', body: BODY }, A)).toMatchObject({ error: 'bad_ref' })
    expect(await save({ name: '../etc', body: BODY }, A)).toMatchObject({ error: 'bad_ref' })
    expect(await save({ name: 'x', body: '   ' }, A)).toMatchObject({ error: 'bad_args', detail: 'body required' })
    expect(await save({ name: 'x', body: BODY, corrects: 'Fleet/x' }, A)).toMatchObject({ error: 'bad_ref' })
    expect(await save({ name: 'x', body: BODY, different_because: '' }, A)).toMatchObject({ error: 'bad_args' })
    expect(await save({ name: 'x', body: BODY, tags: 'one' }, A)).toMatchObject({ error: 'bad_args' })
    expect(await save({ name: 'x', body: BODY }, { agentId: 'fleet' })).toMatchObject({ error: 'owner_reserved' })
    expect(brain.calls).toHaveLength(0)
  })

  test('probe: a look-alike owner prefix gets no pool rule and no curator right', async () => {
    const { save } = setup([
      { key: 'a2a.skills.similar_mode', value: 'off' },
      { key: 'a2a.skills.owner_rules', value: [{ prefix: 'eval-pi-', owner: 'eval-pool' }] },
      { key: 'a2a.skills.curators', value: ['agent-1'] },
    ])
    expect(await save({ name: 'x', body: BODY }, { agentId: 'eval-pi-2' })).toMatchObject({ ok: true, ref: 'eval-pool/x', author: 'eval-pi-2' })
    expect(await save({ name: 'y', body: BODY }, { agentId: 'eval-pi' })).toMatchObject({ ok: true, ref: 'eval-pi/y' })
    expect(await save({ name: 'fleet/z', body: BODY }, { agentId: 'agent-10' })).toMatchObject({ ok: false, error: 'not_owner' })
    expect(await save({ name: 'fleet/z', body: BODY }, { agentId: 'agent-1' })).toMatchObject({ ok: true, ref: 'fleet/z' })
  })
})

describe('a restricted job identity cannot hide or replace another owner\'s skill (14415)', () => {
  // The core sets jobSkillPolicy from the a2a.agent.tool_profile row; a model never sets it.
  const JOB: SkillCaller = { agentId: 'oneshot-developer', jobSkillPolicy: { allowCorrect: false } }
  const OPEN: SkillCaller = { agentId: 'oneshot-developer' }

  test('the corrects path is refused with corrects_not_allowed and writes nothing', async () => {
    const { save, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    const writesBefore = brain.writes().length
    const r = await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, JOB)
    expect(r).toMatchObject({ ok: false, error: 'corrects_not_allowed', isError: true })
    expect(brain.writes()).toHaveLength(writesBefore)
    expect(brain.get(SRC, 'skillpacks/oneshot-developer/x')).toBeUndefined()
    // A normal caller still corrects: byte-identical to today.
    expect(await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, B))
      .toMatchObject({ ok: true, ref: 'agent-b/x', corrects: 'agent-a/x' })
  })

  test('the create and update-own paths are unchanged for the restricted identity', async () => {
    const { save, brain } = setup()
    const created = await save({ name: 'guide', body: BODY }, JOB)
    expect(created).toMatchObject({ ok: true, ref: 'oneshot-developer/guide', created: true })
    const updated = await save({ name: 'guide', body: OTHER_BODY, expected_body_etag: created.body_etag }, JOB)
    expect(updated).toMatchObject({ ok: true, updated: true, ref: 'oneshot-developer/guide' })
    expect(brain.get(SRC, 'skillpacks/oneshot-developer/guide')!.body.endsWith(OTHER_BODY)).toBe(true)
  })

  test('an update that would re-assert a cross-owner supersede is refused', async () => {
    const { save } = setup()
    await save({ name: 'x', body: BODY }, A)
    // The same id, before the guard, left a correction page that supersedes agent-a/x.
    const fix = await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, OPEN)
    expect(fix).toMatchObject({ ok: true, ref: 'oneshot-developer/x', corrects: 'agent-a/x' })
    const blocked = await save({ name: 'x', body: OTHER_BODY + '\nv2', expected_body_etag: fix.body_etag }, JOB)
    expect(blocked).toMatchObject({ ok: false, error: 'cross_owner_supersede_not_allowed', isError: true })
  })
})

describe('fleet category and curators (decision D4)', () => {
  test('only a curator writes fleet; the list is hot-reloaded from the plane', async () => {
    const { save, plane, brain } = setup()
    expect(await save({ name: 'fleet/code-review', body: BODY }, { agentId: 'operator-pi' })).toMatchObject({ ok: false, error: 'not_owner', next: [{ action: 'correct' }] })
    plane.set([{ key: 'a2a.skills.curators', value: ['agent-1', 'operator-pi', 'operator-pi-apo1'] }, { key: 'a2a.skills.similar_mode', value: 'off' }])
    brain.seed({ source_id: SRC, slug: 'skillpacks/code-review', body: OTHER_BODY })
    const r = await save({ name: 'fleet/code-review', body: BODY, tags: ['universal'] }, { agentId: 'operator-pi' })
    expect(r).toMatchObject({ ok: true, ref: 'fleet/code-review', owner: 'fleet', author: 'operator-pi', authority: 'unverified' })
    expect(brain.get(SRC, 'skillpacks/fleet/code-review')?.frontmatter.brain_authority).toBe('unverified')
    expect(r.tags).toContain('universal')
    plane.set([{ key: 'a2a.skills.curators', value: [] }])
    const fleetEtag = r.body_etag
    expect(await save({ name: 'fleet/code-review', body: BODY + '\n2', expected_body_etag: fleetEtag }, { agentId: 'operator-pi' })).toMatchObject({ error: 'not_owner' })
  })

  test('a fleet write with the plane down is config_unavailable, not a silent deny', async () => {
    const { save, plane } = setup()
    plane.fail()
    expect(await save({ name: 'fleet/x', body: BODY }, { agentId: 'agent-1' })).toMatchObject({ ok: false, error: 'config_unavailable' })
  })

  test('decision D3: any agent may correct a fleet skill; the correction does not hide the verified page', async () => {
    const { save, call, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/fleet/code-review', body: BODY, authority: 'verified' })
    expect(await save({ name: 'code-review', body: OTHER_BODY, corrects: 'fleet/code-review' }, B)).toMatchObject({ ok: true, ref: 'agent-b/code-review' })
    const recall = await call('a2a_recall', { format: 'json', query: 'review forgejo pull request frozen head' }, C)
    expect(recall.skills.map((s: any) => s.ref)).toContain('fleet/code-review')
    expect((await call('a2a_skill_get', { name: 'code-review' }, C)).ref).toBe('fleet/code-review')
  })
})

describe('similar check (decision D2)', () => {
  const near = BODY + '\n2. Post the review.'
  // The fake scores bag-of-words cosine over title + body, managed frontmatter included, as the
  // brain embeds title + body. Its scale is not the embedding scale, so these tests set the
  // threshold; the production start value 0.78 is the default (skill policy tests).
  const threshold = { key: skillSettings.threshold, value: 0.5 }
  test('confirm: a similar body stops the save one time; different_because passes and is stored', async () => {
    const { save, brain } = setup([{ key: 'a2a.skills.similar_mode', value: 'confirm' }, threshold])
    await save({ name: 'forgejo-review', body: BODY }, A)
    const r = await save({ name: 'pr-review', body: near }, B)
    expect(r).toMatchObject({ ok: false, error: 'similar_exists', candidates: [{ ref: 'agent-a/forgejo-review', match: 'similar' }] })
    expect(r.candidates[0].score).toBeGreaterThanOrEqual(0.5)
    expect(r.next[1]).toEqual({ action: 'save_new', call: 'a2a_skill_save', args: { name: 'pr-review', body: '<same body>', different_because: '<one sentence>' } })
    const passed = await save({ name: 'pr-review', body: near, different_because: 'Posts the review, the other only reads.' }, B)
    expect(passed).toMatchObject({ ok: true, similar_check: 'passed', different_because: 'Posts the review, the other only reads.' })
    expect(brain.get(SRC, 'skillpacks/agent-b/pr-review')!.body).toContain('different_because: "Posts the review, the other only reads."')
  })

  test('the threshold is configuration: a higher threshold lets the same body through', async () => {
    const { save } = setup([{ key: 'a2a.skills.similar_mode', value: 'confirm' }, { key: skillSettings.threshold, value: 0.999 }])
    await save({ name: 'forgejo-review', body: BODY }, A)
    expect(await save({ name: 'pr-review', body: near }, B)).toMatchObject({ ok: true, similar_check: 'clear' })
  })

  test('warn saves and lists; block does not pass with different_because; off skips the search', async () => {
    const warn = setup([{ key: 'a2a.skills.similar_mode', value: 'warn' }, threshold])
    await warn.save({ name: 'forgejo-review', body: BODY }, A)
    expect(await warn.save({ name: 'pr-review', body: near }, B)).toMatchObject({ ok: true, similar_check: 'warned', similar: [{ ref: 'agent-a/forgejo-review' }] })
    const block = setup([{ key: 'a2a.skills.similar_mode', value: 'block' }, threshold])
    await block.save({ name: 'forgejo-review', body: BODY }, A)
    const blocked = await block.save({ name: 'pr-review', body: near, different_because: 'x y z' }, B)
    expect(blocked).toMatchObject({ ok: false, error: 'similar_exists' })
    expect(blocked.next).toHaveLength(1)
    const off = setup([{ key: 'a2a.skills.similar_mode', value: 'off' }])
    await off.save({ name: 'forgejo-review', body: BODY }, A)
    expect(await off.save({ name: 'pr-review', body: near }, B)).toMatchObject({ ok: true, similar_check: 'off' })
  })

  test('a failed similar search never blocks a save and says so', async () => {
    const { save, brain } = setup([{ key: 'a2a.skills.similar_mode', value: 'confirm' }, threshold])
    brain.failNext((c) => c.path === '/api/search' && c.body?.mode === 'semantic', { kind: 'http', status: 503 })
    const r = await save({ name: 'x', body: BODY }, A)
    expect(r).toMatchObject({ ok: true, similar_check: 'skipped' })
    expect(r.similar_error).toContain('http_503')
  })

  test('a failed name search in other categories never blocks a save and says so', async () => {
    const { save, brain } = setup()
    brain.failNext((c) => c.path === '/api/search' && c.body?.mode === 'fts', { kind: 'network' })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, others_check: 'skipped' })
  })
})

describe('a2a_skill_get: resolution across categories (13678)', () => {
  test('every existing a2a_skill_get <flat name> keeps working', async () => {
    const { get, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/code-review', body: BODY, frontmatter: { name: 'code-review', tags: ['retro'] } })
    for (const caller of [A, undefined]) {
      expect(await get({ name: 'code-review' }, caller)).toMatchObject({ ok: true, ref: 'legacy/code-review', name: 'code-review', owner: 'legacy', body: BODY, tags: ['retro'], backend: 'brain-notepad' })
    }
    expect(await get({ name: 'Code Review' }, A)).toMatchObject({ ok: true, ref: 'legacy/code-review' })
    expect(await get({ name: 'legacy/code-review' }, A)).toMatchObject({ ok: true, ref: 'legacy/code-review' })
  })

  test('a bare name resolves fleet, then own, then legacy; the body has no managed block', async () => {
    const { get, save, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/x', body: 'legacy text' })
    await save({ name: 'x', body: BODY, corrects: 'legacy/x' }, A)
    expect(await get({ name: 'x' }, A)).toMatchObject({ ref: 'agent-a/x', body: BODY, author: 'agent-a', corrects: 'legacy/x' })
    expect((await get({ name: 'x' }, B)).ref).toBe('agent-a/x') // the correction hides legacy for everyone
    brain.seed({ source_id: SRC, slug: 'skillpacks/fleet/x', body: 'fleet text', authority: 'verified' })
    expect(await get({ name: 'x' }, A)).toMatchObject({ ref: 'fleet/x', body: 'fleet text', authority: 'verified' })
  })

  test('probe: an ambiguous name returns candidates, verified first, then newer', async () => {
    const { get, save, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    brain.seed({ source_id: SRC, slug: 'skillpacks/agent-b/x', body: '---\nskill_ref: "agent-b/x"\nskill_key: "' + skillKey('x') + '"\n---\n\nother' })
    brain.seed({ source_id: SRC, slug: 'skillpacks/agent-d/x', body: '---\nskill_ref: "agent-d/x"\nskill_key: "' + skillKey('x') + '"\n---\n\nverified', authority: 'verified' })
    const r = await get({ name: 'x' }, C)
    expect(r).toMatchObject({ ok: false, error: 'ambiguous_name' })
    expect(r.candidates.map((c: any) => c.ref)).toEqual(['agent-d/x', 'agent-b/x', 'agent-a/x'])
    expect(r.next[0]).toEqual({ action: 'use', call: 'a2a_skill_get', args: { name: 'agent-d/x' } })
    expect(await get({ name: 'agent-b/x' }, C)).toMatchObject({ ok: true, ref: 'agent-b/x', body: 'other' })
  })

  test('case 10: an archived page is never returned by a bare name; by ref it is not_found with status', async () => {
    const { get, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/old-skill', body: BODY, status: 'archived' })
    expect(await get({ name: 'old-skill' }, A)).toMatchObject({ ok: false, error: 'not_found' })
    expect(await get({ name: 'legacy/old-skill' }, A)).toMatchObject({ ok: false, error: 'not_found', status: 'archived' })
  })

  test('a superseded page by exact ref follows superseded_by one step', async () => {
    const { get, brain } = setup()
    brain.seed({ source_id: SRC, slug: 'skillpacks/fleet/new', body: 'new text', authority: 'verified' })
    brain.seed({ source_id: SRC, slug: 'skillpacks/old', body: 'old text', status: 'superseded', superseded_by: ['skills:skillpacks/fleet/new'] })
    expect(await get({ name: 'legacy/old' }, A)).toMatchObject({ ok: true, ref: 'fleet/new', redirected_from: 'legacy/old' })
  })

  test('not_found carries similar rows; a brain failure is brain_unavailable, never not_found', async () => {
    const { get, save, brain } = setup()
    await save({ name: 'forgejo-review', body: BODY }, A)
    const r = await get({ name: 'forgejo-pull-review' }, B)
    expect(r).toMatchObject({ ok: false, error: 'not_found', similar: [{ ref: 'agent-a/forgejo-review' }] })
    brain.failNext((c) => c.path.endsWith('/metadata'), { kind: 'network' })
    expect(await get({ name: 'x' }, A)).toMatchObject({ ok: false, error: 'brain_unavailable' })
    expect(await get({ name: 'x', owner: 'fleet' }, A)).toMatchObject({ ok: false, error: 'bad_args' })
    expect(await get({ name: 'Fleet/x' }, A)).toMatchObject({ ok: false, error: 'bad_ref' })
  })
})

describe('a2a_recall returns skills (13678)', () => {
  test('probe: zero, one and many skill categories', async () => {
    const { call, save, brain } = setup()
    brain.seed({ source_id: 'alloyium-dev', slug: 'notes/deploy', body: 'deploy note digest', environment: 'dev' })
    const zero = await call('a2a_recall', { format: 'json', query: 'digest' }, A)
    expect(zero).toMatchObject({ ok: true, hits: [{ slug: 'notes/deploy' }], skills: [] })
    await save({ name: 'deploy-image', body: OTHER_BODY }, A)
    const one = await call('a2a_recall', { format: 'json', query: 'deploy digest pinned image' }, A)
    expect(one.skills).toEqual([expect.objectContaining({ ref: 'agent-a/deploy-image', name: 'deploy-image', owner: 'agent-a', authority: 'unverified', summary: 'Deploy a digest-pinned image with compose.', corrects: null })])
    brain.seed({ source_id: SRC, slug: 'skillpacks/deploy-image', body: OTHER_BODY })
    brain.seed({ source_id: SRC, slug: 'skillpacks/fleet/deploy-image', body: OTHER_BODY, authority: 'verified' })
    await save({ name: 'image-deploy', body: OTHER_BODY + ' again' }, B)
    const many = await call('a2a_recall', { format: 'json', query: 'deploy digest pinned image' }, A)
    expect(many.skills[0]).toMatchObject({ ref: 'fleet/deploy-image', also: 2 })
    expect(many.hits.map((h: any) => h.slug)).toEqual(['notes/deploy'])
  })

  test('the skills and notes searches read every allowed environment (13680)', async () => {
    const { call, brain } = setup()
    await call('a2a_recall', { format: 'json', query: 'x' }, A)
    const searches = brain.calls.filter((c) => c.path === '/api/search').map((c) => c.body)
    expect(searches.find((b) => b.source_ids[0] === SRC)).toMatchObject({ environments: ['dev', 'shared'], statuses: ['active'] })
    expect(searches.find((b) => b.source_ids[0] === 'alloyium-dev')).toMatchObject({ environments: ['dev', 'shared'] })
    brain.calls.length = 0
    await call('a2a_recall', { format: 'json', query: 'x', source: SRC }, A)
    expect(brain.calls.filter((c) => c.path === '/api/search').map((c) => c.body.environments)).toEqual([['dev', 'shared']])
  })

  test('a failed skills search adds skills_error; it is never an empty list', async () => {
    const { call, brain } = setup()
    brain.failNext((c) => c.path === '/api/search' && c.body?.source_ids?.[0] === SRC, { kind: 'network' })
    const r = await call('a2a_recall', { format: 'json', query: 'x' }, A)
    expect(r.ok).toBe(true)
    expect(r.skills).toBeUndefined()
    expect(r.skills_error).toContain('brain_unavailable')
  })

  test('an explicit source keeps the old shape (no skills field)', async () => {
    const { call } = setup()
    expect((await call('a2a_recall', { format: 'json', query: 'x', source: 'alloyium-dev' }, A)).skills).toBeUndefined()
  })
})

describe('a2a_remember refuses the skill source (closes the bypass)', () => {
  test('use_skill_tool, and no brain call', async () => {
    const { call, brain } = setup()
    const r = await call('a2a_remember', { title: 'code-review', body: 'overwrite', source: SRC, slug: 'skillpacks/code-review' }, A)
    expect(r).toMatchObject({ ok: false, error: 'use_skill_tool', next: [{ call: 'a2a_skill_save' }] })
    expect(brain.calls).toHaveLength(0)
  })
})

describe('dispatch: the bus event (only fleet may be global)', () => {
  const result = (body: Record<string, unknown>, isError = false) => ({ content: [{ type: 'text' as const, text: JSON.stringify(body) }], isError })
  test('a fleet save is global-eligible; an own save is not; unchanged and errors send nothing', () => {
    const fleet = skillBroadcastInput(result({ ok: true, name: 'x', slug: 'skillpacks/fleet/x', source: SRC, owner: 'fleet', tags: ['universal'] }), { body: 'b', tags: ['ignored'] })
    expect(fleet).toMatchObject({ globalEligible: true, tags: ['universal'], body: 'b' })
    expect(skillBroadcastInput(result({ ok: true, name: 'x', slug: 'skillpacks/a/x', source: SRC, owner: 'agent-a', tags: [] }), { body: 'b', tags: ['universal'] })).toMatchObject({ globalEligible: false, tags: [] })
    expect(skillBroadcastInput(result({ ok: true, unchanged: true, name: 'x', slug: 's', source: SRC, owner: 'fleet' }), {})).toBeUndefined()
    expect(skillBroadcastInput(result({ ok: false, error: 'exists' }, true), {})).toBeUndefined()
  })

  test('dispatchBrainTool passes the caller and broadcasts after a real save', async () => {
    const { bt } = setup()
    const sent: any[] = []
    const channel = { broadcastSkillCreated: async (input: any) => { sent.push(input); return { ok: true } } }
    const r = await dispatchBrainTool(bt, channel, A, 'a2a_skill_save', { name: 'x', body: BODY, tags: ['universal'] }, 'test')
    expect(JSON.parse(r.content[0].text)).toMatchObject({ ok: true, ref: 'agent-a/x' })
    await Promise.resolve()
    expect(sent).toEqual([expect.objectContaining({ name: 'x', slug: 'skillpacks/agent-a/x', globalEligible: false })])
    expect(sent[0].tags).not.toContain('universal')
  })
})

describe('review 8842: correction targets, path allow-lists and silent results', () => {
  const NOT_ON_UPDATE = 'corrects is not used with expected_body_etag'

  test('F1: an update cannot point corrects at another name (reviewer example); the other skill stays reachable', async () => {
    const { save, get } = setup()
    const foo = await save({ name: 'foo', body: BODY }, A)
    await save({ name: 'bar', body: OTHER_BODY }, B)
    const r = await save({ name: 'foo', body: BODY + '\nv2', expected_body_etag: foo.body_etag, corrects: 'agent-b/bar' }, A)
    expect(r).toMatchObject({ ok: false, error: 'bad_args', detail: NOT_ON_UPDATE })
    expect(await get({ name: 'bar' }, C)).toMatchObject({ ok: true, ref: 'agent-b/bar' })
  })

  test('F1, R2-1: an update never sets or changes corrects (own, missing, archived, valid or stored target)', async () => {
    const { save, brain } = setup()
    const x = await save({ name: 'x', body: BODY }, A)
    brain.seed({ source_id: SRC, slug: 'skillpacks/x', body: 'legacy' })
    for (const corrects of ['agent-a/x', 'agent-c/x', 'legacy/x']) {
      expect(await save({ name: 'x', body: BODY + '\n2', expected_body_etag: x.body_etag, corrects }, A)).toMatchObject({ ok: false, error: 'bad_args', detail: NOT_ON_UPDATE })
    }
    expect(brain.get(SRC, 'skillpacks/agent-a/x')!.supersedes).toEqual([])
    const fix = await save({ name: 'x', body: OTHER_BODY, corrects: 'legacy/x' }, B)
    expect(await save({ name: 'x', body: OTHER_BODY + '\n2', expected_body_etag: fix.body_etag, corrects: 'legacy/x' }, B)).toMatchObject({ ok: false, error: 'bad_args', detail: NOT_ON_UPDATE })
    expect(brain.writes()).toHaveLength(2)
  })

  test('R2-1: the owner of a corrected page cannot close a two-step cycle; a third agent still gets the correction', async () => {
    const { save, get, call } = setup()
    const a = await save({ name: 'x', body: BODY }, A)
    await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, B)
    expect(await save({ name: 'x', body: BODY + '\nv2', expected_body_etag: a.body_etag, corrects: 'agent-b/x' }, A)).toMatchObject({ ok: false, error: 'bad_args', detail: NOT_ON_UPDATE })
    // The correct path cannot close it either: the caller's own page already exists (create-only).
    expect(await save({ name: 'x', body: BODY + '\nv2', corrects: 'agent-b/x' }, A)).toMatchObject({ ok: false, error: 'exists', candidates: [{ ref: 'agent-a/x', relation: 'own' }] })
    expect(await get({ name: 'x' }, C)).toMatchObject({ ok: true, ref: 'agent-b/x' })
    expect((await call('a2a_recall', { format: 'json', query: 'deploy digest pinned image compose' }, C)).skills.map((s: any) => s.ref)).toEqual(['agent-b/x'])
  })

  test('R2-1: a three-step cycle (a <- c <- d, then a -> d) is refused; a third agent still gets the page', async () => {
    const { save, get } = setup()
    const D: SkillCaller = { agentId: 'agent-d' }
    const a = await save({ name: 'x', body: BODY }, A)
    await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, C)
    await save({ name: 'x', body: OTHER_BODY + '\nthird', corrects: 'agent-c/x' }, D)
    expect(await save({ name: 'x', body: BODY + '\nv2', expected_body_etag: a.body_etag, corrects: 'agent-d/x' }, A)).toMatchObject({ ok: false, error: 'bad_args', detail: NOT_ON_UPDATE })
    expect(await save({ name: 'x', body: BODY + '\nv2', corrects: 'agent-d/x' }, A)).toMatchObject({ ok: false, error: 'exists' })
    expect(await get({ name: 'x' }, B)).toMatchObject({ ok: true, ref: 'agent-d/x' })
  })

  test('R2-2: an update refuses an environment that the core may not write', async () => {
    const { save, brain } = setup()
    const x = await save({ name: 'x', body: BODY }, A)
    brain.get(SRC, 'skillpacks/agent-a/x')!.environment = 'prod'
    expect(await save({ name: 'x', body: BODY + '\n2', expected_body_etag: x.body_etag }, A)).toMatchObject({ ok: false, error: 'environment_not_allowed', detail: 'prod' })
    expect(brain.writes()).toHaveLength(1)
  })

  test('invariant: no sequence of create, correct and update calls by 3 owners leaves a live name with no visible page', async () => {
    // Seeded (mulberry32), deterministic: 120 sequences of 10 calls over one name, with or without a legacy page.
    let seed = 0x5eed1
    const rand = (): number => {
      seed = (seed + 0x6d2b79f5) | 0
      let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296
    }
    const pick = <T>(xs: readonly T[]): T => xs[Math.floor(rand() * xs.length)]
    const owners = ['agent-a', 'agent-b', 'agent-c'] as const
    const reader: SkillCaller = { agentId: 'agent-r' }
    let checked = 0
    for (let run = 0; run < 120; run++) {
      const { save, get, brain } = setup()
      if (rand() < 0.5) brain.seed({ source_id: SRC, slug: 'skillpacks/x', body: 'legacy x' })
      const etags = new Map<string, string>()
      for (let step = 0; step < 10; step++) {
        const owner = pick(owners)
        const target = `${pick([...owners, 'legacy'])}/x`
        const body = `## When to use\n${owner} step ${step} run ${run}`
        const op = pick(['create', 'correct', 'update', 'update-corrects'] as const)
        const etag = etags.get(`${owner}/x`)
        const args = op === 'create' ? { name: 'x', body }
          : op === 'correct' ? { name: 'x', body, corrects: target }
          : etag ? { name: 'x', body, expected_body_etag: etag, ...(op === 'update-corrects' ? { corrects: target } : {}) } : undefined
        if (!args) continue
        const r = await save(args, { agentId: owner })
        if (r.ok && r.body_etag) etags.set(r.ref, r.body_etag)
        const live = [...brain.pages.values()].some((p) => p.source_id === SRC && p.status !== 'archived' && refOfSlug(p.slug)?.name === 'x')
        if (!live) continue
        const g = await get({ name: 'x' }, reader)
        checked++
        if (!(g.ok || g.error === 'ambiguous_name')) throw new Error(`run ${run} step ${step}: name x has live pages but get = ${g.error}`)
      }
    }
    expect(checked).toBeGreaterThan(500)
  })

  test('F1: a create-correction refuses its own page and an archived target', async () => {
    const { save, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    expect(await save({ name: 'x', body: OTHER_BODY, corrects: 'agent-a/x' }, A)).toMatchObject({ ok: false, error: 'bad_args' })
    brain.seed({ source_id: SRC, slug: 'skillpacks/old', body: 'old', status: 'archived' })
    expect(await save({ name: 'old', body: OTHER_BODY, corrects: 'legacy/old' }, A)).toMatchObject({ ok: false, error: 'not_found' })
    expect(brain.get(SRC, 'skillpacks/agent-a/old')).toBeUndefined()
  })

  test('sweep: each save path takes only its own fields', async () => {
    const { save, brain } = setup()
    expect(await save({ name: 'x', body: BODY, corrects: 'legacy/x', different_because: 'y' }, A)).toMatchObject({ error: 'bad_args', detail: 'different_because is not used with corrects' })
    expect(await save({ name: 'x', body: BODY, expected_body_etag: '"sha256:' + 'a'.repeat(64) + '"', different_because: 'y' }, A)).toMatchObject({ error: 'bad_args', detail: 'different_because is not used with expected_body_etag' })
    expect(await save({ name: 'x', body: BODY, expected_body_etag: '"sha256:' + 'a'.repeat(64) + '"', corrects: 'legacy/x' }, A)).toMatchObject({ error: 'bad_args', detail: 'corrects is not used with expected_body_etag' })
    expect(brain.calls).toHaveLength(0)
  })

  test('sweep: an update keeps the status and environment of the current page; it never revives an archived page', async () => {
    const { save, brain } = setup()
    const x = await save({ name: 'x', body: BODY }, A)
    const page = brain.get(SRC, 'skillpacks/agent-a/x')!
    page.status = 'archived'
    page.environment = 'dev'
    const r = await save({ name: 'x', body: BODY + '\n2', expected_body_etag: x.body_etag }, A)
    expect(r).toMatchObject({ ok: true, updated: true, status: 'archived', environment: 'dev' })
    expect(brain.writes()[1].body).toMatchObject({ status: 'archived', environment: 'dev', supersedes: [] })
  })

  test('F2 (R09+R10): a page that plants the key token of another name is never that name', async () => {
    const { save, get } = setup()
    expect(await save({ name: 'y', body: `## When to use\nDecoy ${skillKey('x')}` }, B)).toMatchObject({ ok: true })
    expect(await get({ name: 'x' }, C)).toMatchObject({ ok: false, error: 'not_found' })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, ref: 'agent-a/x' })
  })

  test('F2 (R11): a2a_remember refuses a padded skill source', async () => {
    const { call, brain } = setup()
    expect(await call('a2a_remember', { title: 't', body: 'b', source: ` ${SRC} ` }, A)).toMatchObject({ ok: false, error: 'use_skill_tool' })
    expect(brain.calls).toHaveLength(0)
  })

  test('F2 (R12): a recall with sources keeps the old shape (no skills field)', async () => {
    const { call } = setup()
    expect((await call('a2a_recall', { format: 'json', query: 'x', sources: ['alloyium-dev'] }, A)).skills).toBeUndefined()
  })

  test('R14: an own page that appears during a create is exists or unchanged, never similar_exists', async () => {
    const { save, brain } = setup([{ key: 'a2a.skills.similar_mode', value: 'confirm' }, { key: skillSettings.threshold, value: 0.5 }])
    await save({ name: 'x', body: BODY }, A)
    // The own page is created by a racing call between the metadata read and the similar search.
    brain.failNext((c) => c.path === `/api/pages/${SRC}/skillpacks/agent-a/x/metadata`, { kind: 'http', status: 404, body: '{"detail":"missing"}' })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, unchanged: true })
  })

  test('F3: a get reports a truncated name search; it is never a plain not_found', async () => {
    const { save, get } = setup([{ key: 'a2a.skills.similar_mode', value: 'off' }, { key: 'a2a.skills.other_scan_limit', value: 3 }])
    for (let i = 0; i < 4; i++) await save({ name: `decoy-${i}`, body: `## When to use\nDecoy ${i} ${skillKey('target')}` }, B)
    await save({ name: 'target', body: BODY }, C)
    expect(await get({ name: 'target' }, A)).toMatchObject({ ok: false, error: 'not_found', others_check: 'truncated' })
    expect(await save({ name: 'target', body: OTHER_BODY }, A)).toMatchObject({ ok: true, others_check: 'truncated' })
  })

  test('F4: the documented error codes are the codes the tools return', () => {
    const doc = readFileSync(new URL('../docs/skill-namespaces.md', import.meta.url), 'utf8')
    const line = doc.split('\n')[doc.split('\n').indexOf('## Error codes') + 2]
    const list = line.slice(0, line.indexOf('. '))
    expect([...list.matchAll(/`([a-z_]+)`/g)].map((m) => m[1]).sort()).toEqual([...SKILL_ERROR_CODES].sort())
    const source = ['src/knowledge/skill_tools.ts', 'src/knowledge/skill_namespace.ts'].map((f) => readFileSync(new URL(`../${f}`, import.meta.url), 'utf8')).join('\n')
    const used = new Set([...source.matchAll(/(?:fail|bad)\('([a-z_]+)'/g), ...source.matchAll(/error: '([a-z_]+)'/g)].map((m) => m[1]))
    expect(used.size).toBeGreaterThan(10)
    for (const code of used) expect(SKILL_ERROR_CODES as readonly string[]).toContain(code)
    expect(doc).toContain('A ref that does not parse is `bad_ref`')
  })
})
