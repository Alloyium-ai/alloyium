// Skill namespace cases against a real brain (tickets 13677, 13678; design section 12).
// Opt-in: BRAIN_LIVE_TEST=1 BRAIN_URL=<throwaway brain> bun test tests/skill_namespace_live.test.ts
// Every page goes to fresh isolated test-* sources, so a run never touches the `skills` source.
import { describe, expect, test } from 'bun:test'
import { BrainTools, type SkillCaller } from '../src/knowledge/brain_tools.ts'
import { emptyRuntimeConfigSnapshot } from '../src/runtime/runtime_config_plane.ts'

const LIVE = process.env.BRAIN_LIVE_TEST === '1'
const BRAIN_URL = process.env.BRAIN_URL ?? 'http://127.0.0.1:8787'
const nonce = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`
const NOTES = `test-notes-${nonce}`
const SKILLS = `test-skills-${nonce}`
if (LIVE && ![NOTES, SKILLS].every((s) => /^test-/.test(s))) throw new Error('live skill tests require isolated test-* sources')

const A: SkillCaller = { agentId: 'live-agent-a' }
const B: SkillCaller = { agentId: 'live-agent-b' }
const CURATOR: SkillCaller = { agentId: 'live-curator' }
const marker = `mk${nonce}`
const BODY = `## When to use\nReview one pull request, marker ${marker}.\n\n## Steps\n1. Read the diff.`
const OTHER = `## When to use\nDeploy one image, marker ${marker}.\n\n## Steps\n1. Pull the digest.`

const provenance = { actor_id: 'test', reason: 'test', recorded_at: '2026-11-10T00:00:00.000Z' }
function tools(config: { key: string; value: unknown }[]): BrainTools {
  const snapshot = {
    ...emptyRuntimeConfigSnapshot('dev-test', provenance, { freshness: { authorization_stale_after_ms: 60_000, configuration_stale_after_ms: 60_000 }, project_registry_mode: 'legacy' }),
    revision: 1,
    config: config.map((entry, i) => ({ entry_id: `c${i}`, provenance, ...entry })),
  }
  return new BrainTools({
    brainUrl: BRAIN_URL, timeoutMs: 15_000, source: NOTES, skillSource: SKILLS, environment: 'test',
    environments: ['test', 'shared'], readSources: [NOTES, SKILLS], writeSources: [NOTES, SKILLS],
    runtimeConfigResolver: { readConfiguration: async () => ({ ok: true, snapshot, telemetry: {} as never }) },
  })
}

// The name and owner cases run with the similar check off; it has its own case below.
const bt = tools([{ key: 'a2a.skills.curators', value: [CURATOR.agentId] }, { key: 'a2a.skills.similar_mode', value: 'off' }])

async function call(name: string, args: Record<string, any>, caller?: SkillCaller, on: BrainTools = bt): Promise<any> {
  const r = await on.callTool(name, args, caller)
  return JSON.parse(r.content[0].text)
}

const save = (args: Record<string, any>, caller?: SkillCaller) => call('a2a_skill_save', args, caller)
const get = (args: Record<string, any>, caller?: SkillCaller) => call('a2a_skill_get', args, caller)

async function rawPage(slug: string, body: string, status: string): Promise<void> {
  const r = await fetch(`${BRAIN_URL}/api/pages`, { method: 'POST', headers: { ...(process.env.BRAIN_API_TOKEN ? {authorization: 'Bearer ' + process.env.BRAIN_API_TOKEN} : {}), 'content-type': 'application/json', 'if-none-match': '*' }, body: JSON.stringify({ slug, body, source_id: SKILLS, title: slug.split('/').pop(), type: 'skillpack', status }) })
  if (!r.ok) throw new Error(`seed ${slug}: ${r.status}`)
}

;(LIVE ? describe : describe.skip)('skill namespaces against a real brain', () => {
  let etagA = ''
  let etagA2 = ''

  test('case 1: A creates x = ok, ref live-agent-a/x', async () => {
    const r = await save({ name: 'x', body: BODY }, A)
    expect(r).toMatchObject({ ok: true, ref: 'live-agent-a/x', slug: 'skillpacks/live-agent-a/x', created: true })
    etagA = r.body_etag
  })

  test('case 2: A saves x with another body = exists (own)', async () => {
    expect(await save({ name: 'x', body: OTHER }, A)).toMatchObject({ ok: false, error: 'exists', candidates: [{ ref: 'live-agent-a/x', relation: 'own' }] })
  })

  test('case 3: A saves x with the same body = unchanged', async () => {
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, unchanged: true, body_etag: etagA })
  })

  test('case 4: B saves x = exists (other)', async () => {
    expect(await save({ name: 'x', body: OTHER }, B)).toMatchObject({ ok: false, error: 'exists', candidates: [{ ref: 'live-agent-a/x', relation: 'other' }] })
  })

  test('case 5: B updates live-agent-a/x with A\'s etag = not_owner', async () => {
    expect(await save({ name: 'x', body: OTHER, expected_body_etag: etagA }, B)).toMatchObject({ ok: false, error: 'not_owner', next: [{ action: 'correct', args: { corrects: 'live-agent-a/x' } }] })
  })

  test('case 6: B corrects live-agent-a/x = ok, supersedes set; recall hides the old page', async () => {
    const r = await save({ name: 'x', body: OTHER, corrects: 'live-agent-a/x' }, B)
    expect(r).toMatchObject({ ok: true, ref: 'live-agent-b/x', corrects: 'live-agent-a/x' })
    const md = await call('a2a_brain_get', { source: SKILLS, slug: 'skillpacks/live-agent-b/x' })
    expect(md.markdown).toContain(`supersedes: ["${SKILLS}:skillpacks/live-agent-a/x"]`)
    const recall = await call('a2a_recall', { query: marker, mode: 'fts', format: 'json' }, A)
    expect(recall.skills.map((s: any) => s.ref)).toEqual(['live-agent-b/x'])
  })

  test('case 7: A updates with a stale etag = conflict', async () => {
    const ok = await save({ name: 'x', body: BODY + '\nChanged.', expected_body_etag: etagA }, A)
    expect(ok).toMatchObject({ ok: true, updated: true })
    etagA2 = ok.body_etag
    expect(await save({ name: 'x', body: BODY, expected_body_etag: etagA }, A)).toMatchObject({ ok: false, error: 'conflict', current: { body_etag: etagA2 } })
  })

  test('case 8: a2a_remember on the skill source = use_skill_tool', async () => {
    expect(await call('a2a_remember', { title: 'x', body: 'y', source: SKILLS }, A)).toMatchObject({ ok: false, error: 'use_skill_tool' })
  })

  test('case 9: recall with no scope returns skills with ref', async () => {
    const r = await call('a2a_recall', { query: marker, mode: 'fts', format: 'json' }, B)
    expect(r.ok).toBe(true)
    expect(Array.isArray(r.hits)).toBe(true)
    expect(r.skills[0]).toMatchObject({ ref: 'live-agent-b/x', owner: 'live-agent-b', corrects: 'live-agent-a/x' })
  })

  test('case 10: get of an archived page by bare name = not_found', async () => {
    await rawPage('skillpacks/old-archived', 'old', 'archived')
    expect(await get({ name: 'old-archived' }, A)).toMatchObject({ ok: false, error: 'not_found' })
    expect(await get({ name: 'legacy/old-archived' }, A)).toMatchObject({ ok: false, error: 'not_found', status: 'archived' })
  })

  test('legacy flat get keeps working; fleet wins; only a curator writes fleet', async () => {
    await rawPage('skillpacks/flat-one', 'flat body', 'active')
    expect(await get({ name: 'flat-one' }, A)).toMatchObject({ ok: true, ref: 'legacy/flat-one', body: 'flat body' })
    expect(await save({ name: 'fleet/flat-one', body: BODY }, A)).toMatchObject({ ok: false, error: 'not_owner' })
    expect(await save({ name: 'fleet/flat-one', body: BODY }, CURATOR)).toMatchObject({ ok: true, ref: 'fleet/flat-one', authority: 'unverified' })
    expect(await get({ name: 'flat-one' }, A)).toMatchObject({ ok: true, ref: 'fleet/flat-one' })
  })

  test('race, one identity: 8 parallel creates of one name = 1 ok, 7 exists', async () => {
    const results = await Promise.all(Array.from({ length: 8 }, (_, i) => save({ name: 'race-one', body: `${BODY}\nracer ${i}` }, A)))
    expect(results.filter((r) => r.ok).length).toBe(1)
    expect(results.filter((r) => r.error === 'exists').length).toBe(7)
  })

  test('race, two identities: parallel creates of one new name never overwrite each other', async () => {
    const [a, b] = await Promise.all([save({ name: 'race-two', body: BODY }, A), save({ name: 'race-two', body: OTHER }, B)])
    // Only the own category is atomic; the check of other categories is a read before the write.
    // Both may win in the race window (each in its own category), or the later one gets exists.
    for (const r of [a, b]) expect(r.ok === true || r.error === 'exists').toBe(true)
    console.log(`two-identity race: A=${a.ok ? a.ref : a.error} B=${b.ok ? b.ref : b.error}`)
    if (a.ok) expect((await get({ name: 'live-agent-a/race-two' }, B)).body).toBe(BODY)
    if (b.ok) expect((await get({ name: 'live-agent-b/race-two' }, A)).body).toBe(OTHER)
    expect(await save({ name: 'race-two', body: BODY + '\nthird' }, CURATOR)).toMatchObject({ ok: false, error: 'exists' })
  })
})

;(LIVE ? describe : describe.skip)('similar check against a real brain (default mode confirm, threshold 0.78)', () => {
  const similar = tools([])
  const steps = Array.from({ length: 60 }, (_, i) => `${i + 1}. Step ${i + 1} of the ${marker} rollout: check host ${i} and record the digest.`).join('\n')
  const LONG = `## When to use\nRoll out one release, marker ${marker}.\n\n## Steps\n${steps}`
  test('a near copy under another name is similar_exists; different_because passes', async () => {
    expect(await call('a2a_skill_save', { name: 'rollout-release', body: LONG }, A, similar)).toMatchObject({ ok: true })
    const r = await call('a2a_skill_save', { name: 'release-rollout', body: `${LONG}\n61. Done.` }, B, similar)
    console.log(`similar score: ${JSON.stringify(r.candidates?.map((c: any) => c.score))}`)
    expect(r).toMatchObject({ ok: false, error: 'similar_exists', candidates: [{ ref: 'live-agent-a/rollout-release', match: 'similar' }] })
    expect(await call('a2a_skill_save', { name: 'release-rollout', body: `${LONG}\n61. Done.`, different_because: 'It also closes the rollout.' }, B, similar))
      .toMatchObject({ ok: true, similar_check: 'passed' })
  })
})
