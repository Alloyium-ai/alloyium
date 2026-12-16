// Save receipts and the archived re-save defect.
// Every case drives BrainTools.callTool against the in-memory brain fake.
import { describe, expect, test } from 'bun:test'
import type { SkillCaller } from '../src/knowledge/brain_tools.ts'
import { SRC, setup } from './_brain_setup.ts'

const A: SkillCaller = { agentId: 'agent-a' }
const B: SkillCaller = { agentId: 'agent-b' }
const C: SkillCaller = { agentId: 'agent-c' }
const OTHER = '## When to use\nDeploy a digest-pinned image with compose.\n\n## Steps\n1. Pull the digest.'
const BODY = '## When to use\nReview one Forgejo pull request at a frozen head.\n\n## Steps\n1. Read the diff.'
const TOMBSTONE = 'Archived by a2a-eval run ev1.'
const SLUG = 'skillpacks/agent-a/x'

describe('defect: a re-saved skill kept the archived status of an old page of the same name', () => {
  test('a create over an own archived page with other text is active and visible', async () => {
    const { save, get, call, brain } = setup()
    brain.seed({ source_id: SRC, slug: SLUG, body: TOMBSTONE, status: 'archived' })
    const r = await save({ name: 'x', body: BODY }, A)
    expect(r).toMatchObject({ ok: true, ref: 'agent-a/x', created: true, status: 'active' })
    expect(brain.get(SRC, SLUG)!.status).toBe('active')
    expect(await get({ name: 'x' }, B)).toMatchObject({ ok: true, ref: 'agent-a/x', status: 'active' })
    const recall = await call('a2a_recall', { query: 'review forgejo pull request frozen head', format: 'json' }, B)
    expect(recall.skills.map((s: any) => s.ref)).toEqual(['agent-a/x'])
  })

  test('the same text as the archived page is not unchanged: the page becomes active', async () => {
    const { save, get, brain } = setup()
    await save({ name: 'x', body: BODY }, A)
    brain.get(SRC, SLUG)!.status = 'archived'
    const r = await save({ name: 'x', body: BODY }, A)
    expect(r).toMatchObject({ ok: true, created: true, status: 'active' })
    expect(r.unchanged).toBeUndefined()
    expect(await get({ name: 'x' }, B)).toMatchObject({ ok: true, ref: 'agent-a/x' })
  })

  test('the write over the archived page is conditional on its etag and resets all 8 stored authority fields', async () => {
    const { save, get, call, brain } = setup()
    const old = brain.seed({
      source_id: SRC, slug: SLUG, body: TOMBSTONE, status: 'archived', environment: 'dev', authority: 'verified',
      supersedes: ['skills:skillpacks/agent-b/x'], superseded_by: ['skills:skillpacks/fleet/x'],
      valid_from: '2020-01-01T00:00:00Z', valid_until: '2020-06-01T00:00:00Z', fresh_until: '2020-06-01T00:00:00Z',
    })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, replaced_archived: true })
    const write = brain.writes().at(-1)!
    expect(write.headers['if-match']).toBe(old.body_etag)
    expect(write.headers['if-none-match']).toBeUndefined()
    // The brain keeps every authority field that a write omits (api.py _page_store_payload); null clears it.
    expect(write.body).toMatchObject({
      environment: 'shared', status: 'active', authority: 'unverified', supersedes: [],
      superseded_by: null, valid_from: null, valid_until: null, fresh_until: null,
    })
    const page = brain.get(SRC, SLUG)!
    expect([page.environment, page.status, page.authority, page.supersedes, page.superseded_by, page.valid_from, page.valid_until, page.fresh_until])
      .toEqual(['shared', 'active', 'unverified', [], [], null, null, null])
    expect(await get({ name: 'x' }, B)).toMatchObject({ ok: true, ref: 'agent-a/x' })
    const recall = await call('a2a_recall', { query: 'review forgejo pull request frozen head', format: 'json' }, B)
    expect(recall.skills.map((s: any) => s.ref)).toEqual(['agent-a/x'])
  })

  test('a correction save over the own archived page of the name replaces it; a retry is unchanged, never conflict', async () => {
    const { save, get, brain } = setup()
    brain.seed({ source_id: SRC, slug: SLUG, body: TOMBSTONE, status: 'archived', superseded_by: ['skills:skillpacks/fleet/x'] })
    expect(await save({ name: 'x', body: OTHER }, B)).toMatchObject({ ok: true, ref: 'agent-b/x' })
    const r = await save({ name: 'x', body: BODY, corrects: 'agent-b/x' }, A)
    expect(r).toMatchObject({ ok: true, created: true, replaced_archived: true, corrects: 'agent-b/x', status: 'active' })
    expect(brain.get(SRC, SLUG)!).toMatchObject({ status: 'active', supersedes: ['skills:skillpacks/agent-b/x'], superseded_by: [] })
    expect(await save({ name: 'x', body: BODY, corrects: 'agent-b/x' }, A)).toMatchObject({ ok: true, unchanged: true })
    expect(await get({ name: 'x' }, C)).toMatchObject({ ok: true, ref: 'agent-a/x' })
  })

  test('the archived page changes between the read and the write: conflict, nothing overwritten', async () => {
    const { save, brain } = setup()
    const old = brain.seed({ source_id: SRC, slug: SLUG, body: TOMBSTONE, status: 'archived' })
    const current = { ...old, body_sha256: 'c'.repeat(64), body_etag: `"sha256:${'c'.repeat(64)}"` }
    brain.failNext((c) => c.method === 'POST' && c.path === '/api/pages', { kind: 'http', status: 412, body: JSON.stringify({ error: 'precondition_failed', detail: 'current body_sha256 does not match If-Match', ...current }) })
    const r = await save({ name: 'x', body: BODY }, A)
    expect(r).toMatchObject({ ok: false, error: 'conflict', isError: true })
    expect(brain.get(SRC, SLUG)!.body).toBe(TOMBSTONE)
  })

  test('an archived page with no etag in its metadata is never overwritten blind', async () => {
    const { save, brain } = setup()
    brain.seed({ source_id: SRC, slug: SLUG, body: TOMBSTONE, status: 'archived' })
    brain.failNext((c) => c.path === `/api/pages/${SRC}/${SLUG}/metadata`, { kind: 'http', status: 200, body: JSON.stringify({ slug: SLUG, status: 'archived' }) })
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: false, error: 'brain_unavailable' })
    expect(brain.writes()).toHaveLength(0)
  })
})

describe('save receipt: body_bytes, sections, missing_sections', () => {
  const FIVE = '## When to use\nA.\n\n## Steps\n1. a\n\n## Script\n```bash\n# not a heading\necho a\n```\n\n## Proof (command, key result, UTC time)\nok\n\n## Limits\nnone'

  test('a create reports the headings found and the required ones missing', async () => {
    const { save } = setup()
    const r = await save({ name: 'x', body: BODY }, A)
    expect(r).toMatchObject({ ok: true, created: true, body_bytes: Buffer.byteLength(BODY), sections: ['When to use', 'Steps'], missing_sections: ['Script', 'Proof', 'Limits'] })
  })

  test('all five headings: missing_sections is empty; a fenced line is never a heading', async () => {
    const { save } = setup()
    expect(await save({ name: 'x', body: FIVE }, A)).toMatchObject({ ok: true, sections: ['When to use', 'Steps', 'Script', 'Proof (command, key result, UTC time)', 'Limits'], missing_sections: [] })
  })

  test('unchanged, update and correction results carry the receipt too', async () => {
    const { save } = setup()
    const first = await save({ name: 'x', body: BODY }, A)
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, unchanged: true, missing_sections: ['Script', 'Proof', 'Limits'] })
    expect(await save({ name: 'x', body: FIVE, expected_body_etag: first.body_etag }, A)).toMatchObject({ ok: true, updated: true, missing_sections: [] })
    expect(await save({ name: 'x', body: '### Steps\nlevel three', corrects: 'agent-a/x' }, B)).toMatchObject({ ok: true, sections: [], missing_sections: ['When to use', 'Steps', 'Script', 'Proof', 'Limits'] })
  })

  test('the required sections are live configuration; a bad list keeps the default', async () => {
    const { save, plane } = setup([{ key: 'a2a.skills.similar_mode', value: 'off' }, { key: 'a2a.skills.required_sections', value: ['When to use'] }])
    expect(await save({ name: 'x', body: BODY }, A)).toMatchObject({ ok: true, missing_sections: [] })
    const bads: unknown[] = [['## Steps'], [''], ['Steps\n'], [' Steps'], 'Steps', [1], Array.from({ length: 17 }, (_, i) => `s${i}`)]
    for (const [i, bad] of bads.entries()) {
      plane.set([{ key: 'a2a.skills.similar_mode', value: 'off' }, { key: 'a2a.skills.required_sections', value: bad }])
      expect(await save({ name: `y-${i}`, body: BODY }, A)).toMatchObject({ ok: true, missing_sections: ['Script', 'Proof', 'Limits'] })
    }
  })

  test('a body with 2,000 headings: the receipt lists at most a2a.brain_get.max_sections names, with a count', async () => {
    const { save, call } = setup()
    const many = Array.from({ length: 2000 }, (_, i) => `## Run ${i}`).join('\n')
    const r = await save({ name: 'x', body: many }, A)
    expect(r).toMatchObject({ ok: true, sections_more: 1970, missing_sections: ['When to use', 'Steps', 'Script', 'Proof', 'Limits'] })
    expect(r.sections).toHaveLength(30)
    expect(await call('a2a_remember', { title: 'Many', body: many }, A)).toMatchObject({ ok: true, sections_more: 1970 })
  })

  test('a2a_remember carries the receipt; notes have no required sections', async () => {
    const { call } = setup()
    const r = await call('a2a_remember', { title: 'Note', body: '# Note\nä\n\n## Facts\nx' }, A)
    expect(r).toMatchObject({ ok: true, body_bytes: 21, sections: ['Note', 'Facts'], missing_sections: [] })
  })
})
