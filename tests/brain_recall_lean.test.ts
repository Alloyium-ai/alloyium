// a2a_recall: environment scope, `format: "json"` compatibility, lean text, cutoff.
import { describe, expect, test } from 'bun:test'
import { BrainTools, recallFormatArg, recallLimitArg, type SkillCaller } from '../src/knowledge/brain_tools.ts'
import { collapseSimilar, snippetSummary, type RecallItem } from '../src/knowledge/recall_text.ts'
import { DEFAULT_SKILL_POLICY, readSkillPolicy } from '../src/knowledge/skill_policy.ts'
import { NOTES, plane, setup, type PlaneEntries } from './_brain_setup.ts'
import expected from './fixtures/recall_json_expected.json'
import { RECALL_JSON_CASES, runRecallJsonCase } from './fixtures/recall_json_cases.ts'

const A: SkillCaller = { agentId: 'agent-a' }
const SKILLS = 'skills'

const searches = (brain: { calls: { path: string; body?: any }[] }) => brain.calls.filter((c) => c.path === '/api/search').map((c) => c.body)

type Rows = { notes?: Record<string, unknown>[]; skills?: Record<string, unknown>[]; skillsStatus?: number; pages?: Record<string, string> }

/** BrainTools over a scripted brain: fixed search rows by source, fixed /md pages. */
function scripted(rows: Rows, config: PlaneEntries = []) {
  const calls: { path: string; body?: any }[] = []
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(String(input))
    const body = init?.body ? JSON.parse(String(init.body)) : undefined
    calls.push({ path: decodeURIComponent(url.pathname), body })
    if (url.pathname === '/api/search') {
      if (body.source_ids[0] !== SKILLS) return new Response(JSON.stringify(rows.notes ?? []), { status: 200 })
      return rows.skillsStatus ? new Response('{"detail":"down"}', { status: rows.skillsStatus }) : new Response(JSON.stringify(rows.skills ?? []), { status: 200 })
    }
    const page = rows.pages?.[decodeURIComponent(url.pathname).replace(/^\/md\/skills\//, '')]
    return page === undefined ? new Response('{"detail":"missing"}', { status: 404 }) : new Response(page, { status: 200 })
  }) as typeof fetch
  const p = plane(config)
  const bt = new BrainTools({
    brainUrl: 'http://brain.test', source: NOTES, skillSource: SKILLS, environment: 'dev', environments: ['dev', 'shared'],
    readSources: [NOTES, 'other-notes', SKILLS], writeSources: [NOTES], fetchImpl, runtimeConfigResolver: p.resolver,
  })
  const recall = async (args: Record<string, unknown>) => {
    const r = await bt.callTool('a2a_recall', args, A)
    return { text: r.content[0].text, isError: r.isError === true }
  }
  return { bt, calls, recall, plane: p }
}

const note = (slug: string, title: string, score: number, extra: Record<string, unknown> = {}) => ({
  source_id: NOTES, slug, title, type: 'note', score, snippet: `# ${title}\nAbout ${title}.`, updated_at: '2026-11-02T10:00:00Z',
  authority: 'unverified', status: 'active', environment: 'dev', body_bytes: 800, ...extra,
})
const skill = (slug: string, score: number, extra: Record<string, unknown> = {}) => ({
  source_id: SKILLS, slug, title: slug.split('/').pop(), type: 'skillpack', score, snippet: 'x', updated_at: '2026-09-23T00:00:00Z',
  authority: 'unverified', status: 'active', environment: 'shared', body_bytes: 1200, supersedes: [], ...extra,
})

const MAIN: Rows = {
  notes: [
    note('a2a/ops/merge-gate-20261101', 'Forgejo merge gate', 0.71, { authority: 'verified', updated_at: '2026-11-01T00:00:00Z', body_bytes: 3200, snippet: '---\ntitle: "Forgejo merge gate"\n---\n\n# Forgejo merge gate\nCheck the merge commit parents.' }),
    note('a2a/ops/merge-gate-20261102', 'Forgejo merge gate 2', 0.66),
    note('notes/runner-disk', 'Runner disk', 0.65, { snippet: '---\ntitle: "Runner disk"\ntype: "note"\nbrain_environment: "dev"' }),
    note('notes/other-b', 'Other B', 0.62),
    note('notes/other-a', 'Other A', 0.61),
    note('notes/weak', 'Weak', 0.55),
  ],
  skills: [
    skill('skillpacks/fleet/forgejo-merge', 0.71, { authority: 'verified' }),
    skill('skillpacks/agent-b/other-skill', 0.5),
  ],
  pages: { 'skillpacks/fleet/forgejo-merge': '## When to use\nMerge a pull request with the Forgejo API.\n\n## Steps\n1. x' },
}

describe('defect: a default recall read only the default environment', () => {
  test('a default recall reads every allowed environment; a shared note is found', async () => {
    const { call, brain } = setup()
    brain.seed({ source_id: NOTES, slug: 'notes/shared-fact', type: 'note', title: 'Forgejo default branch', body: 'forgejo default branch fact', environment: 'shared' })
    const r = await call('a2a_recall', { query: 'forgejo default branch', format: 'json' }, A)
    expect(r.hits.map((h: any) => h.slug)).toEqual(['notes/shared-fact'])
    expect(r.scope).toEqual({ sources: [NOTES], environments: ['dev', 'shared'] })
    expect(searches(brain).find((b) => b.source_ids[0] === NOTES).environments).toEqual(['dev', 'shared'])
  })

  test('an explicit environment still narrows the read', async () => {
    const { call, brain } = setup()
    brain.seed({ source_id: NOTES, slug: 'notes/shared-fact', type: 'note', body: 'forgejo default branch fact', environment: 'shared' })
    const r = await call('a2a_recall', { query: 'forgejo default branch', environment: 'dev', format: 'json' }, A)
    expect(r.hits).toEqual([])
  })

  test('an explicit environment outside BRAIN_ENVIRONMENTS is refused before any brain call', async () => {
    const { recall, calls } = scripted({})
    const refused = { text: '{"ok":false,"error":"environment_not_allowed: prod"}', isError: true }
    expect(await recall({ query: 'q', environment: 'prod' })).toEqual(refused)
    expect(await recall({ query: 'q', environments: ['dev', 'prod'] })).toEqual(refused)
    expect(calls).toHaveLength(0)
  })

  test('with "*" allowed, a default recall and the skills search send no environment filter', async () => {
    const calls: any[] = []
    const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
      calls.push(JSON.parse(String(init?.body)))
      return new Response('[]', { status: 200 })
    }) as typeof fetch
    // The 06a BrainTools has no localhost default URL (platform rule: no hard-coded hosts); the fixture names one.
    const bt = new BrainTools({ brainUrl: 'http://brain.test', source: NOTES, skillSource: 'skills', environment: 'dev', environments: ['*'], readSources: [NOTES, 'skills'], fetchImpl })
    const r = JSON.parse((await bt.callTool('a2a_recall', { query: 'x', format: 'json' }, A)).content[0].text)
    expect(r.scope.environments).toEqual(['*'])
    expect(calls).toHaveLength(2)
    for (const body of calls) expect('environments' in body).toBe(false)
  })
})

describe('format "json" keeps the result of the code before 13680, byte for byte', () => {
  for (const c of RECALL_JSON_CASES) {
    test(c.name, async () => {
      const run = await runRecallJsonCase(c, (opts) => new BrainTools(opts))
      expect(run).toEqual((expected as Record<string, unknown>)[c.name] as any)
    })
  }

  test('the fixture covers results, skills rows, a skills error and errors', () => {
    const texts = Object.values(expected as Record<string, { text: string; isError: boolean }>)
    expect(texts.some((r) => r.text.includes('"skills":[{'))).toBe(true)
    expect(texts.some((r) => r.text.includes('"skills_error"'))).toBe(true)
    expect(texts.filter((r) => r.isError)).toHaveLength(2)
  })
})

describe('lean text result', () => {
  test('two lines for each hit, cutoff, similar notes collapse, hidden counts', async () => {
    const { recall } = scripted(MAIN)
    const r = await recall({ query: 'merge gate' })
    expect(r.isError).toBe(false)
    expect(r.text).toBe([
      'recall: 1 skill, 3 notes | semantic | cutoff 0.60',
      'SKILLS  get: a2a_skill_get {"name":"<ref>"}',
      's1 fleet/forgejo-merge | 0.71 | verified 2026-09-23 | 1.2k',
      '   Merge a pull request with the Forgejo API.',
      'NOTES   get: a2a_brain_get {"source":"alloyium-dev","slug":"<ref>"}',
      'n1 a2a/ops/merge-gate-20261101 | Forgejo merge gate | 0.71 | verified 2026-11-01 | 3.2k (+1 similar)',
      '   Check the merge commit parents.',
      'n2 notes/runner-disk | Runner disk | 0.65 | unverified 2026-11-02 | 800',
      '   -',
      'n3 notes/other-b | Other B | 0.62 | unverified 2026-11-02 | 800',
      '   About Other B.',
      'not shown: 2 below 0.60, 1 more (ask with limit 5).',
    ].join('\n'))
  })

  test('the text is a fraction of the JSON of the same rows', async () => {
    const { recall } = scripted(MAIN)
    const text = (await recall({ query: 'merge gate' })).text
    const json = (await recall({ query: 'merge gate', format: 'json' })).text
    expect(text.length / json.length).toBeLessThan(0.4)
  })

  test('an explicit limit shows up to limit notes; the request asks for limit rows', async () => {
    const { recall, calls } = scripted(MAIN)
    const lines = (await recall({ query: 'merge gate', limit: 5 })).text.split('\n')
    expect(lines.filter((line) => /^n\d /.test(line))).toHaveLength(4)
    expect(lines.at(-1)).toBe('not shown: 2 below 0.60.')
    expect(calls.find((c) => c.body?.source_ids?.[0] === NOTES)!.body.limit).toBe(5)
  })

  test('the hits under the cutoff only: one line that names the best hit', async () => {
    const { recall } = scripted({ notes: [note('notes/a', 'A', 0.55)], skills: [skill('skillpacks/fleet/x', 0.58)] })
    expect((await recall({ query: 'q' })).text).toBe('recall: no result above 0.60. Best: s fleet/x (0.58). Continue the task.')
  })

  test('no row at all: one line', async () => {
    const { recall } = scripted({})
    expect((await recall({ query: 'q' })).text).toBe('recall: no result. Continue the task.')
  })

  test('fts and hybrid: no score, no cutoff', async () => {
    const { recall } = scripted({ notes: [note('notes/a', 'A', 12.5)] })
    expect((await recall({ query: 'q', mode: 'fts' })).text).toBe([
      'recall: 0 skills, 1 note | fts',
      'NOTES   get: a2a_brain_get {"source":"alloyium-dev","slug":"<ref>"}',
      'n1 notes/a | A | unverified 2026-11-02 | 800',
      '   About A.',
    ].join('\n'))
    expect((await recall({ query: 'q', mode: 'hybrid' })).text).toStartWith('recall: 0 skills, 1 note | hybrid\n')
  })

  test('a failed skills search is a line, never a silent empty list', async () => {
    const { recall } = scripted({ notes: [note('notes/a', 'A', 0.7)], skillsStatus: 500 })
    const text = (await recall({ query: 'q' })).text
    expect(text).toContain('\nSKILLS  error: http_500: {"detail":"down"}\n')
    const none = (await scripted({ skillsStatus: 500 }).recall({ query: 'q' })).text
    expect(none).toBe('recall: no result. Continue the task.\nSKILLS  error: http_500: {"detail":"down"}')
  })

  test('sources: note refs carry their source', async () => {
    const { recall } = scripted({ notes: [note('notes/a', 'A', 0.7), { ...note('notes/b', 'B', 0.69), source_id: 'other-notes' }] })
    const text = (await recall({ query: 'q', sources: [NOTES, 'other-notes'] })).text
    expect(text).toContain('NOTES   get: a2a_brain_get {"source":"<ref before :>","slug":"<ref after :>"}')
    expect(text).toContain('n1 alloyium-dev:notes/a | A |')
    expect(text).toContain('n2 other-notes:notes/b | B |')
    expect(text).toStartWith('recall: 2 notes | semantic')
  })

  test('source "skills": skill pages are skill lines with their ref', async () => {
    // The scripted brain answers a search of the skill source with `skills` rows.
    const { recall } = scripted({ skills: [skill('skillpacks/agent-b/fix-ci', 0.7, { snippet: 'Fix CI.\nmore' })] })
    expect((await recall({ query: 'q', source: SKILLS })).text).toBe([
      'recall: 1 skill, 0 notes | semantic | cutoff 0.60',
      'SKILLS  get: a2a_skill_get {"name":"<ref>"}',
      's1 agent-b/fix-ci | 0.70 | unverified 2026-09-23 | 1.2k',
      '   Fix CI.',
    ].join('\n'))
  })

  test('errors stay JSON with isError in the text format', async () => {
    const { recall } = scripted({})
    expect(await recall({ query: 'q', source: 'prod' })).toEqual({ text: '{"ok":false,"error":"source_not_allowed: prod"}', isError: true })
  })
})

describe('recall inputs are checked; nothing is clamped or guessed', () => {
  test('format and limit: absent takes the default, anything else is refused', () => {
    expect(recallFormatArg(undefined, DEFAULT_SKILL_POLICY)).toBe('text')
    expect(recallFormatArg(null, { recallFormat: 'json' })).toBe('json')
    expect(recallFormatArg('json', DEFAULT_SKILL_POLICY)).toBe('json')
    for (const bad of ['JSON', 'xml', '', 1, true, {}]) expect(recallFormatArg(bad, DEFAULT_SKILL_POLICY)).toBeUndefined()
    expect(recallLimitArg(undefined, DEFAULT_SKILL_POLICY)).toBe(5)
    expect(recallLimitArg(1, DEFAULT_SKILL_POLICY)).toBe(1)
    expect(recallLimitArg(50, DEFAULT_SKILL_POLICY)).toBe(50)
    for (const bad of [0, 51, 2.5, '5', -1, Number.NaN, Infinity, [], {}]) expect(recallLimitArg(bad, DEFAULT_SKILL_POLICY)).toBeUndefined()
  })

  test('a bad format or limit is bad_args before any brain call', async () => {
    const { recall, calls } = scripted(MAIN)
    expect(await recall({ query: 'q', format: 'yaml' })).toEqual({ text: '{"ok":false,"error":"bad_args: format must be \\"text\\" or \\"json\\""}', isError: true })
    expect(await recall({ query: 'q', limit: 500 })).toEqual({ text: '{"ok":false,"error":"bad_args: limit must be an integer from 1 to 50"}', isError: true })
    expect(calls).toHaveLength(0)
  })
})

describe('recall tunables are live configuration', () => {
  test('cutoff, shown notes, fetched notes and the default format change without a restart', async () => {
    const { recall, plane: p, calls } = scripted(MAIN, [{ key: 'a2a.recall.min_score', value: 0.7 }])
    expect((await recall({ query: 'q' })).text.split('\n')[0]).toBe('recall: 1 skill, 1 note | semantic | cutoff 0.70')
    p.set([{ key: 'a2a.recall.min_score', value: 0.5 }, { key: 'a2a.recall.text_hits', value: 1 }, { key: 'a2a.recall.limit', value: 9 }])
    const text = (await recall({ query: 'q' })).text
    expect(text.split('\n')[0]).toBe('recall: 2 skills, 1 note | semantic | cutoff 0.50')
    expect(text.split('\n').at(-1)).toBe('not shown: 4 more (ask with limit 9).')
    expect(calls.filter((c) => c.body?.source_ids?.[0] === NOTES).map((c) => c.body.limit)).toEqual([5, 9])
    p.set([{ key: 'a2a.recall.default_format', value: 'json' }])
    expect(JSON.parse((await recall({ query: 'q' })).text).ok).toBe(true)
  })

  test('deploy guard: a plane entry scoped to the eval agent ids keeps their old defaults; other agents get the new ones', async () => {
    const scope = { subject_pattern: 'eval-pi-*', target_pattern: 'agent:eval-pi-*' }
    const { bt, recall } = scripted(MAIN, [{ key: 'a2a.recall.default_format', value: 'json', ...scope }])
    const asEval = await bt.callTool('a2a_recall', { query: 'q' }, { agentId: 'eval-pi-1' })
    expect(JSON.parse(asEval.content[0].text)).toMatchObject({ ok: true, count: 6 })
    expect((await recall({ query: 'q' })).text).toStartWith('recall: 1 skill, 3 notes')
  })

  test('a bad value is refused and logged; the default stays', async () => {
    const lines: string[] = []
    const original = console.error
    console.error = (line: string) => { lines.push(String(line)) }
    try {
      const { recall, plane: p } = scripted(MAIN)
      p.set([{ key: 'a2a.recall.min_score', value: 2 }, { key: 'a2a.recall.default_format', value: 'yaml' }, { key: 'a2a.recall.limit', value: 0 }])
      expect((await recall({ query: 'q' })).text.split('\n')[0]).toBe('recall: 1 skill, 3 notes | semantic | cutoff 0.60')
      const read = await readSkillPolicy(p.resolver, 'agent-a')
      expect(read.rejected.sort()).toEqual(['a2a.recall.default_format', 'a2a.recall.limit', 'a2a.recall.min_score'])
      expect(read.policy).toMatchObject({ minScore: 0.6, recallFormat: 'text', notesLimit: 5 })
    } finally {
      console.error = original
    }
    expect(lines.filter((line) => line.includes('skill_policy_value_rejected key=a2a.recall.min_score'))).toHaveLength(1)
  })
})

describe('text helpers (pure)', () => {
  test('a snippet summary skips frontmatter and the title; a snippet cut inside frontmatter has none', () => {
    expect(snippetSummary('---\ntitle: "x"\n---\n\n# X\nFirst   prose line.\nSecond.', 160)).toBe('First prose line.')
    expect(snippetSummary('---\ntitle: "x"\ntype: "note"\nbrain_status: "act', 160)).toBe('')
    expect(snippetSummary('[merge] gate ... [commit] parents', 10)).toBe('[merge] ga')
  })

  test('notes collapse by title without digits or by the slug before a date; skills never collapse here', () => {
    const n = (ref: string, title: string): RecallItem => ({ kind: 'note', ref, title, summary: '' })
    const groups = collapseSimilar([
      n('a/run-20261101', 'Run report 1'), n('a/run-20261102t0102z', 'Other title'), n('b/x', 'Run report 22'), n('c/y', 'Different'),
      n('t/task-13680', 'Task A'), n('t/task-13681', 'Task B'),
      { kind: 'skill', ref: 'fleet/a', summary: '' }, { kind: 'skill', ref: 'fleet/a', summary: '' },
    ])
    expect(groups.map((g) => [g.item.ref, g.similar])).toEqual([['a/run-20261101', 2], ['c/y', 0], ['t/task-13680', 0], ['t/task-13681', 0], ['fleet/a', 0], ['fleet/a', 0]])
  })
})
