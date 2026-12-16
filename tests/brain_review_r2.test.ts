// Review 8866 (PR 832 round 2): deploy guard for the eval harness id, docs, and two name-cut defects.
import { describe, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { BrainTools, type SkillCaller } from '../src/knowledge/brain_tools.ts'
import { markdownSections, saveReceipt, viewMarkdown } from '../src/knowledge/brain_view.ts'
import { renderRecallText, snippetSummary, type RecallItem } from '../src/knowledge/recall_text.ts'
import { skillSummaryLine } from '../src/knowledge/skill_tools.ts'
import { NOTES, setup } from './_brain_setup.ts'

const A: SkillCaller = { agentId: 'agent-a' }
const LONG = `## When to use\nRoll out one release.\n\n## Steps\n${'1. step\n'.repeat(1000)}\n## Proof\nok`
const LONE_SURROGATE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/
const doc = (path: string) => readFileSync(new URL(`../${path}`, import.meta.url), 'utf8')

describe('R2-1: the deploy guard covers the eval harness id and the agents under test', () => {
  // a2a-eval config/nodeb-dev.toml: [bus] requester = "a2a-eval" (the harness peer: precheck recall,
  // fetch_skill, save_skill), identities = ["eval-pi-1", "eval-pi-2"] (the agents under test).
  const harness = { subject_pattern: 'a2a-eval', target_pattern: 'agent:a2a-eval' }
  const agents = { subject_pattern: 'eval-pi-*', target_pattern: 'agent:eval-pi-*' }
  const guard = [
    { key: 'a2a.skills.similar_mode', value: 'off' },
    { key: 'a2a.recall.default_format', value: 'json', ...harness },
    { key: 'a2a.skills.get_max_chars', value: 1_048_576, ...harness },
    { key: 'a2a.recall.default_format', value: 'json', ...agents },
    { key: 'a2a.skills.get_max_chars', value: 1_048_576, ...agents },
    { key: 'a2a.brain_get.max_chars', value: 1_048_576, ...agents },
  ]

  test('the exact harness id and the agent ids get the old contract; a near id and other agents do not', async () => {
    const { raw, save, get } = setup(guard)
    await save({ name: 'x', body: LONG }, A)
    for (const agentId of ['a2a-eval', 'eval-pi-1', 'eval-pi-2']) {
      expect(JSON.parse((await raw('a2a_recall', { query: 'release' }, { agentId })).text)).toMatchObject({ ok: true })
      expect(await get({ name: 'x' }, { agentId })).toMatchObject({ ok: true, body: LONG })
    }
    for (const agentId of ['a2a-eval-2', 'agent-a']) {
      expect((await raw('a2a_recall', { query: 'release' }, { agentId })).text).toStartWith('recall: ')
      expect((await get({ name: 'x' }, { agentId })).truncated).toBe(true)
    }
  })

  test('the skill reference and migration guide name both scopes and the harness tools', () => {
    for (const path of ['docs/skill-namespaces.md', 'docs/brain-client-migration.md']) {
      const text = doc(path)
      expect(text).toContain('`subject_pattern` = `a2a-eval`')
      expect(text).toContain('`target_pattern` = `agent:a2a-eval`')
      expect(text).toContain('`subject_pattern` = `eval-pi-*`')
      expect(text).toContain('[bus] requester')
    }
  })
})

describe('R2-2: the docs say that a new page clears superseded_by', () => {
  test('no line says the tool never sends superseded_by', () => {
    const text = doc('docs/skill-namespaces.md')
    expect(text).not.toContain('never sends `superseded_by`')
    expect(text).toContain('sends `superseded_by`, `valid_from`, `valid_until` and `fresh_until` as `null`')
  })
})

describe('R2-3: required sections are checked against the whole heading, not the listed name', () => {
  test('a 16-character name cap and a longer required label (pure)', () => {
    const body = '## When to use the API\nx\n## Steps\n1. a'
    expect(saveReceipt(body, ['When to use the API', 'Steps'], { maxSections: 30, nameChars: 16 })).toMatchObject({
      sections: ['When to use the', 'Steps'], missing_sections: [],
    })
  })

  test('the same through a2a_skill_save with both runtime keys set', async () => {
    const { save } = setup([
      { key: 'a2a.skills.similar_mode', value: 'off' },
      { key: 'a2a.brain_get.section_name_chars', value: 16 },
      { key: 'a2a.skills.required_sections', value: ['When to use the API', 'Steps'] },
    ])
    expect(await save({ name: 'x', body: '## When to use the API\nx\n## Steps\n1. a' }, A)).toMatchObject({ ok: true, missing_sections: [] })
  })

  test('a section is still selected by a label longer than the name cap', () => {
    const page = `## When to use the API\nx\n${'y'.repeat(100)}`
    expect(viewMarkdown(page, { maxChars: 1_000, maxSections: 30, nameChars: 16 }, 'when to use the api')).toMatchObject({ ok: true, view: { kind: 'section' } })
  })
})

describe('R2-4: a cut name never ends in half a surrogate pair', () => {
  test('a long heading that ends in an emoji at the cut: the name is valid and selects the section', () => {
    const page = `# ${'a'.repeat(79)}😀 tail\nbody`
    const [section] = markdownSections(page, 80)
    expect(section.name).toBe('a'.repeat(79))
    expect(LONE_SURROGATE.test(JSON.stringify(section.name))).toBe(false)
    expect(viewMarkdown(page, { maxChars: 1_000, maxSections: 30, nameChars: 80 }, section.name)).toMatchObject({ ok: true, view: { kind: 'section', name: 'a'.repeat(79) } })
    expect(markdownSections(`# ${'a'.repeat(78)}😀`, 80)[0].name).toBe(`${'a'.repeat(78)}😀`)
  })

  test('a2a_brain_get lists a valid name for such a heading', async () => {
    const { raw, brain } = setup()
    brain.seed({ source_id: NOTES, slug: 'notes/emoji', type: 'note', body: `# ${'a'.repeat(79)}😀\n${'x'.repeat(7_000)}` })
    const r = await raw('a2a_brain_get', { source: NOTES, slug: 'notes/emoji' }, A)
    expect(JSON.parse(r.text).sections[0].name).toBe('a'.repeat(79))
    expect(/\\ud83d"/.test(r.text)).toBe(false)
  })
})

describe('sweep: recall text cuts and similar titles', () => {
  const note = (ref: string, title: string): RecallItem => ({ kind: 'note', ref, title, score: 0.9, summary: 's' })
  const render = (found: RecallItem[], titleChars: number) => renderRecallText({ mode: 'semantic', minScore: 0.6, show: 5, limit: 5, found, titleChars })

  test('summaries cut at an emoji keep whole code points (recall snippet, skill summary)', () => {
    expect(snippetSummary(`${'x'.repeat(39)}😀 more`, 40)).toBe('x'.repeat(39))
    expect(skillSummaryLine(`## When to use\n${'y'.repeat(39)}😀 more`, 40)).toBe('y'.repeat(39))
  })

  test('a title cut at an emoji keeps whole code points', () => {
    const text = render([note('notes/a', `${'t'.repeat(39)}😀 more`)], 40)
    expect(text).toContain(`n1 notes/a | ${'t'.repeat(39)} | 0.90`)
    expect(LONE_SURROGATE.test(text)).toBe(false)
  })

  test('two titles that differ only after the shown cut stay two hits (a2a_recall, title cut 40)', async () => {
    const row = (slug: string, title: string) => ({ source_id: NOTES, slug, title, type: 'note', score: 0.9, snippet: 'x', updated_at: '2026-11-01T00:00:00Z', authority: 'verified', body_bytes: 10 })
    const rows = [row('notes/a', `${'t'.repeat(45)} alpha`), row('notes/b', `${'t'.repeat(45)} beta`)]
    const fetchImpl = (async () => new Response(JSON.stringify(rows), { status: 200 })) as unknown as typeof fetch
    const { plane } = setup([{ key: 'a2a.skills.summary_chars', value: 40 }])
    // The 06a BrainTools has no localhost default URL (platform rule: no hard-coded hosts); the fixture names one.
    const bt = new BrainTools({ brainUrl: 'http://brain.test', source: NOTES, skillSource: 'skills', environment: 'dev', environments: ['dev'], readSources: [NOTES, 'skills'], fetchImpl, runtimeConfigResolver: plane.resolver })
    const text = (await bt.callTool('a2a_recall', { query: 'q', source: NOTES }, A)).content[0].text
    const hits = text.split('\n').filter((line) => /^n\d /.test(line))
    expect(hits).toHaveLength(2)
    expect(hits[0]).toContain(`| ${'t'.repeat(40)} |`)
  })
})
