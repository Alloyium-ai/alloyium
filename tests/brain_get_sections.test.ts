// a2a_brain_get and a2a_skill_get: fetch limit, section list, `section` input.
import { describe, expect, test } from 'bun:test'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import type { SkillCaller } from '../src/knowledge/brain_tools.ts'
import { cutText, headingNames, markdownSections, missingSections, parseSectionArg, saveReceipt, viewMarkdown } from '../src/knowledge/brain_view.ts'
import { NOTES, SRC, setup } from './_brain_setup.ts'

const A: SkillCaller = { agentId: 'agent-a' }
const B: SkillCaller = { agentId: 'agent-b' }

const N = 80 // default a2a.brain_get.section_name_chars
const LIMITS = { maxSections: 30, nameChars: N }
const view = (maxChars: number) => ({ maxChars, ...LIMITS })
/** The part of a truncated result that the limit bounds: text, section list and hint. */
const bounded = (text: string, sections: unknown, hint: string) => text.length + JSON.stringify(sections).length + hint.length
/** The bounded part fills the limit; the hint can be up to 5 digits shorter than its reserved width. */
function expectFills(text: string, sections: unknown, hint: string, limit: number): void {
  const used = bounded(text, sections, hint)
  expect(used).toBeLessThanOrEqual(limit)
  expect(used).toBeGreaterThanOrEqual(limit - 5)
}

const PAGE = [
  '---', 'title: "Design"', '# a yaml comment, not a heading', '---', '',
  '# Design', 'Intro line.', '',
  '## 1. Method', 'x'.repeat(4000), '### 1.1 Detail', 'detail', '',
  '## Steps (the exact commands)', '```bash', '# a shell comment, not a heading', 'echo ok', '```', '',
  '## Proof', 'y'.repeat(4000), '',
  '## Proof', 'second proof', '',
].join('\n')

describe('sections (pure)', () => {
  test('# and ## start a section; frontmatter, fences and ### do not; repeats are numbered', () => {
    const sections = markdownSections(PAGE, N)
    expect(sections.map((s) => s.name)).toEqual(['(intro)', 'Design', '1. Method', 'Steps (the exact commands)', 'Proof', 'Proof (2)'])
    expect(sections.map((s) => s.end - s.start).reduce((a, b) => a + b)).toBe(PAGE.length)
    expect(PAGE.slice(sections[2].start, sections[2].end)).toContain('### 1.1 Detail')
  })

  test('a page with no heading is one intro section; an unclosed frontmatter is text', () => {
    expect(markdownSections('plain text', N).map((s) => s.name)).toEqual(['(intro)'])
    expect(markdownSections('---\n# Title\nbody', N).map((s) => s.name)).toEqual(['(intro)', 'Title'])
    expect(markdownSections('## Closed ##\n#hashtag\n####### seven\n##\n### Three\n## C#\n#\ttab', N).map((s) => s.name)).toEqual(['Closed', 'C#', 'tab'])
    expect(markdownSections('', N)).toEqual([])
  })

  test('CR, CRLF and LF end a line; U+2028 and control characters in a name are spaces', () => {
    expect(markdownSections('# A\r## B\r\n## C\n## D\u2028E\u0007F', N).map((s) => s.name)).toEqual(['A', 'B', 'C', 'D E F'])
    expect(markdownSections('```\r# not\r```\r# yes', N).map((s) => s.name)).toEqual(['(intro)', 'yes'])
    expect(markdownSections('~~~~\n# not\n~~~\n# still not\n~~~~ \n# yes', N).map((s) => s.name)).toEqual(['(intro)', 'yes'])
  })

  test('a heading names a label when the label ends at a non-word character', () => {
    expect(headingNames('Steps (the exact commands)', 'steps')).toBe(true)
    expect(headingNames('When to use:', 'When to use')).toBe(true)
    expect(headingNames('Stepsister', 'Steps')).toBe(false)
    expect(headingNames('Script', '')).toBe(false)
    expect(missingSections(markdownSections(PAGE, N), ['When to use', 'Steps', 'Script', 'Proof', 'Limits'])).toEqual(['When to use', 'Script', 'Limits'])
  })

  test('a receipt counts UTF-8 bytes and lists headings only', () => {
    expect(saveReceipt('## When to use\nä\n```\n## not\n```', ['When to use', 'Steps'], LIMITS)).toEqual({ body_bytes: 32, sections: ['When to use'], missing_sections: ['Steps'] })
    expect(saveReceipt('## A\n## B\n## C', [], { maxSections: 2, nameChars: N })).toEqual({ body_bytes: 14, sections: ['A', 'B'], sections_more: 1, missing_sections: [] })
  })

  test('a cut never splits a surrogate pair', () => {
    expect(cutText('ab😀cd', 3)).toBe('ab')
    expect(cutText('ab😀cd', 4)).toBe('ab😀')
    expect(cutText('abc', 3)).toBe('abc')
  })

  test('the section input: a non-empty printable string, or absent', () => {
    expect(parseSectionArg(undefined)).toEqual({ ok: true })
    expect(parseSectionArg(null)).toEqual({ ok: true })
    expect(parseSectionArg(' Proof ')).toEqual({ ok: true, section: 'Proof' })
    for (const bad of ['', '   ', 'a\nb', 'a\u0000', 3, ['Proof'], {}]) expect(parseSectionArg(bad).ok).toBe(false)
  })

  test('views: whole, truncated, one section by name or label, all, ambiguous, absent', () => {
    expect(viewMarkdown(PAGE, view(PAGE.length), undefined)).toEqual({ ok: true, view: { kind: 'whole' } })
    const cut = viewMarkdown(PAGE, view(6000), undefined)
    if (!cut.ok || cut.view.kind !== 'truncated') throw new Error('expected a truncated view')
    expectFills(cut.view.text, cut.view.sections, cut.view.hint, 6000)
    expect(PAGE.startsWith(cut.view.text)).toBe(true)
    expect(viewMarkdown(PAGE, view(6000), 'ALL')).toEqual({ ok: true, view: { kind: 'whole' } })
    const steps = viewMarkdown(PAGE, view(10), 'steps')
    expect(steps.ok && steps.view.kind === 'section' && steps.view.text).toBe('## Steps (the exact commands)\n```bash\n# a shell comment, not a heading\necho ok\n```')
    const second = viewMarkdown(PAGE, view(10), 'proof (2)')
    expect(second.ok && second.view.kind === 'section' && second.view.text).toBe('## Proof\nsecond proof')
    expect(viewMarkdown(PAGE, view(10), 'Proof')).toMatchObject({ ok: true, view: { kind: 'section', name: 'Proof' } })
    expect(viewMarkdown('## Proof run\nx\n## Proof check\ny', view(10), 'proof')).toEqual({ ok: false, detail: 'section is ambiguous; sections: Proof run, Proof check' })
    expect(viewMarkdown(PAGE, view(10), 'Limits')).toEqual({ ok: false, detail: 'no such section; sections: (intro), Design, 1. Method, Steps (the exact commands), Proof, Proof (2)' })
  })
})

describe('a2a_brain_get', () => {
  test('a whole page carries the ETag of the markdown returned', async () => {
    const { raw, brain } = setup()
    const page = brain.seed({ source_id: NOTES, slug: 'notes/short', type: 'note', body: '# Short\nbody' })
    expect(await raw('a2a_brain_get', { source: NOTES, slug: 'notes/short' }, A)).toEqual({
      text: JSON.stringify({ ok: true, source: NOTES, slug: 'notes/short', markdown: '# Short\nbody', body_etag: page.body_etag }), isError: false,
    })
  })

  test('a long page is cut at the limit and lists its sections; section and all return the rest', async () => {
    const { call, brain } = setup()
    const page = brain.seed({ source_id: NOTES, slug: 'a2a/designs/big', type: 'note', body: PAGE })
    const cut = await call('a2a_brain_get', { source: NOTES, slug: 'a2a/designs/big' }, A)
    expect(cut).toMatchObject({ ok: true, truncated: true, total_chars: PAGE.length, isError: false })
    expect(PAGE.startsWith(cut.markdown)).toBe(true)
    expect(cut.body_etag).toBeUndefined()
    expectFills(cut.markdown, cut.sections, cut.hint, 6000)
    expect(cut.sections.map((s: any) => s.name)).toEqual(['(intro)', 'Design', '1. Method', 'Steps (the exact commands)', 'Proof', 'Proof (2)'])
    expect(cut.sections.reduce((n: number, s: any) => n + s.chars, 0)).toBe(PAGE.length)
    expect(cut.sections_more).toBeUndefined()
    expect(cut.hint).toBe(`truncated: ${cut.markdown.length} of ${PAGE.length} characters shown. Call again with section: "<name>" from sections, or section: "all".`)
    const proof = await call('a2a_brain_get', { source: NOTES, slug: 'a2a/designs/big', section: 'Proof' }, A)
    expect(proof).toMatchObject({ ok: true, section: 'Proof', total_chars: PAGE.length })
    expect(proof.markdown).toStartWith('## Proof\nyyy')
    expect(proof.truncated).toBeUndefined()
    expect(proof.body_etag).toBeUndefined()
    const all = await call('a2a_brain_get', { source: NOTES, slug: 'a2a/designs/big', section: 'all' }, A)
    expect(all).toEqual({ ok: true, source: NOTES, slug: 'a2a/designs/big', markdown: PAGE, body_etag: page.body_etag, isError: false })
  })

  test('a bad or unknown section is bad_args; a bad section makes no brain call', async () => {
    const { call, brain } = setup()
    brain.seed({ source_id: NOTES, slug: 'notes/x', type: 'note', body: '## One\na' })
    expect(await call('a2a_brain_get', { source: NOTES, slug: 'notes/x', section: 'Two' }, A)).toMatchObject({ ok: false, error: 'bad_args: no such section; sections: One', isError: true })
    brain.calls.length = 0
    expect(await call('a2a_brain_get', { source: NOTES, slug: 'notes/x', section: 7 }, A)).toMatchObject({ ok: false, error: 'bad_args: section must be a heading name from sections, or "all"' })
    expect(brain.calls).toHaveLength(0)
  })

  test('the limit is live configuration; a bad value keeps the default', async () => {
    const { call, brain, plane } = setup([{ key: 'a2a.brain_get.max_chars', value: 1000 }])
    brain.seed({ source_id: NOTES, slug: 'notes/big', type: 'note', body: PAGE })
    const small = await call('a2a_brain_get', { source: NOTES, slug: 'notes/big' }, A)
    expectFills(small.markdown, small.sections, small.hint, 1000)
    plane.set([{ key: 'a2a.brain_get.max_chars', value: 999 }])
    const fallback = await call('a2a_brain_get', { source: NOTES, slug: 'notes/big' }, A)
    expectFills(fallback.markdown, fallback.sections, fallback.hint, 6000)
  })
})

describe('a2a_skill_get', () => {
  const LONG = `## When to use\nRoll out one release.\n\n## Steps\n${'1. step\n'.repeat(1000)}\n## Proof\nok`

  test('a short skill keeps the old result shape, with body_etag', async () => {
    const { save, get } = setup()
    const saved = await save({ name: 'x', body: '## When to use\nShort.' }, A)
    const r = await get({ name: 'x' }, B)
    expect(r).toMatchObject({ ok: true, body: '## When to use\nShort.', body_etag: saved.body_etag })
    expect(Object.keys(r)).toEqual(['ok', 'ref', 'name', 'owner', 'author', 'body', 'tags', 'authority', 'status', 'updated_at', 'body_etag', 'corrects', 'source', 'slug', 'backend', 'isError'])
  })

  test('a long skill is cut and has no body_etag; section returns one section; all returns the body and the etag', async () => {
    const { save, get } = setup()
    const saved = await save({ name: 'x', body: LONG }, A)
    const cut = await get({ name: 'x' }, B)
    expect(cut).toMatchObject({ ok: true, truncated: true, total_chars: LONG.length })
    expect(LONG.startsWith(cut.body)).toBe(true)
    expectFills(cut.body, cut.sections, cut.hint, 6000)
    expect(cut.body_etag).toBeUndefined()
    expect(cut.sections.map((s: any) => s.name)).toEqual(['When to use', 'Steps', 'Proof'])
    const proof = await get({ name: 'agent-a/x', section: 'proof' }, B)
    expect(proof).toMatchObject({ ok: true, body: '## Proof\nok', section: 'Proof' })
    expect(proof.body_etag).toBeUndefined()
    expect(await get({ name: 'x', section: 'all' }, B)).toMatchObject({ ok: true, body: LONG, body_etag: saved.body_etag })
  })

  test('a bad section input is refused before any brain call; an unknown one lists the sections', async () => {
    const { save, get, brain } = setup()
    await save({ name: 'x', body: LONG }, A)
    brain.calls.length = 0
    expect(await get({ name: 'x', section: '' }, B)).toMatchObject({ ok: false, error: 'bad_args', isError: true })
    expect(brain.calls).toHaveLength(0)
    expect(await get({ name: 'x', section: 'Limits' }, B)).toMatchObject({ ok: false, error: 'bad_args', detail: 'no such section; sections: When to use, Steps, Proof' })
  })

  test('deploy guard: a get limit scoped to the eval agent ids returns their whole body', async () => {
    const scope = { subject_pattern: 'eval-pi-*', target_pattern: 'agent:eval-pi-*' }
    const { save, get } = setup([{ key: 'a2a.skills.similar_mode', value: 'off' }, { key: 'a2a.skills.get_max_chars', value: 1_048_576, ...scope }])
    await save({ name: 'x', body: LONG }, A)
    expect(await get({ name: 'x' }, { agentId: 'eval-pi-1' })).toMatchObject({ ok: true, body: LONG })
    expect((await get({ name: 'x' }, B)).truncated).toBe(true)
  })

  test('the limit is live configuration', async () => {
    const { save, get, plane } = setup([{ key: 'a2a.skills.similar_mode', value: 'off' }, { key: 'a2a.skills.get_max_chars', value: 100_000 }])
    await save({ name: 'x', body: LONG }, A)
    expect((await get({ name: 'x' }, B)).truncated).toBeUndefined()
    plane.set([{ key: 'a2a.skills.similar_mode', value: 'off' }, { key: 'a2a.skills.get_max_chars', value: 1000 }])
    const small = await get({ name: 'x' }, B)
    expectFills(small.body, small.sections, small.hint, 1000)
  })
})

describe('the whole get result is bounded (review 8860 F4)', () => {
  const MANY = Array.from({ length: 2000 }, (_, i) => `## Run ${i}\nline ${i}`).join('\n')
  const LISTED = 30 // default a2a.brain_get.max_sections
  // Stated budgets: text + section list + hint fit a2a.brain_get.max_chars (6,000); the JSON result
  // adds at most 1,000 for keys, escapes and counts; a wrong-section error is at most 3,500.
  const RESULT_BUDGET = 7_000
  const ERROR_BUDGET = 3_500

  test('a2a_brain_get: a 2,000-heading page lists 30 sections and a count; the result fits the budget', async () => {
    const { raw, brain } = setup()
    brain.seed({ source_id: NOTES, slug: 'notes/many', type: 'note', body: MANY })
    const r = await raw('a2a_brain_get', { source: NOTES, slug: 'notes/many' }, A)
    const p = JSON.parse(r.text)
    expect(p.sections).toHaveLength(LISTED)
    expect(p.sections_more).toBe(2000 - LISTED)
    expect(bounded(p.markdown, p.sections, p.hint)).toBeLessThanOrEqual(6_000)
    expect(r.text.length).toBeLessThanOrEqual(RESULT_BUDGET)
    const wrong = await raw('a2a_brain_get', { source: NOTES, slug: 'notes/many', section: 'nope' }, A)
    expect(wrong.isError).toBe(true)
    expect(wrong.text.length).toBeLessThanOrEqual(ERROR_BUDGET)
    expect(wrong.text).toContain(`(+${2000 - LISTED} more)`)
  })

  test('a2a_skill_get: the same caps', async () => {
    const { save, raw } = setup()
    await save({ name: 'many', body: MANY }, A)
    const r = await raw('a2a_skill_get', { name: 'many' }, B)
    const p = JSON.parse(r.text)
    expect(p.sections).toHaveLength(LISTED)
    expect(p.sections_more).toBe(2000 - LISTED)
    expect(bounded(p.body, p.sections, p.hint)).toBeLessThanOrEqual(6_000)
    expect(r.text.length).toBeLessThanOrEqual(RESULT_BUDGET)
    const wrong = await raw('a2a_skill_get', { name: 'many', section: 'nope' }, B)
    expect(wrong.text.length).toBeLessThanOrEqual(ERROR_BUDGET)
  })

  test('a long heading is listed at a2a.brain_get.section_name_chars; the listed name still selects it', async () => {
    const page = `# ${'a'.repeat(5_000)}\nbody\n${'x'.repeat(7_000)}`
    const limits = view(6_000)
    expect(markdownSections(page, N)[0].name).toBe('a'.repeat(N))
    const cut = viewMarkdown(page, limits, undefined)
    expect(cut.ok && cut.view.kind === 'truncated' && cut.view.sections).toEqual([{ name: 'a'.repeat(80), chars: page.length }])
    expect(viewMarkdown(page, limits, 'a'.repeat(80))).toMatchObject({ ok: true, view: { kind: 'section' } })
    expect(viewMarkdown(page, limits, 'a'.repeat(81))).toMatchObject({ ok: false })
  })

  test('the caps are live configuration', async () => {
    const { raw, brain, plane } = setup([{ key: 'a2a.brain_get.max_sections', value: 5 }, { key: 'a2a.brain_get.section_name_chars', value: 16 }])
    brain.seed({ source_id: NOTES, slug: 'notes/many', type: 'note', body: MANY })
    expect(JSON.parse((await raw('a2a_brain_get', { source: NOTES, slug: 'notes/many' }, A)).text)).toMatchObject({ sections_more: 1995 })
    plane.set([{ key: 'a2a.brain_get.max_sections', value: 0 }])
    expect(JSON.parse((await raw('a2a_brain_get', { source: NOTES, slug: 'notes/many' }, A)).text).sections).toHaveLength(LISTED)
  })
})

describe('the heading scan is linear (review 8860 F5)', () => {
  const PROBE = fileURLToPath(new URL('./fixtures/heading_scan_probe.ts', import.meta.url))
  // The child is killed after 60 s: a backtracking parse fails here instead of blocking the run.
  const CHILD_TIMEOUT_MS = 60_000
  const SCAN_BUDGET_MS = 250
  const TOOL_BUDGET_MS = 1_000
  // Doubling the input may at most triple the time (linear doubles it), plus 10 ms for timer noise.
  const DOUBLING_FACTOR = 3
  const NOISE_MS = 10

  test('crafted 64 KiB bodies scan under the budget; doubling the input at most triples the time', () => {
    const child = spawnSync(process.execPath, [PROBE], { encoding: 'utf8', timeout: CHILD_TIMEOUT_MS })
    expect(child.signal).toBeNull()
    expect(child.status).toBe(0)
    const out = JSON.parse(child.stdout.trim().split('\n').at(-1)!) as { at64k: Record<string, number>; tools: Record<string, Record<string, number>>; doubling: Record<string, number[]> }
    expect(Object.keys(out.at64k)).toHaveLength(8)
    for (const ms of Object.values(out.at64k)) expect(ms).toBeLessThan(SCAN_BUDGET_MS)
    for (const calls of Object.values(out.tools)) for (const ms of Object.values(calls)) expect(ms).toBeLessThan(TOOL_BUDGET_MS)
    for (const [small, medium, large] of Object.values(out.doubling)) {
      expect(medium).toBeLessThanOrEqual(DOUBLING_FACTOR * small + NOISE_MS)
      expect(large).toBeLessThanOrEqual(DOUBLING_FACTOR * medium + NOISE_MS)
    }
  }, 90_000)
})
