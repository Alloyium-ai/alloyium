// Timing probe of the heading scan (ticket 13680, review 8860 F5).
//
// tests/brain_get_sections.test.ts runs this file in a child process with a kill timeout, so a
// regression to a backtracking parse fails the test instead of blocking the test runner. It prints
// one JSON line: the time of each crafted body at 64 KiB (pure scan and the three tool calls) and
// the time of each body at 256 KiB, 512 KiB and 1 MiB (doubling).
import { BrainTools } from '../../src/knowledge/brain_tools.ts'
import { markdownSections, saveReceipt, viewMarkdown } from '../../src/knowledge/brain_view.ts'
import { FakeBrain } from '../_fake_brain.ts'

const LIMITS = { maxChars: 6_000, maxSections: 30, nameChars: 80 }
const REQUIRED = ['When to use', 'Steps', 'Script', 'Proof', 'Limits']
const KIB = 1024

/** Bodies that made the old heading regexes backtrack (review probes P5 to P7), and other long runs. */
export const SHAPES: Record<string, (n: number) => string> = {
  'space run, then CR': (n) => `# ${' '.repeat(n)}\rX`,
  'space run, then U+2028': (n) => `# ${' '.repeat(n)} X`,
  'space run before #': (n) => `# a${' '.repeat(n)}#x`,
  'tab run before # and CR': (n) => `## a${'\t'.repeat(n)}#\r#`,
  'many crafted lines': (n) => `# ${' '.repeat(30)}\rX\n`.repeat(Math.ceil(n / 35)),
  'hash run': (n) => `## ${'#'.repeat(n)}`,
  'fence run': (n) => `${'`'.repeat(n)}\n# a`,
  'tiny headings': (n) => '# a\n'.repeat(Math.ceil(n / 4)),
}

function scanMs(body: string): number {
  const start = performance.now()
  markdownSections(body, LIMITS.nameChars)
  saveReceipt(body, REQUIRED, LIMITS)
  viewMarkdown(body, LIMITS, undefined)
  viewMarkdown(body, LIMITS, 'nope')
  return performance.now() - start
}

function bestOf(runs: number, measure: () => number): number {
  return Math.min(...Array.from({ length: runs }, measure))
}

async function toolMs(body: string): Promise<Record<string, number>> {
  const brain = new FakeBrain()
  const bt = new BrainTools({
    brainUrl: 'http://brain.test', source: 'notes', skillSource: 'skills', environment: 'dev', environments: ['dev', 'shared'],
    readSources: ['notes', 'skills'], writeSources: ['notes', 'skills'], fetchImpl: brain.fetch,
  })
  brain.seed({ source_id: 'notes', slug: 'notes/crafted', type: 'note', body })
  const time = async (call: () => Promise<unknown>) => { const start = performance.now(); await call(); return performance.now() - start }
  const caller = { agentId: 'agent-a' }
  return {
    a2a_skill_save: await time(() => bt.callTool('a2a_skill_save', { name: 'crafted', body }, caller)),
    a2a_remember: await time(() => bt.callTool('a2a_remember', { title: 'Crafted', body }, caller)),
    a2a_brain_get: await time(() => bt.callTool('a2a_brain_get', { source: 'notes', slug: 'notes/crafted' }, caller)),
  }
}

const at64k: Record<string, number> = {}
const tools: Record<string, Record<string, number>> = {}
const doubling: Record<string, number[]> = {}
for (const [shape, make] of Object.entries(SHAPES)) {
  const body = make(64 * KIB - 16)
  at64k[shape] = bestOf(3, () => scanMs(body))
  tools[shape] = await toolMs(body)
  doubling[shape] = [256, 512, 1024].map((kib) => { const big = make(kib * KIB); return bestOf(3, () => scanMs(big)) })
}
process.stdout.write(`${JSON.stringify({ at64k, tools, doubling })}\n`)
