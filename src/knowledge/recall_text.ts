// The compact text response for a2a_recall.
//
//   recall: 1 skill, 2 notes | semantic | cutoff 0.60
//   SKILLS  get: a2a_skill_get {"name":"<ref>"}
//   s1 fleet/forgejo-merge | 0.71 | verified 2026-09-23 | 3.2k (+1 same name)
//      Merge a pull request with the Forgejo API.
//   NOTES   get: a2a_brain_get {"source":"alloyium-dev","slug":"<ref>"}
//   n1 a2a/ops/outage-20261109 | Taskboard outage | 0.66 | unverified 2026-11-10 | 3.9k (+2 similar)
//      <summary>
//   not shown: 4 below 0.60, 1 more (ask with limit 4).
//
// Two lines for each hit. A score and the cutoff exist only in semantic mode (hybrid and FTS scores
// carry no meaning for an agent). Pure functions only; no I/O.
import { skillSummary } from '../transport/a2a-channel.ts'
import { cutText } from './brain_view.ts'

export type RecallItem = {
  kind: 'skill' | 'note'
  /** Skill ref, note slug, or `source:slug` for a note outside the home source. */
  ref: string
  title?: string
  score?: number
  authority?: string
  updatedAt?: string
  bytes?: number
  summary: string
  /** Pages of the same skill name behind this row. */
  sameName?: number
  corrects?: string
}

export type RecallTextInput = {
  mode: string
  minScore: number
  /** Most items of the note search that the text shows. */
  show: number
  /** Limit that shows every item above the cutoff. */
  limit: number
  /** Items of the note search, in rank order (notes, or skill pages of the skill source). */
  found: RecallItem[]
  /** Rows of the skills search of a default recall; an error text; undefined when not searched. */
  skills?: RecallItem[] | { error: string }
  /** Home source of note refs; undefined when refs carry their source. */
  homeSource?: string
  /** Longest title shown on a note line; similar titles are compared whole. */
  titleChars: number
}

/** One line of text: every white-space run is one space. */
export function oneLine(text: string): string {
  return text.replace(/\s+/g, ' ').trim()
}

/** A summary from a search snippet: no frontmatter, no heading, first prose line, scrubbed. */
export function snippetSummary(snippet: string, maxChars: number): string {
  // An unclosed frontmatter block is a snippet cut inside the frontmatter: it has no prose.
  if (/^---\r?\n/.test(snippet) && !/\n---[ \t]*(?:\r?\n|$)/.test(snippet.slice(3))) return ''
  return cutText(oneLine(skillSummary(snippet)), maxChars)
}

/** Near-duplicate keys: the title without digits; the slug before a trailing date (YYYYMMDD, optional THHMM[SS]Z). */
function similarKeys(item: RecallItem): string[] {
  const title = item.title ? oneLine(item.title.toLowerCase().replace(/[0-9]+/g, ' ').replace(/[^\p{L}\p{N}]+/gu, ' ')) : ''
  const stem = item.ref.replace(/[-_](?:19|20)\d{6}(?:t\d{4}(?:\d{2})?z?)?$/i, '')
  return [...(title ? [`t:${title}`] : []), ...(stem !== item.ref ? [`s:${stem}`] : [])]
}

/** Notes of one title or slug stem collapse to the first (best ranked); skills never collapse here. */
export function collapseSimilar(items: RecallItem[]): { item: RecallItem; similar: number }[] {
  const groups: { item: RecallItem; similar: number; keys: Set<string> }[] = []
  for (const item of items) {
    const keys = item.kind === 'note' ? similarKeys(item) : []
    const group = keys.length ? groups.find((g) => g.item.kind === 'note' && keys.some((key) => g.keys.has(key))) : undefined
    if (group) { group.similar += 1; keys.forEach((key) => group.keys.add(key)); continue }
    groups.push({ item, similar: 0, keys: new Set(keys) })
  }
  return groups.map(({ item, similar }) => ({ item, similar }))
}

function aboveCutoff(item: RecallItem, input: RecallTextInput): boolean {
  if (input.mode !== 'semantic') return true
  // A row without a numeric score cannot prove its relevance: it counts as below the cutoff.
  return typeof item.score === 'number' && Number.isFinite(item.score) && item.score >= input.minScore
}

function size(bytes: number | undefined): string {
  if (typeof bytes !== 'number' || !Number.isFinite(bytes) || bytes < 0) return '-'
  return bytes < 1000 ? String(bytes) : `${(bytes / 1000).toFixed(1)}k`
}

function day(value: string | undefined): string {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}/.test(value) ? value.slice(0, 10) : '-'
}

function count(n: number, word: string): string {
  return `${n} ${word}${n === 1 ? '' : 's'}`
}

function itemLines(item: RecallItem, index: number, similar: number, semantic: boolean, titleChars: number): string[] {
  const fields = [
    `${item.kind === 'skill' ? 's' : 'n'}${index + 1} ${item.ref}`,
    ...(item.kind === 'note' ? [cutText(oneLine(item.title ?? ''), titleChars) || '-'] : []),
    ...(semantic ? [typeof item.score === 'number' ? item.score.toFixed(2) : '-'] : []),
    `${oneLine(item.authority ?? '') || '-'} ${day(item.updatedAt)}`,
    size(item.bytes),
  ]
  const extra = [
    ...(item.sameName ? [`(+${item.sameName} same name)`] : []),
    ...(similar ? [`(+${similar} similar)`] : []),
    ...(item.corrects ? [`corrects ${item.corrects}`] : []),
  ]
  return [`${fields.join(' | ')}${extra.length ? ` ${extra.join(' ')}` : ''}`, `   ${item.summary || '-'}`]
}

function best(items: RecallItem[]): RecallItem | undefined {
  return items.filter((item) => typeof item.score === 'number').sort((a, b) => b.score! - a.score!)[0]
}

function noResult(input: RecallTextInput, all: RecallItem[], skillsError: string | undefined): string {
  const top = input.mode === 'semantic' ? best(all) : undefined
  const head = !all.length
    ? 'recall: no result. Continue the task.'
    : top
      ? `recall: no result above ${input.minScore.toFixed(2)}. Best: ${top.kind === 'skill' ? 's' : 'n'} ${top.ref} (${top.score!.toFixed(2)}). Continue the task.`
      : `recall: no result above ${input.minScore.toFixed(2)}. Continue the task.`
  return skillsError ? `${head}\nSKILLS  error: ${oneLine(skillsError)}` : head
}

function notesHeader(homeSource: string | undefined): string {
  return homeSource
    ? `NOTES   get: a2a_brain_get {"source":"${homeSource}","slug":"<ref>"}`
    : 'NOTES   get: a2a_brain_get {"source":"<ref before :>","slug":"<ref after :>"}'
}

/** Render the text result. */
export function renderRecallText(input: RecallTextInput): string {
  const semantic = input.mode === 'semantic'
  const skillRows = Array.isArray(input.skills) ? input.skills : []
  const skillsError = input.skills && !Array.isArray(input.skills) ? input.skills.error : undefined
  const keptFound = input.found.filter((item) => aboveCutoff(item, input))
  const keptSkills = skillRows.filter((item) => aboveCutoff(item, input))
  const below = input.found.length - keptFound.length + skillRows.length - keptSkills.length
  if (!keptFound.length && !keptSkills.length) return noResult(input, [...input.found, ...skillRows], skillsError)
  const groups = collapseSimilar(keptFound)
  const shown = groups.slice(0, input.show)
  const more = groups.length - shown.length
  const skills = [...keptSkills.map((item) => ({ item, similar: 0 })), ...shown.filter((g) => g.item.kind === 'skill')]
  const notes = shown.filter((g) => g.item.kind === 'note')
  const counted = input.skills !== undefined || skills.length ? `${count(skills.length, 'skill')}, ${count(notes.length, 'note')}` : count(notes.length, 'note')
  const out = [`recall: ${counted} | ${input.mode}${semantic ? ` | cutoff ${input.minScore.toFixed(2)}` : ''}`]
  if (skills.length) {
    out.push('SKILLS  get: a2a_skill_get {"name":"<ref>"}')
    skills.forEach((g, i) => out.push(...itemLines(g.item, i, g.similar, semantic, input.titleChars)))
  }
  if (skillsError) out.push(`SKILLS  error: ${oneLine(skillsError)}`)
  if (notes.length) {
    out.push(notesHeader(input.homeSource))
    notes.forEach((g, i) => out.push(...itemLines(g.item, i, g.similar, semantic, input.titleChars)))
  }
  const hidden = [...(below ? [`${below} below ${input.minScore.toFixed(2)}`] : []), ...(more ? [`${more} more (ask with limit ${input.limit})`] : [])]
  if (hidden.length) out.push(`not shown: ${hidden.join(', ')}.`)
  return out.join('\n')
}
