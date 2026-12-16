// Markdown sections, size limits and save receipts for the Brain tools.
//
// A section starts at a level-1 or level-2 ATX heading (`#` or `##`). Deeper headings stay in their
// section. Heading lines inside a leading frontmatter block or a fenced code block are not headings.
// Text before the first heading is the section INTRO_SECTION. Pure functions only; no I/O.
// Lengths are JavaScript string lengths (UTF-16 code units), called characters in the results.
//
// Bodies are untrusted and one a2a-core serves every agent of a host, so the scan is one forward
// pass with no backtracking regular expression: line breaks are LF, CRLF and CR
// (CommonMark), and each heading line is read once. A listed name is the heading cut at
// `nameChars` on a code-point boundary; required labels and `section` match the whole heading
// (review 8866 R2-3, R2-4).

/** The name of the text before the first heading. Parentheses keep it apart from a real heading. */
export const INTRO_SECTION = '(intro)'
/** The `section` value that returns the whole page. */
export const ALL_SECTIONS = 'all'

export type Section = {
  /** Unique name: the heading text cut at `nameChars`; a repeated name gets ` (2)`, ` (3)`. */
  name: string
  /** The whole heading text, or undefined for the intro. */
  heading?: string
  start: number
  end: number
}

export type SectionSize = { name: string; chars: number }

/** The caps of a section list: entries listed and characters of one name. */
export type SectionLimits = { maxSections: number; nameChars: number }
/** The caps of a get result: `maxChars` bounds the text, the section list and the hint together. */
export type ViewLimits = SectionLimits & { maxChars: number }

export type MarkdownView =
  | { kind: 'whole' }
  | { kind: 'section'; name: string; text: string; totalChars: number }
  | { kind: 'truncated'; text: string; totalChars: number; sections: SectionSize[]; more: number; hint: string }

export type ViewResult = { ok: true; view: MarkdownView } | { ok: false; detail: string }


const LF = 10
const CR = 13
const SPACE = 32
const TAB = 9
const HASH = 35
const BACKTICK = 96
const TILDE = 126

function isBlank(code: number): boolean {
  return code === SPACE || code === TAB
}

/** Offset of the first body line. Unclosed frontmatter remains ordinary text. */
function bodyOffset(markdown: string): number {
  if (!/^---(?:\r\n?|\n)/.test(markdown)) return 0
  const close = /(?:\r\n?|\n)(?:---|\.\.\.)(?:\r\n?|\n|$)/.exec(markdown)
  return close ? close.index + close[0].length : 0
}

/** Up to 3 leading spaces (CommonMark indentation of a heading or a fence). */
function indent(line: string): number {
  let i = 0
  while (i < 3 && line.charCodeAt(i) === SPACE) i++
  return i
}

/** A fence line: its marker character and length; undefined for any other line. */
function fenceOpen(line: string): { char: number; size: number } | undefined {
  const at = indent(line)
  const char = line.charCodeAt(at)
  if (char !== BACKTICK && char !== TILDE) return undefined
  let end = at
  while (line.charCodeAt(end) === char) end++
  return end - at >= 3 ? { char, size: end - at } : undefined
}

/** True when the line closes a fence: the same character, at least as long, then only blanks. */
function fenceCloses(line: string, fence: { char: number; size: number }): boolean {
  const at = indent(line)
  let end = at
  while (line.charCodeAt(end) === fence.char) end++
  if (end - at < fence.size) return false
  for (let i = end; i < line.length; i++) if (!isBlank(line.charCodeAt(i))) return false
  return true
}

/** Control characters and the Unicode line and paragraph separators become one space (one character class: linear). */
function printable(text: string): string {
  return text.replace(/[\u0000-\u001f\u007f\u2028\u2029]/g, ' ')
}

/**
 * The whole text of a level-1 or level-2 ATX heading; undefined when the line is not such a
 * heading or its text is empty. One pass: indent, marker, blanks, then the closing `#` sequence
 * and the blanks at the end are removed by index.
 */
export function atxHeading(line: string): string | undefined {
  let i = indent(line)
  let hashes = 0
  while (hashes < 3 && line.charCodeAt(i + hashes) === HASH) hashes++
  if (hashes < 1 || hashes > 2) return undefined
  i += hashes
  if (i < line.length && !isBlank(line.charCodeAt(i))) return undefined
  while (i < line.length && isBlank(line.charCodeAt(i))) i++
  let end = line.length
  while (end > i && isBlank(line.charCodeAt(end - 1))) end--
  let close = end
  while (close > i && line.charCodeAt(close - 1) === HASH) close--
  if (close === i || isBlank(line.charCodeAt(close - 1))) end = close
  while (end > i && isBlank(line.charCodeAt(end - 1))) end--
  const text = printable(line.slice(i, end)).trim()
  return text || undefined
}

/** A listed name: the heading cut at `nameChars` on a code-point boundary, without end blanks. */
function cutName(heading: string, nameChars: number): string {
  return cutText(heading, nameChars).trimEnd()
}

/** Visit headings directly so dense documents never need parallel line and heading arrays. */
function visitHeadings(markdown: string, visit: (text: string, start: number) => void): void {
  let fence: { char: number; size: number } | undefined
  let start = bodyOffset(markdown)
  for (let end = start; end <= markdown.length; end++) {
    const code = markdown.charCodeAt(end)
    if (end < markdown.length && code !== LF && code !== CR) continue
    const line = markdown.slice(start, end)
    if (fence) {
      if (fenceCloses(line, fence)) fence = undefined
    } else {
      fence = fenceOpen(line)
      if (!fence) {
        const text = atxHeading(line)
        if (text) visit(text, start)
      }
    }
    if (code === CR && markdown.charCodeAt(end + 1) === LF) end++
    start = end + 1
  }
}

function uniqueName(name: string, seen: Map<string, number>): string {
  const key = name.toLowerCase()
  const count = (seen.get(key) ?? 0) + 1
  seen.set(key, count)
  return count === 1 ? name : `${name} (${count})`
}

/** Keep only the current section until its end offset is known. */
function visitSections(markdown: string, nameChars: number, visit: (section: Section) => void, maxNames = Infinity): void {
  const seen = new Map<string, number>()
  let pending: Section | undefined
  const finish = (end: number) => {
    if (pending) {
      pending.end = end
      visit(pending)
    } else if (markdown.slice(0, end).trim()) {
      visit({ name: INTRO_SECTION, start: 0, end })
    }
  }
  visitHeadings(markdown, (heading, start) => {
    finish(start)
    const name = maxNames-- > 0 ? uniqueName(cutName(heading, nameChars), seen) : ''
    pending = { name, heading, start, end: markdown.length }
  })
  finish(markdown.length)
}

/** The sections of a markdown page in page order, with names cut at nameChars. */
export function markdownSections(markdown: string, nameChars: number): Section[] {
  const sections: Section[] = []
  visitSections(markdown, nameChars, section => sections.push(section))
  return sections
}

export function sectionSizes(sections: Section[]): SectionSize[] {
  return sections.map((section) => ({ name: section.name, chars: section.end - section.start }))
}

/** Lower case, every white-space run one space, no outer space. Linear in the text length. */
function normalized(text: string): string {
  const lower = text.toLowerCase()
  if (!/\s/.test(lower)) return lower
  return lower.trim().replace(/\s+/g, ' ')
}

/**
 * True when a normalized heading names a normalized label: equal, or the label and then a
 * character that is not a letter or digit (`steps (exact commands)` names `steps`). This is the
 * part rule of the eval lint (a2a-eval scorers/skills.py `_has_part`), limited to headings.
 */
function namesLabel(heading: string, label: string): boolean {
  const h = heading.endsWith(':') ? heading.slice(0, -1) : heading
  if (!label || !h.startsWith(label)) return false
  return h.length === label.length || !/[\p{L}\p{N}]/u.test(h[label.length])
}

/** True when a heading names a label; case and white space are ignored. */
export function headingNames(heading: string, label: string): boolean {
  return namesLabel(normalized(heading), normalized(label))
}

/** The required labels that no heading of the page names; the whole heading counts, not the listed name. */
export function missingSections(sections: Section[], required: readonly string[]): string[] {
  const headings = sections.flatMap((section) => (section.heading ? [normalized(section.heading)] : []))
  return required.filter((label) => {
    const wanted = normalized(label)
    return !headings.some((heading) => namesLabel(heading, wanted))
  })
}

/**
 * The receipt part of a save result: body bytes, headings found (at most `maxSections`, with
 * `sections_more` for the rest), required headings missing (checked against every heading).
 */
export function saveReceipt(body: string, required: readonly string[], limits: SectionLimits): Record<string, unknown> {
  const seen = new Map<string, number>()
  const listed: string[] = []
  const missing = required.map(label => ({ label, key: normalized(label) }))
  let more = 0
  visitHeadings(body, heading => {
    if (listed.length < limits.maxSections) listed.push(uniqueName(cutName(heading, limits.nameChars), seen))
    else more++
    if (!missing.length) return
    const key = normalized(heading)
    for (let i = missing.length - 1; i >= 0; i--) {
      if (namesLabel(key, missing[i].key)) missing.splice(i, 1)
    }
  })
  return {
    body_bytes: Buffer.byteLength(body, 'utf8'),
    sections: listed,
    ...(more ? { sections_more: more } : {}),
    missing_sections: missing.map(entry => entry.label),
  }
}

/** The first `max` characters; a surrogate pair is never split. */
export function cutText(text: string, max: number): string {
  if (text.length <= max) return text
  if (max <= 0) return ''
  const code = text.charCodeAt(max - 1)
  return text.slice(0, code >= 0xd800 && code <= 0xdbff ? max - 1 : max)
}

/** A `section` argument: undefined (absent), or a heading name / "all". Anything else is refused. */
export function parseSectionArg(value: unknown): { ok: true; section?: string } | { ok: false; detail: string } {
  if (value === undefined || value === null) return { ok: true }
  if (typeof value !== 'string' || !value.trim() || hasControl(value)) {
    return { ok: false, detail: 'section must be a heading name from sections, or "all"' }
  }
  return { ok: true, section: value.trim() }
}

function hasControl(text: string): boolean {
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i)
    if (code < SPACE || code === 0x7f) return true
  }
  return false
}

/** Prefer the first exact match, otherwise require an unambiguous heading. */
function findSection(markdown: string, wanted: string, limits: SectionLimits): Section | { error: string } {
  const label = normalized(wanted)
  const listed: string[] = []
  let more = 0
  let exact: Section | undefined
  let partial: Section | undefined
  let ambiguous = false
  visitSections(markdown, limits.nameChars, section => {
    if (exact) return
    if (normalized(section.name) === label) { exact = section; return }
    if (listed.length < limits.maxSections) listed.push(section.name)
    else more++
    if (!ambiguous && section.heading !== undefined && namesLabel(normalized(section.heading), label)) {
      ambiguous = partial !== undefined
      partial = section
    }
  })
  if (exact) return exact
  if (partial && !ambiguous) return partial
  const names = `${listed.join(', ') || 'none'}${more ? ` (+${more} more)` : ''}`
  return { error: ambiguous ? `section is ambiguous; sections: ${names}` : `no such section; sections: ${names}` }
}

/** The one line that a truncated result carries. */
export function truncatedHint(shown: number, total: number): string {
  return `truncated: ${shown} of ${total} characters shown. Call again with section: "<name>" from sections, or section: "all".`
}

/**
 * The truncated view: the section list (at most `maxSections` entries) and the hint come first;
 * the text gets the rest of `maxChars`. Entries that do not fit are counted in `more`.
 */
function truncatedView(markdown: string, limits: ViewLimits): MarkdownView {
  let listed: SectionSize[] = []
  let count = 0
  visitSections(markdown, limits.nameChars, section => {
    count++
    if (listed.length < limits.maxSections) listed.push({ name: section.name, chars: section.end - section.start })
  }, limits.maxSections)
  // The hint with the widest count it can show, so the text budget never grows after the cut.
  const hintChars = truncatedHint(markdown.length, markdown.length).length
  while (listed.length && JSON.stringify(listed).length + hintChars > limits.maxChars) listed = listed.slice(0, -1)
  const textBudget = Math.max(0, limits.maxChars - JSON.stringify(listed).length - hintChars)
  const text = cutText(markdown, textBudget)
  return {
    kind: 'truncated', text, totalChars: markdown.length, sections: listed,
    more: count - listed.length, hint: truncatedHint(text.length, markdown.length),
  }
}

/**
 * What a get returns: the whole page, one section, or a truncated view whose text, section list
 * and hint together fit `maxChars`. An explicit section is returned whole; `all` is the whole page.
 */
export function viewMarkdown(markdown: string, limits: ViewLimits, section?: string): ViewResult {
  if (section !== undefined && section.toLowerCase() === ALL_SECTIONS) return { ok: true, view: { kind: 'whole' } }
  if (section === undefined && markdown.length <= limits.maxChars) return { ok: true, view: { kind: 'whole' } }
  if (section === undefined) return { ok: true, view: truncatedView(markdown, limits) }
  const found = findSection(markdown, section, limits)
  if ('error' in found) return { ok: false, detail: found.error }
  return { ok: true, view: { kind: 'section', name: found.name, text: markdown.slice(found.start, found.end).trimEnd(), totalChars: markdown.length } }
}

/** The fields that a get result adds for a view; empty for the whole page. */
export function viewFields(view: MarkdownView): Record<string, unknown> {
  if (view.kind === 'whole') return {}
  if (view.kind === 'section') return { section: view.name, total_chars: view.totalChars }
  return { truncated: true, total_chars: view.totalChars, sections: view.sections, ...(view.more ? { sections_more: view.more } : {}), hint: view.hint }
}
