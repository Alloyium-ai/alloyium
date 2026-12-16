// Skill namespace grammar (tickets 13677, 13678; design skill-namespaces-and-name-check-20261110).
//
// A skill page lives in brain source `skills` (SKILL_SOURCE) at one of two slug forms:
//   skillpacks/<name>             legacy flat skill; ref form `legacy/<name>`; read-only via the tool
//   skillpacks/<category>/<name>  owned skill; ref form `<category>/<name>`
// The category is the owner. `fleet` holds the curated skills. Pure functions only; no I/O.
import { createHash } from 'node:crypto'

// ── store-format invariants ──────────────────────────────────────────────────
// These names are part of every stored slug and of the ref contract that agents hold. Changing
// one orphans the stored pages, so they are invariants, not tunables.
export const SKILL_SLUG_ROOT = 'skillpacks'
export const FLEET_CATEGORY = 'fleet'
export const LEGACY_CATEGORY = 'legacy'
/** Reserved so that a future caller-less save can never collide with an agent id. */
export const UNOWNED_CATEGORY = 'unowned'
const RESERVED_CATEGORIES: ReadonlySet<string> = new Set([FLEET_CATEGORY, LEGACY_CATEGORY, UNOWNED_CATEGORY])

/** The authenticated agent id grammar of the UDS hello (uds_hello.ts AGENT_ID_RE). */
export const AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
/** A category is one brain slug segment that is also an agent id: no leading hyphen. */
export const CATEGORY_RE = /^[a-z0-9][a-z0-9-]{0,63}$/
/** A new skill name: lower-case words joined by single hyphens. */
export const NAME_RE = /^[a-z0-9]+(?:-[a-z0-9]+)*$/
/** A legacy name is one brain slug segment (brain extract.py SLUG_RE). */
export const LEGACY_NAME_RE = /^[a-z0-9][a-z0-9_-]*$/
/** The legacy save cut a slugified name at 80 characters (brain_tools.ts before this change). */
export const LEGACY_NAME_MAX = 80
/** The page-reference form that the brain uses in `supersedes`: `<source>:<slug>`. */
const PAGE_REF_RE = /^(?:([a-z0-9][a-z0-9_-]*):)?([a-z0-9][a-z0-9_/-]*)$/

export type SkillRef = { category: string; name: string }
export type Parsed<T> = { ok: true; value: T } | { ok: false; detail: string }

export function isReservedCategory(value: string): boolean {
  return RESERVED_CATEGORIES.has(value)
}

export function formatRef(ref: SkillRef): string {
  return `${ref.category}/${ref.name}`
}

/** The brain slug of a ref. `legacy/<name>` is the flat page. */
export function skillSlug(ref: SkillRef): string {
  return ref.category === LEGACY_CATEGORY ? `${SKILL_SLUG_ROOT}/${ref.name}` : `${SKILL_SLUG_ROOT}/${ref.category}/${ref.name}`
}

/** The ref of a skill slug, or undefined for a page that is not a skill. */
export function refOfSlug(slug: unknown): SkillRef | undefined {
  if (typeof slug !== 'string') return undefined
  const parts = slug.split('/')
  if (parts[0] !== SKILL_SLUG_ROOT) return undefined
  if (parts.length === 2 && LEGACY_NAME_RE.test(parts[1])) return { category: LEGACY_CATEGORY, name: parts[1] }
  if (parts.length !== 3 || !NAME_RE.test(parts[2])) return undefined
  const ownedCategory = CATEGORY_RE.test(parts[1]) && !isReservedCategory(parts[1])
  return ownedCategory || parts[1] === FLEET_CATEGORY ? { category: parts[1], name: parts[2] } : undefined
}

/** The skill ref named by a brain `supersedes` entry in the skill source, or undefined. */
export function refOfPageRef(value: unknown, skillSource: string): SkillRef | undefined {
  if (typeof value !== 'string') return undefined
  const match = PAGE_REF_RE.exec(value.trim())
  if (!match) return undefined
  if (match[1] !== undefined && match[1] !== skillSource) return undefined
  return refOfSlug(match[2])
}

/** The `supersedes` entry that names one skill page. */
export function pageRefOf(ref: SkillRef, skillSource: string): string {
  return `${skillSource}:${skillSlug(ref)}`
}

/**
 * Normalize a new skill name: lower case, runs of other characters become one hyphen, a leading
 * `skillpacks-` and a trailing `-YYYYMMDD` are removed (design section 9). The result must match
 * NAME_RE and be at most `maxChars` long. Input over four times the limit is refused unread.
 */
export function normalizeSkillName(input: string, maxChars: number): Parsed<{ name: string; normalizedFrom?: string }> {
  if (input.length > maxChars * 4) return { ok: false, detail: `name is over ${maxChars * 4} characters` }
  let name = input.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '')
  name = name.replace(/^skillpacks-/, '').replace(/-\d{8}$/, '')
  if (!name) return { ok: false, detail: 'name has no letters or digits' }
  if (name.length > maxChars) return { ok: false, detail: `name is ${name.length} characters; the limit is ${maxChars}` }
  if (!NAME_RE.test(name)) return { ok: false, detail: 'name must be lower-case words joined by hyphens' }
  return { ok: true, value: name === input ? { name } : { name, normalizedFrom: input } }
}

/** The flat slug segment that the legacy tool used for a free-form name (old slugify, no fallback). */
export function legacySlugName(input: string): string {
  return input.toLowerCase().trim().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, LEGACY_NAME_MAX)
}

/**
 * Parse an exact ref `<category>/<name>` as the tools print it. No normalization: a ref with an
 * upper-case letter, a space, a dot, an empty or extra segment, or an unknown shape is refused.
 */
export function parseSkillRef(input: string, nameMaxChars: number): Parsed<SkillRef> {
  // 64 = the longest agent id (AGENT_ID_RE), plus one "/", plus the longest name.
  if (input.length > 65 + Math.max(LEGACY_NAME_MAX, nameMaxChars)) return { ok: false, detail: 'ref is too long' }
  const parts = input.split('/')
  if (parts.length !== 2) return { ok: false, detail: 'a ref is <category>/<name> with exactly one "/"' }
  const [category, name] = parts
  if (category === LEGACY_CATEGORY) {
    return LEGACY_NAME_RE.test(name) && name.length <= LEGACY_NAME_MAX
      ? { ok: true, value: { category, name } }
      : { ok: false, detail: 'legacy name must be one lower-case slug segment' }
  }
  if (!CATEGORY_RE.test(category)) return { ok: false, detail: 'category must be an agent id or fleet' }
  if (category === UNOWNED_CATEGORY) return { ok: false, detail: 'category unowned holds no skills' }
  if (!NAME_RE.test(name) || name.length > nameMaxChars) return { ok: false, detail: `name must be lower-case words joined by hyphens, at most ${nameMaxChars} characters` }
  return { ok: true, value: { category, name } }
}

/**
 * The category that an authenticated agent writes into. The first pool rule whose prefix starts the
 * agent id wins; otherwise the agent id itself. A reserved or malformed result is refused.
 */
export function resolveSkillOwner(agentId: string, rules: readonly { prefix: string; owner: string }[]): { ok: true; owner: string } | { ok: false; error: 'owner_reserved' | 'owner_invalid' } {
  const owner = rules.find((rule) => agentId.startsWith(rule.prefix))?.owner ?? agentId
  if (isReservedCategory(owner)) return { ok: false, error: 'owner_reserved' }
  if (!CATEGORY_RE.test(owner)) return { ok: false, error: 'owner_invalid' }
  return { ok: true, owner }
}

/**
 * One full-text token that only pages of one skill name carry (frontmatter `skill_key`). The brain
 * FTS index splits text on non-alphanumerics, so the key is letters and hex digits only. The prefix
 * and the derivation are part of the store format.
 */
export function skillKey(name: string): string {
  return `sk${createHash('sha256').update(`a2a-skill-name:${name}`).digest('hex').slice(0, 32)}`
}

/** Tag prefixes that only the core sets. */
const CORE_TAG_PREFIXES = ['author:', 'owner:', 'host:', 'verified:', 'promoted-from:']
/** The broadcast tag that makes a skill universal; only a fleet save keeps it. */
export const UNIVERSAL_TAG = 'universal'

/**
 * Validate caller tags, remove the tags that only the core sets, and add the core tags. Returns the
 * removed tags so the result can name them. Over-limit or malformed tags are refused, not cut.
 */
export function sanitizeSkillTags(
  raw: unknown,
  opts: { fleet: boolean; maxTags: number; maxTagChars: number; author: string; owner: string; host?: string },
): Parsed<{ tags: string[]; removed: string[] }> {
  if (raw !== undefined && !Array.isArray(raw)) return { ok: false, detail: 'tags must be an array of strings' }
  const input = (raw ?? []) as unknown[]
  if (input.length > opts.maxTags) return { ok: false, detail: `${input.length} tags; the limit is ${opts.maxTags}` }
  const kept: string[] = []
  const removed: string[] = []
  for (const value of input) {
    if (typeof value !== 'string') return { ok: false, detail: 'tags must be an array of strings' }
    const tag = value.trim().toLowerCase()
    if (!tag || tag.length > opts.maxTagChars || /[\u0000-\u001f\u007f]/.test(tag)) {
      return { ok: false, detail: `each tag is 1 to ${opts.maxTagChars} printable characters` }
    }
    const coreOnly = CORE_TAG_PREFIXES.some((prefix) => tag.startsWith(prefix)) || (tag === UNIVERSAL_TAG && !opts.fleet)
    if (coreOnly) removed.push(tag)
    else if (!kept.includes(tag)) kept.push(tag)
  }
  const core = [`author:${opts.author}`, `owner:${opts.owner}`, ...(opts.host ? [`host:${opts.host}`] : [])]
  return { ok: true, value: { tags: [...kept, ...core], removed } }
}

/** True when markdown starts with the managed frontmatter block that the skill tool writes. */
function managedBlockEnd(markdown: string): number {
  if (!markdown.startsWith('---\n')) return -1
  const end = markdown.indexOf('\n---\n', 3)
  if (end < 0) return -1
  const block = markdown.slice(4, end)
  return /^skill_ref: /m.test(block) ? end + 5 : -1
}

/** The caller's body of a skill page: the managed frontmatter block and its blank line removed. */
export function stripManagedFrontmatter(markdown: string): string {
  const end = managedBlockEnd(markdown)
  if (end < 0) return markdown
  return markdown.slice(end).replace(/^\n/, '')
}

/** The section text under the first `## When to use` heading, or undefined. */
export function whenToUseSection(body: string): string | undefined {
  const lines = body.replace(/\r\n?/g, '\n').split('\n')
  const start = lines.findIndex((line) => /^##\s+when to use\s*$/i.test(line.trim()))
  if (start < 0) return undefined
  const rest = lines.slice(start + 1)
  const stop = rest.findIndex((line) => /^#{1,6}\s/.test(line.trim()))
  return (stop < 0 ? rest : rest.slice(0, stop)).join('\n')
}

export type SkillNext = { action: 'use' | 'update' | 'correct' | 'save_new'; call: 'a2a_skill_get' | 'a2a_skill_save'; args: Record<string, string> }

export const nextUse = (ref: SkillRef): SkillNext => ({ action: 'use', call: 'a2a_skill_get', args: { name: formatRef(ref) } })
export const nextUpdate = (name: string, etag: string): SkillNext => ({ action: 'update', call: 'a2a_skill_save', args: { name, expected_body_etag: etag, body: '<complete new text>' } })
export const nextCorrect = (ref: SkillRef): SkillNext => ({ action: 'correct', call: 'a2a_skill_save', args: { name: ref.name, corrects: formatRef(ref), body: '<complete corrected text>' } })
export const nextSaveNew = (name: string): SkillNext => ({ action: 'save_new', call: 'a2a_skill_save', args: { name, body: '<same body>', different_because: '<one sentence>' } })
