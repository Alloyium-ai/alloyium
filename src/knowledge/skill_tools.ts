// a2a_skill_save / a2a_skill_get and the skills part of a2a_recall (tickets 13677, 13678, 13680).
// Design: brain alloyium-dev:a2a/designs/skill-namespaces-and-name-check-20261110.
//
//  - The owner of a write is the authenticated session id that the core passes in `caller`. The
//    tools take no owner argument. A save without a valid caller id is refused.
//  - Writes go only into the caller's category, `skillpacks/<owner>/<name>`. A create is
//    create-only (If-None-Match: *, atomic in the brain). An update needs `expected_body_etag`
//    (If-Match) and only the owner updates. A create over the caller's own archived page replaces it
//    with an active page (If-Match on the archived etag): an archived page is a tombstone (13680). Another owner's skill is changed by a correction page
//    (`corrects`) in the caller's category. `fleet` is written only by the configured curators.
//  - Before a create the tool checks the name in fleet, legacy and the other categories, then the
//    body by semantic search (decision D2). A hit returns `exists` or `similar_exists` with
//    candidates and ready calls in `next`. Nothing is saved on such a result.
//  - Reads cross all categories. A bare name resolves fleet, own, legacy, then others.
//  - Fail soft: every brain failure is `{ok:false, error:"brain_unavailable", detail}`. No method
//    throws; BrainTools.callTool also catches.
import { createHash } from 'node:crypto'
import { skillSummary } from '../transport/a2a-channel.ts'
import type { JobSkillPolicy } from '../agents/job_tool_profile.ts'
import { conflictView, etagDigest, managedMarkdown, parseJson, type BrainPageIo, type ReqResult, type WriteCondition } from './brain_page.ts'
import { cutText, parseSectionArg, saveReceipt, viewFields, viewMarkdown, type ViewLimits } from './brain_view.ts'
import type { RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { matchedSecretClass } from '../access/secret_patterns.ts'
import { readSkillPolicy, sectionLimits, type SkillPolicy, type SkillPolicyRead } from './skill_policy.ts'
import {
  AGENT_ID_RE, FLEET_CATEGORY, LEGACY_CATEGORY, LEGACY_NAME_RE,
  formatRef, legacySlugName, nextCorrect, nextSaveNew, nextUpdate, nextUse, normalizeSkillName,
  pageRefOf, parseSkillRef, refOfPageRef, refOfSlug, resolveSkillOwner, sanitizeSkillTags, skillKey,
  skillSlug, stripManagedFrontmatter, whenToUseSection,
  type SkillNext, type SkillRef,
} from './skill_namespace.ts'

/**
 * The authenticated identity of the session that calls a tool. Set by the core, never by a model.
 * `jobSkillPolicy` is the resolved profile of a restricted job identity; the core sets it, and an
 * absent value (a non-job or no-row identity) keeps today's behaviour.
 */
export type SkillCaller = { agentId: string; host?: string; jobSkillPolicy?: JobSkillPolicy }
export type SkillReply = { body: Record<string, unknown>; isError: boolean }

// All skill writes start unverified. Brain is responsible for verification.
const SKILL_AUTHORITY = 'unverified'
const AUTHORITY_RANK: Readonly<Record<string, number>> = { unverified: 0, advisory: 1, verified: 2, authoritative: 3 }
const BACKEND = 'brain-notepad'
const CORRECTION_TAG = 'correction'
const HOST_RE = /^[a-z0-9][a-z0-9.-]{0,252}$/
// Each save path takes only these caller fields; a field of another path is refused (bad_args).
// No other caller value reaches a page: see buildPage for what each path sends to the brain.
// `corrects` is not an update field: a correction is a new page (correct path), and an update
// keeps the stored target. A target that exists when its correction is created is older than the
// correction, so `supersedes` links can never form a cycle.
type SavePath = 'create' | 'correct' | 'update'
const SAVE_PATH_FIELDS: Readonly<Record<SavePath, ReadonlySet<string>>> = {
  create: new Set(['name', 'body', 'tags', 'different_because']),
  correct: new Set(['name', 'body', 'tags', 'corrects']),
  update: new Set(['name', 'body', 'tags', 'expected_body_etag']),
}
const SAVE_KEYS: ReadonlySet<string> = new Set(Object.values(SAVE_PATH_FIELDS).flatMap((fields) => [...fields]))

/** Every `error` code that the skill tools return (docs/skill-namespaces.md, "Error codes"). */
export const SKILL_ERROR_CODES = [
  'bad_args', 'bad_name', 'bad_ref', 'unauthenticated', 'owner_reserved', 'owner_invalid', 'exists', 'similar_exists',
  'conflict', 'not_owner', 'not_found', 'ambiguous_name', 'too_large', 'config_unavailable', 'use_skill_tool',
  'source_not_allowed', 'environment_not_allowed', 'brain_unavailable', 'secret_detected',
  'corrects_not_allowed', 'cross_owner_supersede_not_allowed',
] as const
const GET_KEYS: ReadonlySet<string> = new Set(['name', 'section'])
/** The brain authority fields (authority.py AUTHORITY_FIELDS) that a new page clears; null clears. */
const NEW_PAGE_CLEARS: Readonly<Record<string, null>> = Object.freeze({ superseded_by: null, valid_from: null, valid_until: null, fresh_until: null })
const RELATION_ORDER = ['fleet', 'own', 'legacy', 'other'] as const

type Relation = typeof RELATION_ORDER[number]

type PageView = {
  ref: SkillRef
  slug: string
  status: string
  authority: string
  updated_at?: string
  environment?: string
  body_etag?: string
  body_sha256?: string
  supersedes: SkillRef[]
  superseded_by: string[]
  frontmatter: Record<string, any>
  score?: number
  body_bytes?: number
}

type MetaRead = { ok: true; page?: PageView } | { ok: false; error: string }
type SearchRead = { ok: true; pages: PageView[]; truncated: boolean } | { ok: false; error: string }

type SaveInput = {
  ref?: SkillRef
  name: string
  normalizedFrom?: string
  body: string
  tags: unknown
  expectedEtag?: string
  corrects?: SkillRef
  differentBecause?: string
}

type SaveCtx = {
  caller: SkillCaller
  policy: SkillPolicy
  target: SkillRef
  input: SaveInput
  tags: string[]
  tagsRemoved: string[]
}

type PageBuild = { payload: Record<string, unknown>; sha256: string; tags: string[] }

export type RecallFilters = { mode: string; statuses: string[]; extra: Record<string, unknown> }
/** One skills row of a default recall: the JSON row of the result and the page size for the text result. */
export type RecallSkillRow = { row: Record<string, unknown>; bytes?: number }
export type RecallSkills = { ok: true; rows: RecallSkillRow[] } | { ok: false; error: string }
/** What a get returns of a body: at most `maxChars` with a capped section list, or the named section. */
type GetView = ViewLimits & { section?: string }

export type SkillToolsOpts = {
  io: BrainPageIo
  skillSource: string
  /** Every environment callers may read; skill reads cross all of them. Undefined: no filter ("*"). */
  environments: string[] | undefined
  canRead: boolean
  canWrite: boolean
  environmentAllowed: (environment: string) => boolean
  runtimeConfigResolver?: Pick<RuntimeConfigResolver, 'readConfiguration'> | null
}

type Level = 'info' | 'warn'
const LEVELS: Record<string, number> = { debug: 10, info: 20, warn: 30, error: 40 }
const THRESHOLD = LEVELS[process.env.LOG_LEVEL ?? 'info'] ?? LEVELS.info

function log(level: Level, event: string, fields: Record<string, unknown>): void {
  if (LEVELS[level] < THRESHOLD) return
  const kv = Object.entries(fields).filter(([, v]) => v !== undefined).map(([k, v]) => `${k}=${JSON.stringify(v)}`).join(' ')
  console.error(`${new Date().toISOString()} ${level} [skill-tools] ${event}${kv ? ' ' + kv : ''}`)
}

/** Log one refused Brain write. The line holds the secret class only, never the value. */
export function logSecretRefusal(tool: string, agentId: string | undefined, secretClass: string): void {
  log('warn', 'brain_write_secret_refused', { tool, agent_id: agentId, secret_class: secretClass })
}

function fail(code: string, detail?: string, extra: Record<string, unknown> = {}): SkillReply {
  return { body: { ok: false, error: code, ...(detail ? { detail } : {}), ...extra }, isError: true }
}

function ok(body: Record<string, unknown>): SkillReply {
  return { body: { ok: true, ...body }, isError: false }
}

function sha256Hex(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function sameRef(a: SkillRef, b: SkillRef): boolean {
  return a.category === b.category && a.name === b.name
}

/**
 * A restricted job identity (profile `allow_skill_correct: false`) cannot correct another owner's
 * skill or carry a cross-owner supersede: an unverified correction hides the original in recall
 * (dropSuperseded, equal rank). Absent policy (a non-job or no-row identity) returns false.
 */
function skillCorrectBlocked(caller: SkillCaller): boolean {
  return caller.jobSkillPolicy?.allowCorrect === false
}

function rank(authority: string): number {
  return AUTHORITY_RANK[authority] ?? 0
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === 'string') : []
}

/** A brain page, metadata or search row seen as a skill page; undefined for any other page. */
function pageView(raw: any, skillSource: string): PageView | undefined {
  const ref = refOfSlug(raw?.slug)
  if (!ref) return undefined
  return {
    ref,
    slug: raw.slug,
    status: typeof raw.status === 'string' ? raw.status : 'active',
    authority: typeof raw.authority === 'string' ? raw.authority : SKILL_AUTHORITY,
    updated_at: raw.updated_at,
    environment: typeof raw.environment === 'string' ? raw.environment : undefined,
    body_etag: raw.body_etag,
    body_sha256: raw.body_sha256,
    supersedes: strings(raw.supersedes).map((value) => refOfPageRef(value, skillSource)).filter((r): r is SkillRef => !!r),
    superseded_by: strings(raw.superseded_by),
    frontmatter: raw.frontmatter && typeof raw.frontmatter === 'object' ? raw.frontmatter : {},
    score: typeof raw.score === 'number' ? raw.score : undefined,
    body_bytes: typeof raw.body_bytes === 'number' ? raw.body_bytes : undefined,
  }
}

function relationOf(ref: SkillRef, owner: string | undefined): Relation {
  if (ref.category === FLEET_CATEGORY) return 'fleet'
  if (ref.category === LEGACY_CATEGORY) return 'legacy'
  return ref.category === owner ? 'own' : 'other'
}

/** Drop each page that another collected active page supersedes with equal or higher authority. */
export function dropSuperseded<T extends Pick<PageView, 'ref' | 'status' | 'authority' | 'supersedes'>>(pages: T[]): T[] {
  return pages.filter((page) => !pages.some((other) => other !== page && other.status === 'active'
    && other.supersedes.some((ref) => sameRef(ref, page.ref)) && rank(other.authority) >= rank(page.authority)))
}

/** Verified before unverified, then newer. */
function byAuthorityThenNewest(a: PageView, b: PageView): number {
  return rank(b.authority) - rank(a.authority) || String(b.updated_at ?? '').localeCompare(String(a.updated_at ?? ''))
}

function dedupeBySlug(pages: (PageView | undefined)[]): PageView[] {
  const seen = new Map<string, PageView>()
  for (const page of pages) if (page && !seen.has(page.slug)) seen.set(page.slug, page)
  return [...seen.values()]
}

/** One summary line: the first prose line under `## When to use`, else the first prose line; scrubbed; whole code points. */
export function skillSummaryLine(body: string, maxChars: number): string {
  return cutText(skillSummary(whenToUseSection(body) ?? body), maxChars)
}

export class SkillTools {
  constructor(private readonly opts: SkillToolsOpts) {}

  listTools(): any[] {
    return [
      {
        name: 'a2a_skill_save',
        description:
          'Save a skill (procedure) in your own category. Create-only: an existing name returns exists. ' +
          'To change your skill pass expected_body_etag. To change another owner\'s skill pass corrects. ' +
          'If ok is false, do one call from next. Returns {ok, ref, body_etag, missing_sections}.',
        inputSchema: {
          type: 'object', additionalProperties: false,
          properties: {
            name: { type: 'string', description: 'Lower-case words with hyphens, e.g. forgejo-list-ci-contexts. fleet/<name> is for curators.' },
            body: { type: 'string', description: 'Markdown procedure. Secret-shaped content is refused.' },
            tags: { type: 'array', items: { type: 'string' }, description: 'Optional, e.g. model:<id>, task:<id>.' },
            expected_body_etag: { type: 'string', description: 'body_etag from a2a_skill_get. Updates your own skill.' },
            corrects: { type: 'string', description: 'Ref of another owner\'s skill that this save replaces, e.g. legacy/code-review.' },
            different_because: { type: 'string', description: 'One sentence. Saves after a similar_exists result.' },
          },
          required: ['name', 'body'],
        },
      },
      {
        name: 'a2a_skill_get',
        description:
          'Get a skill by name or ref (<owner>/<name>). A bare name resolves fleet, then your own, then legacy, ' +
          'then other owners. Returns {ok, ref, body, tags, authority, body_etag}; a long body is cut.',
        inputSchema: {
          type: 'object', additionalProperties: false,
          properties: {
            name: { type: 'string', description: 'Skill name, or an exact ref from a2a_recall.' },
            section: { type: 'string', description: 'Heading from sections, or "all".' },
          },
          required: ['name'],
        },
      },
    ]
  }

  // ── a2a_skill_save ──────────────────────────────────────────────────────

  async save(args: Record<string, any>, caller: SkillCaller | undefined): Promise<SkillReply> {
    const unknown = Object.keys(args).filter((key) => !SAVE_KEYS.has(key))
    if (unknown.length) return this.refuse('a2a_skill_save', caller, fail('bad_args', `unknown field: ${unknown.join(', ')}`))
    const path: SavePath = args.expected_body_etag !== undefined ? 'update' : args.corrects !== undefined ? 'correct' : 'create'
    const misplaced = Object.keys(args).filter((key) => !SAVE_PATH_FIELDS[path].has(key))
    if (misplaced.length) return this.refuse('a2a_skill_save', caller, fail('bad_args', `${misplaced.join(', ')} is not used with ${path === 'update' ? 'expected_body_etag' : path === 'correct' ? 'corrects' : 'a create'}`))
    if (!caller || typeof caller.agentId !== 'string' || !AGENT_ID_RE.test(caller.agentId)) {
      return this.refuse('a2a_skill_save', caller, fail('unauthenticated', 'the core supplied no authenticated agent id; skills are not saved without one'))
    }
    // A restricted job identity never takes the correct path: it writes nothing and never supersedes
    // another owner's skill. The create and the update-own paths stay unchanged for it.
    if (skillCorrectBlocked(caller) && path === 'correct') {
      return this.refuse('a2a_skill_save', caller, fail('corrects_not_allowed'))
    }
    if (!this.opts.canWrite) return fail('source_not_allowed', this.opts.skillSource)
    const read = await this.policy(caller)
    const parsed = this.parseSave(args, read.policy)
    if (!parsed.ok) return this.refuse('a2a_skill_save', caller, parsed.reply)
    const secretClass = matchedSecretClass(parsed.input.body)
    if (secretClass) {
      logSecretRefusal('a2a_skill_save', caller.agentId, secretClass)
      return fail('secret_detected', undefined, { secret_class: secretClass })
    }
    const owner = resolveSkillOwner(caller.agentId, read.policy.ownerRules)
    if (!owner.ok) return this.refuse('a2a_skill_save', caller, fail(owner.error, caller.agentId))
    const target: SkillRef = parsed.input.ref ?? { category: owner.owner, name: parsed.input.name }
    const denied = this.writeDenied(target, owner.owner, caller, read)
    if (denied) return this.refuse('a2a_skill_save', caller, denied)
    if (!this.opts.environmentAllowed(read.policy.writeEnvironment)) {
      return fail('environment_not_allowed', read.policy.writeEnvironment)
    }
    const tags = sanitizeSkillTags(parsed.input.tags, {
      fleet: target.category === FLEET_CATEGORY, maxTags: read.policy.maxTags, maxTagChars: read.policy.maxTagChars,
      author: caller.agentId, owner: target.category, host: hostOf(caller),
    })
    if (!tags.ok) return this.refuse('a2a_skill_save', caller, fail('bad_args', tags.detail))
    const ensured = await this.opts.io.ensureSource(this.opts.skillSource)
    if (!ensured.ok) return this.brainFail(ensured.error)
    const ctx: SaveCtx = { caller, policy: read.policy, target, input: parsed.input, tags: tags.value.tags, tagsRemoved: tags.value.removed }
    if (path === 'update') return this.update(ctx)
    if (path === 'correct') return this.correct(ctx)
    return this.create(ctx)
  }

  private parseSave(args: Record<string, any>, policy: SkillPolicy): { ok: true; input: SaveInput } | { ok: false; reply: SkillReply } {
    const bad = (code: string, detail: string) => ({ ok: false as const, reply: fail(code, detail) })
    if (typeof args.name !== 'string' || !args.name.trim()) return bad('bad_args', 'name required')
    if (typeof args.body !== 'string' || !args.body.trim()) return bad('bad_args', 'body required')
    const body = args.body.trim()
    const bytes = Buffer.byteLength(body, 'utf8')
    if (bytes > policy.maxBodyBytes) return bad('too_large', `body is ${bytes} bytes; the limit is ${policy.maxBodyBytes}`)
    const input: SaveInput = { name: '', body, tags: args.tags }
    const name = args.name.trim()
    if (name.includes('/')) {
      const ref = parseSkillRef(name, policy.nameMaxChars)
      if (!ref.ok) return bad('bad_ref', ref.detail)
      input.ref = ref.value
      input.name = ref.value.name
    } else {
      const normalized = normalizeSkillName(name, policy.nameMaxChars)
      if (!normalized.ok) return bad('bad_name', normalized.detail)
      input.name = normalized.value.name
      input.normalizedFrom = normalized.value.normalizedFrom
    }
    if (args.expected_body_etag !== undefined) {
      if (!etagDigest(args.expected_body_etag)) return bad('bad_args', 'expected_body_etag must be a body_etag from a2a_skill_get')
      input.expectedEtag = String(args.expected_body_etag).trim()
    }
    if (args.corrects !== undefined) {
      const ref = typeof args.corrects === 'string' ? parseSkillRef(args.corrects.trim(), policy.nameMaxChars) : { ok: false as const, detail: 'corrects must be a ref string' }
      if (!ref.ok) return bad('bad_ref', ref.detail)
      input.corrects = ref.value
    }
    if (args.different_because !== undefined) {
      const reason = typeof args.different_because === 'string' ? args.different_because.trim() : ''
      if (!reason || reason.length > policy.reasonMaxChars || /[\u0000-\u0008\u000b-\u001f\u007f]/.test(reason)) {
        return bad('bad_args', `different_because is 1 to ${policy.reasonMaxChars} printable characters`)
      }
      input.differentBecause = reason
    }
    return { ok: true, input }
  }

  /** Who may write the target category. Returns a refusal, or undefined when the write may go on. */
  private writeDenied(target: SkillRef, owner: string, caller: SkillCaller, read: SkillPolicyRead): SkillReply | undefined {
    if (target.category === FLEET_CATEGORY) {
      if (read.policy.curators.includes(caller.agentId)) return undefined
      if (read.source === 'unavailable') return fail('config_unavailable', 'the curator list cannot be read now; retry later')
      return fail('not_owner', 'only a curator writes category fleet. Save in your own category or correct the fleet skill.', { next: [nextCorrect(target)] })
    }
    if (target.category === owner) return undefined
    return fail('not_owner', `the skill ${formatRef(target)} has another owner. Save a correction in your own category.`, { next: [nextCorrect(target)] })
  }

  private async create(c: SaveCtx): Promise<SkillReply> {
    const name = c.target.name
    const foreign = c.target.category !== FLEET_CATEGORY // a curator deliberately writes a fleet copy of a name
    const mode = c.policy.similarMode
    const similarWanted = foreign && mode !== 'off' && !(mode === 'confirm' && c.input.differentBecause)
    const none: MetaRead = { ok: true }
    const [own, fleet, legacy, others, similar] = await Promise.all([
      this.metadata(c.target),
      foreign ? this.metadata({ category: FLEET_CATEGORY, name }) : none,
      foreign ? this.metadata({ category: LEGACY_CATEGORY, name }) : none,
      foreign ? this.keySearch(name, c.policy.otherScanLimit) : undefined,
      similarWanted ? this.similarSearch(name, c.input.body, c.policy) : undefined,
    ])
    const failed = [own, fleet, legacy].find((r): r is { ok: false; error: string } => !r.ok)
    if (failed) return this.brainFail(failed.error)
    const build = this.buildPage(c, {})
    // An archived own page is a tombstone: a create replaces it and never reports it as existing.
    const archived = own.ok && own.page?.status === 'archived' ? own.page : undefined
    if (own.ok && own.page && !archived) return this.ownExists(c, own.page, build)
    const exact = this.foreignExact(c, [fleet.ok ? fleet.page : undefined, legacy.ok ? legacy.page : undefined, ...(others?.ok ? others.pages : [])])
    if (exact.length) return this.existsReply(c, exact)
    const checks: Record<string, unknown> = { ...this.othersCheck(foreign, others) }
    const similarHits = this.similarHits(c, similar, checks)
    if (similarHits.length && (mode === 'confirm' || mode === 'block')) return this.similarReply(c, similarHits)
    if (similarHits.length) checks.similar = await this.candidates(similarHits, c, 'similar')
    return this.writeNew(c, build, checks, archived)
  }

  private othersCheck(foreign: boolean, others: SearchRead | undefined): Record<string, unknown> {
    if (!foreign || !others) return {}
    if (!others.ok) return { others_check: 'skipped', others_error: others.error }
    return { others_check: others.truncated ? 'truncated' : 'complete' }
  }

  /** Similar pages over the threshold, excluding the caller's own target. Records the check state. */
  private similarHits(c: SaveCtx, similar: SearchRead | undefined, checks: Record<string, unknown>): PageView[] {
    const mode = c.policy.similarMode
    if (c.target.category === FLEET_CATEGORY || mode === 'off') { checks.similar_check = 'off'; return [] }
    if (!similar) { checks.similar_check = 'passed'; checks.different_because = c.input.differentBecause; return [] }
    if (!similar.ok) {
      log('warn', 'skill_similar_check_skipped', { agent_id: c.caller.agentId, error: similar.error })
      checks.similar_check = 'skipped'
      checks.similar_error = similar.error
      return []
    }
    const hits = similar.pages
      .filter((page) => page.slug !== skillSlug(c.target) && page.status === 'active' && (page.score ?? 0) >= c.policy.similarThreshold)
      .slice(0, c.policy.similarCandidates)
    checks.similar_check = hits.length ? (mode === 'warn' ? 'warned' : 'hit') : 'clear'
    return hits
  }

  /** Active pages with the same name in other categories, minus pages that a collected page supersedes. */
  private foreignExact(c: SaveCtx, pages: (PageView | undefined)[]): PageView[] {
    const targetSlug = skillSlug(c.target)
    const same = dedupeBySlug(pages).filter((page) => page.slug !== targetSlug && page.ref.name === c.target.name && page.status === 'active')
    return dropSuperseded(same)
  }

  private async ownExists(c: SaveCtx, page: PageView, build: PageBuild): Promise<SkillReply> {
    if (page.body_sha256 === build.sha256) return this.unchangedReply(c, page)
    const candidates = await this.candidates([page], c, 'exact')
    return fail('exists', 'A skill with this name exists in your category. Use it, or update it with its body_etag.', {
      candidates,
      next: [nextUse(page.ref), nextUpdate(saveNameOf(c), page.body_etag ?? '')],
    })
  }

  private async existsReply(c: SaveCtx, pages: PageView[]): Promise<SkillReply> {
    const owner = this.ownerOf(c.caller, c.policy)
    const sorted = [...pages].sort((a, b) => RELATION_ORDER.indexOf(relationOf(a.ref, owner)) - RELATION_ORDER.indexOf(relationOf(b.ref, owner)) || byAuthorityThenNewest(a, b))
    const first = sorted[0]
    const candidates = await this.candidates(sorted.slice(0, c.policy.candidatesMax), c, 'exact')
    return fail('exists', `A skill with this name exists in category ${first.ref.category}. A different procedure needs a different name.`, {
      candidates, next: [nextUse(first.ref), nextCorrect(first.ref)],
    })
  }

  private async similarReply(c: SaveCtx, hits: PageView[]): Promise<SkillReply> {
    const candidates = await this.candidates(hits, c, 'similar')
    const blocked = c.policy.similarMode === 'block'
    const next: SkillNext[] = blocked ? [nextUse(hits[0].ref)] : [nextUse(hits[0].ref), nextSaveNew(saveNameOf(c))]
    const detail = blocked
      ? 'A similar skill exists. Use it.'
      : 'A similar skill exists. Use it, or save again with different_because if your procedure is different.'
    return fail('similar_exists', detail, { candidates, next })
  }

  private async update(c: SaveCtx): Promise<SkillReply> {
    const own = await this.metadata(c.target)
    if (!own.ok) return this.brainFail(own.error)
    if (!own.page) return this.updateMissing(c)
    // An update keeps the stored correction target, the status and the environment of the page.
    const corrects = storedRef(own.page.frontmatter.corrects, c.policy.nameMaxChars)
    // A restricted job identity cannot re-assert a cross-owner supersede that a stored correction
    // carries. It could never have created such a page (correct is blocked), so a plain own page
    // with no stored correction updates unchanged.
    if (skillCorrectBlocked(c.caller) && corrects && corrects.category !== c.target.category) {
      return this.refuse('a2a_skill_save', c.caller, fail('cross_owner_supersede_not_allowed'))
    }
    const environment = own.page.environment ?? c.policy.writeEnvironment
    if (!this.opts.environmentAllowed(environment)) return fail('environment_not_allowed', environment)
    const build = this.buildPage(c, { corrects, current: own.page })
    const outcome = await this.opts.io.writePage(build.payload, { ifMatch: c.input.expectedEtag! })
    if (outcome.kind === 'saved') return this.savedReply(c, outcome.page, outcome.bodyEtag, build, { updated: true }, corrects)
    if (outcome.kind === 'error') return this.brainFail(outcome.error)
    const current = outcome.current?.slug ? pageView(outcome.current, this.opts.skillSource) : undefined
    if (!current) return fail('not_found', `no skill ${formatRef(c.target)} to update`)
    return fail('conflict', outcome.detail, {
      current: conflictView(outcome.current!),
      next: [nextUse(current.ref), nextUpdate(saveNameOf(c), current.body_etag ?? '')],
    })
  }

  /** The caller sent an etag for a name it does not own: find whose page carries that etag. */
  private async updateMissing(c: SaveCtx): Promise<SkillReply> {
    const digest = etagDigest(c.input.expectedEtag)
    const name = c.target.name
    const [fleet, legacy, others] = await Promise.all([
      this.metadata({ category: FLEET_CATEGORY, name }),
      this.metadata({ category: LEGACY_CATEGORY, name }),
      this.keySearch(name, c.policy.otherScanLimit),
    ])
    const failed = [fleet, legacy].find((r): r is { ok: false; error: string } => !r.ok)
    if (failed) return this.brainFail(failed.error)
    const pages = dedupeBySlug([fleet.ok ? fleet.page : undefined, legacy.ok ? legacy.page : undefined, ...(others.ok ? others.pages : [])])
    const holder = pages.find((page) => page.body_sha256 === digest)
    if (holder) {
      return fail('not_owner', `the skill ${formatRef(holder.ref)} has another owner. Save a correction in your own category.`, {
        candidates: await this.candidates([holder], c, 'exact'), next: [nextCorrect(holder.ref)],
      })
    }
    return fail('not_found', `no skill ${formatRef(c.target)} carries that body_etag. Save without expected_body_etag to create it.`,
      others.ok ? {} : { others_check: 'skipped', others_error: others.error })
  }

  /**
   * A correction is a new page in the caller's category. Like a create, it replaces the caller's own
   * archived page of the name and reports an active own page as exists or unchanged.
   */
  private async correct(c: SaveCtx): Promise<SkillReply> {
    const target = c.input.corrects!
    const refused = await this.correctionRefusal(c, target)
    if (refused) return refused
    const own = await this.metadata(c.target)
    if (!own.ok) return this.brainFail(own.error)
    const build = this.buildPage(c, { corrects: target })
    const archived = own.page?.status === 'archived' ? own.page : undefined
    if (own.page && !archived) return this.ownExists(c, own.page, build)
    return this.writeNew(c, build, {}, archived)
  }

  /**
   * The one check of a correction target (the correct path is the only path that sets a new
   * `corrects`, and so `supersedes`): another category, the same name, an existing page that is not
   * archived. Undefined = allowed.
   */
  private async correctionRefusal(c: SaveCtx, target: SkillRef): Promise<SkillReply | undefined> {
    if (target.category === c.target.category) {
      return fail('bad_args', 'corrects names a skill in your own category; update it with expected_body_etag')
    }
    if (target.name !== c.target.name) {
      return fail('bad_args', `a correction keeps the name of the skill it corrects: ${target.name}`)
    }
    const page = await this.metadata(target)
    if (!page.ok) return this.brainFail(page.error)
    if (!page.page || page.page.status === 'archived') return fail('not_found', `no skill ${formatRef(target)} to correct`)
    return undefined
  }

  /**
   * Create-only write, or a conditional write over the caller's own archived page. A lost race reads
   * as unchanged (same text) or exists (other text); a changed archived page is a conflict.
   */
  private async writeNew(c: SaveCtx, build: PageBuild, checks: Record<string, unknown>, archived?: PageView): Promise<SkillReply> {
    if (archived && !archived.body_etag) return this.brainFail('archived page metadata omitted body_etag')
    const condition: WriteCondition = archived ? { ifMatch: archived.body_etag! } : { ifNoneMatch: true }
    const outcome = await this.opts.io.writePage(build.payload, condition)
    if (outcome.kind === 'saved') {
      const extra = { created: true, ...(archived ? { replaced_archived: true } : {}), ...checks }
      return this.savedReply(c, outcome.page, outcome.bodyEtag, build, extra, c.input.corrects)
    }
    if (outcome.kind === 'error') return this.brainFail(outcome.error)
    const current = outcome.current?.slug ? pageView(outcome.current, this.opts.skillSource) : undefined
    if (!current) return this.brainFail(`precondition failed without a page: ${outcome.detail}`)
    if (current.status === 'archived') return fail('conflict', 'the archived page of this name changed during the save; save again')
    return this.ownExists(c, current, build)
  }

  /**
   * Build the page of one write. What reaches the brain, by path:
   *  - create: name, body, sanitized tags, different_because.
   *  - correct: name, body, sanitized tags, supersedes = the one target that passed correctionRefusal.
   *  - update: name, body, sanitized tags, supersedes = the stored target (else an explicit empty
   *    list); status and environment stay those of the current page (the environment is checked).
   * The tool alone sets slug, source, title, type, authority, owner, author, skill_ref,
   * skill_key and the core tags. The brain keeps every authority field that a write omits
   * (api.py _page_store_payload), so a new page (create, correct) sends superseded_by, valid_from,
   * valid_until and fresh_until as null: a replaced archived page keeps none of them (review 8860
   * F3). An update omits them and keeps the stored values.
   */
  private buildPage(c: SaveCtx, plan: { corrects?: SkillRef; current?: PageView }): PageBuild {
    const authority = SKILL_AUTHORITY
    const status = plan.current?.status ?? 'active'
    const environment = plan.current?.environment ?? c.policy.writeEnvironment
    const supersedes = plan.corrects ? [pageRefOf(plan.corrects, this.opts.skillSource)] : []
    const tags = plan.corrects && !c.tags.includes(CORRECTION_TAG) ? [CORRECTION_TAG, ...c.tags] : c.tags
    const frontmatter: Record<string, unknown> = {
      kind: 'skillpack',
      name: c.target.name,
      skill_ref: formatRef(c.target),
      skill_key: skillKey(c.target.name),
      owner: c.target.category,
      author: c.caller.agentId,
      brain_environment: environment,
      brain_status: status,
      brain_authority: authority,
      tags,
      supersedes,
      corrects: plan.corrects ? formatRef(plan.corrects) : undefined,
      different_because: c.input.differentBecause,
    }
    const markdown = managedMarkdown(c.input.body, frontmatter)
    const payload: Record<string, unknown> = {
      slug: skillSlug(c.target),
      body: markdown,
      source_id: this.opts.skillSource,
      title: c.target.name,
      type: 'skillpack',
      environment,
      status,
      authority,
      // Always explicit: the brain would otherwise keep the supersedes of the current page.
      supersedes,
      ...(plan.current ? {} : NEW_PAGE_CLEARS),
      frontmatter: Object.fromEntries(Object.entries(frontmatter).filter(([, v]) => v !== undefined && !(Array.isArray(v) && !v.length))),
    }
    return { payload, sha256: sha256Hex(markdown), tags }
  }

  private savedReply(c: SaveCtx, page: Record<string, any>, bodyEtag: string | undefined, build: PageBuild, extra: Record<string, unknown>, corrects: SkillRef | undefined): SkillReply {
    log('info', 'skill_saved', { agent_id: c.caller.agentId, ref: formatRef(c.target), created: extra.created === true })
    return ok({
      ref: formatRef(c.target),
      name: c.target.name,
      owner: c.target.category,
      author: c.caller.agentId,
      slug: page.slug ?? skillSlug(c.target),
      source: page.source_id ?? this.opts.skillSource,
      environment: page.environment ?? c.policy.writeEnvironment,
      authority: page.authority,
      status: page.status,
      body_etag: bodyEtag,
      updated_at: page.updated_at,
      tags: build.tags,
      backend: BACKEND,
      ...saveReceipt(c.input.body, c.policy.requiredSections, sectionLimits(c.policy)),
      ...(corrects ? { corrects: formatRef(corrects) } : {}),
      ...(c.input.normalizedFrom ? { name_normalized_from: c.input.normalizedFrom } : {}),
      ...(c.tagsRemoved.length ? { tags_removed: c.tagsRemoved } : {}),
      ...extra,
    })
  }

  private unchangedReply(c: SaveCtx, page: PageView): SkillReply {
    return ok({
      unchanged: true,
      ref: formatRef(page.ref),
      name: page.ref.name,
      owner: page.ref.category,
      slug: page.slug,
      source: this.opts.skillSource,
      body_etag: page.body_etag,
      updated_at: page.updated_at,
      backend: BACKEND,
      ...saveReceipt(c.input.body, c.policy.requiredSections, sectionLimits(c.policy)),
      ...(c.input.normalizedFrom ? { name_normalized_from: c.input.normalizedFrom } : {}),
    })
  }

  // ── a2a_skill_get ───────────────────────────────────────────────────────

  async get(args: Record<string, any>, caller: SkillCaller | undefined): Promise<SkillReply> {
    const unknown = Object.keys(args).filter((key) => !GET_KEYS.has(key))
    if (unknown.length) return this.refuse('a2a_skill_get', caller, fail('bad_args', `unknown field: ${unknown.join(', ')}`))
    if (typeof args.name !== 'string' || !args.name.trim()) return this.refuse('a2a_skill_get', caller, fail('bad_args', 'name required'))
    const section = parseSectionArg(args.section)
    if (!section.ok) return this.refuse('a2a_skill_get', caller, fail('bad_args', section.detail))
    if (!this.opts.canRead) return fail('source_not_allowed', this.opts.skillSource)
    const read = await this.policy(caller)
    const view: GetView = { maxChars: read.policy.skillGetMaxChars, ...sectionLimits(read.policy), section: section.section }
    const name = args.name.trim()
    if (name.includes('/')) {
      const ref = parseSkillRef(name, read.policy.nameMaxChars)
      if (!ref.ok) return this.refuse('a2a_skill_get', caller, fail('bad_ref', ref.detail))
      return this.getExact(ref.value, read.policy, view)
    }
    return this.getBare(name, this.ownerOf(caller, read.policy), read.policy, view)
  }

  private async getExact(ref: SkillRef, policy: SkillPolicy, view: GetView): Promise<SkillReply> {
    const page = await this.fullPage(ref)
    if (!page.ok) return this.brainFail(page.error)
    if (!page.raw) return this.notFound(ref.name, policy)
    if (page.raw.status === 'archived') return fail('not_found', `${formatRef(ref)} is archived`, { status: 'archived' })
    if (page.raw.status === 'superseded') {
      const next = strings(page.raw.superseded_by).map((value) => refOfPageRef(value, this.opts.skillSource)).find(Boolean)
      const followed = next ? await this.fullPage(next) : undefined
      if (followed?.ok && followed.raw && followed.raw.status !== 'archived') {
        return this.pageReply(followed.raw, { redirected_from: formatRef(ref) }, view)
      }
    }
    return this.pageReply(page.raw, {}, view)
  }

  private async getBare(input: string, owner: string | undefined, policy: SkillPolicy, view: GetView): Promise<SkillReply> {
    const legacyName = legacySlugName(input)
    const normalized = normalizeSkillName(input, policy.nameMaxChars)
    if (!legacyName && !normalized.ok) return fail('bad_name', normalized.detail)
    const name = normalized.ok ? normalized.value.name : undefined
    const none: MetaRead = { ok: true }
    const [fleet, own, legacy, others] = await Promise.all([
      name ? this.metadata({ category: FLEET_CATEGORY, name }) : none,
      name && owner ? this.metadata({ category: owner, name }) : none,
      legacyName && LEGACY_NAME_RE.test(legacyName) ? this.metadata({ category: LEGACY_CATEGORY, name: legacyName }) : none,
      name ? this.keySearch(name, policy.otherScanLimit) : undefined,
    ])
    const failed = [fleet, own, legacy].find((r): r is { ok: false; error: string } => !r.ok)
    if (failed) return this.brainFail(failed.error)
    const othersCheck = !others ? {} : !others.ok ? { others_check: 'skipped', others_error: others.error }
      : others.truncated ? { others_check: 'truncated' } : {}
    // keySearch returns only pages of this name (its one name filter).
    const found = dedupeBySlug([fleet.ok ? fleet.page : undefined, own.ok ? own.page : undefined, legacy.ok ? legacy.page : undefined,
      ...(others?.ok ? others.pages : [])])
    const live = dropSuperseded(found.filter((page) => page.status === 'active'))
    const pick = (relation: Relation) => live.filter((page) => relationOf(page.ref, owner) === relation)
    const first = pick('fleet')[0] ?? pick('own')[0] ?? pick('legacy')[0]
    if (first) return this.replyWithBody(first.ref, othersCheck, view)
    const rest = pick('other').sort(byAuthorityThenNewest)
    if (rest.length === 1) return this.replyWithBody(rest[0].ref, othersCheck, view)
    if (rest.length > 1) {
      const shown = rest.slice(0, policy.candidatesMax)
      return fail('ambiguous_name', `${rest.length} skills of other owners have this name. Get one by its ref.`, {
        candidates: shown.map((page) => this.candidateRow(page, owner, 'exact')), next: shown.map((page) => nextUse(page.ref)), ...othersCheck,
      })
    }
    return this.notFound(name ?? legacyName, policy, othersCheck)
  }

  private async replyWithBody(ref: SkillRef, extra: Record<string, unknown>, view: GetView): Promise<SkillReply> {
    const page = await this.fullPage(ref)
    if (!page.ok) return this.brainFail(page.error)
    if (!page.raw) return fail('not_found', `${formatRef(ref)} was removed during the read`, extra)
    return this.pageReply(page.raw, extra, view)
  }

  /**
   * The get result. A body over the limit is cut and lists its sections; `section` returns one
   * section. A partial body has no body_etag, so it can never be sent back as a complete update.
   */
  private pageReply(raw: Record<string, any>, extra: Record<string, unknown>, get: GetView): SkillReply {
    const page = pageView(raw, this.opts.skillSource)!
    const fm = page.frontmatter
    const legacy = page.ref.category === LEGACY_CATEGORY
    const body = stripManagedFrontmatter(typeof raw.body === 'string' ? raw.body : '')
    const shown = viewMarkdown(body, get, get.section)
    if (!shown.ok) return fail('bad_args', shown.detail)
    const whole = shown.view.kind === 'whole'
    return ok({
      ref: formatRef(page.ref),
      name: legacy ? (fm.name ?? raw.title ?? page.ref.name) : page.ref.name,
      owner: page.ref.category,
      author: typeof fm.author === 'string' ? fm.author : null,
      body: shown.view.kind === 'whole' ? body : shown.view.text,
      tags: strings(fm.tags),
      authority: page.authority,
      status: page.status,
      updated_at: page.updated_at,
      body_etag: whole ? page.body_etag : undefined,
      corrects: typeof fm.corrects === 'string' ? fm.corrects : null,
      source: this.opts.skillSource,
      slug: page.slug,
      backend: BACKEND,
      ...viewFields(shown.view),
      ...extra,
    })
  }

  private async notFound(name: string, policy: SkillPolicy, extra: Record<string, unknown> = {}): Promise<SkillReply> {
    if (policy.notFoundSimilar === 0) return fail('not_found', undefined, extra)
    const similar = await this.search({ q: name, mode: 'semantic', limit: policy.notFoundSimilar })
    if (!similar.ok) return fail('not_found', undefined, { similar_error: similar.error, ...extra })
    return fail('not_found', undefined, { similar: similar.pages.map((page) => this.candidateRow(page, undefined, 'similar')), ...extra })
  }

  // ── a2a_recall (skills part) ────────────────────────────────────────────

  /** `read` is the policy that the caller already read for this call; else it is read here. */
  async recall(query: string, filters: RecallFilters, caller: SkillCaller | undefined, read?: SkillPolicyRead): Promise<RecallSkills> {
    if (!this.opts.canRead) return { ok: false, error: `source_not_allowed: ${this.opts.skillSource}` }
    read ??= await this.policy(caller)
    const owner = this.ownerOf(caller, read.policy)
    const found = await this.search({ q: query, mode: filters.mode, statuses: filters.statuses, limit: read.policy.recallScan, ...filters.extra })
    if (!found.ok) return { ok: false, error: found.error }
    const groups = collapseByName(found.pages, owner).slice(0, read.policy.recallLimit)
    const summaries = await Promise.all(groups.map((group) => this.summary(group.page, read.policy)))
    const rows = groups.map((group, i) => ({
      row: {
        ref: formatRef(group.page.ref),
        name: group.page.ref.name,
        owner: group.page.ref.category,
        authority: group.page.authority,
        updated_at: group.page.updated_at,
        score: group.page.score,
        ...summaries[i],
        corrects: group.page.supersedes[0] ? formatRef(group.page.supersedes[0]) : null,
        ...(group.also ? { also: group.also } : {}),
      },
      bytes: group.page.body_bytes,
    }))
    return { ok: true, rows }
  }

  // ── brain reads ─────────────────────────────────────────────────────────

  private async metadata(ref: SkillRef): Promise<MetaRead> {
    const r = await this.opts.io.req(`${this.opts.io.brainUrl}/api/pages/${enc(this.opts.skillSource)}/${encSlug(skillSlug(ref))}/metadata`, { method: 'GET' })
    if (!r.ok) return r.kind === 'http' && r.status === 404 ? { ok: true } : { ok: false, error: r.error }
    const page = pageView(parseJson(r.text), this.opts.skillSource)
    return page ? { ok: true, page } : { ok: false, error: 'brain_unavailable: page metadata is not a skill page' }
  }

  private async fullPage(ref: SkillRef): Promise<{ ok: true; raw?: Record<string, any> } | { ok: false; error: string }> {
    const r = await this.opts.io.req(`${this.opts.io.brainUrl}/api/pages/${enc(this.opts.skillSource)}/${encSlug(skillSlug(ref))}`, { method: 'GET' })
    if (!r.ok) return r.kind === 'http' && r.status === 404 ? { ok: true } : { ok: false, error: r.error }
    const raw = parseJson<Record<string, any>>(r.text)
    return raw && pageView(raw, this.opts.skillSource) ? { ok: true, raw } : { ok: false, error: 'brain_unavailable: page is not a skill page' }
  }

  /** Every active page of one name: the name key token is unique to that name (skill_namespace.ts). */
  private async keySearch(name: string, limit: number): Promise<SearchRead> {
    const found = await this.search({ q: skillKey(name), mode: 'fts', limit })
    if (!found.ok) return found
    return { ok: true, pages: found.pages.filter((page) => page.ref.name === name), truncated: found.rows >= limit }
  }

  private async similarSearch(name: string, body: string, policy: SkillPolicy): Promise<SearchRead> {
    // Extra rows cover the caller's own page, which the hit filter removes.
    return this.search({ q: `${name}\n${body.slice(0, policy.similarQueryChars)}`, mode: 'semantic', limit: policy.similarCandidates + 1 })
  }

  private async search(body: Record<string, unknown>): Promise<(SearchRead & { rows: number }) | { ok: false; error: string }> {
    const request = {
      statuses: ['active'],
      include_superseded: false,
      include_stale: false,
      ...body,
      source_ids: [this.opts.skillSource],
      ...(this.opts.environments ? { environments: this.opts.environments } : {}),
    }
    const r = await this.opts.io.req(`${this.opts.io.brainUrl}/api/search`, { method: 'POST', body: JSON.stringify(request) })
    if (!r.ok) return { ok: false, error: r.error }
    const rows = parseJson<unknown[]>(r.text)
    if (!Array.isArray(rows)) return { ok: false, error: 'brain_unavailable: search returned no row list' }
    const pages = rows.map((row) => pageView(row, this.opts.skillSource)).filter((page): page is PageView => !!page)
    return { ok: true, pages, truncated: false, rows: rows.length }
  }

  private async summary(page: PageView, policy: SkillPolicy): Promise<{ summary: string } | { summary: null; summary_error: string }> {
    const r: ReqResult = await this.opts.io.req(`${this.opts.io.brainUrl}/md/${enc(this.opts.skillSource)}/${encSlug(page.slug)}`, { method: 'GET' })
    if (!r.ok) return { summary: null, summary_error: r.kind === 'http' && r.status === 404 ? 'not_found' : r.error }
    return { summary: skillSummaryLine(stripManagedFrontmatter(r.text), policy.summaryChars) }
  }

  private async candidates(pages: PageView[], c: SaveCtx, match: 'exact' | 'similar'): Promise<Record<string, unknown>[]> {
    const owner = this.ownerOf(c.caller, c.policy)
    const summaries = await Promise.all(pages.map((page) => this.summary(page, c.policy)))
    return pages.map((page, i) => ({ ...this.candidateRow(page, owner, match), ...summaries[i] }))
  }

  private candidateRow(page: PageView, owner: string | undefined, match: 'exact' | 'similar'): Record<string, unknown> {
    return {
      ref: formatRef(page.ref),
      owner: page.ref.category,
      name: page.ref.name,
      relation: relationOf(page.ref, owner),
      match,
      authority: page.authority,
      updated_at: page.updated_at,
      body_etag: page.body_etag,
      ...(match === 'similar' && page.score !== undefined ? { score: page.score } : {}),
    }
  }

  // ── shared ──────────────────────────────────────────────────────────────

  private policy(caller: SkillCaller | undefined): Promise<SkillPolicyRead> {
    return readSkillPolicy(this.opts.runtimeConfigResolver, caller?.agentId)
  }

  private ownerOf(caller: SkillCaller | undefined, policy: SkillPolicy): string | undefined {
    if (!caller || typeof caller.agentId !== 'string' || !AGENT_ID_RE.test(caller.agentId)) return undefined
    const owner = resolveSkillOwner(caller.agentId, policy.ownerRules)
    return owner.ok ? owner.owner : undefined
  }

  private brainFail(error: string): SkillReply {
    log('warn', 'skill_brain_unavailable', { error })
    return fail('brain_unavailable', error)
  }

  private refuse(tool: string, caller: SkillCaller | undefined, reply: SkillReply): SkillReply {
    log('info', 'skill_tool_refused', { tool, agent_id: caller?.agentId, error: reply.body.error, detail: reply.body.detail })
    return reply
  }
}

/** Rows of one name collapse to one: fleet first, then own, then newest. Relevance order is kept. */
export function collapseByName(pages: PageView[], owner: string | undefined): { page: PageView; also: number }[] {
  const groups = new Map<string, PageView[]>()
  for (const page of pages) {
    const list = groups.get(page.ref.name) ?? []
    list.push(page)
    groups.set(page.ref.name, list)
  }
  const choose = (list: PageView[]): PageView => list.find((p) => p.ref.category === FLEET_CATEGORY)
    ?? list.find((p) => p.ref.category === owner)
    ?? [...list].sort((a, b) => String(b.updated_at ?? '').localeCompare(String(a.updated_at ?? '')))[0]
  return [...groups.values()].map((list) => ({ page: choose(list), also: list.length - 1 }))
}

/** The name form the caller used: an explicit ref stays a ref, a bare name stays bare. */
function saveNameOf(c: SaveCtx): string {
  return c.input.ref ? formatRef(c.target) : c.target.name
}

function storedRef(value: unknown, nameMaxChars: number): SkillRef | undefined {
  if (typeof value !== 'string') return undefined
  const ref = parseSkillRef(value, nameMaxChars)
  return ref.ok ? ref.value : undefined
}

function hostOf(caller: SkillCaller): string | undefined {
  const host = typeof caller.host === 'string' ? caller.host.trim().toLowerCase() : ''
  return HOST_RE.test(host) ? host : undefined
}

function enc(s: string): string { return encodeURIComponent(s) }
function encSlug(s: string): string { return s.split('/').map(encodeURIComponent).join('/') }
