import { sharedTools, catalog } from '../../portable/catalog.ts'
// Agent-brain memory / RAG / skillpack tools for the A2A webhook MCP bridge.
//
// Closes the substrate Phase-1 gap: a2a Claude agents can message each other
// (a2a-channel.ts) but cannot SAVE or RECALL knowledge — so they re-derive
// things (e.g. the bus trust model) every session instead of remembering them.
// This module fronts the LIVE agent-brain HTTP API with five MCP tools:
//
//   a2a_remember   — save a markdown note          → POST /api/pages
//   a2a_recall     — semantic search (RAG)          → POST /api/search
//   a2a_brain_get  — fetch a page by slug           → GET  /md/<source>/<slug>
//   a2a_skill_save — save a skill in the caller's category → brain page (skill_tools.ts)
//   a2a_skill_get  — fetch a skill by name or ref           → brain page (skill_tools.ts)
//
// brain-notepad (FastAPI, default :8787) is the canonical system of record:
// markdown pages + FTS5/embedding search. See agent-brain-notepad/brain_notepad/api.py.
//
// ── gbrain skillpack note (read before "fixing" the skill tools) ────────────
// The dedicated gbrain skillpack store exposes skillpacks ONLY via an
// OAuth-2.1-gated MCP-over-HTTP surface (/mcp) plus a git-file CLI — there is
// NO plain REST save/get/list to front from a fail-soft fetch tool — and it is
// not currently running on GBRAIN_URL (:8080 is an unrelated OpenLLM gateway).
// Rather than invent a gbrain endpoint, skillpacks are persisted as brain-notepad
// pages under source=SKILL_SOURCE (default "skills"), type="skillpack". This makes
// the retro→skillpack loop work TODAY against the live brain; every skill result
// carries backend:"brain-notepad" so the provenance is explicit. GBRAIN_URL is
// retained for a future migration to a dedicated gbrain REST/MCP-bridge surface.
//
// ── invariants ──────────────────────────────────────────────────────────────
//  - ADVISORY-ONLY: these are memory tools only. No fire authority, no executor
//    subjects, no order triggers — nothing here can move capital.
//  - FAIL-SOFT: every tool returns {ok:false, error:"brain_unavailable: <detail>"}
//    (or "not_found") on any network error, timeout, or HTTP error. The skill
//    tools split the code and the text: {ok:false, error:"brain_unavailable",
//    detail}. callTool NEVER throws — a dead/slow brain must not crash the MCP
//    bridge. Timeouts are short (~5s) so a hung brain can't wedge a tool call.
//  - CALLER: callTool takes the authenticated session id from the core for per-caller
//    policy, note authorship and skill ownership. No tool takes an owner argument.
//  - Source/environment scoping: calls default to BRAIN_SOURCE. A write defaults
//    to BRAIN_ENVIRONMENT; a recall with no environment reads every environment
//    in BRAIN_ENVIRONMENTS (13680). Explicit sources/environments must be present
//    in BRAIN_READ_SOURCES / BRAIN_WRITE_SOURCES and BRAIN_ENVIRONMENTS. This
//    prevents a dev agent from silently recalling or overwriting prod memory.
//    An entry `*` admits every value. An entry that ends in `*` (`quant-*`) is a
//    prefix rule: it admits each longer value with that prefix (scopeAllows).
//  - Output size (13680): a2a_recall returns a lean text result by default
//    (recall_text.ts; `format: "json"` keeps the old JSON). The gets cut a long
//    page and list its sections (brain_view.ts). Limits are runtime keys
//    (skill_policy.ts), read on every call.

import { brainCredential } from '../../runtime_paths.ts'
import { conflictView, etagDigest, isBrainAuthority, managedMarkdown, parseJson, writeHeaders, writeOutcome, type BrainPageIo, type ReqResult, type WriteCondition, type WriteOutcome } from './brain_page.ts'
import { cutText, parseSectionArg, saveReceipt, viewFields, viewMarkdown } from './brain_view.ts'
import { oneLine, renderRecallText, snippetSummary, type RecallItem } from './recall_text.ts'
import { patternMatches, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { matchedSecretClass } from '../access/secret_patterns.ts'
import { JOB_BRAIN_TOOLS, type JobNotePolicy } from '../agents/job_tool_profile.ts'
import { AGENT_ID_RE, formatRef, refOfSlug } from './skill_namespace.ts'
import { BRAIN_SEARCH_MAX_ROWS, SKILL_POLICY_NUMBERS, readSkillPolicy, sectionLimits, type RecallFormat, type SkillPolicy } from './skill_policy.ts'
import { SkillTools, logSecretRefusal, type RecallSkills, type SkillCaller as AuthenticatedSkillCaller } from './skill_tools.ts'

export type SkillCaller = AuthenticatedSkillCaller & { jobNotePolicy?: JobNotePolicy }

type ToolResult = { content: { type: 'text'; text: string }[]; isError?: boolean }

const DEFAULT_TIMEOUT_MS = 5000
const SNIPPET_CAP = 400

export interface BrainToolsOpts {
  /** Read the authenticated DB -> Redis configuration for each request. */
  readConfiguration?: () => Promise<Partial<BrainToolsOpts> | null>

  brainUrl?: string
  gbrainUrl?: string
  apiToken?: string
  /** mode-600 token file; apiToken / BRAIN_API_TOKEN takes precedence */
  apiTokenFile?: string
  /** default note source (override per-call with the `source` arg) */
  source?: string
  /** source skillpacks are stored under (brain-notepad backend) */
  skillSource?: string
  /** default deployment environment written and recalled */
  environment?: string
  /** environments callers may explicitly read/write; defaults to environment */
  environments?: string[]
  /** brain source namespaces callers may read */
  readSources?: string[]
  /** brain source namespaces callers may write */
  writeSources?: string[]
  timeoutMs?: number
  /** injectable fetch for tests */
  fetchImpl?: typeof fetch
  /** live configuration plane for the skill tunables (skill_policy.ts); null = safe defaults */
  runtimeConfigResolver?: Pick<RuntimeConfigResolver, 'readConfiguration'> | null
}

export class BrainTools {
  private get brainUrl(): string {
    return stripSlash((this.opts.brainUrl ?? process.env.BRAIN_URL ?? '').trim())
  }
  private get gbrainUrl(): string {
    return stripSlash((this.opts.gbrainUrl ?? process.env.GBRAIN_URL ?? '').trim())
  }
  private readonly apiToken?: string
  private readonly apiTokenFile?: string
  private readonly source: string
  private readonly skillSource: string
  private readonly environment: string
  private readonly environments: Set<string>
  /** The environments of a recall that names none: every allowed one; undefined = no filter ("*"). */
  private readonly recallEnvironments: string[] | undefined
  private readonly readSources: Set<string>
  private readonly writeSources: Set<string>
  private readonly timeoutMs: number
  private readonly fetchImpl: typeof fetch
  private readonly runtimeConfigResolver: Pick<RuntimeConfigResolver, 'readConfiguration'> | null
  private readonly skills: SkillTools

  // The tool names this module owns. webhook.ts routes these to callTool() and
  // leaves everything else to the a2a channel.
  static readonly TOOL_NAMES = [
    'a2a_shared_list', 'a2a_shared_get', 'a2a_concept_save', 'a2a_concept_get',
    ...JOB_BRAIN_TOOLS,
  ] as const

  // Appended to the MCP server instructions (system prompt) when enabled, so
  // agents know memory exists. Advisory framing mirrors A2AChannel.INSTRUCTIONS.
  static readonly INSTRUCTIONS =
    ' You also have agent-brain memory tools (advisory, no fire authority): ' +
    'a2a_remember saves a markdown note; a2a_recall does a semantic search (RAG) ' +
    'over saved notes and skills; a2a_brain_get fetches a page by ' +
    'source+slug; a2a_skill_save saves a skill (procedure) in your own category and ' +
    'a2a_skill_get fetches one by name or ref. If a skill tool returns ok:false, do one call ' +
    'from its `next`. Prefer recalling prior knowledge before re-deriving it. All brain tools ' +
    'fail soft — on a brain outage they return {ok:false,error} and never block.'

  constructor(private readonly opts: BrainToolsOpts = {}) {
    this.apiToken = nonempty(opts.apiToken ?? process.env.BRAIN_API_TOKEN)
    this.apiTokenFile = nonempty(opts.apiTokenFile ?? process.env.BRAIN_API_TOKEN_FILE)
    this.source = opts.source ?? process.env.BRAIN_SOURCE ?? 'a2a'
    this.skillSource = opts.skillSource ?? process.env.SKILL_SOURCE ?? 'skills'
    this.environment = opts.environment ?? process.env.BRAIN_ENVIRONMENT ?? 'shared'
    this.environments = new Set(opts.environments ?? csv(process.env.BRAIN_ENVIRONMENTS) ?? [this.environment])
    this.environments.add(this.environment)
    this.recallEnvironments = this.environments.has('*') ? undefined : [...this.environments]
    this.readSources = new Set(opts.readSources ?? csv(process.env.BRAIN_READ_SOURCES) ?? [this.source, this.skillSource])
    this.writeSources = new Set(opts.writeSources ?? csv(process.env.BRAIN_WRITE_SOURCES) ?? [this.source, this.skillSource])
    this.timeoutMs = opts.timeoutMs ?? Number(process.env.BRAIN_TIMEOUT_MS ?? DEFAULT_TIMEOUT_MS)
    this.fetchImpl = opts.fetchImpl ?? fetch
    this.runtimeConfigResolver = opts.runtimeConfigResolver ?? null
    this.skills = new SkillTools({
      io: this.pageIo(),
      skillSource: this.skillSource,
      environments: this.recallEnvironments,
      canRead: this.allowed(this.readSources, this.skillSource),
      canWrite: this.allowed(this.writeSources, this.skillSource),
      environmentAllowed: (environment) => this.allowed(this.environments, environment),
      runtimeConfigResolver: this.runtimeConfigResolver,
    })
  }

  /** True iff this module owns the named tool (used by webhook.ts to route). */
  handles(name: string): boolean {
    return (BrainTools.TOOL_NAMES as readonly string[]).includes(name)
  }


  private async configuredClient(): Promise<BrainTools> {
    const config = await this.opts.readConfiguration?.()
    return new BrainTools({ ...this.opts, brainUrl: '', gbrainUrl: '', ...(config ?? {}), readConfiguration: undefined })
  }

  async listToolsLive(): Promise<any[]> {
    if (!this.opts.readConfiguration) return this.listTools()
    try { return (await this.configuredClient()).listTools() } catch { return [] }
  }

  listTools(includeUnavailable = false): any[] {
    if (!includeUnavailable && !this.brainUrl) return []
    return [
      {
        name: 'a2a_remember',
        description:
          'Save a markdown note to the agent brain (system of record). Use to persist a ' +
          'decision, fact, or lesson so it can be recalled later instead of re-derived. ' +
          'Writes are optimistic: create-only or If-Match; conflicts never overwrite. ' +
          'Returns {ok, slug, body_etag, body_bytes, sections}.',
        inputSchema: {
          type: 'object', additionalProperties: false,
          properties: {
            title: { type: 'string', description: `Short human title for the note. The trimmed length is limited by ${SKILL_POLICY_NUMBERS.noteTitleMaxChars.key}.` },
            body: { type: 'string', description: 'Markdown content. The core adds managed frontmatter. Secret-shaped content is refused.' },
            source: { type: 'string', description: 'Brain source namespace. Must be in BRAIN_WRITE_SOURCES.' },
            slug: { type: 'string', description: "Optional slug, e.g. 'notes/bus-trust-model'. Derived from title when omitted." },
            tags: { type: 'array', items: { type: 'string' }, description: 'Optional tags stored in frontmatter.' },
            environment: { type: 'string', description: 'Deployment scope. Must be in BRAIN_ENVIRONMENTS.' },
            status: { enum: ['active', 'draft', 'superseded', 'archived'], default: 'active' },
            owner_role: { type: 'string', description: `Optional caller-reported role for provenance only. The trimmed length is limited by ${SKILL_POLICY_NUMBERS.noteOwnerRoleMaxChars.key}.` },
            valid_from: { type: 'string', description: 'Optional ISO-8601 validity start.' },
            valid_until: { type: 'string', description: 'Optional ISO-8601 validity end.' },
            fresh_until: { type: 'string', description: 'Optional ISO-8601 freshness deadline.' },
            supersedes: { type: 'array', items: { type: 'string' }, description: 'source:slug or same-source slug references replaced by this note.' },
            superseded_by: { type: 'array', items: { type: 'string' }, description: 'source:slug or same-source slug references replacing this note.' },
            expected_body_etag: { type: 'string', description: 'Required to replace a page. Use the body_etag from a2a_brain_get or the previous save. A mismatch returns conflict.' },
          },
          required: ['title', 'body'],
        },
      },
      {
        name: 'a2a_recall',
        description:
          'Authority-aware semantic search (RAG) over allowed brain sources and environments; active, ' +
          'current, non-superseded notes by default. With no source or sources it also returns skills. ' +
          'Text result; format "json" gives rows.',
        inputSchema: {
          type: 'object', additionalProperties: false,
          properties: {
            query: { type: 'string', description: 'Natural-language search query.' },
            limit: { type: 'integer', minimum: 1, maximum: BRAIN_SEARCH_MAX_ROWS },
            source: { type: 'string', description: 'One allowed source. Defaults to BRAIN_SOURCE.' },
            sources: { type: 'array', items: { type: 'string' }, description: 'Allowed source list; mutually exclusive with source.' },
            environment: { type: 'string', description: 'One allowed environment. Default: all allowed.' },
            environments: { type: 'array', items: { type: 'string' }, description: 'Allowed environment list; mutually exclusive with environment.' },
            statuses: { type: 'array', items: { enum: ['active', 'draft', 'superseded', 'archived'] }, default: ['active'] },
            authorities: { type: 'array', items: { enum: ['authoritative', 'verified', 'advisory', 'unverified'] } },
            include_superseded: { type: 'boolean', default: false },
            include_stale: { type: 'boolean', default: false },
            max_age_days: { type: 'number', exclusiveMinimum: 0 },
            as_of: { type: 'string', description: 'Optional ISO-8601 validity evaluation time.' },
            mode: { enum: ['semantic', 'fts', 'hybrid'], default: 'semantic', description: 'Retrieval mode: embedding similarity, full-text, or merged.' },
            format: { enum: ['text', 'json'] },
          },
          required: ['query'],
        },
      },
      {
        name: 'a2a_brain_get',
        description: 'Fetch the raw markdown of one brain page by source + slug. Returns {ok, source, slug, markdown}; a long page is cut.',
        inputSchema: {
          type: 'object', additionalProperties: false,
          properties: {
            source: { type: 'string' },
            slug: { type: 'string', description: "Page slug, e.g. 'notes/bus-trust-model'." },
            section: { type: 'string', description: 'Heading from sections, or "all".' },
          },
          required: ['source', 'slug'],
        },
      },
      ...this.skills.listTools(),
      ...sharedTools,
    ]
  }

  // The single dispatch entry point. Wrapped in try/catch so NOTHING — not a
  // bug, not a malformed arg, not a thrown fetch — can escape into the bridge.
  // `caller` is the authenticated session identity from the core, never a model argument.
  async callTool(name: string, args: Record<string, any> = {}, caller?: SkillCaller): Promise<ToolResult> {
    if (this.opts.readConfiguration) {
      try { return await (await this.configuredClient()).callTool(name, args, caller) }
      catch { return this.result({ ok: false, error: 'brain_configuration_unavailable' }, true) }
    }
    if (this.handles(name) && !this.brainUrl) return this.result({ ok: false, error: 'brain_not_configured' }, true)
    try {
      switch (name) {
        case 'a2a_shared_list': return this.result(catalog({ kind: args.kind }))
        case 'a2a_shared_get': {
          if (!args.kind || !args.name) return this.result({ok:false, error:'kind and name required'}, true)
          return this.result(catalog({kind: args.kind, name: args.name}))
        }
        case 'a2a_concept_save':
        case 'a2a_concept_get': {
          const title = str(args.name)
          if (!title) return this.result({ok:false, error:'name required'}, true)
          const page = { source: 'concepts', slug: 'concepts/' + slugify(title) }
          return name === 'a2a_concept_save'
            ? await this.remember({ ...page, title, body: args.body, tags: ['concept', ...strArray(args.tags)] }, caller)
            : await this.brainGet(page, caller)
        }
        case 'a2a_remember': return await this.remember(args, caller)
        case 'a2a_recall': return await this.recall(args, caller)
        case 'a2a_brain_get': return await this.brainGet(args, caller)
        case 'a2a_skill_save': return this.reply(await this.skills.save(args, caller))
        case 'a2a_skill_get': return this.reply(await this.skills.get(args, caller))
        default: return this.result({ ok: false, error: 'unknown_tool', detail: name }, true)
      }
    } catch (e) {
      // Belt-and-suspenders: the per-tool methods already fail soft, but if one
      // ever throws (e.g. JSON of a huge body), degrade to an error result.
      return this.result({ ok: false, error: `brain_unavailable: ${errMsg(e)}` }, true)
    }
  }

  // ── tool implementations ────────────────────────────────────────────────

  private async remember(args: Record<string, any>, caller?: SkillCaller): Promise<ToolResult> {
    const title = str(args.title)
    const body = str(args.body)
    const ownerRole = str(args.owner_role)
    if (!title) return this.result({ ok: false, error: 'bad_args: title required' }, true)
    if (!body) return this.result({ ok: false, error: 'bad_args: body required' }, true)
    if (!caller || typeof caller.agentId !== 'string' || !AGENT_ID_RE.test(caller.agentId)) {
      return this.result({ ok: false, error: 'unauthenticated' }, true)
    }
    const jobPolicy = caller.jobNotePolicy
    if (jobPolicy && !jobPolicy.supersedes && (Object.hasOwn(args, 'supersedes') || Object.hasOwn(args, 'superseded_by'))) {
      return this.result({ ok: false, error: 'bad_args' }, true)
    }
    const source = jobPolicy
      ? (Object.hasOwn(args, 'source') ? args.source : jobPolicy.sources[0])
      : str(args.source) || this.source
    if (jobPolicy && !jobPolicy.sources.includes(source)) {
      return this.result({ ok: false, error: 'source_not_allowed' }, true)
    }
    const { policy } = await readSkillPolicy(this.runtimeConfigResolver, caller.agentId)
    for (const [field, value, limit] of [
      ['title', title, policy.noteTitleMaxChars],
      ['owner_role', ownerRole, policy.noteOwnerRoleMaxChars],
    ] as const) {
      if (value.length > limit * 2 || [...value].length > limit) {
        return this.result({ ok: false, error: `bad_args: ${field} must be at most ${limit} characters` }, true)
      }
    }
    const explicitSlug = str(args.slug)
    const tags = strArray(args.tags)
    const supersedes = strArray(args.supersedes)
    const supersededBy = strArray(args.superseded_by)
    for (const value of [body, title, ownerRole, explicitSlug, ...tags, ...supersedes, ...supersededBy]) {
      const secretClass = matchedSecretClass(value)
      if (secretClass) {
        logSecretRefusal('a2a_remember', caller.agentId, secretClass)
        return this.result({ ok: false, error: 'secret_detected', secret_class: secretClass }, true)
      }
    }
    const expectedEtag = str(args.expected_body_etag)
    if (args.expected_body_etag !== undefined && !etagDigest(expectedEtag)) {
      return this.result({ ok: false, error: 'bad_args: expected_body_etag must be a page body_etag' }, true)
    }
    const condition: WriteCondition = expectedEtag ? { ifMatch: expectedEtag } : { ifNoneMatch: true }
    if (source === this.skillSource) {
      // Skills are written only through a2a_skill_save: it sets the owner and never overwrites.
      return this.result({
        ok: false, error: 'use_skill_tool', detail: `source ${source} is written only by a2a_skill_save`,
        next: [{ action: 'save', call: 'a2a_skill_save', args: { name: '<name>', body: '<body>' } }],
      }, true)
    }
    if (!this.allowed(this.writeSources, source)) {
      return this.result({ ok: false, error: `source_not_allowed: ${source}` }, true)
    }
    const environment = str(args.environment) || this.environment
    if (!this.allowed(this.environments, environment)) {
      return this.result({ ok: false, error: `environment_not_allowed: ${environment}` }, true)
    }
    const status = str(args.status) || 'active'
    if (!isStatus(status)) return this.result({ ok: false, error: `bad_args: invalid status: ${status}` }, true)
    if (Object.hasOwn(args, 'authority')) return this.result({ ok: false, error: 'bad_args: unknown field authority' }, true)
    const slug = explicitSlug || `notes/${slugify(title)}`
    const validity: Record<string, string> = {}
    for (const key of ['valid_from', 'valid_until', 'fresh_until'] as const) {
      const value = str(args[key])
      if (value && !isIsoTimestamp(value)) {
        return this.result({ ok: false, error: `bad_args: ${key} must be an ISO-8601 timestamp` }, true)
      }
      if (value) validity[key] = value
    }

    const ensured = await this.ensureSource(source)
    if (!ensured.ok) return this.result({ ok: false, error: ensured.error }, true)

    const authority = 'unverified'
    const managed = {
      title,
      type: 'note',
      author: caller.agentId,
      author_host: caller.host || undefined,
      owner_role: ownerRole || undefined,
      brain_environment: environment,
      brain_status: status,
      brain_authority: authority,
      ...validity,
      ...(tags.length ? { tags } : {}),
      ...(supersedes.length ? { supersedes } : {}),
      ...(supersededBy.length ? { superseded_by: supersededBy } : {}),
    }
    const payload: Record<string, any> = {
      slug,
      body: managedMarkdown(body, managed),
      source_id: source,
      title,
      type: 'note',
      environment,
      status,
      authority,
      ...validity,
      ...(supersedes.length ? { supersedes } : {}),
      ...(supersededBy.length ? { superseded_by: supersededBy } : {}),
      frontmatter: managed,
    }

    const outcome = await this.writePage(payload, condition)
    if (outcome.kind === 'precondition') {
      return this.result({
        ok: false,
        error: 'conflict',
        detail: outcome.detail,
        current: outcome.current ? conflictView(outcome.current) : undefined,
      }, true)
    }
    if (outcome.kind === 'error') return this.result({ ok: false, error: outcome.error }, true)
    const savedSlug = outcome.page.slug ?? slug
    const savedSource = outcome.page.source_id ?? source
    return this.result({
      ok: true,
      slug: savedSlug,
      source: savedSource,
      environment: outcome.page.environment ?? environment,
      status: outcome.page.status ?? status,
      authority: outcome.page.authority ?? authority,
      body_etag: outcome.bodyEtag,
      updated_at: outcome.page.updated_at,
      url: `${this.brainUrl}/md/${savedSource}/${savedSlug}`,
      // Notes have no required sections.
      ...saveReceipt(body, [], sectionLimits(policy)),
    })
  }

  private async recall(args: Record<string, any>, caller?: SkillCaller): Promise<ToolResult> {
    const read = await readSkillPolicy(this.runtimeConfigResolver, caller?.agentId)
    const parsed = this.recallRequest(args, read.policy)
    if (!parsed.ok) return this.result({ ok: false, error: parsed.error }, true)
    const { format, body, sources, environments, withSkills } = parsed.request
    // A default recall (no source, no sources) also searches skills, as a second search: one
    // search over two sources ranks both together and notes can push every skill out.
    const [r, skills] = await Promise.all([
      this.req(`${this.brainUrl}/api/search`, { method: 'POST', body: JSON.stringify(body) }),
      withSkills ? this.skills.recall(body.q, { mode: body.mode, statuses: body.statuses, extra: recallSkillFilters(body) }, caller, read) : undefined,
    ])
    if (!r.ok) return this.result({ ok: false, error: r.error }, true)
    const rows = parseJson<any[]>(r.text) ?? []
    const hits = Array.isArray(rows) ? rows.map(hitView) : []
    if (format === 'json') {
      const skillsPart = !skills ? {} : skills.ok ? { skills: skills.rows.map((entry) => entry.row) } : { skills_error: skills.error }
      return this.result({ ok: true, count: hits.length, scope: { sources, environments: environments ?? ['*'] }, hits, ...skillsPart })
    }
    return this.text(renderRecallText({
      mode: body.mode,
      minScore: read.policy.minScore,
      show: args.limit === undefined || args.limit === null ? read.policy.textHits : body.limit,
      limit: body.limit,
      found: hits.map((hit) => this.foundItem(hit, sources, read.policy)),
      skills: skillItems(skills, read.policy),
      homeSource: sources.length === 1 ? sources[0] : undefined,
      titleChars: read.policy.summaryChars,
    }))
  }

  /** Check every recall argument and build the brain search request. Nothing is clamped or guessed. */
  private recallRequest(args: Record<string, any>, policy: SkillPolicy): { ok: true; request: RecallRequest } | { ok: false; error: string } {
    const query = str(args.query)
    if (!query) return { ok: false, error: 'bad_args: query required' }
    const format = recallFormatArg(args.format, policy)
    if (!format) return { ok: false, error: 'bad_args: format must be "text" or "json"' }
    const limit = recallLimitArg(args.limit, policy)
    if (limit === undefined) return { ok: false, error: `bad_args: limit must be an integer from 1 to ${BRAIN_SEARCH_MAX_ROWS}` }
    const mode = ['semantic', 'fts', 'hybrid'].includes(args.mode) ? args.mode : 'semantic'
    const scope = this.recallScope(args)
    if (!scope.ok) return scope
    const filters = recallFilters(args)
    if (!filters.ok) return filters
    const { sources, environments, explicitSources } = scope
    const body: Record<string, any> = {
      q: query,
      limit,
      mode,
      source_ids: sources,
      ...(environments ? { environments } : {}),
      statuses: filters.statuses.length ? filters.statuses : ['active'],
      include_superseded: args.include_superseded === true,
      include_stale: args.include_stale === true,
      ...filters.extra,
    }
    return { ok: true, request: { format, body, sources, environments, withSkills: !explicitSources } }
  }

  /** Sources and environments of a recall; a recall that names no environment reads every allowed one. */
  private recallScope(args: Record<string, any>): { ok: true; sources: string[]; explicitSources: boolean; environments?: string[] } | { ok: false; error: string } {
    const oneSource = str(args.source)
    const manySources = strArray(args.sources)
    if (oneSource && manySources.length) return { ok: false, error: 'bad_args: source and sources are mutually exclusive' }
    const sources = oneSource ? [oneSource] : (manySources.length ? manySources : [this.source])
    const deniedSource = sources.find((source) => !this.allowed(this.readSources, source))
    if (deniedSource) return { ok: false, error: `source_not_allowed: ${deniedSource}` }
    const oneEnvironment = str(args.environment)
    const manyEnvironments = strArray(args.environments)
    if (oneEnvironment && manyEnvironments.length) {
      return { ok: false, error: 'bad_args: environment and environments are mutually exclusive' }
    }
    const environments = oneEnvironment ? [oneEnvironment] : (manyEnvironments.length ? manyEnvironments : this.recallEnvironments)
    const deniedEnvironment = environments?.find((value) => !this.allowed(this.environments, value))
    if (deniedEnvironment) return { ok: false, error: `environment_not_allowed: ${deniedEnvironment}` }
    return { ok: true, sources, explicitSources: !!oneSource || manySources.length > 0, environments }
  }

  /** One hit of the note search as a text item: a skill page of the skill source, else a note. */
  private foundItem(hit: Record<string, any>, sources: string[], policy: SkillPolicy): RecallItem {
    const ref = hit.source === this.skillSource ? refOfSlug(hit.slug) : undefined
    const common = {
      score: hit.score, authority: hit.authority, updatedAt: hit.updated_at, bytes: hit.body_bytes,
      summary: snippetSummary(hit.snippet, policy.summaryChars),
    }
    if (ref) return { kind: 'skill', ref: formatRef(ref), ...common }
    const slug = String(hit.slug ?? '-')
    return {
      kind: 'note', ref: sources.length === 1 ? slug : `${String(hit.source ?? '-')}:${slug}`,
      // The whole title: the text result cuts it for display and compares similar titles whole.
      title: oneLine(typeof hit.title === 'string' ? hit.title : ''), ...common,
    }
  }

  private async brainGet(args: Record<string, any>, caller?: SkillCaller): Promise<ToolResult> {
    const source = str(args.source)
    const slug = str(args.slug)
    if (!source || !slug) return this.result({ ok: false, error: 'bad_args: source and slug required' }, true)
    const section = parseSectionArg(args.section)
    if (!section.ok) return this.result({ ok: false, error: `bad_args: ${section.detail}` }, true)
    if (!this.allowed(this.readSources, source)) {
      return this.result({ ok: false, error: `source_not_allowed: ${source}` }, true)
    }
    const read = await readSkillPolicy(this.runtimeConfigResolver, caller?.agentId)
    const r = await this.req(`${this.brainUrl}/md/${enc(source)}/${encSlug(slug)}`, { method: 'GET' })
    if (!r.ok) {
      if (r.kind === 'http' && r.status === 404) return this.result({ ok: false, error: 'not_found' }, true)
      return this.result({ ok: false, error: r.error }, true)
    }
    const shown = viewMarkdown(r.text, { maxChars: read.policy.brainGetMaxChars, ...sectionLimits(read.policy) }, section.section)
    if (!shown.ok) return this.result({ ok: false, error: `bad_args: ${shown.detail}` }, true)
    const markdown = shown.view.kind === 'whole' ? r.text : shown.view.text
    const body_etag = shown.view.kind === 'whole' && etagDigest(r.etag) ? r.etag : undefined
    return this.result({ ok: true, source, slug, markdown, body_etag, ...viewFields(shown.view) })
  }

  // ── helpers ───────────────────────────────────────────────────────────────

  // Idempotently create the brain source namespace. Doubles as a liveness probe:
  // if the brain is down this fails first and the caller returns fail-soft.
  private async ensureSource(source: string): Promise<{ ok: true } | { ok: false; error: string }> {
    const r = await this.req(`${this.brainUrl}/api/sources`, { method: 'POST', body: JSON.stringify({ id: source, name: source }) })
    if (!r.ok) return { ok: false, error: r.error }
    return { ok: true }
  }

  /** The page I/O that the skill tools share with the note tools. */
  private pageIo(): BrainPageIo {
    return {
      brainUrl: this.brainUrl,
      req: (url, init) => this.req(url, init),
      ensureSource: (source) => this.ensureSource(source),
      writePage: (payload, condition) => this.writePage(payload, condition),
    }
  }

  /** One optimistic page write: create-only or If-Match. A 412 is returned as data, never retried. */
  private async writePage(payload: Record<string, unknown>, condition: WriteCondition): Promise<WriteOutcome> {
    return writeOutcome(await this.req(`${this.brainUrl}/api/pages`, {
      method: 'POST',
      headers: writeHeaders(condition),
      body: JSON.stringify(payload),
    }))
  }

  private allowed(values: Set<string>, value: string): boolean {
    return scopeAllows(values, value)
  }

  private headers(): Record<string, string> {
    const h: Record<string, string> = { 'content-type': 'application/json' }
    const token = this.authToken()
    if (token) h['authorization'] = `Bearer ${token}`
    return h
  }

  private authToken(): string | undefined {
    if (this.apiToken) return this.apiToken
    if (!this.apiTokenFile) return undefined
    return brainCredential({BRAIN_API_TOKEN_FILE: this.apiTokenFile})
  }

  // Single fail-soft HTTP primitive. Aborts on timeout; classifies failures as
  // 'network' (brain down/slow → "brain_unavailable: ...") vs 'http' (brain up,
  // returned >=400). NEVER throws.
  private async req(url: string, init: RequestInit): Promise<ReqResult> {
    const ctrl = new AbortController()
    const timer = setTimeout(() => ctrl.abort(), this.timeoutMs)
    try {
      const res = await this.fetchImpl(url, { ...init, signal: ctrl.signal, headers: { ...this.headers(), ...(init.headers as Record<string, string> | undefined) } })
      const text = await res.text()
      if (!res.ok) return {
        ok: false,
        kind: 'http',
        status: res.status,
        error: `http_${res.status}: ${text.slice(0, 300)}`,
        text,
      }
      return { ok: true, status: res.status, text, etag: res.headers.get('etag') ?? undefined }
    } catch (e) {
      const msg = e instanceof Error && e.name === 'AbortError' ? `timeout_after_${this.timeoutMs}ms` : errMsg(e)
      return { ok: false, kind: 'network', error: `brain_unavailable: ${msg}` }
    } finally {
      clearTimeout(timer)
    }
  }

  private result(obj: unknown, isError = false): ToolResult {
    return { content: [{ type: 'text', text: JSON.stringify(obj) }], isError }
  }

  private text(text: string): ToolResult {
    return { content: [{ type: 'text', text }], isError: false }
  }

  private reply(r: { body: Record<string, unknown>; isError: boolean }): ToolResult {
    return this.result(r.body, r.isError)
  }
}

// ── module-local pure helpers ─────────────────────────────────────────────

function stripSlash(u: string): string { return u.replace(/\/+$/, '') }
function str(v: unknown): string { return typeof v === 'string' ? v.trim() : '' }
function nonempty(v: unknown): string | undefined { const value = str(v); return value || undefined }
function strArray(v: unknown): string[] {
  if (!Array.isArray(v)) return []
  return [...new Set(v.map(str).filter(Boolean))]
}
function csv(v: unknown): string[] | undefined {
  const values = str(v).split(',').map((value) => value.trim()).filter(Boolean)
  return values.length ? values : undefined
}
function errMsg(e: unknown): string { return e instanceof Error ? e.message : String(e) }

/**
 * True when an allowlist admits `value`: `*`, the exact value, or a prefix rule.
 *
 * A prefix rule is an entry that ends in one `*`, for example `quant-*`. The comparison
 * is the one shared matcher `patternMatches` (spec 6.4), so the brain source grammar is
 * the ACL pattern grammar. A rule does not admit its own bare prefix: `quant-*` refuses
 * `quant-`.
 */
export function scopeAllows(values: ReadonlySet<string>, value: string): boolean {
  if (values.has('*') || values.has(value)) return true
  for (const entry of values) {
    if (entry !== `${value}*` && patternMatches(value, entry)) return true
  }
  return false
}
function enc(s: string): string { return encodeURIComponent(s) }
// Slugs are slash-delimited paths (e.g. notes/foo); keep '/' but encode segments.
function encSlug(s: string): string { return s.split('/').map(encodeURIComponent).join('/') }

/** The `format` argument; absent takes the configured default; anything else is refused (undefined). */
export function recallFormatArg(value: unknown, policy: Pick<SkillPolicy, 'recallFormat'>): RecallFormat | undefined {
  if (value === undefined || value === null) return policy.recallFormat
  return value === 'text' || value === 'json' ? value : undefined
}

/** The `limit` argument; absent takes the configured default; a non-integer or out-of-range value is refused. */
export function recallLimitArg(value: unknown, policy: Pick<SkillPolicy, 'notesLimit'>): number | undefined {
  if (value === undefined || value === null) return policy.notesLimit
  return typeof value === 'number' && Number.isInteger(value) && value >= 1 && value <= BRAIN_SEARCH_MAX_ROWS ? value : undefined
}

/** One brain search row in the JSON shape of a2a_recall (unchanged by 13680). */
function hitView(h: any): Record<string, unknown> {
  return {
    source: h.source_id, slug: h.slug, type: h.type, title: h.title,
    snippet: typeof h.snippet === 'string' ? h.snippet.slice(0, SNIPPET_CAP) : '',
    score: h.score,
    created_at: h.created_at,
    updated_at: h.updated_at,
    environment: h.environment,
    status: h.status,
    authority: h.authority,
    freshness: h.freshness,
    valid_from: h.valid_from,
    valid_until: h.valid_until,
    fresh_until: h.fresh_until,
    supersedes: h.supersedes ?? [],
    superseded_by: h.superseded_by ?? [],
    is_superseded: h.is_superseded ?? false,
    body_sha256: h.body_sha256,
    body_etag: h.body_etag,
    body_bytes: h.body_bytes,
  }
}

type RecallRequest = { format: RecallFormat; body: Record<string, any>; sources: string[]; environments?: string[]; withSkills: boolean }

/** The status, authority, age and validity filters of a recall, in the request key order. */
function recallFilters(args: Record<string, any>): { ok: true; statuses: string[]; extra: Record<string, unknown> } | { ok: false; error: string } {
  const statuses = strArray(args.statuses)
  if (statuses.some((value) => !isStatus(value))) return { ok: false, error: 'bad_args: invalid status filter' }
  const authorities = strArray(args.authorities)
  if (authorities.some((value) => !isBrainAuthority(value))) return { ok: false, error: 'bad_args: invalid authority filter' }
  const maxAgeDays = args.max_age_days === undefined ? undefined : Number(args.max_age_days)
  if (maxAgeDays !== undefined && (!Number.isFinite(maxAgeDays) || maxAgeDays <= 0)) {
    return { ok: false, error: 'bad_args: max_age_days must be positive' }
  }
  const asOf = str(args.as_of)
  if (asOf && !isIsoTimestamp(asOf)) return { ok: false, error: 'bad_args: as_of must be an ISO-8601 timestamp' }
  const extra: Record<string, unknown> = {}
  if (authorities.length) extra.authorities = authorities
  if (maxAgeDays !== undefined) extra.max_age_days = maxAgeDays
  if (asOf) extra.as_of = asOf
  return { ok: true, statuses, extra }
}

/** The skills part of a default recall as text items; an error text; undefined when not searched. */
function skillItems(skills: RecallSkills | undefined, policy: Pick<SkillPolicy, 'summaryChars'>): RecallItem[] | { error: string } | undefined {
  if (!skills) return undefined
  if (!skills.ok) return { error: skills.error }
  return skills.rows.map(({ row, bytes }) => ({
    kind: 'skill' as const,
    ref: String(row.ref),
    score: typeof row.score === 'number' ? row.score : undefined,
    authority: typeof row.authority === 'string' ? row.authority : undefined,
    updatedAt: typeof row.updated_at === 'string' ? row.updated_at : undefined,
    bytes,
    summary: typeof row.summary === 'string' ? cutText(oneLine(row.summary), policy.summaryChars) : '',
    sameName: typeof row.also === 'number' ? row.also : undefined,
    corrects: typeof row.corrects === 'string' ? row.corrects : undefined,
  }))
}

function slugify(s: string): string {
  const out = s.toLowerCase().trim().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 80)
  return out || 'untitled'
}

function isStatus(value: string): value is 'active' | 'draft' | 'superseded' | 'archived' {
  return ['active', 'draft', 'superseded', 'archived'].includes(value)
}

/** The recall filters that also apply to the skills search (sources, environments and limit do not). */
function recallSkillFilters(body: Record<string, any>): Record<string, unknown> {
  const { q: _q, limit: _limit, mode: _mode, source_ids: _sources, environments: _environments, statuses: _statuses, ...rest } = body
  return rest
}

function isIsoTimestamp(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/.test(value)
    && Number.isFinite(Date.parse(value))
}
