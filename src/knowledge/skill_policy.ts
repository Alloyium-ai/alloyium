import { skillSettings } from '../../portable/settings.ts'
// Brain tool settings and validation.
//
// Every value an operator can change for the five brain tools (a2a_skill_save, a2a_skill_get,
// a2a_recall, a2a_brain_get, a2a_remember) is one field below. Each field has a safe default and validated bounds. The live
// value comes from the signed runtime configuration plane (DB -> Redis projection) and is read
// again on every tool call, so a change takes effect without a restart. An absent value keeps its
// default. An invalid value keeps its default, is reported in `rejected` and is logged once.
import { bindDirectRequester, resolveConfigEntry, type RuntimeConfigResolver, type RuntimeConfigSnapshot } from '../runtime/runtime_config_plane.ts'
import { CATEGORY_RE, AGENT_ID_RE, isReservedCategory } from './skill_namespace.ts'

export const JOB_TOOL_PROFILE_KEY = 'a2a.agent.tool_profile'

export type SimilarMode = 'off' | 'warn' | 'confirm' | 'block'
export const SIMILAR_MODES: readonly SimilarMode[] = ['off', 'warn', 'confirm', 'block']
export type RecallFormat = 'text' | 'json'
export const RECALL_FORMATS: readonly RecallFormat[] = ['text', 'json']
/** The brain search returns at most 50 rows for one request (api.py SearchEnvelope.limit). */
export const BRAIN_SEARCH_MAX_ROWS = 50

/** Optional pool rule: an agent id that starts with `prefix` writes into category `owner`. */
export type OwnerRule = { prefix: string; owner: string }

export type SkillPolicy = {
  /** Agent ids that may write into the `fleet` category (decision D4). */
  curators: string[]
  /** Pool rules, first match wins; empty by default (decision D1). */
  ownerRules: OwnerRule[]
  /** What a similar existing skill does to a create (decision D2). */
  similarMode: SimilarMode
  /** Minimum semantic score for a similar hit (decision D2: start value 0.78). */
  similarThreshold: number
  /** Body characters added to the name for the similar search query. */
  similarQueryChars: number
  /** Similar candidates returned to the caller. */
  similarCandidates: number
  /** Skill rows that a default a2a_recall returns. */
  recallLimit: number
  /** Skill rows read from the brain before rows of one name collapse. */
  recallScan: number
  /** Candidates in an `exists` or `ambiguous_name` result. */
  candidatesMax: number
  /** Similar rows in a `not_found` result of a2a_skill_get. */
  notFoundSimilar: number
  /** Rows read by the exact name lookup in other categories. */
  otherScanLimit: number
  /** Longest skill name after normalization. */
  nameMaxChars: number
  /** Largest skill body in UTF-8 bytes. */
  maxBodyBytes: number
  /** Most tags on one skill. */
  maxTags: number
  /** Longest tag. */
  maxTagChars: number
  /** Longest `different_because` text. */
  reasonMaxChars: number
  /** Longest summary in a candidate or recall row. */
  summaryChars: number
  /** Brain environment of a new skill page. */
  writeEnvironment: string
  /** Longest trimmed note title. */
  noteTitleMaxChars: number
  /** Longest trimmed caller-reported note role. */
  noteOwnerRoleMaxChars: number
  /** Note hits that a2a_recall asks the brain for when the caller gives no limit. */
  notesLimit: number
  /** Note hits that the text result of a2a_recall shows when the caller gives no limit. */
  textHits: number
  /** Minimum semantic score of a hit in the text result of a2a_recall. */
  minScore: number
  /** Result format of a2a_recall when the caller gives none. */
  recallFormat: RecallFormat
  /** Characters of an a2a_brain_get result without `section`: text, section list and hint together. */
  brainGetMaxChars: number
  /** Characters of a skill get result without `section`: body, section list and hint together. */
  skillGetMaxChars: number
  /** Sections listed in a get result, a save receipt or a wrong-section error. */
  maxSections: number
  /** Longest section name in those lists; a longer heading is listed by its first characters. */
  sectionNameChars: number
  /** Headings that a save receipt checks in a skill body (`missing_sections`). */
  requiredSections: readonly string[]
}

type NumberField = { key: string; def: number; min: number; max: number; integer: boolean }
type NumberName = Exclude<keyof SkillPolicy, 'curators' | 'ownerRules' | 'similarMode' | 'writeEnvironment' | 'recallFormat' | 'requiredSections'>

/** Configuration-plane key, safe default and accepted bounds for each numeric tunable. */
export const SKILL_POLICY_NUMBERS: Readonly<Record<NumberName, NumberField>> = Object.freeze({
  similarThreshold: { key: skillSettings.threshold, def: 0.78, min: 0.5, max: 1, integer: false },
  similarQueryChars: { key: 'a2a.skills.similar_query_chars', def: 800, min: 100, max: 4_000, integer: true },
  similarCandidates: { key: 'a2a.skills.similar_candidates', def: 3, min: 1, max: 10, integer: true },
  recallLimit: { key: 'a2a.skills.recall_limit', def: 3, min: 1, max: 20, integer: true },
  recallScan: { key: 'a2a.skills.recall_scan', def: 10, min: 1, max: BRAIN_SEARCH_MAX_ROWS, integer: true },
  candidatesMax: { key: 'a2a.skills.candidates_max', def: 5, min: 1, max: 20, integer: true },
  notFoundSimilar: { key: 'a2a.skills.not_found_similar', def: 3, min: 0, max: 10, integer: true },
  otherScanLimit: { key: 'a2a.skills.other_scan_limit', def: 50, min: 1, max: BRAIN_SEARCH_MAX_ROWS, integer: true },
  nameMaxChars: { key: 'a2a.skills.name_max_chars', def: 64, min: 16, max: 80, integer: true },
  // Slice 1 has one body limit for every writer: the curator limit of the design (65,536 bytes).
  maxBodyBytes: { key: skillSettings.bodyBytes, def: 65_536, min: 1_024, max: 1_048_576, integer: true },
  maxTags: { key: 'a2a.skills.max_tags', def: 24, min: 0, max: 64, integer: true },
  maxTagChars: { key: 'a2a.skills.max_tag_chars', def: 64, min: 8, max: 128, integer: true },
  reasonMaxChars: { key: skillSettings.reasonLimit, def: 500, min: 20, max: 2_000, integer: true },
  summaryChars: { key: 'a2a.skills.summary_chars', def: 160, min: 40, max: 400, integer: true },
  skillGetMaxChars: { key: 'a2a.skills.get_max_chars', def: 6_000, min: 1_000, max: 1_048_576, integer: true },
  noteTitleMaxChars: { key: 'a2a.notes.title_max_chars', def: 256, min: 1, max: 1024, integer: true },
  noteOwnerRoleMaxChars: { key: 'a2a.notes.owner_role_max_chars', def: 64, min: 1, max: 256, integer: true },
  // 5 = the a2a_recall default before 13680, so a `format: "json"` call reads what it read before.
  notesLimit: { key: 'a2a.recall.limit', def: 5, min: 1, max: BRAIN_SEARCH_MAX_ROWS, integer: true },
  textHits: { key: 'a2a.recall.text_hits', def: 3, min: 1, max: BRAIN_SEARCH_MAX_ROWS, integer: true },
  // 0.60 keeps 75 of 79 known targets and removes 112 of 131 eval hits (study section 2.3).
  minScore: { key: 'a2a.recall.min_score', def: 0.6, min: 0, max: 1, integer: false },
  brainGetMaxChars: { key: 'a2a.brain_get.max_chars', def: 6_000, min: 1_000, max: 1_048_576, integer: true },
  // 30 names of 80 characters fit the 6,000 default limits with room for the text.
  maxSections: { key: 'a2a.brain_get.max_sections', def: 30, min: 1, max: 200, integer: true },
  sectionNameChars: { key: 'a2a.brain_get.section_name_chars', def: 80, min: 16, max: 400, integer: true },
})

/** Configuration-plane keys of the list, enum and string tunables. */
export const SKILL_POLICY_KEYS = Object.freeze({
  curators: 'a2a.skills.curators',
  ownerRules: 'a2a.skills.owner_rules',
  similarMode: 'a2a.skills.similar_mode',
  writeEnvironment: 'a2a.skills.write_environment',
  recallFormat: 'a2a.recall.default_format',
  requiredSections: 'a2a.skills.required_sections',
})

const LIST_MAX = Object.freeze({ curators: 256, ownerRules: 64, requiredSections: 16 })
/** A required section is a heading text: printable, no `#`, no line break. */
const SECTION_NAME_RE = /^[^#\u0000-\u001f\u007f]{1,64}$/
/**
 * The five headings that the self-learning prompt asks for and that the eval lint checks
 * (a2a-eval SCORING.lint_parts). The default adds no other required section.
 */
const DEFAULT_REQUIRED_SECTIONS = Object.freeze(['When to use', 'Steps', 'Script', 'Proof', 'Limits'])
const ENVIRONMENT_RE = /^[a-z0-9][a-z0-9_-]{0,79}$/

const NUMBER_DEFAULTS = Object.fromEntries(Object.entries(SKILL_POLICY_NUMBERS).map(([name, field]) => [name, field.def])) as Record<NumberName, number>

export const DEFAULT_SKILL_POLICY: SkillPolicy = Object.freeze({
  curators: [],
  ownerRules: [],
  similarMode: 'confirm',
  writeEnvironment: 'shared',
  recallFormat: 'text',
  requiredSections: DEFAULT_REQUIRED_SECTIONS,
  ...NUMBER_DEFAULTS,
})

function numberValue(raw: unknown, field: NumberField): number | undefined {
  if (typeof raw !== 'number' || !Number.isFinite(raw)) return undefined
  if (field.integer && !Number.isInteger(raw)) return undefined
  return raw >= field.min && raw <= field.max ? raw : undefined
}

function curatorsValue(raw: unknown): string[] | undefined {
  if (!Array.isArray(raw) || raw.length > LIST_MAX.curators) return undefined
  if (!raw.every((id) => typeof id === 'string' && AGENT_ID_RE.test(id))) return undefined
  return [...new Set(raw as string[])]
}

function ownerRulesValue(raw: unknown): OwnerRule[] | undefined {
  if (!Array.isArray(raw) || raw.length > LIST_MAX.ownerRules) return undefined
  const rules: OwnerRule[] = []
  for (const rule of raw) {
    if (!rule || typeof rule !== 'object' || Object.keys(rule).sort().join(',') !== 'owner,prefix') return undefined
    const { prefix, owner } = rule as Record<string, unknown>
    if (typeof prefix !== 'string' || !AGENT_ID_RE.test(prefix)) return undefined
    if (typeof owner !== 'string' || !CATEGORY_RE.test(owner) || isReservedCategory(owner)) return undefined
    rules.push({ prefix, owner })
  }
  return rules
}

function similarModeValue(raw: unknown): SimilarMode | undefined {
  return typeof raw === 'string' && (SIMILAR_MODES as readonly string[]).includes(raw) ? raw as SimilarMode : undefined
}

function environmentValue(raw: unknown): string | undefined {
  return typeof raw === 'string' && ENVIRONMENT_RE.test(raw) ? raw : undefined
}

function recallFormatValue(raw: unknown): RecallFormat | undefined {
  return typeof raw === 'string' && (RECALL_FORMATS as readonly string[]).includes(raw) ? raw as RecallFormat : undefined
}

function requiredSectionsValue(raw: unknown): string[] | undefined {
  if (!Array.isArray(raw) || raw.length > LIST_MAX.requiredSections) return undefined
  if (!raw.every((name) => typeof name === 'string' && name.trim() === name && SECTION_NAME_RE.test(name))) return undefined
  return [...new Set(raw as string[])]
}

/**
 * Build a complete policy from raw plane values keyed by policy field name. An absent value takes
 * its default; an invalid one takes its default and its key is reported.
 */
export function sanitizeSkillPolicy(raw: Partial<Record<keyof SkillPolicy, unknown>> = {}): { policy: SkillPolicy; rejected: string[] } {
  const policy = { ...DEFAULT_SKILL_POLICY } as SkillPolicy
  const rejected: string[] = []
  const take = <K extends keyof SkillPolicy>(name: K, key: string, parse: (value: unknown) => SkillPolicy[K] | undefined): void => {
    if (raw[name] === undefined) return
    const value = parse(raw[name])
    if (value === undefined) rejected.push(key)
    else policy[name] = value
  }
  for (const [name, field] of Object.entries(SKILL_POLICY_NUMBERS) as [NumberName, NumberField][]) {
    take(name, field.key, (value) => numberValue(value, field))
  }
  take('curators', SKILL_POLICY_KEYS.curators, curatorsValue)
  take('ownerRules', SKILL_POLICY_KEYS.ownerRules, ownerRulesValue)
  take('similarMode', SKILL_POLICY_KEYS.similarMode, similarModeValue)
  take('writeEnvironment', SKILL_POLICY_KEYS.writeEnvironment, environmentValue)
  take('recallFormat', SKILL_POLICY_KEYS.recallFormat, recallFormatValue)
  take('requiredSections', SKILL_POLICY_KEYS.requiredSections, requiredSectionsValue)
  return { policy, rejected }
}

const KEY_BY_FIELD: Readonly<Record<keyof SkillPolicy, string>> = Object.freeze({
  ...Object.fromEntries(Object.entries(SKILL_POLICY_NUMBERS).map(([name, field]) => [name, field.key])),
  ...SKILL_POLICY_KEYS,
}) as Record<keyof SkillPolicy, string>

/** Resolve every tunable for one agent from a verified snapshot. Pure; used by the reader and tests. */
export function resolveSkillPolicy(snapshot: RuntimeConfigSnapshot, agentId: string, nowMs = Date.now()): { policy: SkillPolicy; rejected: string[] } {
  const requester = bindDirectRequester(agentId)
  const raw: Partial<Record<keyof SkillPolicy, unknown>> = {}
  for (const [name, key] of Object.entries(KEY_BY_FIELD) as [keyof SkillPolicy, string][]) {
    const resolved = resolveConfigEntry(snapshot, requester, key, `agent:${agentId}`, nowMs)
    if (resolved.found) raw[name] = resolved.value
  }
  return sanitizeSkillPolicy(raw)
}

/** The section list caps of a policy (brain_view.ts SectionLimits). */
export function sectionLimits(policy: Pick<SkillPolicy, 'maxSections' | 'sectionNameChars'>): { maxSections: number; nameChars: number } {
  return { maxSections: policy.maxSections, nameChars: policy.sectionNameChars }
}

export type SkillPolicyRead = {
  policy: SkillPolicy
  /**
   * `defaults`: no plane for this process, no projection, or no valid caller id.
   * `plane`: read from a verified snapshot. `unavailable`: the plane exists and could not be read;
   * the defaults apply and fleet writes are refused.
   */
  source: 'defaults' | 'plane' | 'unavailable'
  revision?: number
  rejected: string[]
}

const loggedRejections = new Set<string>()

function logRejected(read: SkillPolicyRead): void {
  for (const key of read.rejected) {
    const marker = `${read.revision ?? '-'}:${key}`
    if (loggedRejections.has(marker)) continue
    loggedRejections.add(marker)
    console.error(`${new Date().toISOString()} warn [skill-policy] skill_policy_value_rejected key=${key} revision=${read.revision ?? '-'}`)
  }
}

/** Read the live skill policy for one caller. Never throws. */
export async function readSkillPolicy(resolver: Pick<RuntimeConfigResolver, 'readConfiguration'> | null | undefined, agentId: string | undefined): Promise<SkillPolicyRead> {
  if (!resolver || !agentId || !AGENT_ID_RE.test(agentId)) return { policy: DEFAULT_SKILL_POLICY, source: 'defaults', rejected: [] }
  try {
    const projection = await resolver.readConfiguration()
    if (!projection.ok) {
      return { policy: DEFAULT_SKILL_POLICY, source: projection.reason === 'no_projection' ? 'defaults' : 'unavailable', rejected: [] }
    }
    const { policy, rejected } = resolveSkillPolicy(projection.snapshot, agentId)
    const read: SkillPolicyRead = { policy, source: 'plane', revision: projection.snapshot.revision, rejected }
    logRejected(read)
    return read
  } catch {
    return { policy: DEFAULT_SKILL_POLICY, source: 'unavailable', rejected: [] }
  }
}
