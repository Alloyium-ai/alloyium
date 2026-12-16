import { bindDirectRequester, patternMatches, resolveConfigEntry, type RuntimeConfigSnapshot } from '../runtime/runtime_config_plane.ts'
import { JOB_TOOL_PROFILE_KEY } from '../knowledge/skill_policy.ts'

export const JOB_BRAIN_TOOLS = [
  'a2a_remember', 'a2a_recall', 'a2a_brain_get', 'a2a_skill_save', 'a2a_skill_get',
] as const

export type JobNotePolicy = { sources: readonly string[]; supersedes: boolean }
/** A restricted job identity may not correct or cross-owner supersede another owner's skill. */
export type JobSkillPolicy = { allowCorrect: boolean }
export type JobToolProfile = {
  tools: readonly string[]
  notePolicy: JobNotePolicy
  skillPolicy: JobSkillPolicy
  maxSkillSaves: number
  maxNoteSaves: number
}

// A row without every required field is invalid.
const REQUIRED_FIELDS = [
  'tools', 'note_sources', 'note_supersedes', 'max_skill_saves_per_session', 'max_note_saves_per_session',
]
// An absent optional field keeps today's behaviour. `allow_skill_correct` absent = a correction and a
// cross-owner supersede stay allowed; a job row sets it false.
const OPTIONAL_FIELDS = ['allow_skill_correct']
const ALLOWED_FIELDS = new Set([...REQUIRED_FIELDS, ...OPTIONAL_FIELDS])
const SOURCE_ID = /^[a-z0-9][a-z0-9._-]{0,127}$/

function uniqueList(value: unknown, valid: (item: string) => boolean): value is string[] {
  return Array.isArray(value) && new Set(value).size === value.length
    && Array.from(value).every(item => typeof item === 'string' && valid(item))
}

function saveLimit(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

export function parseJobToolProfile(value: unknown): JobToolProfile | null {
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || !REQUIRED_FIELDS.every(key => Object.hasOwn(value, key))
    || Object.keys(value).some(key => !ALLOWED_FIELDS.has(key))) return null
  const { tools, note_sources, note_supersedes, max_skill_saves_per_session, max_note_saves_per_session, allow_skill_correct } = value as Record<string, unknown>
  if (!uniqueList(tools, name => (JOB_BRAIN_TOOLS as readonly string[]).includes(name))
    || !uniqueList(note_sources, source => SOURCE_ID.test(source)) || note_sources.length === 0
    || typeof note_supersedes !== 'boolean'
    || (allow_skill_correct !== undefined && typeof allow_skill_correct !== 'boolean')
    || !saveLimit(max_skill_saves_per_session) || !saveLimit(max_note_saves_per_session)) return null
  return {
    tools: [...tools],
    notePolicy: { sources: [...note_sources], supersedes: note_supersedes },
    skillPolicy: { allowCorrect: allow_skill_correct === undefined ? true : allow_skill_correct },
    maxSkillSaves: max_skill_saves_per_session,
    maxNoteSaves: max_note_saves_per_session,
  }
}

/** Undefined means there is no applicable row. Null means the row is invalid. */
export function resolveJobToolProfile(snapshot: RuntimeConfigSnapshot, agentId: string, nowMs = Date.now()): JobToolProfile | null | undefined {
  const target = `agent:${agentId}`
  // The plane accepts wildcard/prefix target patterns for this key (validatePattern/isValidPattern
  // allow `*` and trailing-`*`, and resolveConfigEntry matches them via patternMatches), so the
  // pre-filter keys on the row key only and lets the plane's own matcher decide applicability
  //.
  const config = snapshot.config.filter(entry => entry.key === JOB_TOOL_PROFILE_KEY)
  let requester
  try {
    requester = bindDirectRequester(agentId)
  } catch {
    // Fail closed for a published-but-unevaluable row: an id can match the
    // session grammar AGENT_ID_RE (which allows a leading hyphen) without matching the plane
    // TOKEN_RE, so no plane requester can be bound. When the configuration publishes a row
    // whose target pattern matches this identity -- exact, wildcard or prefix, the same
    // patternMatches rule resolveConfigEntry applies -- deny, the same shape an invalid row
    // answers, instead of throwing and letting the caller's catch-all turn it into a silent
    // fail-open. A verified snapshot with no matching target explicitly proves absence.
    if (config.some(entry => patternMatches(target, entry.target_pattern ?? '*'))) return null
    return undefined
  }
  const row = resolveConfigEntry({ ...snapshot, config }, requester, JOB_TOOL_PROFILE_KEY, target, nowMs)
  return row.found ? parseJobToolProfile(row.value) : undefined
}
