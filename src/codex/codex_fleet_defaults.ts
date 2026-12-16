// Signed deployment defaults and exact agent overrides. This module does not load
// model policy/config files, so standing startup can use it before model imports.
import { CODEX_THINKING_LEVELS } from './codex_thinking_levels.ts'
import { bindDirectRequester, resolveConfigEntry, isSubjectPattern, subjectPatternMatches, type RuntimeConfigSnapshot, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export const CODEX_FLEET_DEFAULT_MODEL_KEY = 'codex.default.model'
export const CODEX_FLEET_DEFAULT_EFFORT_KEY = 'codex.default.effort'
export const CODEX_FLEET_DEFAULTS_SURFACE = 'codex-gateway.startup'
export type CodexFleetSelection = { model: string; effort: typeof CODEX_THINKING_LEVELS[number];
  sources: { model: string; effort: string }; entry_ids: string[]; effective_revision?: number | null }
export function validCodexModel(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 128 && value === value.trim() && !/[\s\x00-\x1f\x7f]/.test(value)
}
export function validCodexEffort(value: unknown): value is typeof CODEX_THINKING_LEVELS[number] {
  return typeof value === 'string' && (CODEX_THINKING_LEVELS as readonly string[]).includes(value)
}

export function selectCodexFleetDefaults(snapshot: RuntimeConfigSnapshot, agentId: string,
  explicit: { model?: unknown; effort?: unknown } = {}, nowMs = Date.now()): CodexFleetSelection {
  const requester = bindDirectRequester(agentId)
  const values: Record<string, string> = {}; const sources: Record<string, string> = {}; const entryIds: string[] = []
  for (const field of ['model', 'effort'] as const) {
    const valid = field === 'model' ? validCodexModel : validCodexEffort
    const chosen = explicit[field]
    if (chosen != null && chosen !== '') {
      if (!valid(chosen)) throw new Error(`codex_fleet_selection_invalid:${field}`)
      values[field] = chosen; sources[field] = 'explicit'; continue
    }
    const key = `agent.${agentId}.codex.gw.${field}`
    const exact = resolveConfigEntry(snapshot, requester, key, `agent:${agentId}`, nowMs)
    const override = exact.found ? exact : resolveConfigEntry(snapshot, requester, `codex.startup.codex.gw.${field}`, `agent:${agentId}`, nowMs)
    if (override.found) {
      const entry = snapshot.config.find(entry => entry.entry_id === override.entry_id)!
      if (!entry.subject_pattern || !isSubjectPattern(entry.subject_pattern) || !subjectPatternMatches(agentId, entry.subject_pattern) || entry.target_pattern !== `agent:${entry.subject_pattern}` || !valid(override.value)) {
        throw new Error(`codex_fleet_agent_override_invalid:${field}`)
      }
      values[field] = override.value; sources[field] = 'agent-override'; entryIds.push(entry.entry_id); continue
    }
    const global = resolveConfigEntry(snapshot, requester, field === 'model' ? CODEX_FLEET_DEFAULT_MODEL_KEY : CODEX_FLEET_DEFAULT_EFFORT_KEY, `agent:${agentId}`, nowMs)
    const entry = snapshot.config.find(entry => entry.entry_id === global.entry_id)
    if (!global.found || !entry || (entry.subject_pattern !== undefined && entry.subject_pattern !== '*') || entry.target_pattern !== 'agent:*' || !valid(global.value)) {
      throw new Error(`codex_fleet_default_required:${field}`)
    }
    values[field] = global.value; sources[field] = 'deployment-default'; entryIds.push(entry.entry_id)
  }
  return { model: values.model!, effort: values.effort as CodexFleetSelection['effort'],
    sources: sources as CodexFleetSelection['sources'], entry_ids: entryIds.sort() }
}

export async function readCodexFleetDefaults(resolver: RuntimeConfigResolver | null, agentId: string,
  explicit: { model?: unknown; effort?: unknown }, managed: boolean,
  bootstrap: { model: string; effort: CodexFleetSelection['effort'] }): Promise<CodexFleetSelection> {
  if (explicit.model != null && explicit.model !== '' && explicit.effort != null && explicit.effort !== '') {
    if (!validCodexModel(explicit.model) || !validCodexEffort(explicit.effort)) throw new Error('codex_fleet_selection_invalid')
    return { model: explicit.model, effort: explicit.effort, sources: { model: 'explicit', effort: 'explicit' }, entry_ids: [] }
  }
  if (!managed) {
    const model = explicit.model ?? bootstrap.model; const effort = explicit.effort ?? bootstrap.effort
    if (!validCodexModel(model) || !validCodexEffort(effort)) throw new Error('codex_fleet_selection_invalid')
    return { model, effort, sources: { model: explicit.model == null ? 'bootstrap' : 'explicit', effort: explicit.effort == null ? 'bootstrap' : 'explicit' }, entry_ids: [] }
  }
  if (!resolver) throw new Error('codex_fleet_store_projection_required')
  const projection = await resolver.readConfiguration(CODEX_FLEET_DEFAULTS_SURFACE)
  if (!projection.ok || projection.snapshot.migration.surfaces[CODEX_FLEET_DEFAULTS_SURFACE] !== 'store') {
    throw new Error('codex_fleet_store_projection_required')
  }
  return { ...selectCodexFleetDefaults(projection.snapshot, agentId, explicit), effective_revision: projection.telemetry.effective_revision }
}
