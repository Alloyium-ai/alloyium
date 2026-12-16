import { resolveOneshotWorkflow, type OneshotWorkflow } from './taskboard_oneshot_workflow.ts'
import { validCodexModel, validCodexEffort, CODEX_FLEET_DEFAULTS_SURFACE } from '../codex/codex_fleet_defaults.ts'
import { bindDirectRequester, resolveConfigEntry, snapshotSha256, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { isOneshotLocalEndpointList } from './taskboard_oneshot_queue.ts'

import { parseOneshotExecutionOverride } from './taskboard_execution_preferences.ts'
export { parseOneshotExecutionOverride, type OneshotExecutionOverride } from './taskboard_execution_preferences.ts'
export type OneshotExecutionSelection = {
  backend: 'codex' | 'pi'; model: string; effort: string; endpoint: string
  routing_revision: number; routing_sha256: string; routing_source: string; workflow?: OneshotWorkflow
}

/** Select typed request fields, then signed project fields, then signed fleet defaults. */
export async function resolveOneshotExecution(input: {
  resolver: RuntimeConfigResolver | null; agentId: string; projectId?: number | null; taskId?: number | null; epicId?: number | null; explicit?: unknown
}): Promise<OneshotExecutionSelection> {
  const explicit = parseOneshotExecutionOverride(input.explicit)
  const projection = await input.resolver?.readConfiguration(CODEX_FLEET_DEFAULTS_SURFACE)
  if (!projection?.ok || projection.snapshot.migration.surfaces[CODEX_FLEET_DEFAULTS_SURFACE] !== 'store') {
    throw Error('oneshot_execution_signed_defaults_required')
  }
  const snapshot = projection.snapshot, requester = bindDirectRequester(input.agentId)
  const project: Record<string, string> = {}
  if (input.projectId != null) {
    if (!Number.isSafeInteger(input.projectId) || input.projectId <= 0) throw Error('oneshot_execution_project_invalid')
    for (const field of ['backend', 'model', 'effort', 'endpoint']) {
      const entry = resolveConfigEntry(snapshot, requester, `project.${input.projectId}.oneshot.${field}`, `project:${input.projectId}`)
      if (entry.found) {
        if (typeof entry.value !== 'string') throw Error('oneshot_execution_project_invalid')
        const row = snapshot.config.find(item => item.entry_id === entry.entry_id)
        if (row?.target_pattern !== `project:${input.projectId}`) throw Error('oneshot_execution_project_scope_invalid')
        project[field] = entry.value
      }
    }
    parseOneshotExecutionOverride(project)
  }
  const workflow = resolveOneshotWorkflow({ snapshot, requester, projectId: input.projectId, taskId: input.taskId, epicId: input.epicId })
  const backend = explicit.backend ?? (explicit.endpoint ? 'pi' : project.backend ?? (project.endpoint ? 'pi' : 'codex'))
  if (backend === 'codex' && explicit.endpoint && explicit.endpoint !== 'codex') throw Error('oneshot_execution_endpoint_conflict')
  const sources: Record<string, string> = { backend: explicit.backend || explicit.endpoint ? 'request' : project.backend || project.endpoint ? 'project' : 'fleet' }
  const values: Record<string, string> = {}
  for (const field of ['model', 'effort'] as const) {
    const selected = explicit[field] ?? (backend === 'pi' && project.backend !== 'pi' && !project.endpoint ? undefined : project[field])
    if (selected) { values[field] = selected; sources[field] = explicit[field] ? 'request' : 'project'; continue }
    if (backend === 'pi') { values[field] = ''; sources[field] = 'endpoint'; continue }
    const found = resolveConfigEntry(snapshot, requester, `codex.default.${field}`, `agent:${input.agentId}`)
    const entry = snapshot.config.find(row => row.entry_id === found.entry_id)
    const valid = field === 'model' ? validCodexModel : validCodexEffort
    if (!found.found || !entry || (entry.subject_pattern != null && entry.subject_pattern !== '*')
      || entry.target_pattern !== 'agent:*' || !valid(found.value)) throw Error('oneshot_execution_fleet_default_invalid')
    values[field] = found.value
    sources[field] = 'fleet'
  }
  const endpoint = backend === 'codex' ? 'codex' : explicit.endpoint ?? project.endpoint
  if (!endpoint || (backend === 'pi' && !isOneshotLocalEndpointList(endpoint))) {
    throw Error('oneshot_execution_local_endpoint_required')
  }
  return { backend: backend as 'codex' | 'pi', model: values.model!, effort: values.effort!, endpoint,
    routing_revision: snapshot.revision, routing_sha256: snapshotSha256(snapshot), routing_source: JSON.stringify(sources), ...(workflow ? { workflow } : {}) }
}
