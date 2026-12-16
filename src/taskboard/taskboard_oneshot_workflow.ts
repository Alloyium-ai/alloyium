import { resolveConfigEntry, type RuntimeConfigSnapshot, type AuthenticatedRequester } from '../runtime/runtime_config_plane.ts'
import { isFullGitCommit, isSignedWorkflowBase } from '../agents/git_commit.ts'

export type OneshotWorkflow = { repo?: string; base?: string; source_sha?: string; profile?: 'architect' | 'developer'; scope: string }

/** Exact signed task/epic entries override only this workflow, never its umbrella project. */
export function resolveOneshotWorkflow(input: {
  snapshot: RuntimeConfigSnapshot; requester: AuthenticatedRequester; projectId?: number | null
  taskId?: number | null; epicId?: number | null
}): OneshotWorkflow | undefined {
  const scopes = [['task', input.taskId], ['epic', input.epicId]] as const
  const selected: Record<string, string> = {}
  const sources: string[] = []
  for (const [kind, id] of scopes) {
    if (id == null) continue
    if (!Number.isSafeInteger(id) || id <= 0) throw Error('oneshot_workflow_scope_invalid')
    const target = `${kind}:${id}`
    const values: Record<string, string> = {}
    for (const field of ['repo', 'base', 'source_sha', 'profile', 'project_id']) {
      const found = resolveConfigEntry(input.snapshot, input.requester, `${kind}.${id}.oneshot.${field}`, target)
      if (!found.found) continue
      const row = input.snapshot.config.find(entry => entry.entry_id === found.entry_id)
      if (row?.target_pattern !== target || typeof found.value !== 'string') throw Error('oneshot_workflow_exact_scope_required')
      values[field] = found.value
    }
    if (!Object.keys(values).length) continue
    if (values.project_id !== String(input.projectId)) throw Error('oneshot_workflow_project_mismatch')
    if (values.repo && !/^[A-Za-z0-9][A-Za-z0-9._-]*\/[A-Za-z0-9][A-Za-z0-9._-]*$/.test(values.repo)) throw Error('oneshot_workflow_repo_invalid')
    if (values.base && !isSignedWorkflowBase(values.base)) throw Error('oneshot_workflow_base_invalid')
    if ('source_sha' in values && !isFullGitCommit(values.source_sha)) throw Error('oneshot_workflow_source_invalid')
    if (values.profile && !['architect', 'developer'].includes(values.profile)) throw Error('oneshot_workflow_profile_invalid')
    for (const field of ['repo', 'base', 'source_sha', 'profile']) if (selected[field] == null && values[field]) selected[field] = values[field]
    sources.push(target)
  }
  if (!sources.length) return undefined
  if (!!selected.repo !== !!selected.base) throw Error('oneshot_workflow_repo_base_pair_required')
  if (selected.source_sha && (!selected.repo || !selected.base)) throw Error('oneshot_workflow_source_binding_required')
  return { ...selected, scope: sources.join(',') } as OneshotWorkflow
}
