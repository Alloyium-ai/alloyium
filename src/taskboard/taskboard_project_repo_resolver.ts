import { lstat, realpath } from 'node:fs/promises'
import { basename, join, resolve as resolvePath } from 'node:path'
import type { RedisClient } from 'bun'
import { createResilientRedis } from '../transport/redis_client.ts'
import { bindDirectRequester, type RuntimeConfigResolver, type RuntimeProject } from '../runtime/runtime_config_plane.ts'
import { runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'

export type TaskboardProjectRepoResolution =
  | {
      ok: true
      project_id: number
      cwd?: string
      launch_worktree?: string
      source: 'runtime-config' | 'env-map' | 'env-worktree-map' | 'task-payload' | 'project-local-path' | 'project-repo-name' | 'project-git-url'
      project?: Record<string, unknown>
    }
  | {
      ok: false
      project_id: number | null
      error: 'repo_resolution_failed' | 'repo_checkout_failed' | 'repo_unavailable_for_worker'
      detail?: unknown
    }

export type TaskboardProjectRepoResolver = (input: TaskboardProjectRepoResolverInput) => Promise<TaskboardProjectRepoResolution>

export type TaskboardProjectRepoResolverInput = {
  projectId: number | null
  task?: Record<string, unknown>
  taskboardUrl?: string
  taskboardToken?: string | null
  allowRemoteGit?: boolean
  env?: Record<string, string | undefined>
  fetchImpl?: typeof fetch
  runtimeConfigResolver?: RuntimeConfigResolver | null
  authenticatedRequesterId?: string
  authenticatedRequesterRoles?: string[]
}

type Candidate = {
  cwd: string
  source: Extract<TaskboardProjectRepoResolution, { ok: true }>['source']
  project?: Record<string, unknown>
}

const LOCAL_PATH_FIELDS = [
  'local_path',
  'repo_local_path',
  'repository_local_path',
  'workspace_path',
  'cwd',
  'path',
]

const REPO_REF_FIELDS = [
  'repo_url',
  'repository_url',
  'git_url',
  'clone_url',
  'repo',
  'repository',
  'source_ref',
  'slug',
  'name',
]

const REMOTE_REPO_FIELDS = [
  'git_url',
  'repo_url',
  'repository_url',
  'clone_url',
]

const BRANCH_FIELDS = [
  'git_branch',
  'default_branch',
  'branch',
]

let runtimeRedis: RedisClient | null = null

export function taskboardRepoResolutionEnabled(env: Record<string, string | undefined> = process.env): boolean {
  return ['1', 'true', 'yes', 'on'].includes((env.TASKBOARD_DISPATCH_RESOLVE_REPO ?? '').trim().toLowerCase())
}

export async function resolveTaskboardProjectRepo(input: TaskboardProjectRepoResolverInput): Promise<TaskboardProjectRepoResolution> {
  const env = input.env ?? process.env
  const projectId = input.projectId
  if (projectId == null || !Number.isInteger(projectId) || projectId <= 0) {
    return { ok: false, project_id: null, error: 'repo_resolution_failed', detail: 'missing_project_id' }
  }

  const candidates: Candidate[] = []
  const mapped = parseProjectCwdMap(env.TASKBOARD_DISPATCH_PROJECT_CWD_MAP ?? env.TASKBOARD_DISPATCH_PROJECT_CWD_JSON).get(projectId)
  const mappedWorktree = input.allowRemoteGit
    ? safeRemoteWorktreeSpec(parseProjectStringMap(env.TASKBOARD_DISPATCH_PROJECT_WORKTREE_MAP ?? env.TASKBOARD_DISPATCH_PROJECT_WORKTREE_JSON).get(projectId))
    : null

  const legacyProject = await fetchProject(projectId, input.taskboardUrl ?? env.TASKBOARD_URL, input.taskboardToken ?? env.TASKBOARD_API_TOKEN ?? env.TASKBOARD_BEARER_TOKEN, input.fetchImpl ?? fetch)
  const runtimeResolver = input.runtimeConfigResolver === undefined ? taskboardRuntimeConfigResolver(env) : input.runtimeConfigResolver
  const requesterId = input.authenticatedRequesterId ?? env.A2A_AGENT_ID
  let project = legacyProject
  let runtimeProjectSelected = false
  if (runtimeResolver && requesterId) {
    let requester
    try { requester = bindDirectRequester(requesterId, input.authenticatedRequesterRoles ?? []) } catch { requester = null }
    if (requester) {
      const decision = await runtimeResolver.project({
        requester,
        selector: projectId,
        legacy: () => legacyProject ? legacyProjectAsRuntimeProject(legacyProject, projectId, requesterId) : null,
      })
      if ((decision.migration_mode === 'store' || decision.migration_mode === 'intersection') && (!decision.found || !decision.allowed)) {
        return { ok: false, project_id: projectId, error: 'repo_resolution_failed', detail: decision.reason }
      }
      if (decision.project && decision.allowed && decision.migration_mode !== 'legacy' && decision.migration_mode !== 'legacy-fallback') {
        project = runtimeProjectAsRecord(decision.project)
        runtimeProjectSelected = true
      }
    }
  }

  if (runtimeProjectSelected) {
    const runtimePath = firstLocalPath(project)
    if (runtimePath) candidates.push({ cwd: runtimePath, source: 'runtime-config', project: project ?? undefined })
  }
  if (mapped && !runtimeProjectSelected) candidates.push({ cwd: mapped, source: 'env-map' })
  const taskCandidate = firstLocalPath(input.task)
  if (taskCandidate && !runtimeProjectSelected) candidates.push({ cwd: taskCandidate, source: 'task-payload' })
  const remoteWorktree = (!runtimeProjectSelected ? mappedWorktree : null) ?? (input.allowRemoteGit
    ? launchWorktreeFromRecords(project, input.task, env.TASKBOARD_DISPATCH_LAUNCH_BASE_REF)
    : null)
  if (project) {
    const projectLocal = firstLocalPath(project)
    if (projectLocal) candidates.push({ cwd: projectLocal, source: 'project-local-path', project })

    const repoName = repoNameFromProject(project)
    if (repoName) {
      const root = stripTrailingSlashes(env.TASKBOARD_DISPATCH_LOCAL_REPO_ROOT ?? '/project')
      candidates.push({ cwd: join(root, repoName), source: 'project-repo-name', project })
    }
  }

  const taskRepoName = repoNameFromProject(input.task)
  if (taskRepoName) {
    const root = stripTrailingSlashes(env.TASKBOARD_DISPATCH_LOCAL_REPO_ROOT ?? '/project')
    candidates.push({ cwd: join(root, taskRepoName), source: 'project-repo-name' })
  }

  const allowedRoots = parsePathList(env.TASKBOARD_DISPATCH_CWD_ROOTS ?? env.CODEX_BUILD_CWD_ROOTS ?? '/project')
  if (!allowedRoots.length) return { ok: false, project_id: projectId, error: 'repo_unavailable_for_worker', detail: 'no_allowed_roots' }

  const seen = new Set<string>()
  const failures: unknown[] = []
  for (const candidate of candidates) {
    const cwd = candidate.cwd.trim()
    if (!cwd || seen.has(cwd)) continue
    seen.add(cwd)
    const validation = await validateLocalCwd(cwd, allowedRoots)
    if (validation.ok) {
      return {
        ok: true,
        project_id: projectId,
        cwd: validation.cwd,
        source: candidate.source,
        ...(remoteWorktree ? { launch_worktree: remoteWorktree } : {}),
        ...(candidate.project ? { project: candidate.project } : {}),
      }
    }
    failures.push({ cwd, error: validation.error, detail: validation.detail })
  }

  // Launch-mode dispatch does not require the repository to be pre-cloned on the
  // dispatcher or launcher host. The launcher owns the authenticated, isolated
  // clone and returns the worker's real cwd before the codex job is sent.
  if (remoteWorktree) {
    return {
      ok: true,
      project_id: projectId,
      launch_worktree: remoteWorktree,
      source: mappedWorktree ? 'env-worktree-map' : runtimeProjectSelected ? 'runtime-config' : 'project-git-url',
      ...(project ? { project } : {}),
    }
  }

  return {
    ok: false,
    project_id: projectId,
    error: failures.some((f: any) => f?.error === 'repo_checkout_failed')
      ? 'repo_checkout_failed'
      : failures.some((f: any) => f?.error === 'repo_unavailable_for_worker')
        ? 'repo_unavailable_for_worker'
        : 'repo_resolution_failed',
    detail: failures.length ? failures : 'no_local_repo_candidate',
  }
}

/** Share the dispatcher's enrolled config-plane connection with its project and queue consumers. */
export function taskboardRuntimeConfigResolver(env: Record<string, string | undefined>): RuntimeConfigResolver | null {
  if (!env.ALLOYIUM_DEPLOYMENT_ID?.trim() || !env.REDIS_URL?.trim()) return null
  runtimeRedis ??= createResilientRedis(env.REDIS_URL, { label: 'taskboard-repo-resolver' })
  return runtimeConfigResolverFromRedis(runtimeRedis, env)
}

function legacyProjectAsRuntimeProject(project: Record<string, unknown>, projectId: number, requesterId: string): RuntimeProject | null {
  const repoUrl = firstRemoteRepo(project)
  if (!repoUrl) return null
  const baseRef = firstSafeBranch(project) ?? stringValue(project.source_ref) ?? ''
  return {
    project_id: String(projectId),
    external_id: projectId,
    name: stringValue(project.name) ?? String(projectId),
    repo_url: repoUrl,
    base_ref: baseRef,
    policy_ref: stringValue(project.branch_policy_ref) ?? baseRef,
    workspace_selector: firstLocalPath(project) ?? String(projectId),
    role_access: [],
    enabled: true,
    provenance: { actor_id: requesterId, reason: 'staged legacy project fallback', recorded_at: new Date(0).toISOString() },
  }
}

function runtimeProjectAsRecord(project: RuntimeProject): Record<string, unknown> {
  return {
    id: project.external_id,
    project_id: project.external_id,
    name: project.name,
    git_url: project.repo_url,
    git_branch: project.base_ref,
    branch_policy_ref: project.policy_ref,
    workspace_path: project.workspace_selector.startsWith('/') ? project.workspace_selector : undefined,
    workspace_selector: project.workspace_selector,
  }
}

function launchWorktreeFromRecords(
  project: Record<string, unknown> | null,
  task: Record<string, unknown> | undefined,
  configuredBaseRef: string | undefined,
): string | null {
  for (const record of [project, task]) {
    if (!record) continue
    const repo = firstRemoteRepo(record)
    if (!repo) continue
    const baseRef = firstSafeBranch(record)
      ?? safeGitRef(configuredBaseRef)
      ?? 'origin/main'
    return `${repo}@${baseRef}`
  }
  return null
}

function firstRemoteRepo(record: Record<string, unknown>): string | null {
  for (const key of REMOTE_REPO_FIELDS) {
    const value = stringValue(record[key])
    if (value && isRemoteGitRef(value)) return value
  }
  const nested = recordValue(record.repository)
  if (nested) {
    for (const key of REMOTE_REPO_FIELDS) {
      const value = stringValue(nested[key])
      if (value && isRemoteGitRef(value)) return value
    }
  }
  return null
}

function firstSafeBranch(record: Record<string, unknown>): string | null {
  for (const key of BRANCH_FIELDS) {
    const branch = safeGitRef(stringValue(record[key]))
    if (branch) return branch
  }
  const nested = recordValue(record.repository)
  if (nested) {
    for (const key of BRANCH_FIELDS) {
      const branch = safeGitRef(stringValue(nested[key]))
      if (branch) return branch
    }
  }
  return null
}

function isRemoteGitRef(value: string): boolean {
  const raw = value.trim()
  if (!raw || /[\r\n]/.test(raw)) return false
  return /^[a-z][a-z0-9+.-]*:\/\//i.test(raw) || /^[A-Za-z0-9._-]+@[^:\s]+:.+/.test(raw)
}

function safeRemoteWorktreeSpec(value: string | undefined): string | null {
  const raw = value?.trim()
  if (!raw || /[\r\n]/.test(raw)) return null
  const at = raw.lastIndexOf('@')
  if (at <= 0 || at >= raw.length - 1) return null
  const repo = raw.slice(0, at).trim()
  const baseRef = safeGitRef(raw.slice(at + 1))
  return isRemoteGitRef(repo) && baseRef ? `${repo}@${baseRef}` : null
}

/**
 * Validate a git ref, rejecting every shape `git check-ref-format` refuses plus control bytes.
 *
 * Exported for #12024: the one-shot queue resolves a base branch per project and must apply the
 * exact same ref grammar as repo resolution instead of inventing a second, weaker validator.
 */
export function safeGitRef(value: string | null | undefined): string | null {
  const ref = value?.trim()
  if (!ref || ref.length > 255 || /[\x00-\x20\x7f~^:?*\\[]/.test(ref)) return null
  if (ref.startsWith('-') || ref.startsWith('.') || ref.endsWith('.') || ref.endsWith('/') || ref.includes('..') || ref.includes('@{') || ref.includes('//')) return null
  return ref
}

async function fetchProject(
  projectId: number,
  baseUrl: string | undefined,
  token: string | null | undefined,
  fetchImpl: typeof fetch,
): Promise<Record<string, unknown> | null> {
  const base = baseUrl?.trim()?.replace(/\/+$/, '')
  if (!base) return null

  for (const path of [`/api/projects/${projectId}`, `/api/projects?id=${encodeURIComponent(String(projectId))}`]) {
    try {
      const res = await fetchImpl(`${base}${path}`, {
        headers: token ? { Authorization: `Bearer ${token}` } : undefined,
      })
      if (!res.ok) continue
      const body = await res.json().catch(() => null)
      const project = projectRecordFromResponse(body, projectId)
      if (project) return project
    } catch {
      continue
    }
  }
  return null
}

function projectRecordFromResponse(body: unknown, projectId: number): Record<string, unknown> | null {
  const direct = recordValue(body)
  if (direct) {
    const nested = recordValue(direct.project) ?? recordValue(direct.data)
    if (nested) return nested
    if (numberValue(direct.id) === projectId) return direct
    const items = Array.isArray(direct.items) ? direct.items : Array.isArray(direct.projects) ? direct.projects : null
    const match = items?.map(recordValue).find((item) => numberValue(item?.id) === projectId)
    if (match) return match
  }
  if (Array.isArray(body)) {
    return body.map(recordValue).find((item) => numberValue(item?.id) === projectId) ?? null
  }
  return null
}

function firstLocalPath(record: Record<string, unknown> | undefined): string | null {
  if (!record) return null
  for (const key of LOCAL_PATH_FIELDS) {
    const value = stringValue(record[key])
    if (value && isAbsoluteLocalPath(value)) return value
  }
  const nested = recordValue(record.repository)
  if (nested) {
    for (const key of LOCAL_PATH_FIELDS) {
      const value = stringValue(nested[key])
      if (value && isAbsoluteLocalPath(value)) return value
    }
  }
  return null
}

function repoNameFromProject(record: Record<string, unknown> | undefined): string | null {
  if (!record) return null
  for (const key of REPO_REF_FIELDS) {
    const value = key === 'repository' ? repoRefFromRepository(record[key]) : stringValue(record[key])
    const name = value ? repoNameFromRef(value) : null
    if (name) return name
  }
  return null
}

function repoRefFromRepository(value: unknown): string | null {
  const record = recordValue(value)
  if (!record) return typeof value === 'string' ? value : null
  for (const key of REPO_REF_FIELDS.filter((field) => field !== 'repository')) {
    const ref = stringValue(record[key])
    if (ref) return ref
  }
  return null
}

function repoNameFromRef(value: string): string | null {
  let raw = value.trim()
  if (!raw || /[\r\n]/.test(raw)) return null
  if (raw.startsWith('forgejo:')) raw = raw.slice('forgejo:'.length)
  raw = raw.replace(/[?#].*$/, '')
  const hash = raw.indexOf('#')
  if (hash >= 0) raw = raw.slice(0, hash)
  raw = raw.replace(/\.git$/i, '').replace(/\/+$/, '')
  const name = basename(raw.includes(':') && !raw.includes('/') ? raw.split(':').pop() ?? raw : raw)
  return /^[A-Za-z0-9._-]{1,128}$/.test(name) ? name : null
}

async function validateLocalCwd(cwd: string, allowedRoots: string[]): Promise<{ ok: true; cwd: string } | { ok: false; error: 'repo_checkout_failed' | 'repo_unavailable_for_worker'; detail?: unknown }> {
  if (!isAbsoluteLocalPath(cwd)) return { ok: false, error: 'repo_unavailable_for_worker', detail: 'not_absolute_local_path' }

  let cwdReal: string
  try {
    const stat = await lstat(cwd)
    if (!stat.isDirectory()) return { ok: false, error: 'repo_checkout_failed', detail: 'not_directory' }
    cwdReal = await realpath(cwd)
  } catch (e) {
    return { ok: false, error: 'repo_checkout_failed', detail: errorMessage(e) }
  }

  for (const root of allowedRoots) {
    try {
      const rootReal = await realpath(root)
      if (isPathWithin(cwdReal, rootReal)) return { ok: true, cwd: cwdReal }
    } catch {
      if (isPathWithin(cwdReal, root)) return { ok: true, cwd: cwdReal }
    }
  }
  return { ok: false, error: 'repo_unavailable_for_worker', detail: { cwd: cwdReal, allowed_roots: allowedRoots } }
}

function parseProjectCwdMap(raw: string | undefined): Map<number, string> {
  return parseProjectStringMap(raw)
}

function parseProjectStringMap(raw: string | undefined): Map<number, string> {
  const out = new Map<number, string>()
  const value = raw?.trim()
  if (!value) return out
  if (value.startsWith('{')) {
    try {
      const parsed = JSON.parse(value)
      if (recordValue(parsed)) {
        for (const [key, val] of Object.entries(parsed)) {
          const id = numberValue(key)
          const cwd = stringValue(val)
          if (id && cwd) out.set(id, cwd)
        }
      }
    } catch {}
    return out
  }
  for (const part of value.split(/[;,\n]/)) {
    const trimmed = part.trim()
    if (!trimmed) continue
    const match = /^(\d+)\s*[=:]\s*(.+)$/.exec(trimmed)
    if (!match) continue
    out.set(Number(match[1]), match[2].trim())
  }
  return out
}

function parsePathList(raw: string): string[] {
  return raw.split(',').map((s) => stripTrailingSlashes(s.trim())).filter((s, i, all) => !!s && all.indexOf(s) === i)
}

function isPathWithin(path: string, root: string): boolean {
  const p = stripTrailingSlashes(resolvePath(path))
  const r = stripTrailingSlashes(resolvePath(root))
  return p === r || (r !== '/' && p.startsWith(`${r}/`))
}

function isAbsoluteLocalPath(value: string): boolean {
  return value.startsWith('/') && !/[\r\n]/.test(value) && !/^[a-z][a-z0-9+.-]*:\/\//i.test(value)
}

function stripTrailingSlashes(value: string): string {
  return value.replace(/\/+$/, '') || '/'
}

function recordValue(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' && value.trim() ? value.trim() : null
}

function numberValue(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return Math.trunc(value)
  if (typeof value === 'string' && /^\d+$/.test(value.trim())) return Number(value.trim())
  return null
}

function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}
