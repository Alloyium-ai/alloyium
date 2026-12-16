// Branch scope for launched-worker publication (ticket 13446, S1-a).
//
// A launched Codex or Claude worker pushes with its own role-scoped Forgejo credential. This module
// decides which branches that worker may push. The allowed branch patterns are one signed row of the
// runtime configuration plane (DB -> Redis projection). The worker reads the row again on every push,
// so a change takes effect at the next push without a restart. A missing plane, a missing row or an
// invalid row refuses the push: there is no code default and no fallback to another identity.
//
// The guard runs inside the worker as a git pre-push hook (worker_push_guard.ts). It stops a mistaken
// push. It is not the server-side boundary: Forgejo branch protection and the identity's own
// repository rights stay the authority.
import { bindDirectRequester, resolveConfigEntry, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

/** Plane key that holds the branch patterns a worker may push. A protocol identifier, not a tunable. */
export const WORKER_PUSH_BRANCHES_KEY = 'worker.push.branch_patterns'

export type WorkerPushRefusal =
  | 'push_identity_missing'
  | 'push_input_invalid'
  | 'push_credential_missing'
  | 'push_scope_unavailable'
  | 'push_scope_missing'
  | 'push_scope_invalid'
  | 'push_ref_not_branch'
  | 'push_ref_invalid'
  | 'push_ref_out_of_scope'

export type WorkerPushScopeRead =
  | { ok: true; patterns: string[]; revision: number }
  | { ok: false; code: WorkerPushRefusal }

export type WorkerPushRefDecision =
  | { allowed: true; branch: string }
  | { allowed: false; code: WorkerPushRefusal }

export type WorkerPushGuardInput = {
  agentId: string | undefined
  remoteUrl: string | undefined
  stdin: string
  credentialFile: string | undefined
  credentialReadable: (path: string) => boolean
  readScope: (agentId: string) => Promise<WorkerPushScopeRead>
}

export type WorkerPushGuardResult =
  | { allowed: true; branches: string[]; revision: number }
  | { allowed: false; code: WorkerPushRefusal; ref?: string }

// git ref namespace for branches; a git protocol constant.
const BRANCH_REF_PREFIX = 'refs/heads/'
// One ref component that `git check-ref-format` accepts, narrowed to the characters branch names use.
const REF_COMPONENT_RE = /^[A-Za-z0-9_][A-Za-z0-9._-]*$/

function validRefComponent(part: string): boolean {
  return REF_COMPONENT_RE.test(part) && !part.includes('..') && !part.endsWith('.') && !part.endsWith('.lock')
}

/** True when `name` (a branch name without `refs/heads/`) is a branch this guard can scope. */
export function isScopableBranch(name: string): boolean {
  return name.length > 0 && name.split('/').every(validRefComponent)
}

/**
 * True when `pattern` is an exact branch name or `<prefix>/*`. A bare `*`, `**` or a partial glob is
 * refused, so one row cannot open every branch by accident.
 */
export function isBranchPattern(pattern: unknown): pattern is string {
  if (typeof pattern !== 'string') return false
  const parts = pattern.split('/')
  if (parts.at(-1) !== '*') return parts.every(validRefComponent)
  return parts.length > 1 && parts.slice(0, -1).every(validRefComponent)
}

/** `<prefix>/*` matches every branch below the prefix (the `*` spans `/`); other patterns match exactly. */
export function branchMatchesPattern(branch: string, pattern: string): boolean {
  if (!pattern.endsWith('/*')) return branch === pattern
  const prefix = pattern.slice(0, -1)
  return branch.length > prefix.length && branch.startsWith(prefix)
}

/** The pattern list of a plane value, or null when the value is not a list of branch patterns. */
export function checkedBranchPatterns(value: unknown): string[] | null {
  return Array.isArray(value) && value.every(isBranchPattern) ? [...value] : null
}

/** Decide one remote ref against the allowed patterns. Tags and other ref namespaces are refused. */
export function pushRefDecision(remoteRef: string, patterns: readonly string[]): WorkerPushRefDecision {
  if (!remoteRef.startsWith(BRANCH_REF_PREFIX)) return { allowed: false, code: 'push_ref_not_branch' }
  const branch = remoteRef.slice(BRANCH_REF_PREFIX.length)
  if (!isScopableBranch(branch)) return { allowed: false, code: 'push_ref_invalid' }
  if (!patterns.some((pattern) => branchMatchesPattern(branch, pattern))) return { allowed: false, code: 'push_ref_out_of_scope' }
  return { allowed: true, branch }
}

/**
 * Remote refs from the pre-push hook input (`<local ref> <local oid> <remote ref> <remote oid>` per
 * line, see githooks(5)), or null when a line has another shape.
 */
export function parsePrePushRefs(stdin: string): string[] | null {
  const refs: string[] = []
  for (const line of stdin.split('\n')) {
    const fields = line.trim().split(/\s+/).filter(Boolean)
    if (fields.length === 0) continue
    if (fields.length !== 4) return null
    refs.push(fields[2]!)
  }
  return refs
}

/** Read the allowed patterns for `agentId` from the live plane, with the row target `agent:<id>`. */
export async function readWorkerPushScope(
  resolver: RuntimeConfigResolver | null,
  agentId: string,
  nowMs = Date.now(),
): Promise<WorkerPushScopeRead> {
  if (!resolver) return { ok: false, code: 'push_scope_unavailable' }
  let projection
  try {
    projection = await resolver.readConfiguration()
  } catch {
    return { ok: false, code: 'push_scope_unavailable' }
  }
  if (!projection.ok) return { ok: false, code: 'push_scope_unavailable' }
  let resolved
  try {
    resolved = resolveConfigEntry(projection.snapshot, bindDirectRequester(agentId), WORKER_PUSH_BRANCHES_KEY, `agent:${agentId}`, nowMs)
  } catch {
    // bindDirectRequester refuses an id outside the token grammar; such an id has no plane rows.
    return { ok: false, code: 'push_identity_missing' }
  }
  if (!resolved.found) return { ok: false, code: 'push_scope_missing' }
  const patterns = checkedBranchPatterns(resolved.value)
  if (!patterns) return { ok: false, code: 'push_scope_invalid' }
  return { ok: true, patterns, revision: projection.snapshot.revision }
}

function usesHttpTransport(remoteUrl: string | undefined): boolean {
  return /^https?:\/\//i.test(remoteUrl ?? '')
}

/**
 * Decide one push. An HTTP(S) push needs the worker's own credential file, because the launcher's
 * credential helper reads only that file. Every ref must be a branch inside the signed scope.
 */
export async function guardWorkerPush(input: WorkerPushGuardInput): Promise<WorkerPushGuardResult> {
  const agentId = input.agentId?.trim()
  if (!agentId) return { allowed: false, code: 'push_identity_missing' }
  const refs = parsePrePushRefs(input.stdin)
  if (!refs) return { allowed: false, code: 'push_input_invalid' }
  if (usesHttpTransport(input.remoteUrl) && !(input.credentialFile && input.credentialReadable(input.credentialFile))) {
    return { allowed: false, code: 'push_credential_missing' }
  }
  const scope = await input.readScope(agentId)
  if (!scope.ok) return { allowed: false, code: scope.code }
  const branches: string[] = []
  for (const ref of refs) {
    const decision = pushRefDecision(ref, scope.patterns)
    if (!decision.allowed) return { allowed: false, code: decision.code, ref }
    branches.push(decision.branch)
  }
  return { allowed: true, branches, revision: scope.revision }
}
