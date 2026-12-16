/**
 * Live configuration of the GC sweeper's launcher-worktree pass.
 *
 * Every tunable of the pass comes from the signed runtime configuration plane (DB -> Redis), so
 * a change needs no restart and keeps the plane's audit trail (actor, reason, revision,
 * rollback). The sweeper reads the entry once per run. A missing, stale, fallback or malformed
 * entry disables the pass: the sweeper then removes no worktree.
 */
import { z } from 'zod'
import { bindDirectRequester, type RuntimeConfigResolver } from './runtime_config_plane.ts'

// This is the signed configuration protocol key, not a deployment default.
export const WORKTREE_GC_CONFIG_KEY = 'a2a-gc-sweeper.worktrees.v1'
export const WORKTREE_GC_CONFIG_SCHEMA = 'alloyium.a2a-gc-sweeper.worktrees.v1'

// A process command name is at most 15 bytes (kernel TASK_COMM_LEN 16 with the NUL).
const commName = z.string().regex(/^[^/\n\0]{1,15}$/)
const positiveInt = (max: number) => z.number().int().min(1).max(max)
// A bus key prefix: the namespace the launcher writes under, ending in `:`. Set explicitly: a wrong
// prefix would read an empty grant or registration set and look like "nothing in use".
const keyPrefix = z.string().regex(/^[a-z0-9][a-z0-9._-]*(:[a-z0-9._-]+)*:$/).max(128)

export const worktreeGcConfigSchema = z.object({
  schema: z.literal(WORKTREE_GC_CONFIG_SCHEMA),
  // `report` logs every decision and removes nothing; `remove` removes proven-finished worktrees.
  mode: z.enum(['report', 'remove']),
  // Worktrees evaluated in one run, and at most this many removed in one run.
  batchMax: positiveInt(10_000),
  removeMax: z.number().int().min(0).max(10_000),
  gitTimeoutMs: z.number().int().min(1_000).max(600_000),
  engineSocket: z.string().regex(/^\/[^\0\n]*$/),
  engineTimeoutMs: z.number().int().min(100).max(120_000),
  engineResponseMaxBytes: z.number().int().min(1_024).max(256 * 1024 * 1024),
  metadataMaxBytes: z.number().int().min(256).max(1024 * 1024),
  // Cap on members read from one Redis set (launch grants, cwd registrations); above it the pass keeps everything.
  redisScanMax: positiveInt(1_000_000),
  // Commands whose /proc paths are unreadable (non-dumpable) and that never work in a worktree.
  processIgnore: z.array(commName).max(50),
  // Launch grants live at `<launcherKeyPrefix>index` and `<launcherKeyPrefix>agent:<id>`.
  launcherKeyPrefix: keyPrefix,
  // Codex-build cwd registrations live at `<codexBuildKeyPrefix>cwd-allow` (+ `:expiry`).
  codexBuildKeyPrefix: keyPrefix,
}).strict().refine((value) => value.removeMax <= value.batchMax, { message: 'removeMax must not exceed batchMax' })

export type WorktreeGcConfiguration = z.infer<typeof worktreeGcConfigSchema>

export type WorktreeGcConfigRead =
  | { ok: true; config: WorktreeGcConfiguration; revision: number | null }
  | { ok: false; reason: 'not-enrolled' | 'bootstrap-unreadable' | 'missing' | 'stale' | 'fallback' | 'invalid' | 'unreadable' }

/** Read the entry for this requester. Anything but a fresh, valid store entry disables the pass. */
export async function readWorktreeGcConfiguration(resolver: RuntimeConfigResolver | null, requesterId: string): Promise<WorktreeGcConfigRead> {
  if (!resolver) return { ok: false, reason: 'not-enrolled' }
  let result
  try {
    result = await resolver.config({ requester: bindDirectRequester(requesterId), key: WORKTREE_GC_CONFIG_KEY, target: requesterId })
  } catch {
    return { ok: false, reason: 'unreadable' }
  }
  if (!result.found) return { ok: false, reason: 'missing' }
  if (result.stale) return { ok: false, reason: 'stale' }
  // Removal is enabled only by a live store entry, never by a last-known-good copy.
  if (result.fallback || result.source !== 'redis') return { ok: false, reason: 'fallback' }
  const parsed = worktreeGcConfigSchema.safeParse(result.value)
  if (!parsed.success) return { ok: false, reason: 'invalid' }
  return { ok: true, config: parsed.data, revision: typeof result.effective_revision === 'number' ? result.effective_revision : null }
}
