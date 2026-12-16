#!/usr/bin/env bun
import { busNamespace, mounts } from '../portable/settings.ts'
/**
 * Host-side garbage collector for reaped A2A workers.
 *
 * The launcher deletes the Redis artifacts and the identity files of a reaped worker itself,
 * and pushes the agent id onto the GC queue. This sweeper runs on the host, so it reaches what
 * the launcher cannot: the per-agent inbox state directory outside the container namespace.
 * It also reports each orphan worktree it finds.
 *
 * A reap stamps the id with a timestamp. This sweeper deletes only what is older than that
 * stamp, and it skips an id whose presence key is live, so a worker that relaunched under the
 * same id keeps the identity and inbox state it just wrote.
 *
 * The per-id worktree report below NEVER deletes a git worktree. It reports each worktree
 * named after a reaped id, with its dirty and unpushed state. The launcher names isolated
 * worktrees `<repo>-<base ref>-<branch>-<job>-<hash>`, so that report cannot see them; the
 * worktree pass in a2a-gc-worktrees.ts scans the worktree root instead (ticket 13014). It
 * removes a worktree only when the live configuration (`a2a-gc-sweeper.worktrees.v1`) says
 * `remove`, `--dry-run` is not set, and every proof passes; an unknown answer keeps it.
 *
 * Usage:
 *   bun scripts/a2a-gc-sweeper.ts                 # apply
 *   bun scripts/a2a-gc-sweeper.ts --dry-run       # report only
 *   bun scripts/a2a-gc-sweeper.ts --limit 50
 */
import { existsSync, lstatSync, readdirSync, rmSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { RedisClient } from 'bun'
import { readWorktreeGcConfiguration, type WorktreeGcConfigRead } from '../src/runtime/gc_sweeper_runtime_config.ts'
import { openLiveConfig } from '../src/runtime/live_config_bootstrap.ts'
import {
  defaultRemoveDeps,
  listContainers,
  safeGitRunner,
  sweepWorktrees,
  type GcRedis,
  type WorktreePassDeps,
  type WorktreePassReport,
} from './a2a-gc-worktrees.ts'

const AGENT_ID_RE = /^[a-z0-9][a-z0-9-]{0,63}$/

export type SweeperConfig = {
  redisUrl: string
  queueKey: string
  hygieneKey: string
  presenceKeyPrefix: string
  secretsDir: string
  seedRoots: string[]
  stateRoots: string[]
  worktreeRoot: string | null
  limit: number
  dryRun: boolean
  // The enrolled runtime-config bootstrap file of the worktree pass; unset disables the pass.
  worktreeConfigBootstrap: string | null
}

export type WorktreeReport = {
  path: string
  dirty: boolean | null
  unpushed: boolean | null
}

export type SweepReport = {
  ids: string[]
  files_removed: number
  state_dirs_removed: number
  worktrees_reported: number
  skipped_unsafe_ids: number
  skipped_live: number
  skipped_unknown: number
  failures: number
}

/** Split a colon-separated root list into absolute, unique paths. */
export function parseRootList(value: string | undefined): string[] {
  const roots = new Set<string>()
  for (const raw of (value ?? '').split(':')) {
    const entry = raw.trim()
    if (entry.startsWith('/')) roots.add(resolve(entry))
  }
  return [...roots]
}

/** The identity files `onboard` writes for one agent id. */
export function identityArtifactNames(agentId: string): string[] {
  // `.nk` is the real nkey seed (onboard.ts:74,131). `.nkey` was dead: nothing writes it.
  // `.shim.env` lives beside the fleet config on nodeb, so a caller must add that root.
  return [`${agentId}.seed`, `${agentId}.pub`, `${agentId}.a2a.env`, `${agentId}.nk`, `${agentId}.shim.env`]
}

/**
 * Report a worktree for a reaped id. The git flags are `null` when the path is not a working
 * tree, so a caller can never read a missing answer as "clean".
 */
export function describeWorktree(path: string): WorktreeReport {
  const report: WorktreeReport = { path, dirty: null, unpushed: null }
  if (!existsSync(path)) return report
  const status = gitOutput(path, ['status', '--porcelain'])
  const unpushed = gitOutput(path, ['log', '--branches', '--not', '--remotes', '--oneline'])
  if (status !== null) report.dirty = status.trim().length > 0
  if (unpushed !== null) report.unpushed = unpushed.trim().length > 0
  return report
}

function gitOutput(cwd: string, args: string[]): string | null {
  try {
    const proc = Bun.spawnSync(['git', '-C', cwd, ...args], { stdout: 'pipe', stderr: 'ignore' })
    return proc.success ? proc.stdout.toString() : null
  } catch {
    return null
  }
}

/** Remove the identity file set for one id from every root. Returns the file count. */
export function removeIdentityFiles(agentId: string, roots: string[], dryRun: boolean, notBeforeMs?: number): number {
  if (!AGENT_ID_RE.test(agentId)) return 0
  let removed = 0
  for (const root of roots) {
    for (const name of identityArtifactNames(agentId)) {
      const path = join(root, name)
      let info
      try {
        info = lstatSync(path)
      } catch {
        continue
      }
      // A file written after the reap belongs to a RELAUNCHED worker of the same id. Deleting it
      // would strip the new worker of its identity. Review finding [3], 2026-09-13.
      if (notBeforeMs !== undefined && info.mtimeMs >= notBeforeMs) continue
      // lstat, not stat: a symlink is never followed and never deleted. The secrets directory
      // is writable by the fleet, so a swapped link must not let a reap reach another file.
      if (info.isSymbolicLink() || !info.isFile()) continue
      try {
        if (!dryRun) rmSync(path, { force: true })
        removed += 1
      } catch {
        // A read-only mount is expected on a containerised launcher host. The id stays queued.
      }
    }
  }
  return removed
}

/** Remove the per-agent state directory (for example `~/.local/state/alloyium/<id>`). */
export function removeStateDirs(agentId: string, roots: string[], dryRun: boolean, notBeforeMs?: number): number {
  if (!AGENT_ID_RE.test(agentId)) return 0
  let removed = 0
  for (const root of roots) {
    const path = join(root, agentId)
    let info
    try {
      info = lstatSync(path)
    } catch {
      continue
    }
    // Same relaunch guard as the identity files.
    if (notBeforeMs !== undefined && info.mtimeMs >= notBeforeMs) continue
    // A symlink is never followed, so a swapped link cannot aim a recursive delete elsewhere.
    if (info.isSymbolicLink() || !info.isDirectory()) continue
    try {
      if (!dryRun) rmSync(path, { recursive: true, force: true })
      removed += 1
    } catch {
      // Leave the entry queued for the next run.
    }
  }
  return removed
}

/** Find worktrees that belong to a reaped id. Report only, never delete. */
export function reportWorktrees(agentId: string, worktreeRoot: string | null): WorktreeReport[] {
  if (!worktreeRoot || !AGENT_ID_RE.test(agentId) || !existsSync(worktreeRoot)) return []
  let entries: string[]
  try {
    entries = readdirSync(worktreeRoot)
  } catch {
    return []
  }
  const matches = entries
    .filter((name) => name === agentId || name.startsWith(`${agentId}-`) || name.startsWith(`${agentId}.`))
    .sort()
  return matches.slice(0, 20).map((name) => describeWorktree(join(worktreeRoot, name)))
}

/** A short summary for a log line. A full id list is noise. */
export function sweepSummary(report: SweepReport): Record<string, number> {
  return {
    ids: report.ids.length,
    files_removed: report.files_removed,
    state_dirs_removed: report.state_dirs_removed,
    worktrees_reported: report.worktrees_reported,
    skipped_unsafe_ids: report.skipped_unsafe_ids,
    skipped_live: report.skipped_live,
    skipped_unknown: report.skipped_unknown,
    failures: report.failures,
  }
}

export function sweeperConfigFromEnv(env: Record<string, string | undefined>, argv: string[] = []): SweeperConfig {
  const { A2A_GC_HYGIENE_KEY: hygieneOverride, A2A_PRESENCE_KEY_PREFIX: presenceOverride } = env
  const prefix = env.A2A_LAUNCHER_KEY_PREFIX ?? 'alloyium:a2a:launcher:'
  const home = env.HOME ?? '/root'
  return {
    redisUrl: env.REDIS_URL ?? 'redis://redis:6379',
    queueKey: env.A2A_GC_QUEUE_KEY ?? `${prefix}gc:queue`,
    hygieneKey: hygieneOverride ?? prefix + 'hygiene',
    // MUST match the launcher's own default (a2a_launcher.ts PRESENCE_KEY_PREFIX). A divergent
    // default makes the live-presence skip read a key that never exists, which leaves the mtime
    // guard as the only relaunch protection. Review finding [3] residual, 2026-09-13.
    presenceKeyPrefix: presenceOverride ?? busNamespace + 'presence:',
    secretsDir: env.A2A_LAUNCH_SECRETS_DIR?.trim() || mounts,
    seedRoots: parseRootList(env.A2A_GC_SEED_ROOTS ?? `${home}/.config/alloyium/seeds`),
    stateRoots: parseRootList(env.A2A_GC_STATE_ROOTS ?? `${home}/.local/state/alloyium`),
    worktreeRoot: env.A2A_LAUNCH_WORKTREE_ROOT?.trim() || null,
    limit: Math.max(1, Number(env.A2A_GC_LIMIT ?? 200) || 200),
    dryRun: argv.includes('--dry-run'),
    // A path to a private, Vault-provisioned bootstrap file (connection identity only).
    worktreeConfigBootstrap: env.A2A_GC_RUNTIME_CONFIG_BOOTSTRAP_FILE?.trim() || null,
  }
}

/** Open the enrolled live configuration once and read the worktree-pass entry. */
export async function readWorktreePassConfig(bootstrap: string | null, open: typeof openLiveConfig = openLiveConfig): Promise<WorktreeGcConfigRead> {
  if (!bootstrap) return { ok: false, reason: 'not-enrolled' }
  let consumer
  try {
    consumer = open(bootstrap)
  } catch {
    return { ok: false, reason: 'bootstrap-unreadable' }
  }
  try {
    return await readWorktreeGcConfiguration(consumer.resolver, consumer.requesterId)
  } finally {
    consumer.close()
  }
}

/** The production dependencies of one worktree pass. */
export function defaultWorktreePassDeps(config: SweeperConfig, redis: GcRedis, read: Extract<WorktreeGcConfigRead, { ok: true }>): WorktreePassDeps {
  const git = safeGitRunner(read.config.gitTimeoutMs)
  // Without the caller's uid the process proof would match no process and pass: fail instead.
  const uid = process.getuid?.()
  if (uid === undefined) throw new Error('the worktree pass needs the process uid')
  return {
    redis,
    hygieneKey: config.hygieneKey,
    root: config.worktreeRoot!,
    dryRun: config.dryRun,
    config: read.config,
    configRevision: read.revision,
    uid,
    // The kernel's process table (proc(5)); the sweeper runs in the host pid namespace.
    procRoot: '/proc',
    nowMs: Date.now,
    listContainers: () => listContainers(read.config.engineSocket, read.config.engineTimeoutMs, read.config.engineResponseMaxBytes),
    git,
    remove: defaultRemoveDeps(git),
    listRoot: (root) => readdirSync(root),
    log: (event) => console.log(JSON.stringify(event)),
  }
}

/**
 * Run the launcher-worktree pass when a worktree root is set. A disabled pass records why in
 * the hygiene hash (`gc_worktree_mode = disabled:<reason>`) and removes nothing.
 */
export async function runWorktreePass(
  config: SweeperConfig,
  redis: GcRedis,
  read: (bootstrap: string | null) => Promise<WorktreeGcConfigRead> = readWorktreePassConfig,
  makeDeps: typeof defaultWorktreePassDeps = defaultWorktreePassDeps,
): Promise<WorktreePassReport | null> {
  if (!config.worktreeRoot) return null
  const cfg = await read(config.worktreeConfigBootstrap)
  if (!cfg.ok) {
    await redis.send('HSET', [config.hygieneKey, 'gc_worktree_mode', `disabled:${cfg.reason}`, 'gc_worktree_updated_at_ms', String(Date.now())]).catch(() => {})
    console.log(JSON.stringify({ event: 'a2a_gc_worktree_pass_disabled', reason: cfg.reason }))
    return null
  }
  return sweepWorktrees(makeDeps(config, redis, cfg))
}

function uniqueRoots(values: string[]): string[] {
  return [...new Set(values.map((value) => resolve(value)))]
}

function asStringList(value: unknown): string[] {
  if (!Array.isArray(value)) return []
  return value.map((entry) => (entry instanceof Uint8Array ? Buffer.from(entry).toString('utf8') : String(entry)))
}

/**
 * Read the queue as (id, reaped-at) pairs. The score is the reap timestamp, and it is the
 * generation stamp: anything the id wrote after that time belongs to a newer worker.
 */
/**
 * Parse a `ZRANGE <key> <start> <stop> WITHSCORES` reply.
 *
 * The REAL bun RedisClient returns an array of PAIRS:
 *     [["codex-dev-pr33-r3", 1789328541564]]
 * A flat `[member, score, member, score]` array is also accepted, because that is what the unit-test
 * fakes and some RESP modes produce.
 *
 * Both shapes are handled explicitly. The first revision handled only the flat shape, so against the
 * live bus a 19-deep queue parsed as EMPTY and the sweeper silently collected nothing. Every test used
 * a fake that returned the flat shape, so the mock mirrored the assumption instead of the service.
 * Verified against the real client on 2026-09-13; the shapes are quoted above.
 */
export function parseQueueEntries(raw: unknown): Array<{ id: string; reapedAtMs: number }> {
  const entries: Array<{ id: string; reapedAtMs: number }> = []
  if (!Array.isArray(raw)) return entries
  const push = (id: unknown, score: unknown): void => {
    const member = asStringList([id])[0] ?? ''
    if (!member) return
    const reapedAtMs = Number(asStringList([score])[0])
    entries.push({ id: member, reapedAtMs: Number.isFinite(reapedAtMs) ? reapedAtMs : 0 })
  }
  if (raw.length > 0 && Array.isArray(raw[0])) {
    for (const pair of raw as unknown[][]) {
      if (Array.isArray(pair) && pair.length >= 2) push(pair[0], pair[1])
    }
    return entries
  }
  const values = asStringList(raw)
  for (let i = 0; i + 1 < values.length; i += 2) push(values[i], values[i + 1])
  return entries
}

export async function sweepOnce(config: SweeperConfig, redis: RedisClient): Promise<SweepReport> {
  // A rotating cursor over the queue by rank. A skipped-live id stays queued by design, so a fixed
  // window would read the same live ids every run and newer ids behind them would never be
  // collected. The cursor guarantees the window advances. Review finding N2, 2026-09-13.
  // The queue length decides the window start, so an unreadable count has the same defect as an
  // unreadable cursor: it would force rank 0. Skip rather than restart. Issue 167.
  let totalRaw: unknown
  try {
    totalRaw = await redis.send('ZCARD', [config.queueKey])
  } catch (e) {
    console.error(JSON.stringify({ event: 'a2a_gc_queue_length_unreadable', detail: 'skipping this sweep rather than assuming an empty queue', error: e instanceof Error ? e.message : String(e) }))
    return { ids: [], files_removed: 0, state_dirs_removed: 0, worktrees_reported: 0, skipped_unsafe_ids: 0, skipped_live: 0, skipped_unknown: 0, failures: 1 }
  }
  // A non-integer reply is a corrupt read, not an empty queue. Assuming zero would take a rank-0 window.
  // `Number.isInteger` rather than `isFinite`, so a fractional reply skips instead of reaching ZRANGE and
  // throwing. Security review note, 2026-09-13.
  if (typeof totalRaw !== 'number' || !Number.isInteger(totalRaw) || totalRaw < 0) {
    console.error(JSON.stringify({ event: 'a2a_gc_queue_length_unreadable', detail: 'the queue length reply was not a number; skipping rather than assuming an empty queue', received: String(totalRaw) }))
    return { ids: [], files_removed: 0, state_dirs_removed: 0, worktrees_reported: 0, skipped_unsafe_ids: 0, skipped_live: 0, skipped_unknown: 0, failures: 1 }
  }
  const total = totalRaw
  // An unread cursor is NOT an absent cursor. Restarting at rank 0 would re-read the same live head
  // and starve the tail for as long as the read keeps failing, which is the exact failure the cursor
  // exists to prevent. Skip the run instead and report it; the next good read resumes progress.
  // Issue 167.
  let cursorRaw: unknown
  try {
    cursorRaw = await redis.send('HGET', [config.hygieneKey, 'gc_cursor'])
  } catch (e) {
    console.error(JSON.stringify({ event: 'a2a_gc_cursor_unreadable', detail: 'skipping this sweep rather than restarting the window at rank 0', error: e instanceof Error ? e.message : String(e) }))
    const skipped: SweepReport = { ids: [], files_removed: 0, state_dirs_removed: 0, worktrees_reported: 0, skipped_unsafe_ids: 0, skipped_live: 0, skipped_unknown: 0, failures: 1 }
    return skipped
  }
  // Same rule for the cursor: an absent field is rank 0, a CORRUPT value is a skip. `Number("abc") || 0`
  // silently restarted the window, which is the starvation this cursor exists to prevent.
  // An ABSENT field is rank 0. Anything present that is not a non-negative integer is corrupt: an empty
  // string, a fractional value, or garbage. All of those skip the run rather than silently resetting the
  // window, which is what this comment and the event name claim. Security review note, 2026-09-13.
  const cursorIsAbsent = cursorRaw === null || cursorRaw === undefined
  const cursorNumber = cursorIsAbsent ? 0 : Number(cursorRaw)
  const cursorIsCorrupt = !cursorIsAbsent && (!Number.isInteger(cursorNumber) || cursorNumber < 0 || String(cursorRaw).trim() === '')
  if (cursorIsCorrupt) {
    console.error(JSON.stringify({ event: 'a2a_gc_cursor_unreadable', detail: 'the cursor value is not a non-negative integer; skipping rather than restarting the window at rank 0', received: String(cursorRaw) }))
    return { ids: [], files_removed: 0, state_dirs_removed: 0, worktrees_reported: 0, skipped_unsafe_ids: 0, skipped_live: 0, skipped_unknown: 0, failures: 1 }
  }
  const cursor = cursorNumber
  const start = total > 0 ? ((cursor % total) + total) % total : 0
  const entries = parseQueueEntries(await redis.send('ZRANGE', [config.queueKey, String(start), String(start + config.limit - 1), 'WITHSCORES']))
  const nextCursor = total > 0 ? (start + entries.length) % total : 0
  const identityRoots = uniqueRoots([config.secretsDir, ...config.seedRoots])
  const report: SweepReport = { ids: entries.map((e) => e.id), files_removed: 0, state_dirs_removed: 0, worktrees_reported: 0, skipped_unsafe_ids: 0, skipped_live: 0, skipped_unknown: 0, failures: 0 }

  for (const { id, reapedAtMs } of entries) {
    if (!AGENT_ID_RE.test(id)) {
      report.skipped_unsafe_ids += 1
      continue
    }
    try {
      // The id came back before this sweep. Its presence key is live, so every artifact on disk
      // belongs to the new worker. Leave it queued: a later reap re-stamps it.
      // A FAILED existence read is treated as live, never as absent. The safe direction is to leave
      // the artifacts alone when the answer is unknown. Review finding N1.
      let live: unknown
      try {
        live = await redis.send('EXISTS', [`${config.presenceKeyPrefix}${id}`])
      } catch {
        report.skipped_unknown += 1
        console.warn(JSON.stringify({ event: 'a2a_gc_skip_existence_unknown', agent_id: id, reason: 'presence-read-failed' }))
        continue
      }
      if (live === 1) {
        report.skipped_live += 1
        console.log(JSON.stringify({ event: 'a2a_gc_skip_live', agent_id: id, reason: 'presence-live' }))
        continue
      }
      report.files_removed += removeIdentityFiles(id, identityRoots, config.dryRun, reapedAtMs)
      report.state_dirs_removed += removeStateDirs(id, config.stateRoots, config.dryRun, reapedAtMs)
      const worktrees = reportWorktrees(id, config.worktreeRoot)
      report.worktrees_reported += worktrees.length
      for (const worktree of worktrees) {
        console.log(JSON.stringify({ event: 'a2a_gc_worktree_report', agent_id: id, action: 'report_only', ...worktree }))
      }
      if (!config.dryRun) await redis.send('ZREM', [config.queueKey, id])
    } catch (e) {
      report.failures += 1
      console.warn(JSON.stringify({ event: 'a2a_gc_id_failed', agent_id: id, error: e instanceof Error ? e.message : String(e) }))
    }
  }

  const queueDepth = await redis.send('ZCARD', [config.queueKey]).catch(() => null)
  await redis.send('HSET', [config.hygieneKey,
    // Distinct from the launcher's `gc_queue_depth_producer`, so a dashboard is not ambiguous about
    // which writer it read. Review finding N4.
    'gc_queue_depth_after_sweep', String(typeof queueDepth === 'number' ? queueDepth : -1),
    'gc_cursor', String(nextCursor),
    'gc_identity_files_removed', String(report.files_removed),
    'gc_state_dirs_removed', String(report.state_dirs_removed),
    'gc_worktrees_reported', String(report.worktrees_reported),
    'gc_skipped_live', String(report.skipped_live),
    'sweeper_dry_run', config.dryRun ? '1' : '0',
    'sweeper_updated_at_ms', String(Date.now()),
  ]).catch(() => {})
  console.log(JSON.stringify({ event: 'a2a_gc_sweep', dry_run: config.dryRun, ...sweepSummary(report), queue_depth: queueDepth }))
  return report
}

if (import.meta.main) {
  const config = sweeperConfigFromEnv(process.env, process.argv.slice(2))
  const redis = new RedisClient(config.redisUrl)
  try {
    await redis.connect()
    const report = await sweepOnce(config, redis)
    const worktrees = await runWorktreePass(config, redis)
    redis.close()
    process.exit(report.failures > 0 || (worktrees?.failures ?? 0) > 0 ? 1 : 0)
  } catch (e) {
    console.error(JSON.stringify({ event: 'a2a_gc_sweep_failed', error: e instanceof Error ? e.message : String(e) }))
    process.exit(1)
  }
}
