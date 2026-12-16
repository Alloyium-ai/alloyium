/**
 * Launcher-worktree pass of the GC sweeper (ticket 13014).
 *
 * The launcher names an isolated worktree `<repo>-<base ref>-<branch>-<job>-<hash>`
 * (launcher_worktree_slug.ts). The agent id is not in the name, so the per-id report in
 * a2a-gc-sweeper.ts never matched one. This pass scans the worktree root itself, in bounded
 * batches behind a rotating cursor, and proves each worktree finished before it removes it.
 *
 * A worktree is removed only when EVERY proof passes. Any unknown answer keeps it:
 *   identity  the metadata file names a slug equal to the directory name;
 *   job       no container (any state) carries the worktree label or mounts the worktree, no
 *             launch grant names it, and no live (or unknown-expiry) codex-build cwd
 *             registration covers it;
 *   quiet     the directory and its metadata did not change since the previous run started;
 *   process   no readable process of this uid has a cwd, root, fd or mapping in it (in the
 *             sweeper's mount namespace by path; in another namespace by the device and the
 *             filesystem path that its own mount table maps each path to); an unreadable
 *             (non-dumpable) process is named in the live `processIgnore` list, or no mount of
 *             its mount namespace shows the worktree (mount_namespace_reach.ts);
 *   git       only allow-listed repository config keys, no submodules, a clean tree (the
 *             launcher's metadata file excepted), and every commit reachable from HEAD (a clone:
 *             also every branch and tag, and no stash) is held by a remote-tracking ref.
 * The live configuration decides `report` or `remove`; `--dry-run` always reports. Before each
 * removal every proof runs again on fresh observations; a recursive delete never crosses a mount.
 * Limit: the process proof reads processes of the sweeper's uid only; the container proof (labels
 * and mounts of every container) covers workers of any uid.
 */
import { lstatSync, readFileSync, readdirSync, readlinkSync, realpathSync, rmSync } from 'node:fs'
import http from 'node:http'
import { basename, dirname, join } from 'node:path'
import { cwdAllowExpiryZsetKey, cwdAllowSetKey } from '../src/codex/codex_build_authz.ts'
import type { WorktreeGcConfiguration } from '../src/runtime/gc_sweeper_runtime_config.ts'
import { WORKTREE_CWD_LABEL, WORKTREE_METADATA_FILE, buildWorktreeSlug } from '../src/launch/launcher_worktree_slug.ts'
import { isUnder, mapPath, pathLocation, reachingMount, readMounts, statDevice, type MountEntry } from '../src/runtime/mount_namespace_reach.ts'

/** Why a worktree is kept. Each code is one failed or unknown proof. */
export type KeepReason =
  | 'unidentified' | 'container' | 'grant' | 'registered' | 'recent' | 'process' | 'process-unknown'
  | 'engine-unknown' | 'registry-unknown' | 'git-unknown' | 'git-config' | 'submodules' | 'dirty' | 'stash' | 'unpushed'

export type WorktreeIdentity = {
  path: string
  slug: string
  kind: 'clone' | 'worktree'
  branch: string
  jobId: string
  dirMtimeMs: number
  metaMtimeMs: number
  // Inode, mtime, ctime (and size) of the directory and the metadata file: any rewrite changes it.
  stamp: string
}

export type Finding = { reason: KeepReason; detail: string }

export type WorktreeDecision = {
  slug: string
  path: string
  kind: WorktreeIdentity['kind'] | null
  branch: string | null
  findings: Finding[]
}

/** Facts gathered once per evaluation; `null` means the source could not be read (unknown). */
export type Observations = {
  containers: Array<{ name: string; state: string; worktree: string; mounts: string[] }> | null
  containersError?: string
  grants: Array<{ agentId: string; status: string; worktrees: string[] }> | null
  grantsError?: string
  registrations: Array<{ member: string; expiryMs: number | null }> | null
  registrationsError?: string
  processes: ProcessSnapshot | null
  processesError?: string
  previousRunStartedAtMs: number | null
}

// ---------------------------------------------------------------------------------------------
// Identity

function metadataSource(meta: Record<string, unknown>): string | null {
  const remote = meta.source_kind === 'remote'
  const value = remote ? meta.clone_url : meta.source_repo
  return typeof value === 'string' && value !== '' ? value : null
}

function stringField(meta: Record<string, unknown>, key: string): string | null {
  const value = meta[key]
  return typeof value === 'string' && value !== '' ? value : null
}

/** The checkout kind from the `.git` entry; the metadata's `checkout_mode`, when set, must agree. */
function checkoutKind(path: string, meta: Record<string, unknown>): WorktreeIdentity['kind'] | null {
  let st
  try { st = lstatSync(join(path, '.git')) } catch { return null }
  const kind = st.isFile() ? 'worktree' : st.isDirectory() ? 'clone' : null
  if (!kind) return null
  if (meta.checkout_mode !== undefined && meta.checkout_mode !== kind) return null
  return kind
}

/** Read a launcher worktree's identity; `ok: false` keeps the directory as unidentified. */
export function readWorktreeIdentity(root: string, name: string, metadataMaxBytes: number):
  { ok: true; identity: WorktreeIdentity } | { ok: false; detail: string } {
  const path = join(root, name)
  let dir
  try { dir = lstatSync(path) } catch (e) { return { ok: false, detail: `lstat: ${(e as NodeJS.ErrnoException).code ?? e}` } }
  if (dir.isSymbolicLink() || !dir.isDirectory()) return { ok: false, detail: 'not a directory' }
  const metaPath = join(path, WORKTREE_METADATA_FILE)
  let metaStat
  try { metaStat = lstatSync(metaPath) } catch { return { ok: false, detail: 'no launcher metadata' } }
  if (!metaStat.isFile()) return { ok: false, detail: 'metadata is not a regular file' }
  if (metaStat.size > metadataMaxBytes) return { ok: false, detail: `metadata is larger than ${metadataMaxBytes} bytes` }
  let meta: Record<string, unknown>
  try {
    const parsed = JSON.parse(readFileSync(metaPath, 'utf8'))
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return { ok: false, detail: 'metadata is not an object' }
    meta = parsed as Record<string, unknown>
  } catch { return { ok: false, detail: 'metadata is not JSON' } }
  const source = metadataSource(meta)
  const baseRef = stringField(meta, 'base_ref')
  const branch = stringField(meta, 'target_branch')
  const jobId = stringField(meta, 'job_id')
  if (!source || !baseRef || !branch || !jobId) return { ok: false, detail: 'metadata lacks source, base_ref, target_branch or job_id' }
  const expected = buildWorktreeSlug(source, baseRef, branch, jobId)
  if (expected !== name) return { ok: false, detail: `metadata names ${expected}` }
  const kind = checkoutKind(path, meta)
  if (!kind) return { ok: false, detail: 'checkout kind is unknown or disagrees with the metadata' }
  const stamp = [dir.ino, dir.mtimeMs, dir.ctimeMs, metaStat.ino, metaStat.mtimeMs, metaStat.ctimeMs, metaStat.size].join(':')
  return { ok: true, identity: { path, slug: name, kind, branch, jobId, dirMtimeMs: dir.mtimeMs, metaMtimeMs: metaStat.mtimeMs, stamp } }
}

// ---------------------------------------------------------------------------------------------
// Job proofs (container, grant, registration, quiet)

/** True when a path names the worktree: one of its components is the slug. */
export function pathNamesSlug(path: string, slug: string): boolean {
  return path.split('/').includes(slug)
}

/**
 * A container in any state blocks the worktree when its worktree label or any mount source names
 * it. The mount check covers containers of any uid, which the process proof cannot read.
 */
export function containerFindings(obs: Observations, slug: string): Finding[] {
  if (!obs.containers) return [{ reason: 'engine-unknown', detail: obs.containersError ?? 'container list unavailable' }]
  return obs.containers.filter((c) => pathNamesSlug(c.worktree, slug) || c.mounts.some((m) => pathNamesSlug(m, slug)))
    .map((c) => ({ reason: 'container' as const, detail: `container ${c.name} is ${c.state}` }))
}

export function grantFindings(obs: Observations, slug: string): Finding[] {
  if (!obs.grants) return [{ reason: 'registry-unknown', detail: obs.grantsError ?? 'launch grants unavailable' }]
  return obs.grants.filter((g) => g.worktrees.some((w) => pathNamesSlug(w, slug)))
    .map((g) => ({ reason: 'grant' as const, detail: `launch grant ${g.agentId} is ${g.status}` }))
}

export function registrationFindings(obs: Observations, slug: string, nowMs: number): Finding[] {
  if (!obs.registrations) return [{ reason: 'registry-unknown', detail: obs.registrationsError ?? 'cwd registrations unavailable' }]
  return obs.registrations.filter((r) => pathNamesSlug(r.member, slug) && (r.expiryMs === null || r.expiryMs > nowMs))
    .map((r) => ({ reason: 'registered' as const, detail: r.expiryMs === null ? `cwd ${r.member} has no readable expiry` : `cwd ${r.member} is registered` }))
}

export function quietFindings(obs: Observations, id: WorktreeIdentity, nowMs: number): Finding[] {
  if (obs.previousRunStartedAtMs === null) return [{ reason: 'recent', detail: 'no previous run to compare with' }]
  // A stamp later than now (clock step, bad write) proves nothing: every directory would look quiet.
  if (obs.previousRunStartedAtMs > nowMs) return [{ reason: 'recent', detail: 'the previous run stamp is in the future' }]
  const changed = Math.max(id.dirMtimeMs, id.metaMtimeMs)
  return changed >= obs.previousRunStartedAtMs ? [{ reason: 'recent', detail: 'changed since the previous run started' }] : []
}

/**
 * A readable process in another mount namespace sees the worktree under other names (a bind
 * mount at /workspace). Each of its paths is mapped through its own mount table to a device and
 * a path inside that filesystem; one at or below the worktree keeps it. An unknown worktree
 * location, mount table or mapping keeps it too.
 */
export function foreignFindings(snap: ProcessSnapshot, id: Pick<WorktreeIdentity, 'path'>, statDev: (p: string) => bigint = statDevice): Finding[] {
  if (snap.foreign.length === 0) return []
  const loc = pathLocation(id.path, snap.selfMounts, statDev)
  for (const p of snap.foreign) {
    const who = `pid ${p.pid} (${p.comm}) in another mount namespace`
    if (!loc.ok) return [{ reason: 'process-unknown', detail: `${who}; worktree location unknown: ${snap.selfMounts ? loc.error : `own mountinfo: ${snap.selfError}`}` }]
    if (!p.mounts) return [{ reason: 'process-unknown', detail: `${who}; mountinfo: ${p.mountError}` }]
    for (const { path, at } of mappedPaths(p, p.mounts)) {
      if (!at.ok) return [{ reason: 'process-unknown', detail: `${who}; ${path}: ${at.error}` }]
      if (at.devId === loc.devId && isUnder(at.fsPath, loc.fsPath)) return [{ reason: 'process', detail: `${who} uses the worktree as ${path}` }]
    }
  }
  return []
}

const mappedCache = new WeakMap<ForeignProcess, Array<{ path: string; at: ReturnType<typeof mapPath> }>>()

/** The paths of a foreign process mapped once per snapshot (a batch asks for every worktree). */
function mappedPaths(p: ForeignProcess, mounts: MountEntry[]): Array<{ path: string; at: ReturnType<typeof mapPath> }> {
  let mapped = mappedCache.get(p)
  if (!mapped) {
    mapped = p.paths.filter((x) => x.startsWith('/')).map((path) => ({ path, at: mapPath(path, mounts) }))
    mappedCache.set(p, mapped)
  }
  return mapped
}

/**
 * A readable process that names the worktree keeps it; a process in another mount namespace is
 * decided by `foreignFindings`. An unreadable one keeps it when the worktree's location is
 * unknown, its mount table is unknown, or one of its mounts shows the worktree.
 */
export function processFindings(obs: Observations, id: Pick<WorktreeIdentity, 'slug' | 'path'>, statDev: (p: string) => bigint = statDevice): Finding[] {
  const snap = obs.processes
  if (!snap) return [{ reason: 'process-unknown', detail: obs.processesError ?? 'process table unavailable' }]
  if (snap.components.has(id.slug)) return [{ reason: 'process', detail: 'a process uses the worktree' }]
  const foreign = foreignFindings(snap, id, statDev)
  if (foreign.length > 0) return foreign
  if (snap.opaque.length === 0) return []
  const loc = pathLocation(id.path, snap.selfMounts, statDev)
  for (const p of snap.opaque) {
    const who = `pid ${p.pid} (${p.comm}) unreadable: ${p.code}`
    if (!loc.ok) return [{ reason: 'process-unknown', detail: `${who}; worktree location unknown: ${snap.selfMounts ? loc.error : `own mountinfo: ${snap.selfError}`}` }]
    if (!p.mounts) return [{ reason: 'process-unknown', detail: `${who}; mountinfo: ${p.mountError}` }]
    const m = reachingMount(p.mounts, loc)
    if (m) return [{ reason: 'process-unknown', detail: `${who}; its mount ${m.mountPoint} reaches the worktree` }]
  }
  return []
}

// ---------------------------------------------------------------------------------------------
// Process snapshot (proc(5))

const GONE = new Set(['ENOENT', 'ESRCH'])

/** A task with no address space or in a zombie or dead state holds nothing (proc(5) "State"). */
function exitedOrGone(procRoot: string, pid: string): boolean {
  let text
  try { text = readFileSync(`${procRoot}/${pid}/status`, 'utf8') } catch { return true }
  const state = text.split('\n').find((l) => l.startsWith('State:'))?.slice(6).trim().charAt(0) ?? '?'
  return ['Z', 'X', 'x'].includes(state) || !text.split('\n').some((l) => l.startsWith('VmSize:'))
}

function processUids(text: string): string[] {
  return (text.split('\n').find((l) => l.startsWith('Uid:')) ?? '').slice(4).trim().split(/\s+/)
}

/** The kernel suffix of a link to a removed file or directory (proc(5)). */
const DELETED_SUFFIX = ' (deleted)'

function linkTarget(path: string): string | null {
  try {
    const t = readlinkSync(path)
    return t.endsWith(DELETED_SUFFIX) ? t.slice(0, -DELETED_SUFFIX.length) : t
  } catch (e) {
    if (GONE.has((e as NodeJS.ErrnoException).code ?? '')) return null
    throw e
  }
}

/** Every path a process uses: cwd, root, open fds and mapped files. Throws when unreadable. */
export function processPaths(procRoot: string, pid: string): string[] {
  const base = `${procRoot}/${pid}`
  const out: string[] = []
  for (const link of ['cwd', 'root']) { const t = linkTarget(`${base}/${link}`); if (t) out.push(t) }
  let fds: string[] = []
  try { fds = readdirSync(`${base}/fd`) } catch (e) { if (!GONE.has((e as NodeJS.ErrnoException).code ?? '')) throw e }
  for (const fd of fds) { const t = linkTarget(`${base}/fd/${fd}`); if (t) out.push(t) }
  let maps = ''
  try { maps = readFileSync(`${base}/maps`, 'utf8') } catch (e) { if (!GONE.has((e as NodeJS.ErrnoException).code ?? '')) throw e }
  for (const line of maps.split('\n')) { const i = line.indexOf('/'); if (i > 0) out.push(line.slice(i)) }
  return out
}

export type OpaqueProcess = { pid: string; comm: string; code: string; mounts: MountEntry[] | null; mountError?: string }
export type ForeignProcess = { pid: string; comm: string; paths: string[]; mounts: MountEntry[] | null; mountError?: string }
export type ProcessSnapshot = {
  components: Set<string>
  foreign: ForeignProcess[]
  opaque: OpaqueProcess[]
  selfMounts: MountEntry[] | null
  selfError?: string
}

/** The mount namespace of a process (`mnt:[<inode>]`), or null when it cannot be read. */
function mountNamespace(procRoot: string, pid: string): string | null {
  try { return readlinkSync(`${procRoot}/${pid}/ns/mnt`) } catch { return null }
}

function commOf(procRoot: string, pid: string): string {
  try { return readFileSync(`${procRoot}/${pid}/comm`, 'utf8').trim() } catch { return '?' }
}

/** The mounts of a process read for a proof; one that exits meanwhile is `gone`. */
function opaqueMounts(procRoot: string, pid: string): { gone: true } | { mounts: MountEntry[] | null; mountError?: string } {
  const ns = readMounts(procRoot, pid)
  if ('mounts' in ns) return { mounts: ns.mounts }
  // A missing mount table counts as "gone" only when the status also shows the task gone or exited.
  return exitedOrGone(procRoot, pid) ? { gone: true } : { mounts: null, mountError: 'gone' in ns ? 'ENOENT' : ns.error }
}

/**
 * The path components used by every process of `uid` in the sweeper's mount namespace. A
 * readable process in another namespace (or one whose namespace cannot be read) is kept as
 * foreign with its paths and its mount table. An unreadable process (non-dumpable) is skipped
 * when its command is in `ignore`, else kept as opaque with the mounts of its namespace.
 * `processFindings` decides per worktree.
 */
export function snapshotProcessComponents(procRoot: string, uid: number, ignore: string[]):
  ({ ok: true; ignored: string[] } & ProcessSnapshot) | { ok: false; error: string } {
  let pids: string[]
  try { pids = readdirSync(procRoot).filter((n) => /^[0-9]+$/.test(n)) } catch (e) {
    return { ok: false, error: `cannot list ${procRoot}: ${(e as NodeJS.ErrnoException).code ?? e}` }
  }
  const components = new Set<string>()
  const ignored: string[] = []
  const foreign: ForeignProcess[] = []
  const opaque: OpaqueProcess[] = []
  const selfNs = mountNamespace(procRoot, 'self')
  for (const pid of pids) {
    let status
    try { status = readFileSync(`${procRoot}/${pid}/status`, 'utf8') } catch { continue }
    if (!processUids(status).includes(String(uid)) || exitedOrGone(procRoot, pid)) continue
    let paths: string[]
    try {
      paths = processPaths(procRoot, pid)
    } catch (e) {
      if (exitedOrGone(procRoot, pid)) continue
      const comm = commOf(procRoot, pid)
      if (ignore.includes(comm)) { ignored.push(`${pid}:${comm}`); continue }
      const ns = opaqueMounts(procRoot, pid)
      if ('gone' in ns) continue
      opaque.push({ pid, comm, code: String((e as NodeJS.ErrnoException).code ?? e), ...ns })
      continue
    }
    if (selfNs !== null && mountNamespace(procRoot, pid) === selfNs) {
      for (const p of paths) for (const c of p.split('/')) if (c) components.add(c)
      continue
    }
    const ns = opaqueMounts(procRoot, pid)
    if ('gone' in ns) continue
    foreign.push({ pid, comm: commOf(procRoot, pid), paths: [...new Set(paths)], ...ns })
  }
  if (opaque.length === 0 && foreign.length === 0) return { ok: true, components, ignored, foreign, opaque, selfMounts: null }
  const self = readMounts(procRoot, 'self')
  return { ok: true, components, ignored, foreign, opaque, selfMounts: 'mounts' in self ? self.mounts : null,
    ...('mounts' in self ? {} : { selfError: 'error' in self ? self.error : 'gone' }) }
}

// ---------------------------------------------------------------------------------------------
// Git (local only; nothing a repository controls runs)

/** `-c` overrides for every git call (git protocol constants; empty resets a list). */
export const GIT_OVERRIDES = Object.freeze([
  'core.fsmonitor=false', 'core.hooksPath=/dev/null', 'core.sshCommand=false', 'core.gitProxy=', 'core.askPass=false',
  'credential.helper=', 'protocol.allow=never', 'core.pager=cat', 'core.editor=false', 'sequence.editor=false',
  'diff.external=', 'core.attributesFile=/dev/null', 'core.excludesFile=/dev/null', 'core.untrackedCache=false',
  'submodule.recurse=false', 'status.submoduleSummary=false', 'core.alternateRefsCommand=',
])

/**
 * Repository config keys that may be present (lower-case, as git prints them). Anything else
 * (filter or diff drivers, includes, core.worktree, ...) keeps the worktree. Credential keys
 * are allowed because the launcher persists a push helper, `credential.helper=` resets the
 * list and `protocol.allow=never` stops every transport, so no helper can run.
 */
export const ALLOWED_GIT_CONFIG = Object.freeze([
  /^core\.(repositoryformatversion|filemode|bare|logallrefupdates|ignorecase|precomposeunicode|symlinks|autocrlf|eol|safecrlf|quotepath|checkstat|trustctime|commitgraph|multipackindex|compression|loosecompression|abbrev|preloadindex|sharedrepository)$/,
  /^remote\.[^\n]+\.(url|pushurl|fetch|push|tagopt|prune|prunetags|mirror|promisor|partialclonefilter)$/,
  /^branch\.[^\n]+\.(remote|merge|rebase|pushremote|description)$/,
  /^(user|author|committer)\.(name|email)$/,
  /^extensions\.(objectformat|worktreeconfig|refstorage|partialclone|noop)$/,
  /^credential\.([^\n]+\.)?(helper|usehttppath|username)$/,
  /^pull\.(rebase|ff)$/, /^push\.(default|autosetupremote|followtags)$/, /^fetch\.(prune|prunetags)$/,
  /^init\.defaultbranch$/, /^gc\.(auto|autodetach)$/, /^commit\.gpgsign$/, /^tag\.gpgsign$/,
])

/** Only PATH and the safety variables reach git. */
export function gitEnv(path: string | undefined = process.env.PATH): Record<string, string> {
  return {
    PATH: path ?? '/usr/bin:/bin',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', GIT_OPTIONAL_LOCKS: '0', GIT_ATTR_NOSYSTEM: '1',
  }
}

export type GitResult = { ok: boolean; stdout: string; stderr: string }
export type GitRunner = (cwd: string, args: string[]) => GitResult

/** Run git with the overrides, the clean environment and a hard timeout. */
export function safeGitRunner(timeoutMs: number): GitRunner {
  return (cwd, args) => {
    const overrides = GIT_OVERRIDES.flatMap((o) => ['-c', o])
    try {
      const p = Bun.spawnSync(['git', ...overrides, '-C', cwd, ...args], { env: gitEnv(), stdout: 'pipe', stderr: 'pipe', timeout: timeoutMs })
      return { ok: p.success, stdout: p.stdout.toString(), stderr: p.stderr.toString().trim().slice(0, 300) }
    } catch (e) {
      return { ok: false, stdout: '', stderr: e instanceof Error ? e.message : String(e) }
    }
  }
}

/** The first repository config key that is not allowed, or null. Input: `--show-scope --name-only` lines. */
export function disallowedGitConfigKey(text: string): string | null {
  for (const line of text.split('\n')) {
    const [scope, key] = line.split('\t')
    if (!scope || !key || (scope !== 'local' && scope !== 'worktree')) continue
    if (!ALLOWED_GIT_CONFIG.some((re) => re.test(key.toLowerCase()))) return key
  }
  return null
}

/** Status entries other than the launcher's own untracked metadata file. Input: `status --porcelain=v1 -z`. */
export function foreignStatusEntries(text: string): string[] {
  return text.split('\0').filter((e) => e !== '' && e !== `?? ${WORKTREE_METADATA_FILE}`)
}

/** Prove the git state of one worktree. Every failure is a finding; none means pushed and clean. */
export function gitFindings(id: WorktreeIdentity, git: GitRunner, realpathOf: (p: string) => string = realpathSync): Finding[] {
  const cfg = git(id.path, ['config', '--list', '--show-scope', '--name-only'])
  if (!cfg.ok) return [{ reason: 'git-unknown', detail: `config: ${cfg.stderr}` }]
  const bad = disallowedGitConfigKey(cfg.stdout)
  if (bad) return [{ reason: 'git-config', detail: `repository config key ${bad} is not allowed` }]
  const top = git(id.path, ['rev-parse', '--show-toplevel'])
  let real: string
  try { real = realpathOf(id.path) } catch { return [{ reason: 'git-unknown', detail: 'realpath failed' }] }
  if (!top.ok || top.stdout.trim() !== real) return [{ reason: 'git-unknown', detail: top.ok ? `top level is ${top.stdout.trim()}` : `rev-parse: ${top.stderr}` }]
  try { lstatSync(join(id.path, '.gitmodules')); return [{ reason: 'submodules', detail: '.gitmodules exists' }] } catch {}
  const status = git(id.path, ['status', '--porcelain=v1', '-z', '--untracked-files=all', '--ignore-submodules=all'])
  if (!status.ok) return [{ reason: 'git-unknown', detail: `status: ${status.stderr}` }]
  const findings: Finding[] = []
  const foreign = foreignStatusEntries(status.stdout)
  if (foreign.length > 0) findings.push({ reason: 'dirty', detail: `${foreign.length} changed or untracked entries` })
  if (id.kind === 'clone') {
    const stash = git(id.path, ['for-each-ref', '--format=%(refname)', 'refs/stash'])
    if (!stash.ok) return [...findings, { reason: 'git-unknown', detail: `stash: ${stash.stderr}` }]
    if (stash.stdout.trim() !== '') findings.push({ reason: 'stash', detail: 'refs/stash exists' })
  }
  const tips = id.kind === 'clone' ? ['HEAD', '--branches', '--tags'] : ['HEAD']
  const unpushed = git(id.path, ['rev-list', '--max-count=1', ...tips, '--not', '--remotes'])
  if (!unpushed.ok) return [...findings, { reason: 'git-unknown', detail: `rev-list: ${unpushed.stderr}` }]
  if (unpushed.stdout.trim() !== '') findings.push({ reason: 'unpushed', detail: `commit ${unpushed.stdout.trim().slice(0, 12)} is on no remote-tracking ref` })
  return findings
}

// ---------------------------------------------------------------------------------------------
// Decision

/** The liveness proofs (engine, bus, quiet, /proc) of one identified worktree. */
export function livenessFindings(obs: Observations, id: WorktreeIdentity, nowMs: number, statDev: (p: string) => bigint = statDevice): Finding[] {
  return [
    ...containerFindings(obs, id.slug), ...grantFindings(obs, id.slug), ...registrationFindings(obs, id.slug, nowMs),
    ...quietFindings(obs, id, nowMs), ...processFindings(obs, id, statDev),
  ]
}

function unidentified(root: string, name: string, detail: string): WorktreeDecision {
  return { slug: name, path: join(root, name), kind: null, branch: null, findings: [{ reason: 'unidentified', detail }] }
}

/** Every proof of one worktree. An empty `findings` list means finished. */
export function decideWorktree(root: string, name: string, obs: Observations, cfg: Pick<WorktreeGcConfiguration, 'metadataMaxBytes'>,
  git: GitRunner, nowMs: number, statDev: (p: string) => bigint = statDevice): WorktreeDecision {
  const ident = readWorktreeIdentity(root, name, cfg.metadataMaxBytes)
  if (!ident.ok) return unidentified(root, name, ident.detail)
  const id = ident.identity
  const findings = livenessFindings(obs, id, nowMs, statDev)
  // Git runs only when nothing else keeps the worktree: an active job may hold git locks.
  if (findings.length === 0) findings.push(...gitFindings(id, git))
  return { slug: id.slug, path: id.path, kind: id.kind, branch: id.branch, findings }
}

/** A rotating window over the sorted names; the cursor advances by the window size. */
export function batchWindow(names: string[], cursor: number, max: number): { names: string[]; nextCursor: number } {
  const sorted = [...names].sort()
  if (sorted.length === 0) return { names: [], nextCursor: 0 }
  const start = ((cursor % sorted.length) + sorted.length) % sorted.length
  const window = sorted.slice(start, start + max)
  return { names: window, nextCursor: (start + window.length) % sorted.length }
}

// ---------------------------------------------------------------------------------------------
// Removal

function unescapeMountPath(s: string): string {
  return s.replace(/\\([0-7]{3})/g, (_m, o) => String.fromCharCode(Number.parseInt(o, 8)))
}

/** Mount points at or below a path in the caller's namespace (a recursive delete must not cross one). */
export function mountPointsUnder(path: string, mountinfo: string): string[] {
  return mountinfo.split('\n').map((l) => l.split(' ')[4]).filter((mp): mp is string => typeof mp === 'string' && mp !== '')
    .map(unescapeMountPath).filter((mp) => mp === path || mp.startsWith(`${path}/`))
}

/** Mount points at or below any of the paths. mountinfo lists real paths, so callers pass the real path too. */
export function mountPointsInside(paths: string[], mountinfo: string): string[] {
  return [...new Set(paths.flatMap((p) => mountPointsUnder(p, mountinfo)))]
}

/** The main working tree of a linked worktree, from its absolute common git dir. */
export function mainWorktreeOf(commonDir: string): string | null {
  return basename(commonDir) === '.git' ? dirname(commonDir) : null
}

export type RemoveDeps = { git: GitRunner; readMountinfo: () => string; rm: (path: string) => void; realpathOf: (p: string) => string }

/** Remove one proven worktree. A clone is deleted; a linked worktree goes through `git worktree remove`. */
export function removeWorktree(root: string, id: WorktreeIdentity, deps: RemoveDeps): { ok: true } | { ok: false; detail: string } {
  let parent: string
  let rootReal: string
  try { parent = deps.realpathOf(dirname(id.path)); rootReal = deps.realpathOf(root) } catch { return { ok: false, detail: 'realpath of the root failed' } }
  if (parent !== rootReal || basename(id.path) !== id.slug) return { ok: false, detail: 'worktree is not directly below the root' }
  const st = lstatSync(id.path)
  if (st.isSymbolicLink() || !st.isDirectory()) return { ok: false, detail: 'not a directory' }
  const mounts = mountPointsInside([id.path, join(rootReal, id.slug)], deps.readMountinfo())
  if (mounts.length > 0) return { ok: false, detail: `mount point inside: ${mounts[0]}` }
  // The entry is a real directory directly below the real root, so this is its real path.
  const realPath = join(rootReal, id.slug)
  if (id.kind === 'clone') {
    deps.rm(realPath)
    return { ok: true }
  }
  const common = deps.git(id.path, ['rev-parse', '--path-format=absolute', '--git-common-dir'])
  const main = common.ok ? mainWorktreeOf(common.stdout.trim()) : null
  if (!main) return { ok: false, detail: common.ok ? `common dir ${common.stdout.trim()} has no main worktree` : `rev-parse: ${common.stderr}` }
  // --force once: the launcher's untracked metadata file stays; a locked worktree still refuses.
  const removed = deps.git(main, ['worktree', 'remove', '--force', id.path])
  return removed.ok ? { ok: true } : { ok: false, detail: `git worktree remove: ${removed.stderr}` }
}

export function defaultRemoveDeps(git: GitRunner): RemoveDeps {
  return {
    git,
    readMountinfo: () => readFileSync('/proc/self/mountinfo', 'utf8'),
    rm: (path) => rmSync(path, { recursive: true, force: false }),
    realpathOf: realpathSync,
  }
}

// ---------------------------------------------------------------------------------------------
// Observations from the engine and the bus

type EngineContainer = { Names?: string[]; State?: string; Labels?: Record<string, string>; Mounts?: Array<{ Source?: string }> }

/** Map an engine list entry to its name, state, worktree label and mount sources. */
export function engineContainer(c: EngineContainer): NonNullable<Observations['containers']>[number] {
  return {
    name: (c.Names?.[0] ?? '?').replace(/^\//, ''),
    state: String(c.State ?? 'unknown'),
    worktree: String(c.Labels?.[WORKTREE_CWD_LABEL] ?? ''),
    mounts: (c.Mounts ?? []).map((m) => m.Source).filter((v): v is string => typeof v === 'string'),
  }
}

/** Every container in any state (Docker Engine API over the socket), size-bounded. */
export function listContainers(socketPath: string, timeoutMs: number, maxBytes: number): Promise<Observations['containers']> {
  return new Promise((resolve, reject) => {
    const req = http.request({ socketPath, method: 'GET', path: '/containers/json?all=1', signal: AbortSignal.timeout(timeoutMs) }, (res) => {
      const chunks: Buffer[] = []
      let size = 0
      res.on('data', (c: Buffer) => {
        size += c.length
        if (size > maxBytes) { req.destroy(new Error(`engine response is larger than ${maxBytes} bytes`)); return }
        chunks.push(Buffer.from(c))
      })
      res.on('end', () => {
        if (res.statusCode !== 200) { reject(new Error(`engine status ${res.statusCode}`)); return }
        try {
          const list = JSON.parse(Buffer.concat(chunks).toString('utf8')) as EngineContainer[]
          if (!Array.isArray(list)) throw new Error('engine reply is not a list')
          resolve(list.map(engineContainer))
        } catch (e) { reject(e) }
      })
      res.on('error', reject)
    })
    req.on('error', reject)
    req.end()
  })
}

export type GcRedis = { send(cmd: string, args: string[]): Promise<unknown> }

function asText(value: unknown): string | null {
  if (typeof value === 'string') return value
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8')
  return null
}

async function boundedMembers(redis: GcRedis, key: string, max: number): Promise<string[]> {
  const count = await redis.send('SCARD', [key])
  if (typeof count !== 'number' || !Number.isInteger(count) || count < 0) throw new Error(`SCARD ${key} is not a count`)
  if (count > max) throw new Error(`${key} has ${count} members, more than ${max}`)
  const raw = await redis.send('SMEMBERS', [key])
  if (!Array.isArray(raw)) throw new Error(`SMEMBERS ${key} is not a list`)
  return raw.map(asText).filter((m): m is string => m !== null)
}

function grantWorktrees(record: Record<string, unknown>): string[] {
  const w = record.worktree
  if (!w || typeof w !== 'object') return []
  return ['worktree_host_path', 'worktree_runtime_path', 'worktree_path']
    .map((k) => (w as Record<string, unknown>)[k]).filter((v): v is string => typeof v === 'string')
}

/** Launch grants of live or starting workers (`<prefix>index` + `<prefix>agent:<id>`). */
export async function readLaunchGrants(redis: GcRedis, launcherKeyPrefix: string, max: number): Promise<NonNullable<Observations['grants']>> {
  const ids = await boundedMembers(redis, `${launcherKeyPrefix}index`, max)
  const grants: NonNullable<Observations['grants']> = []
  for (const agentId of ids) {
    const raw = asText(await redis.send('GET', [`${launcherKeyPrefix}agent:${agentId}`]))
    if (raw === null) continue
    const record = JSON.parse(raw) as Record<string, unknown>
    grants.push({ agentId, status: String(record.status ?? 'unknown'), worktrees: grantWorktrees(record) })
  }
  return grants
}

/** Codex-build cwd registrations; a member without a readable expiry counts as live. */
export async function readCwdRegistrations(redis: GcRedis, codexBuildKeyPrefix: string, max: number): Promise<NonNullable<Observations['registrations']>> {
  // The key format stays in codex_build_authz.ts; only the namespace comes from the live entry.
  const env = { A2A_CODEX_BUILD_KEY_PREFIX: codexBuildKeyPrefix }
  const members = await boundedMembers(redis, cwdAllowSetKey(env), max)
  const out: NonNullable<Observations['registrations']> = []
  for (const member of members) {
    const reply = await redis.send('ZSCORE', [cwdAllowExpiryZsetKey(env), member])
    const score = typeof reply === 'number' ? reply : Number(asText(reply) ?? Number.NaN)
    out.push({ member, expiryMs: Number.isFinite(score) ? score : null })
  }
  return out
}

// ---------------------------------------------------------------------------------------------
// The pass

export type WorktreePassDeps = {
  redis: GcRedis
  hygieneKey: string
  root: string
  dryRun: boolean
  config: WorktreeGcConfiguration
  configRevision: number | null
  uid: number
  procRoot: string
  nowMs: () => number
  listContainers: () => Promise<Observations['containers']>
  git: GitRunner
  remove: RemoveDeps
  listRoot: (root: string) => string[]
  log: (event: Record<string, unknown>) => void
}

export const KEEP_REASONS: readonly KeepReason[] = Object.freeze(['unidentified', 'container', 'grant', 'registered', 'recent', 'process',
  'process-unknown', 'engine-unknown', 'registry-unknown', 'git-unknown', 'git-config', 'submodules', 'dirty', 'stash', 'unpushed'])

export type WorktreePassReport = {
  mode: 'report' | 'remove'
  total: number
  scanned: number
  finished: number
  removed: number
  remove_failed: number
  // Finished at evaluation, but a fresh proof right before the removal kept it.
  reproved_kept: number
  kept: Record<KeepReason, number>
  failures: number
}

async function settle<T>(fn: () => Promise<T>): Promise<{ value: T } | { error: string }> {
  try { return { value: await fn() } } catch (e) { return { error: e instanceof Error ? e.message : String(e) } }
}

/** Read the engine, the bus and /proc once. */
export async function observe(deps: WorktreePassDeps, previousRunStartedAtMs: number | null): Promise<Observations> {
  const containers = await settle(deps.listContainers)
  const grants = await settle(() => readLaunchGrants(deps.redis, deps.config.launcherKeyPrefix, deps.config.redisScanMax))
  const registrations = await settle(() => readCwdRegistrations(deps.redis, deps.config.codexBuildKeyPrefix, deps.config.redisScanMax))
  const proc = snapshotProcessComponents(deps.procRoot, deps.uid, deps.config.processIgnore)
  return {
    containers: 'value' in containers ? containers.value : null, ...('error' in containers ? { containersError: containers.error } : {}),
    grants: 'value' in grants ? grants.value : null, ...('error' in grants ? { grantsError: grants.error } : {}),
    registrations: 'value' in registrations ? registrations.value : null, ...('error' in registrations ? { registrationsError: registrations.error } : {}),
    processes: proc.ok ? { components: proc.components, foreign: proc.foreign, opaque: proc.opaque, selfMounts: proc.selfMounts,
      ...(proc.selfError ? { selfError: proc.selfError } : {}) } : null,
    ...(proc.ok ? {} : { processesError: proc.error }),
    previousRunStartedAtMs,
  }
}

/** A hygiene field that must be absent or a non-negative integer; anything else is corrupt. */
function hygieneInteger(raw: unknown): { ok: true; value: number | null } | { ok: false } {
  if (raw === null || raw === undefined) return { ok: true, value: null }
  const text = typeof raw === 'number' ? String(raw) : asText(raw)
  const value = Number(text)
  return text !== null && text.trim() !== '' && Number.isInteger(value) && value >= 0 ? { ok: true, value } : { ok: false }
}

function emptyKept(): Record<KeepReason, number> {
  return Object.fromEntries(KEEP_REASONS.map((r) => [r, 0])) as Record<KeepReason, number>
}

function logDecision(deps: WorktreePassDeps, d: WorktreeDecision, verdict: string): void {
  deps.log({ event: 'a2a_gc_worktree', slug: d.slug, kind: d.kind, branch: d.branch, verdict, reasons: d.findings })
}

/**
 * The proofs again, for a removal. Git runs first (up to gitTimeoutMs per call); the engine, the
 * bus and /proc are read after it, so the removal directly follows the freshest liveness reads.
 * A relaunch reuses the slug: the launcher's reuse path rewrites the metadata before it records a
 * grant or starts a container. So the identity is read again after the liveness reads, and any
 * change of the directory or the metadata (inode, mtime, ctime, size) keeps the worktree.
 */
export async function freshDecision(deps: WorktreePassDeps, name: string, previousRunStartedAtMs: number | null):
  Promise<{ decision: WorktreeDecision; identity: WorktreeIdentity | null }> {
  const ident = readWorktreeIdentity(deps.root, name, deps.config.metadataMaxBytes)
  if (!ident.ok) return { decision: unidentified(deps.root, name, ident.detail), identity: null }
  const id = ident.identity
  const base = { slug: id.slug, path: id.path, kind: id.kind, branch: id.branch }
  const git = gitFindings(id, deps.git)
  if (git.length > 0) return { decision: { ...base, findings: git }, identity: id }
  const obs = await observe(deps, previousRunStartedAtMs)
  const again = readWorktreeIdentity(deps.root, name, deps.config.metadataMaxBytes)
  if (!again.ok) return { decision: unidentified(deps.root, name, again.detail), identity: null }
  if (again.identity.stamp !== id.stamp) {
    return { decision: { ...base, findings: [{ reason: 'recent', detail: 'the directory or its metadata changed during the re-proof' }] }, identity: again.identity }
  }
  return { decision: { ...base, findings: livenessFindings(obs, again.identity, deps.nowMs()) }, identity: again.identity }
}

/** Re-prove one finished worktree (git, then fresh liveness reads), then remove it at once. */
async function reproveAndRemove(deps: WorktreePassDeps, name: string, previousRunStartedAtMs: number | null, report: WorktreePassReport): Promise<void> {
  const { decision: fresh, identity } = await freshDecision(deps, name, previousRunStartedAtMs)
  if (fresh.findings.length > 0 || !fresh.kind || !fresh.branch) {
    report.reproved_kept += 1
    logDecision(deps, fresh, 'keep')
    return
  }
  const result = identity ? removeWorktree(deps.root, identity, deps.remove) : { ok: false as const, detail: 'identity unknown' }
  if (result.ok) { report.removed += 1; logDecision(deps, fresh, 'removed'); return }
  report.remove_failed += 1
  deps.log({ event: 'a2a_gc_worktree', slug: name, kind: fresh.kind, branch: fresh.branch, verdict: 'remove_failed', detail: result.detail })
}

/** Write the pass metrics to the hygiene hash (one field per keep reason, zeros included). */
async function writeMetrics(deps: WorktreePassDeps, report: WorktreePassReport, cursor: number): Promise<void> {
  const fields = [
    'gc_worktree_mode', report.mode, 'gc_worktree_config_revision', String(deps.configRevision ?? -1),
    'gc_worktree_total', String(report.total), 'gc_worktree_scanned', String(report.scanned), 'gc_worktree_finished', String(report.finished),
    'gc_worktree_removed', String(report.removed), 'gc_worktree_remove_failed', String(report.remove_failed),
    'gc_worktree_reproved_kept', String(report.reproved_kept),
    ...KEEP_REASONS.flatMap((r) => [`gc_worktree_kept_${r.replace(/-/g, '_')}`, String(report.kept[r])]),
    'gc_worktree_cursor', String(cursor), 'gc_worktree_updated_at_ms', String(deps.nowMs()),
  ]
  await deps.redis.send('HSET', [deps.hygieneKey, ...fields]).catch(() => {})
}

/** One bounded pass over the worktree root. */
export async function sweepWorktrees(deps: WorktreePassDeps): Promise<WorktreePassReport> {
  const mode: WorktreePassReport['mode'] = deps.config.mode === 'remove' && !deps.dryRun ? 'remove' : 'report'
  const report: WorktreePassReport = { mode, total: 0, scanned: 0, finished: 0, removed: 0, remove_failed: 0, reproved_kept: 0, kept: emptyKept(), failures: 0 }
  let state
  try {
    const raw = await deps.redis.send('HMGET', [deps.hygieneKey, 'gc_worktree_cursor', 'gc_worktree_run_started_at_ms'])
    if (!Array.isArray(raw) || raw.length !== 2) throw new Error('HMGET reply is not a pair')
    state = { cursor: hygieneInteger(raw[0]), started: hygieneInteger(raw[1]) }
  } catch (e) {
    deps.log({ event: 'a2a_gc_worktree_state_unreadable', error: e instanceof Error ? e.message : String(e) })
    report.failures += 1
    return report
  }
  // A corrupt cursor or run stamp skips the pass rather than restarting at rank 0 or trusting a guess.
  if (!state.cursor.ok || !state.started.ok) {
    deps.log({ event: 'a2a_gc_worktree_state_unreadable', detail: 'cursor or run stamp is not a non-negative integer' })
    report.failures += 1
    return report
  }
  const previousRunStartedAtMs = state.started.value
  if (previousRunStartedAtMs !== null && previousRunStartedAtMs > deps.nowMs()) {
    // quietFindings keeps every worktree on this stamp; the HSET below replaces it for the next run.
    deps.log({ event: 'a2a_gc_worktree_state_unreadable', detail: 'the previous run stamp is in the future; every worktree is kept', stamp: previousRunStartedAtMs })
  }
  await deps.redis.send('HSET', [deps.hygieneKey, 'gc_worktree_run_started_at_ms', String(deps.nowMs())]).catch(() => {})
  let names: string[]
  try { names = deps.listRoot(deps.root) } catch (e) {
    deps.log({ event: 'a2a_gc_worktree_root_unreadable', root: deps.root, error: e instanceof Error ? e.message : String(e) })
    report.failures += 1
    return report
  }
  report.total = names.length
  const window = batchWindow(names, state.cursor.value ?? 0, deps.config.batchMax)
  const obs = await observe(deps, previousRunStartedAtMs)
  const finished: string[] = []
  for (const name of window.names) {
    const d = decideWorktree(deps.root, name, obs, deps.config, deps.git, deps.nowMs())
    report.scanned += 1
    if (d.findings.length === 0) { finished.push(name); report.finished += 1; logDecision(deps, d, mode === 'remove' ? 'finished' : 'would_remove'); continue }
    for (const f of d.findings) report.kept[f.reason] += 1
    logDecision(deps, d, 'keep')
  }
  if (mode === 'remove') {
    for (const name of finished.slice(0, deps.config.removeMax)) await reproveAndRemove(deps, name, previousRunStartedAtMs, report)
  }
  await writeMetrics(deps, report, window.nextCursor)
  deps.log({ event: 'a2a_gc_worktree_pass', ...report, kept: report.kept })
  return report
}
