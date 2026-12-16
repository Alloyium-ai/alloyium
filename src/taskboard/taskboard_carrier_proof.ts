import { execFile } from 'node:child_process'
import { createHash } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, readdir, realpath, open, mkdir, mkdtemp, rm } from 'node:fs/promises'
import { dirname, isAbsolute, join, resolve, posix } from 'node:path'

/** Trusted adapters must bind these values to signed registration and native PR custody. */
export interface CarrierProofBinding {
  requestId: string
  repository: string
  featureRef: string
  carrierRef: string
  rejectedHead: string
  candidateHead: string
  registrationId: string
  registrationRevision: string
  policyRevision: string
  policySha256: string
}
export interface CarrierProofLimits {
  commandMs: number
  totalMs: number
  scannerMs: number
  outputBytes: number
  storeBytes: number
  storeFiles: number
  commits: number
  objects: number
  objectBytes: number
  totalObjectBytes: number
  paths: number
  pathBytes: number
  treeEntries: number
}
export interface CarrierProofPolicy {
  gitExecutable: string
  scratchRoot: string
  remoteUrl: string
  featureRefPrefix: string
  authors: Array<{ name: string; email: string }>
  committers: Array<{ name: string; email: string }>
  forbiddenAttributionPatterns: string[]
  allowedPaths: Array<{ path: string; recursive: boolean }>
  allowExecutable: boolean
  allowSymlinks: boolean
  allowMergeCommits: boolean
  scannerId: string
  scannerRevision: string
  limits: CarrierProofLimits
}
export interface CarrierProofAuthority {
  /** Check signer, scope, enabled/current registration, policy, origin, and both native PR identities.
   * Check custody here. The promotion adapter checks old/candidate head states for recovery.
   * Metadata policy does not authenticate Git authors. Signing/native provenance belongs here.
   */
  assertCurrent(binding: Readonly<CarrierProofBinding>): Promise<void>
}
export interface CarrierScannedObject { oid: string; type: 'commit' | 'tree' | 'blob'; bytes: Uint8Array }
export interface CarrierTreePath { commit: string; path: string; mode: string; oid: string }
export interface CarrierScannerInput {
  binding: Readonly<CarrierProofBinding>
  bindingSha256: string
  scannerId: string
  scannerRevision: string
  coverageSha256: string
  pathsSha256: string
  commitIds: readonly string[]
  objects: readonly CarrierScannedObject[]
  paths: readonly CarrierTreePath[]
  signal: AbortSignal
}
/** The trusted scanner must inspect all bytes (including binary blobs), messages, and paths. */
export interface CarrierScannerReceipt {
  scannerId: string
  scannerRevision: string
  bindingSha256: string
  coverageSha256: string
  pathsSha256: string
  commitIds: string[]
  objectIds: string[]
  fullHistory: true
  complete: true
  clean: true
}
export interface CarrierScanner { scan(input: CarrierScannerInput): Promise<CarrierScannerReceipt> }
export interface CarrierProofReceipt {
  schema: 'taskboard.carrier-proof.v1'
  binding: CarrierProofBinding
  bindingSha256: string
  policyDigest: string
  commitIds: string[]
  objectIds: string[]
  coverageSha256: string
  pathsSha256: string
  scanner: CarrierScannerReceipt
  proofSha256: string
}
export interface CarrierPromotionIntent {
  schema: 'taskboard.carrier-promotion.intent.v1'
  intentId: string
  binding: CarrierProofBinding
  proofSha256: string
}
export interface CarrierPromotionAdapter {
  /** Refuse unless this exact immutable intent was durably stored by the controller. */
  assertPersisted(intent: Readonly<CarrierPromotionIntent>): Promise<void>
  /** Query native protection, including feature branches. Unknown protection must throw. */
  isProtectedRef(binding: Readonly<CarrierProofBinding>): Promise<boolean>
  /** Verify exact repository/PR custody and return the current original PR head. */
  readOriginalPrHead(binding: Readonly<CarrierProofBinding>): Promise<string>
}
export interface CarrierProofInput {
  binding: CarrierProofBinding
  policy: CarrierProofPolicy
  /** Host-owned bare Git directory, or a full .git directory. Gitfiles are refused. */
  hostGitDir: string
  scanner: CarrierScanner
  authority: CarrierProofAuthority
}
export type CarrierPromotionOutcome = { status: 'published' | 'adopted' | 'retry' | 'parked'; head: string }

// SHA widths, canonical modes, and timer range are protocol/runtime invariants.
const oidPattern = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/
const hashPattern = /^[0-9a-f]{64}$/
const control = /[\x00-\x1f\x7f-\x9f]/u
const decoder = new TextDecoder('utf-8', { fatal: true })
function refuse(code: string): never { throw new Error(`carrier_${code}`) }
function canonical(value: any): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`
  return `{${Object.keys(value).sort().map(k => `${JSON.stringify(k)}:${canonical(value[k])}`).join(',')}}`
}
function digest(value: unknown): string { return createHash('sha256').update(canonical(value)).digest('hex') }
/** Hash the exact host proof policy before signing its registration binding. */
export function carrierProofPolicySha256(policy: CarrierProofPolicy): string { return digest(policy) }
async function bounded<T>(call: () => Promise<T>, ms: number): Promise<T> {
  if (ms <= 0) refuse('duration_limit')
  let timer: ReturnType<typeof setTimeout> | undefined
  try { return await Promise.race([call(), new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('carrier_adapter_timeout')), Math.max(1, Math.floor(ms))) })]) }
  finally { if (timer) clearTimeout(timer) }
}
function text(bytes: Uint8Array): string { try { return decoder.decode(bytes) } catch { return refuse('encoding') } }
function string(value: unknown): asserts value is string {
  if (typeof value !== 'string' || !value || control.test(value) || value.normalize('NFC') !== value) refuse('field')
}
/** Registration and object proof use the same portable, canonical path grammar. */
export function validCarrierPath(path: unknown, limit: number): path is string {
  return typeof path === 'string' && path.length > 0 && !control.test(path) && path.normalize('NFC') === path
    && Buffer.byteLength(path) <= limit && !path.includes('\\') && !path.includes(':')
    && path.split('/').every(p => p && p !== '.' && p !== '..' && !p.endsWith('.') && !p.endsWith(' ') && p.toLowerCase() !== '.git')
}
function pathName(path: string, limit: number): void {
  if (!validCarrierPath(path, limit)) refuse('path')
}
function featureRef(ref: string, prefix: string): void {
  string(ref)
  if (!ref.startsWith('refs/heads/') || !ref.startsWith(prefix) || ref === prefix || /[ ~^:?*\[\\]/.test(ref)
    || ref.includes('..') || ref.includes('@{') || ref.endsWith('.') || ref.split('/').some(s => !s || s.startsWith('.') || s.endsWith('.lock'))) refuse('ref')
  // Independent refusal remains active even when a trusted adapter returns false.
  if (ref.slice('refs/heads/'.length).split('/').some(s => /^(?:main|master|release.*)$/i.test(s))) refuse('protected_ref')
}
function validate(binding: CarrierProofBinding, policy: CarrierProofPolicy): void {
  if (!binding || !policy) refuse('configuration')
  for (const v of Object.values(binding)) string(v)
  for (const key of ['requestId','repository','featureRef','carrierRef','rejectedHead','candidateHead','registrationId','registrationRevision','policyRevision','policySha256'] as const) string(binding[key])
  if (!oidPattern.test(binding.rejectedHead) || !oidPattern.test(binding.candidateHead) || binding.rejectedHead.length !== binding.candidateHead.length || binding.rejectedHead === binding.candidateHead || !hashPattern.test(binding.policySha256)) refuse('heads')
  if (!policy.featureRefPrefix?.startsWith('refs/heads/') || !policy.featureRefPrefix.endsWith('/')) refuse('configuration')
  featureRef(binding.featureRef, policy.featureRefPrefix)
  featureRef(binding.carrierRef, policy.featureRefPrefix)
  if (binding.featureRef === binding.carrierRef) refuse('refs_equal')
  for (const name of ['gitExecutable','scratchRoot'] as const) if (!isAbsolute(policy[name] ?? '')) refuse('configuration')
  let remote: URL
  try { remote = new URL(policy.remoteUrl) } catch { return refuse('origin') }
  if (!['file:', 'https:'].includes(remote.protocol) || remote.username || remote.password || remote.search || remote.hash || (remote.protocol === 'file:' && remote.hostname)) refuse('origin')
  for (const k of ['commandMs','totalMs','scannerMs','outputBytes','storeBytes','storeFiles','commits','objects','objectBytes','totalObjectBytes','paths','pathBytes','treeEntries'] as const) {
    const n = policy.limits?.[k]
    if (!Number.isSafeInteger(n) || n <= 0 || (k.endsWith('Ms') && n > 2147483647)) refuse('limits')
  }
  for (const key of ['authors','committers'] as const) {
    if (!Array.isArray(policy[key]) || !policy[key].length) refuse('identity_policy')
    for (const i of policy[key]) { string(i.name); string(i.email) }
  }
  if (!Array.isArray(policy.forbiddenAttributionPatterns) || !policy.forbiddenAttributionPatterns.length || !Array.isArray(policy.allowedPaths) || !policy.allowedPaths.length) refuse('configuration')
  for (const pattern of policy.forbiddenAttributionPatterns) { string(pattern); try { new RegExp(pattern, 'iu') } catch { refuse('configuration') } }
  for (const entry of policy.allowedPaths) { pathName(entry.path, policy.limits.pathBytes); if (typeof entry.recursive !== 'boolean') refuse('configuration') }
  for (const key of ['allowExecutable','allowSymlinks','allowMergeCommits'] as const) if (typeof policy[key] !== 'boolean') refuse('configuration')
  string(policy.scannerId); string(policy.scannerRevision)
  if (binding.policySha256 !== carrierProofPolicySha256(policy)) refuse('policy_digest')
}
function sameList(a: unknown, b: readonly string[]): boolean {
  return Array.isArray(a) && a.length === b.length && a.every((s, i) => s === b[i])
}
async function directory(path: string, privateOwned = false): Promise<void> {
  const st = await lstat(path)
  if (!st.isDirectory() || st.isSymbolicLink() || st.uid !== process.getuid?.() || (st.mode & 0o022) !== 0 || await realpath(path) !== resolve(path)
    || (privateOwned && ((st.mode & 0o077) !== 0 || st.uid !== process.getuid?.()))) refuse('directory_custody')
}
/** Copies bounded regular object files; source config, refs, hooks, and programs never enter Git. */
async function copyStore(source: string, target: string, policy: CarrierProofPolicy, check: () => void): Promise<void> {
  if (!isAbsolute(source)) refuse('directory_custody')
  await directory(source)
  for (const name of ['shallow', 'info/grafts', 'objects/info/alternates', 'objects/info/http-alternates', 'refs/replace']) {
    try { await lstat(join(source, name)); refuse('unsupported_store') } catch (e: any) { if (e?.code !== 'ENOENT') throw e }
  }
  try {
    const file = await open(join(source, 'packed-refs'), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    try {
      if (!(await file.stat()).isFile() || (await file.stat()).size > policy.limits.outputBytes) refuse('store_limit')
      if ((await file.readFile('utf8')).includes('refs/replace/')) refuse('unsupported_store')
    } finally { await file.close() }
  } catch (e: any) { if (e?.code !== 'ENOENT') throw e }
  let count = 0, total = 0
  await directory(join(source, 'objects'))
  for (const dir of await readdir(join(source, 'objects'))) {
    check()
    if (dir === 'info') { await directory(join(source, 'objects', dir)); continue }
    if (dir !== 'pack' && !/^[a-f0-9]{2}$/.test(dir)) refuse('unsupported_store')
    const fromDir = join(source, 'objects', dir)
    await directory(fromDir)
    await mkdir(join(target, 'objects', dir), { recursive: true })
    for (const name of await readdir(fromDir)) {
      check()
      if (dir === 'pack' ? !/^pack-[a-f0-9]+\.(?:pack|idx|rev|bitmap)$/.test(name) : !/^(?:[a-f0-9]{38}|[a-f0-9]{62})$/.test(name)) refuse('unsupported_store')
      if (++count > policy.limits.storeFiles) refuse('store_limit')
      const file = await open(join(fromDir, name), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
      try {
        const st = await file.stat()
        total += st.size
        if (!st.isFile() || st.uid !== process.getuid?.() || (st.mode & 0o022) !== 0 || total > policy.limits.storeBytes) refuse('store_limit')
        // Bound reads even when the input changes during the copy.
        const bytes = Buffer.alloc(st.size + 1)
        let n = 0
        while (n < bytes.length) { const r = await file.read(bytes, n, bytes.length - n, n); if (!r.bytesRead) break; n += r.bytesRead; check() }
        if (n !== st.size || (await file.stat()).size !== st.size) refuse('store_changed')
        const out = await open(join(target, 'objects', dir, name), 'wx', 0o600)
        try { await out.writeFile(bytes.subarray(0, n)) } finally { await out.close() }
      } finally { await file.close() }
    }
  }
}
interface Session { git(args: string[], codes?: number[]): Promise<{ code: number; bytes: Buffer }>; check(): void; remaining(): number; root: string }
async function isolated<T>(input: CarrierProofInput, fn: (session: Session) => Promise<T>): Promise<T> {
  validate(input.binding, input.policy)
  if (!input.scanner || typeof input.scanner.scan !== 'function' || typeof input.authority?.assertCurrent !== 'function') refuse('trusted_adapter_required')
  const { policy, binding } = input, start = performance.now()
  const remaining = () => policy.limits.totalMs - (performance.now() - start)
  const check = () => { if (remaining() <= 0) refuse('duration_limit') }
  await directory(policy.scratchRoot, true)
  const root = await mkdtemp(join(policy.scratchRoot, 'carrier-'))
  const gitDir = join(root, 'repo')
  await mkdir(join(root, 'home')); await mkdir(join(root, 'hooks')); await mkdir(join(root, 'template'))
  // No inherited environment: candidate, system, global, and process Git settings are excluded.
  const env = { PATH: dirname(policy.gitExecutable), HOME: join(root, 'home'), XDG_CONFIG_HOME: join(root, 'home'),
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: join(root, 'empty-config'), GIT_NO_REPLACE_OBJECTS: '1',
    GIT_TERMINAL_PROMPT: '0', GIT_OPTIONAL_LOCKS: '0', GIT_ATTR_NOSYSTEM: '1', LC_ALL: 'C' }
  const git: Session['git'] = async (args, codes = [0]) => {
    check()
    return new Promise((accept, reject) => {
      execFile(policy.gitExecutable, ['--no-replace-objects', '--git-dir', gitDir,
        '-c', `core.hooksPath=${join(root, 'hooks')}`, '-c', 'core.fsmonitor=false', '-c', 'core.untrackedCache=false',
        '-c', 'credential.helper=', '-c', 'http.followRedirects=false', '-c', 'protocol.allow=never', '-c', 'protocol.file.allow=always',
        '-c', 'protocol.https.allow=always', '-c', 'push.followTags=false', '-c', 'push.recurseSubmodules=no', '-c', 'gc.auto=0',
        ...args], { cwd: root, env, encoding: 'buffer', timeout: Math.max(1, Math.min(policy.limits.commandMs, Math.floor(remaining()))), maxBuffer: policy.limits.outputBytes },
      (error, stdout) => {
        const code = error ? (typeof error.code === 'number' ? error.code : -1) : 0
        if (!codes.includes(code) || (error as any)?.killed) reject(new Error('carrier_git_failure'))
        else accept({ code, bytes: stdout as Buffer })
      })
    })
  }
  try {
    await git(['init', '--bare', `--template=${join(root, 'template')}`, `--object-format=${binding.candidateHead.length === 40 ? 'sha1' : 'sha256'}`, gitDir])
    await copyStore(input.hostGitDir, gitDir, policy, check)
    // Read object headers before fsck or history expansion can inflate an oversized object.
    // Bound the complete copied store, including objects outside the candidate history.
    const inventory = text((await git(['cat-file', '--batch-all-objects', '--batch-check=%(objectname) %(objecttype) %(objectsize)'])).bytes).trim()
    let objectCount = 0, expandedBytes = 0
    for (const line of inventory.split('\n')) {
      const fields = line.split(' '), size = Number(fields[2])
      if (fields.length !== 3 || !oidPattern.test(fields[0]) || !['commit', 'tree', 'blob', 'tag'].includes(fields[1])
        || !/^[0-9]+$/.test(fields[2]) || !Number.isSafeInteger(size) || size > policy.limits.objectBytes) refuse('store_object_size')
      expandedBytes += size
      if (++objectCount > policy.limits.objects || expandedBytes > policy.limits.totalObjectBytes) refuse('store_object_limit')
    }
    return await fn({ git, check, remaining, root })
  } catch { throw new Error('carrier_proof_refused') }
  finally { await rm(root, { recursive: true, force: true }) }
}
function allowedPath(path: string, policy: CarrierProofPolicy): void {
  pathName(path, policy.limits.pathBytes)
  if (!policy.allowedPaths.some(e => path === e.path || (e.recursive && path.startsWith(`${e.path}/`)))) refuse('path_policy')
}
function nul(bytes: Uint8Array): string[] {
  const value = text(bytes)
  if (!value.endsWith('\0')) refuse('nul_protocol')
  return value.slice(0, -1).split('\0')
}
function identity(header: string, kind: string, accepted: CarrierProofPolicy['authors']): void {
  const match = new RegExp(`^${kind} (.+) <([^<>]+)> [0-9]+ [+-][0-9]{4}$`).exec(header)
  if (!match || !accepted.some(i => i.name === match[1] && i.email === match[2])) refuse('identity')
}
async function buildProof(input: CarrierProofInput, s: Session): Promise<CarrierProofReceipt> {
  const { binding: b, policy: p } = input
  await bounded(() => input.authority.assertCurrent(Object.freeze({ ...b })), s.remaining())
  // Validate complete connectivity. fsck output never leaves the redacted command boundary.
  await s.git(['fsck', '--strict', '--no-reflogs', '--no-dangling', b.rejectedHead, b.candidateHead])
  for (const sha of [b.rejectedHead, b.candidateHead]) if (text((await s.git(['cat-file', '-t', sha])).bytes).trim() !== 'commit') refuse('commit_required')
  if ((await s.git(['merge-base', '--is-ancestor', b.rejectedHead, b.candidateHead], [0, 1])).code !== 0) refuse('ancestry')
  const commits = text((await s.git(['rev-list', '--reverse', '--topo-order', b.candidateHead, `^${b.rejectedHead}`])).bytes).trim().split('\n')
  if (!commits.length || commits.length > p.limits.commits || commits.some(c => !oidPattern.test(c))) refuse('history_limit')
  const introduced = new Set(commits), objectIds = new Set<string>(commits), paths: CarrierTreePath[] = []
  let entries = 0
  for (const commit of commits) {
    const commitSize = Number(text((await s.git(['cat-file', '-s', commit])).bytes).trim())
    if (!Number.isSafeInteger(commitSize) || commitSize < 0 || commitSize > p.limits.objectBytes) refuse('object_size')
    const raw = text((await s.git(['cat-file', 'commit', commit])).bytes)
    const cut = raw.indexOf('\n\n')
    if (cut < 0 || /[\x00-\x09\x0b-\x1f\x7f-\x9f]/u.test(raw)) refuse('commit_control')
    const headers = raw.slice(0, cut).split('\n'), message = raw.slice(cut + 2)
    // Tabs and CR are forbidden in headers; LF separates headers and message lines.
    if (headers.some(h => control.test(h))) refuse('commit_control')
    const author = headers.filter(h => h.startsWith('author ')), committer = headers.filter(h => h.startsWith('committer '))
    if (author.length !== 1 || committer.length !== 1) refuse('identity')
    identity(author[0], 'author', p.authors); identity(committer[0], 'committer', p.committers)
    if (p.forbiddenAttributionPatterns.some(pattern => new RegExp(pattern, 'iu').test(raw))) refuse('attribution')
    if (message.includes('\r')) refuse('commit_control')
    const parents = headers.filter(h => h.startsWith('parent ')).map(h => h.slice(7))
    if (parents.length > 1 && !p.allowMergeCommits) refuse('merge_policy')
    if (!parents.length) {
      const changed = (await s.git(['diff-tree', '--root', '--no-commit-id', '--name-only', '--no-renames', '--no-ext-diff', '--no-textconv', '-r', '-z', commit])).bytes
      if (changed.length) for (const path of nul(changed)) allowedPath(path, p)
    }
    // All imported side history is in rev-list and receives the same checks.
    for (const parent of parents) {
      if (!oidPattern.test(parent)) refuse('parent')
      if (!introduced.has(parent) && (await s.git(['merge-base', '--is-ancestor', parent, b.rejectedHead], [0, 1])).code !== 0) refuse('parent')
      const changed = (await s.git(['diff-tree', '--no-commit-id', '--name-only', '--no-renames', '--no-ext-diff', '--no-textconv', '-r', '-z', parent, commit])).bytes
      if (changed.length) for (const path of nul(changed)) allowedPath(path, p)
    }
    // Include directory trees, unchanged/reused blobs, deletions' parent trees in new history,
    // and every intermediate commit. The scanner never relies on the final diff.
    const tree = (await s.git(['ls-tree', '-r', '-t', '-z', '--full-tree', commit])).bytes
    if (!tree.length) continue
    for (const record of nul(tree)) {
      if (++entries > p.limits.treeEntries) refuse('tree_limit')
      const tab = record.indexOf('\t'), fields = record.slice(0, tab).split(' '), path = record.slice(tab + 1)
      if (tab < 0 || fields.length !== 3 || !oidPattern.test(fields[2])) refuse('tree_protocol')
      pathName(path, p.limits.pathBytes)
      const [mode, type, oid] = fields
      if (!(mode === '040000' && type === 'tree') && !(type === 'blob' && (mode === '100644' || (mode === '100755' && p.allowExecutable) || (mode === '120000' && p.allowSymlinks)))) refuse('mode')
      paths.push({ commit, path, mode, oid }); objectIds.add(oid)
      if (paths.length > p.limits.paths || objectIds.size > p.limits.objects) refuse('object_limit')
    }
    const root = headers.find(h => h.startsWith('tree '))?.slice(5)
    if (!root || !oidPattern.test(root)) refuse('tree_protocol')
    objectIds.add(root)
  }
  // rev-list supplies all tree objects, including an empty root tree.
  const reachable = text((await s.git(['rev-list', '--objects', '--no-object-names', ...commits, '--not', b.rejectedHead])).bytes).trim().split('\n')
  for (const oid of reachable) { if (!oidPattern.test(oid)) refuse('object_protocol'); objectIds.add(oid) }
  const ids = [...objectIds].sort()
  if (ids.length > p.limits.objects) refuse('object_limit')
  const objects: CarrierScannedObject[] = []
  let bytes = 0
  for (const oid of ids) {
    const type = text((await s.git(['cat-file', '-t', oid])).bytes).trim()
    if (!['commit', 'tree', 'blob'].includes(type)) refuse('object_type')
    const size = Number(text((await s.git(['cat-file', '-s', oid])).bytes).trim())
    bytes += size
    if (!Number.isSafeInteger(size) || size < 0 || size > p.limits.objectBytes || bytes > p.limits.totalObjectBytes) refuse('object_size')
    const data = (await s.git(['cat-file', type, oid])).bytes
    if (data.length !== size) refuse('object_size')
    const actual = createHash(oid.length === 40 ? 'sha1' : 'sha256').update(`${type} ${size}\0`).update(data).digest('hex')
    if (actual !== oid) refuse('object_hash')
    objects.push({ oid, type: type as CarrierScannedObject['type'], bytes: data })
  }
  for (const link of paths.filter(path => path.mode === '120000')) {
    const target = text(objects.find(object => object.oid === link.oid)!.bytes)
    string(target)
    if (posix.isAbsolute(target) || target.includes('\\') || target.includes(':')) refuse('symlink_target')
    const destination = posix.normalize(posix.join(posix.dirname(link.path), target))
    allowedPath(destination, p)
  }
  const bindingSha256 = digest(b), policyDigest = digest(p), pathsSha256 = digest(paths)
  const coverageSha256 = digest({ commitIds: commits, objectIds: ids, pathsSha256 })
  const abort = new AbortController()
  let timer: ReturnType<typeof setTimeout> | undefined
  let receipt: CarrierScannerReceipt
  try {
    receipt = await Promise.race([
      input.scanner.scan({ binding: Object.freeze({ ...b }), bindingSha256, scannerId: p.scannerId, scannerRevision: p.scannerRevision,
        coverageSha256, pathsSha256, commitIds: [...commits], objects, paths, signal: abort.signal }),
      new Promise<never>((_, reject) => { timer = setTimeout(() => { abort.abort(); reject(new Error('carrier_scanner_timeout')) }, Math.max(1, Math.min(p.limits.scannerMs, Math.floor(s.remaining())))) }),
    ])
  } catch { return refuse('scanner_failed') }
  finally { if (timer) clearTimeout(timer) }
  if (!receipt || receipt.clean !== true || receipt.complete !== true || receipt.fullHistory !== true || receipt.scannerId !== p.scannerId || receipt.scannerRevision !== p.scannerRevision
    || receipt.bindingSha256 !== bindingSha256 || receipt.coverageSha256 !== coverageSha256 || receipt.pathsSha256 !== pathsSha256
    || !sameList(receipt.commitIds, commits) || !sameList(receipt.objectIds, ids)) refuse('scanner_receipt')
  s.check()
  await bounded(() => input.authority.assertCurrent(Object.freeze({ ...b })), s.remaining())
  const proof = { schema: 'taskboard.carrier-proof.v1' as const, binding: { ...b }, bindingSha256, policyDigest, commitIds: commits, objectIds: ids, coverageSha256, pathsSha256, scanner: {
    scannerId: receipt.scannerId, scannerRevision: receipt.scannerRevision, bindingSha256: receipt.bindingSha256,
    coverageSha256: receipt.coverageSha256, pathsSha256: receipt.pathsSha256,
    commitIds: [...receipt.commitIds], objectIds: [...receipt.objectIds], fullHistory: true as const, complete: true as const, clean: true as const,
  } }
  return { ...proof, proofSha256: digest(proof) }
}
export async function proveCarrierCandidate(input: CarrierProofInput): Promise<CarrierProofReceipt> {
  // Snapshot caller-owned policy before asynchronous work.
  const frozen = { ...input, binding: structuredClone(input.binding), policy: structuredClone(input.policy) }
  return isolated(frozen, s => buildProof(frozen, s))
}
export function createCarrierPromotionIntent(input: { intentId: string; proof: CarrierProofReceipt }): CarrierPromotionIntent {
  string(input.intentId)
  const { proofSha256, ...body } = input.proof
  if (!hashPattern.test(proofSha256) || digest(body) !== proofSha256) refuse('proof_digest')
  return { schema: 'taskboard.carrier-promotion.intent.v1', intentId: input.intentId, binding: structuredClone(input.proof.binding), proofSha256 }
}
/** Publication only. The controller persists completion before ACK and owns producer handoff. */
export async function promoteCarrierCandidate(input: Omit<CarrierProofInput, 'binding'> & { intent: CarrierPromotionIntent; adapter: CarrierPromotionAdapter }): Promise<CarrierPromotionOutcome> {
  const intent = structuredClone(input.intent), policy = structuredClone(input.policy), binding = intent.binding
  string(intent.intentId)
  if (intent.schema !== 'taskboard.carrier-promotion.intent.v1' || !hashPattern.test(intent.proofSha256)) refuse('intent')
  const proofInput = { ...input, policy, binding }
  return isolated(proofInput, async s => {
    await bounded(() => input.adapter.assertPersisted(structuredClone(intent)), s.remaining())
    const proof = await buildProof(proofInput, s)
    if (proof.proofSha256 !== intent.proofSha256) refuse('intent_proof')
    const current = async (): Promise<{ remote: string; native: string }> => {
      const output = text((await s.git(['ls-remote', '--refs', '--', policy.remoteUrl, binding.featureRef])).bytes)
      const match = new RegExp(`^([0-9a-f]{${binding.rejectedHead.length}})\\t([^\\n]+)\\n$`).exec(output)
      if (!match || match[2] !== binding.featureRef) refuse('remote_ref')
      const native = await bounded(() => input.adapter.readOriginalPrHead(Object.freeze({ ...binding })), s.remaining())
      if (!oidPattern.test(native)) refuse('native_head')
      return { remote: match[1], native }
    }
    const authorize = async () => {
      await bounded(() => input.authority.assertCurrent(Object.freeze({ ...binding })), s.remaining())
      if (await bounded(() => input.adapter.isProtectedRef(Object.freeze({ ...binding })), s.remaining()) !== false) refuse('protected_ref')
    }
    await authorize()
    const before = await current()
    if (before.remote === binding.candidateHead && before.native === binding.candidateHead) return { status: 'adopted', head: before.remote }
    if (before.remote !== binding.rejectedHead || before.native !== binding.rejectedHead) return { status: 'parked', head: before.remote }
    await bounded(() => input.adapter.assertPersisted(structuredClone(intent)), s.remaining())
    await authorize()
    // Exactly one refspec. The explicit expected old head is a lease, not an unchecked force.
    // Ancestry was proved against immutable objects before this write.
    try {
      await s.git(['push', '--porcelain', '--no-verify', '--no-follow-tags', '--recurse-submodules=no',
        `--force-with-lease=${binding.featureRef}:${binding.rejectedHead}`, '--', policy.remoteUrl, `${binding.candidateHead}:${binding.featureRef}`])
    } catch {
      // A failed response does not prove the server refused the update.
      const after = await current()
      if (after.remote === binding.candidateHead && after.native === binding.candidateHead) return { status: 'adopted', head: after.remote }
      if (after.remote === binding.rejectedHead && after.native === binding.rejectedHead) return { status: 'retry', head: after.remote }
      return { status: 'parked', head: after.remote }
    }
    const after = await current()
    return { status: after.remote === binding.candidateHead && after.native === binding.candidateHead ? 'published' : 'parked', head: after.remote }
  })
}

/** Read only the registered feature ref through the same isolated Git and custody boundary. */
export async function readCarrierRemoteHead(input: CarrierProofInput): Promise<string> {
  return isolated(input, async s => {
    await bounded(() => input.authority.assertCurrent(Object.freeze({...input.binding})), s.remaining())
    const output = text((await s.git(['ls-remote','--refs','--',input.policy.remoteUrl,input.binding.featureRef])).bytes)
    const lines=output.trimEnd().split('\n')
    if(lines.length!==1)refuse('remote_ref')
    const [head,ref,...extra]=lines[0].split('\t')
    if(extra.length||ref!==input.binding.featureRef||!oidPattern.test(head)||head.length!==input.binding.rejectedHead.length)refuse('remote_ref')
    return head
  })
}
