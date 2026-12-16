import evidenceSeed from '../../config/companion-lifecycle-evidence.seed.json'
// Run one interleaving in its own process. The module mocks stay out of every other test.
// The mocks call the real functions and then run one step at a named boundary; the lifecycle code under test is real.
import { mock } from 'bun:test'
import { readdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'

const root = join(import.meta.dir, '..', '..')
const [scenario, file, pid] = process.argv.slice(2) as [string, string, string | undefined]
const realPackage = await import(join(root, 'src/companion/companion_package.ts'))
const realSecret = await import(join(root, 'src/companion/tunnel_secret_file.ts'))
// Keep the real functions. The mock replaces the bindings of both modules.
const realInstall = realPackage.installCommand, realRead = realSecret.readTunnelSecretFile
let afterFlock: ((mode: string, count: number) => Promise<void>) | undefined, flocks = 0
// A forced result of the lock command: an exit status, or 'no-start' for a command that does not start.
let flockResult: (() => number | 'no-start' | undefined) | undefined
// The arguments of each lock command, before it runs.
let flockSeen: ((args: string[]) => void) | undefined
let afterMarkerRead: ((count: number) => Promise<void>) | undefined, reads = 0
mock.module(join(root, 'src/companion/companion_package.ts'), () => ({ ...realPackage, installCommand: async (command: string, args: string[], fd?: number) => {
  if (command === '/usr/bin/flock') flockSeen?.(args)
  const forced = command === '/usr/bin/flock' ? flockResult?.() : undefined
  if (forced === 'no-start') throw Object.assign(new Error('spawn /usr/bin/flock'), { code: 'ENOENT' })
  if (forced !== undefined) return forced
  const code = await realInstall(command, args, fd)
  if (command === '/usr/bin/flock') await afterFlock?.(args[0]!, ++flocks)
  return code
} }))
// A forced failure of the open of one file, before the real open.
let openFails: ((path: string) => void) | undefined
const realOpen = realSecret.openTunnelSecretFile
mock.module(join(root, 'src/companion/tunnel_secret_file.ts'), () => ({ ...realSecret, openTunnelSecretFile: async (path: string, maxBytes: number) => {
  openFails?.(path)
  return realOpen(path, maxBytes)
}, readTunnelSecretFile: async (path: string, maxBytes?: number) => {
  const text = await realRead(path, maxBytes)
  if (path === file) await afterMarkerRead?.(++reads)
  return text
} }))
const fs = await import('node:fs/promises')
const realFsOpen = fs.open
const realRename = fs.rename, realLink = fs.link, realLstat = fs.lstat, realUnlink = fs.unlink, writeFile = fs.writeFile
let beforeUnlink: ((path: string) => Promise<void>) | undefined
let beforeLstat: ((path: string) => Promise<void>) | undefined
let evidenceSize: number | undefined
let beforeRename: ((from: string, to: string) => Promise<void>) | undefined, beforeLink: ((from: string, to: string) => Promise<void>) | undefined
mock.module('node:fs/promises', () => ({ ...fs,
  open: async (path: any, ...args: any[]) => {
    if (scenario === 'step-lock-open-enxio' && String(path) === `${file}.lock`) throw Object.assign(new Error('synthetic socket'), { code: 'ENXIO' })
    if (scenario.startsWith('step-nonregular-') && String(path) === (scenario.endsWith('marker') ? file : `${file}.lock`)) throw Object.assign(new Error('synthetic device'), { code: 'ENODEV' })
    return (realFsOpen as any)(path, ...args)
  },
  unlink: async (path: string) => { await beforeUnlink?.(String(path)); return realUnlink(path) },
  lstat: async (path: string, options: any) => { await beforeLstat?.(String(path)); const info = await realLstat(path, options); if (scenario === 'step-lock-open-directory' && String(path) === `${file}.lock`) return { ...info, isSymbolicLink: () => false, isFile: () => true }; return evidenceSize !== undefined && String(path).includes('.stale.') ? { ...info, isFile: () => true, size: evidenceSize } : info },
  rename: async (from: string, to: string) => { await beforeRename?.(String(from), String(to)); return realRename(from, to) },
  link: async (from: string, to: string) => { await beforeLink?.(String(from), String(to)); return realLink(from, to) } }))
const lifecycle = await import(join(root, 'src/companion/companion_lifecycle.ts'))

/** Another file takes the place of the path. The first inode keeps its locks. */
const replace = async (path: string) => { await realRename(path, `${path}.moved`); await writeFile(path, '', { mode: 0o600 }) }
/** A reader of a lock file: one process holds a shared lock until the returned function ends it. */
const reader = async (path: string) => {
  const child = Bun.spawn(['/bin/sh', '-c', 'exec 3<"$0"; /usr/bin/flock --shared 3; echo held; exec /usr/bin/sleep 120', path], { stdout: 'pipe', stderr: 'ignore' })
  const output = child.stdout.getReader(); await output.read(); output.releaseLock()
  return async () => { child.kill('SIGKILL'); await child.exited }
}
const outcome = async (work: () => Promise<unknown>) => { try { return { value: await work() } } catch (error) { return { error: error instanceof Error ? error.message : 'unknown' } } }

let result: unknown
if (scenario === 'claim-path-replaced') {
  afterFlock = async (mode, count) => { if (mode === '--exclusive' && count === 1) await replace(lifecycle.lifecycleLockFile(file)) }
  result = await outcome(() => lifecycle.claimLifecycleOwner(file))
} else if (scenario === 'serve-live-path-replaced') {
  const owner = await lifecycle.claimLifecycleOwner(file)
  afterFlock = async mode => { if (mode === '--exclusive') { afterFlock = undefined; await replace(lifecycle.lifecycleLiveFile(file)) } }
  result = { ...await outcome(() => lifecycle.serveLifecycle(file, owner)), serving: owner.serving }
} else if (scenario === 'probe-lock-path-replaced') {
  afterFlock = async (mode, count) => { if (mode === '--shared' && count === 1) await replace(lifecycle.lifecycleLockFile(file)) }
  result = await outcome(() => lifecycle.probeLifecycleOwner(file))
} else if (scenario === 'probe-live-path-replaced') {
  afterFlock = async (mode, count) => { if (mode === '--shared' && count === 2) await replace(lifecycle.lifecycleLiveFile(file)) }
  result = await outcome(() => lifecycle.probeLifecycleOwner(file))
} else if (scenario === 'serving-across-owner-change') {
  // The reader holds the running bytes of the first owner. That owner ends and this process becomes the next owner
  // with both locks and no marker. The reader then continues with the old bytes.
  const events: unknown[] = []
  afterMarkerRead = async count => {
    if (count !== Number(process.argv[5] ?? 2)) return
    process.kill(Number(pid), 'SIGKILL')
    while (await lifecycle.probeLifecycleOwner(file) !== 'gone') await Bun.sleep(5)
    await lifecycle.ownLifecycle('core', file, true, { evidence: () => evidenceSeed, poll_ms: 20, report: (event: unknown) => events.push(event) })
  }
  const serving = await lifecycle.ownerServing(file)
  result = { serving, marker_now: await lifecycle.readLifecycle(file), proof_now: await lifecycle.probeLifecycleOwner(file), events }
} else if (scenario.startsWith('archive-')) {
  // Another writer changes the marker at one boundary of the archive step. The start must keep every byte sequence.
  const events: any[] = [], written: string[] = []
  const write = async (state: string) => { await lifecycle.writeLifecycle(file, state); written.push(await readFile(file, 'utf8')) }
  const once = (work: () => Promise<void>) => { let done = false; return async () => { if (!done) { done = true; await work() } } }
  const afterCapture = once(() => write('drain_requested')), beforeCapture = once(() => write('drain_requested')), beforeRestore = once(() => write('tunnel_drain_unresolved'))
  // A write into the same file, as a restore over the file: the inode stays and its bytes change.
  // Mode grown: the bytes are no marker and are over the marker limit, so the start cannot read them again.
  const grown = scenario === 'archive-marker-grown-in-place'
  const text = grown ? 'x'.repeat(5000) : JSON.stringify({ schema: 'alloyium.companion.lifecycle.v1', state: 'tunnel_drain_unresolved', updated_at: new Date().toISOString() })
  let target = file
  const rewrite = once(async () => {
    const handle = await fs.open(target, 'r+')
    try { await handle.truncate(0); await handle.write(text, 0) } finally { await handle.close() }
    written.push(text)
  })
  if (scenario === 'archive-write-after-capture') beforeLink = async from => { if (from.includes('.stale.pending.')) await afterCapture() }
  else if (scenario === 'archive-marker-rewritten-in-place' || grown) beforeRename = async from => { if (from === file) await rewrite() }
  else if (scenario === 'archive-pending-rewritten-before-link') beforeLink = async (from, to) => { if (from.includes('.stale.pending.') && to !== file) { target = from; await rewrite() } }
  else {
    beforeRename = async from => { if (from === file) await beforeCapture() }
    if (scenario === 'archive-restore-blocked') beforeLink = async (_from, to) => { if (to === file) await beforeRestore() }
  }
  // The grown marker holds the start. End that wait after the second poll.
  let polls = 0
  const ended = await outcome(() => lifecycle.ownLifecycle('core', file, true, { evidence: () => evidenceSeed, poll_ms: 20, report: (event: any) => events.push(event),
    ...(grown ? { sleep: async () => { if (++polls >= 2) throw new Error('test_wait_ended') } } : {}) }))
  const directory = join(file, '..'), names = (await readdir(directory)).filter(name => name.startsWith(lifecycle.lifecycleStalePrefix(file))).sort()
  result = { events: events.map(event => event.reason ?? `${event.event}:${event.state ?? ''}`), written, names,
    kept: await Promise.all(names.map(name => readFile(join(directory, name), 'utf8'))), marker_now: await lifecycle.readLifecycle(file).catch((error: Error) => error.message),
    marker_bytes: await readFile(file).then(bytes => bytes.length, () => null), error: 'error' in ended ? ended.error : null }
} else if (scenario === 'lock-command-fails') {
  // The lock command exits with status 2 in the first check and does not start in the second check. It works from the third check.
  const events: unknown[] = [], held: unknown[] = [], directory = join(file, '..')
  let checks = 0
  flockResult = () => checks === 0 ? 2 : checks === 1 ? 'no-start' : undefined
  const waited = await lifecycle.ownLifecycle('core', file, true, { evidence: () => evidenceSeed, poll_ms: 20, report: (event: unknown) => events.push(event), sleep: async () => {
    checks++
    held.push({ names: (await readdir(directory)).sort(), marker: await readFile(file, 'utf8'), record: await readFile(lifecycle.lifecycleLockFile(file), 'utf8') })
  } })
  result = { waited, events, held }
} else if (scenario === 'reader-wait-bound') {
  // The clock of the wait moves only when this scenario moves it, so the wait bound that each lock command gets is exact.
  let time = 0, endLiveReader: (() => Promise<void>) | undefined
  const bounds: string[] = [], sleeps: number[] = [], reasons: string[] = []
  flockSeen = args => { const at = args.indexOf('--timeout'); if (at >= 0) bounds.push(args[at + 1]!) }
  // Check 1: a reader holds the claim lock. Check 2: the recovery uses 400 ms of the interval, then a reader holds the second lock.
  const endClaimReader = await reader(lifecycle.lifecycleLockFile(file))
  const waited = await lifecycle.ownLifecycle('core', file, true, { evidence: () => evidenceSeed, poll_ms: 1000, now: () => time,
    report: (event: any) => { reasons.push(event.reason ?? event.event); if (event.event === 'companion_lifecycle_reconciled') time += 400 },
    sleep: async (ms: number) => {
      sleeps.push(ms); time += ms
      if (sleeps.length === 1) { endLiveReader = await reader(lifecycle.lifecycleLiveFile(file)); await endClaimReader() } else await endLiveReader!()
    } })
  result = { waited, bounds, sleeps, reasons }
} else if (scenario === 'stop-behind-readers') {
  // The clock is the real clock. Mode claim: readers hold the claim lock. Mode both: a reader holds the claim lock for the
  // first 1000 ms of the wait for it, and readers hold the second lock. The stop comes with the first lock command.
  const mode = process.argv[4], poll = 4000
  const endClaim = await reader(lifecycle.lifecycleLockFile(file)), endLive = mode === 'both' ? await reader(lifecycle.lifecycleLiveFile(file)) : undefined
  const bounds: number[] = [], sleeps: number[] = []
  let stop = false
  flockSeen = args => {
    stop = true
    const at = args.indexOf('--timeout')
    if (at < 0) return
    if (mode === 'both' && bounds.length === 0) setTimeout(() => { void endClaim() }, 1000)
    bounds.push(Number(args[at + 1]))
  }
  const ended = await outcome(() => lifecycle.ownLifecycle('core', file, true, { evidence: () => evidenceSeed, poll_ms: poll, report: () => {}, stopped: () => stop,
    sleep: async (ms: number) => { sleeps.push(ms) } }))
  await endClaim(); await endLive?.()
  result = { ...ended, poll, bounds, sleeps }
} else if (scenario.startsWith('step-')) {
  // One step of a start fails or meets a change of another writer. The start reports it and goes on.
  const events: any[] = [], directory = join(file, '..')
  const fail = (code: string): never => { throw Object.assign(new Error(`private path ${file}`), { code }) }
  let done = false
  const first = async (work: () => unknown) => { if (!done) { done = true; await work() } }
  const foldChange = async (replaced: boolean) => {
    const victim = join(directory, (await readdir(directory)).filter(name => name.includes('.stale.2')).sort()[0]!)
    if (replaced) { await realRename(victim, `${victim}.moved`); await writeFile(victim, 'bytes of another writer', { mode: 0o600 }) }
    else { const handle = await fs.open(victim, 'r+'); try { await handle.truncate(0); await handle.write('bytes of another writer', 0) } finally { await handle.close() } }
  }
  if (scenario === 'step-lock-open-directory' || scenario === 'step-lock-open-enxio' || scenario.startsWith('step-nonregular-')) { /* Filesystem inputs are set by the parent. */ }
  else if (scenario === 'step-marker-removed') beforeRename = async from => { if (from === file) await first(() => fs.unlink(file)) }
  else if (scenario === 'step-rename-fails') beforeRename = async from => { if (from === file) await first(() => fail('EXDEV')) }
  else if (scenario === 'step-marker-open-enxio') openFails = path => { if (path === file) fail('ENXIO') }
  else if (scenario === 'step-marker-open-fails') openFails = path => { if (path === file && !done) { done = true; fail('EMFILE') } }
  else if (scenario === 'step-evidence-stat-fails') beforeLstat = async path => { if (path.includes('.stale.202001')) fail('EIO') }
  else if (scenario.startsWith('step-evidence-size-')) evidenceSize = scenario.endsWith('negative') ? -1 : scenario.endsWith('fractional') ? 0.5 : Number.MAX_SAFE_INTEGER
  else if (scenario === 'step-fold-source-open-fails') openFails = path => { if (path.includes('.stale.2')) fail('EIO') }
  else if (scenario === 'step-fold-bundle-open-fails') openFails = path => { if (path.includes('.stale.bundle.')) fail('EIO') }
  else if (scenario === 'step-fold-crash-before-link') beforeLink = async (_from, to) => { if (to.includes('.stale.bundle.')) process.kill(process.pid, 'SIGKILL') }
  else if (scenario === 'step-fold-crash-before-stage-unlink') beforeUnlink = async path => { if (path.includes('.stale.fold.')) process.kill(process.pid, 'SIGKILL') }
  else if (scenario === 'step-fold-crash-before-first-unlink' || scenario === 'step-fold-crash-before-second-unlink') beforeUnlink = async path => {
    const day = scenario.includes('first') ? '01' : '02'
    if (path.includes(`.stale.202001${day}T`)) process.kill(process.pid, 'SIGKILL')
  }
  else if (scenario === 'step-fold-link-fails') beforeLink = async (_from, to) => { if (to.includes('.stale.bundle.')) fail('EIO') }
  else if (scenario === 'step-fold-claim-replaced') beforeLink = async (_from, to) => { if (to.includes('.stale.bundle.')) await first(() => replace(lifecycle.lifecycleLockFile(file))) }
  else if (scenario.startsWith('step-fold-bundle-')) beforeLstat = async path => {
    if (!path.endsWith('.stale.20200101T000000000Z.1111111111111111')) return
    const names = (await fs.readdir(join(file, '..'))).filter(name => name.includes('.stale.bundle.'))
    if (!names.length) return
    await first(async () => {
      const bundle = join(file, '..', names[0]!)
      if (scenario.endsWith('replaced')) await realRename(bundle, `${bundle}.kept`)
      await writeFile(bundle, 'other bytes', { mode: 0o600 })
    })
  }
  else if (scenario.startsWith('step-fold-source-')) beforeLink = async (_from, to) => { if (to.includes('.stale.bundle.')) await first(() => foldChange(scenario.endsWith('replaced'))) }
  else throw new Error('scenario')
  let polls = 0
  const ended = await outcome(() => lifecycle.ownLifecycle('core', file, true, { poll_ms: 20, report: (event: any) => events.push(event),
    evidence: () => ({ fold_at_files: 3, warn_bytes: 1_000_000, max_bytes: 2_000_000, min_archive_interval_ms: 60_000 }),
    sleep: async () => { if (++polls >= 5) throw new Error('test_wait_ended') } }))
  result = { events: events.map(event => `${event.reason ?? event.event}${event.errno ? `/${event.errno}` : ''}`), text: JSON.stringify(events), error: 'error' in ended ? ended.error : null }
} else throw new Error('scenario')
console.log(JSON.stringify(result))
process.exit(0)
