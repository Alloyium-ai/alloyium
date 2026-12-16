import { readdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import type { LifecycleState } from '../../src/companion/companion_lifecycle.ts'

const root = join(import.meta.dir, '..', '..')

// A separate process owns the marker through the production functions. SIGKILL is the unclean stop.
const OWNER = `import evidenceSeed from './config/companion-lifecycle-evidence.seed.json'
import { ownLifecycle, writeLifecycle } from './src/companion/companion_lifecycle.ts'
  const [file, state, child] = process.argv.slice(1)
  // The owner must start at once, or the test setup has a defect. Mode waiting keeps an owner that cannot start.
  // Mode unbound: the end of the prior owner did not end its work, so this owner gets no proof and waits.
  await ownLifecycle('core', file, child !== 'unbound', { poll_ms: 50, evidence: () => evidenceSeed, report: event => {
    if (event.event !== 'companion_lifecycle_degraded') return
    if (child === 'waiting' || child === 'unbound') { console.log('ready 0'); return }
    console.error(JSON.stringify(event)); process.exit(2)
  } })
  if (state) await writeLifecycle(file, state)
  const pid = child === 'child' ? Bun.spawn(['/usr/bin/sleep', '30'], { stdin: 'ignore', stdout: 'ignore', stderr: 'ignore' }).pid : 0
  console.log('ready ' + pid)
  setInterval(() => {}, 1000)`

/** Start a real owner process. `crash` ends it with SIGKILL and waits for its end. */
export async function startOwner(file: string, state: LifecycleState | '' = '', child: '' | 'child' | 'waiting' | 'unbound' = ''): Promise<{ crash(): Promise<void>; child: number; pid: number }> {
  const owner = Bun.spawn([process.execPath, '-e', OWNER, file, state, child], { cwd: root, stdout: 'pipe', stderr: 'pipe' })
  const reader = owner.stdout.getReader()
  let line = ''
  while (!line.includes('\n')) {
    const next = await reader.read()
    if (next.done) throw new Error(`owner_fixture_failed: ${await new Response(owner.stderr).text()}`)
    line += new TextDecoder().decode(next.value)
  }
  reader.releaseLock()
  return { child: Number(line.trim().split(' ')[1]), pid: owner.pid, async crash() {
    // The owner is the init process of its container: its end ends each process of that container. A waiting owner
    // runs one lock command at a time. Without this step that command lives on for the rest of its wait bound and
    // can take the lock for a moment after the owner ended. Stop the owner first, so it starts no other command.
    owner.kill('SIGSTOP')
    while (!['T', 'Z', ''].includes(await processState(owner.pid))) await Bun.sleep(1)
    const commands = await lockCommands(owner.pid)
    for (const pid of commands) try { process.kill(pid, 'SIGKILL') } catch {}
    owner.kill('SIGKILL'); await owner.exited
    // A process that ended, or that waits for its parent to read its status, holds no file.
    for (const pid of commands) while (!['Z', ''].includes(await processState(pid))) await Bun.sleep(1)
  } }
}

/** The state letter of a process from /proc, or '' when the process is gone. */
async function processState(pid: number): Promise<string> {
  const stat = await readFile(`/proc/${pid}/stat`, 'utf8').catch(() => '')
  return stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3)
}

/** The lock commands that a stopped process runs: its children with the command name flock. */
async function lockCommands(pid: number): Promise<number[]> {
  const found: number[] = []
  for (const task of await readdir(`/proc/${pid}/task`).catch(() => [])) {
    const children = (await readFile(`/proc/${pid}/task/${task}/children`, 'utf8').catch(() => '')).split(' ').filter(Boolean).map(Number)
    for (const child of children) if ((await readFile(`/proc/${child}/comm`, 'utf8').catch(() => '')).trim() === 'flock') found.push(child)
  }
  return found
}
