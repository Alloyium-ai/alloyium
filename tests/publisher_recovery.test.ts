import { describe, expect, test } from 'bun:test'
import { mkdir, mkdtemp, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { recoverEndedIncarnationLocks } from '../src/runtime/runtime_config_consumer.ts'
import type { ProcessIncarnation } from '../src/runtime/process_incarnation.ts'
import { recoverResearchReaderLocks, startManagedResearchReader } from '../src/research/quant_research_service.ts'

const CONTAINER = 'ab'.repeat(32)
const OTHER_CONTAINER = 'cd'.repeat(32)
const BOOT = '11111111-2222-4333-8444-555555555555'
const OTHER_BOOT = '66666666-7777-4888-9999-000000000000'
const self: ProcessIncarnation = { pid: 1, host: CONTAINER.slice(0, 12), namespace: 'pid:[4026500002]', boot_id: BOOT, container_id: CONTAINER }
const previous: ProcessIncarnation = { ...self, namespace: 'pid:[4026500001]' }
const UUID = '0b0c0d0e-1f20-4a21-8b22-c3d4e5f60718'

async function withDir<T>(run: (dir: string) => Promise<T>): Promise<T> {
  const dir = await mkdtemp(join(tmpdir(), 'ended-incarnation-'))
  try { return await run(dir) } finally { await rm(dir, { recursive: true, force: true }) }
}

async function leaveLock(base: string, owner: unknown, name = UUID): Promise<void> {
  await mkdir(`${base}.lock`, { recursive: true, mode: 0o700 })
  await writeFile(join(`${base}.lock`, name), JSON.stringify(owner), { mode: 0o600 })
}

async function exists(path: string): Promise<boolean> {
  return stat(path).then(() => true, () => false)
}

describe('publisher boot recovery', () => {
  async function leaveCandidate(base: string, owner: unknown, token: string): Promise<string> {
    const candidate = `${base}.lock.${token}.tmp`
    await mkdir(candidate, { mode: 0o700 })
    if (owner !== undefined) await writeFile(join(candidate, token), JSON.stringify(owner), { mode: 0o600 })
    return candidate
  }

  test('removes the lock candidates of an ended incarnation and keeps every other candidate', async () => {
    await withDir(async (dir) => {
      const base = join(dir, 'state.json.last-good')
      const ended = await leaveCandidate(base, previous, UUID)
      const live = await leaveCandidate(base, self, '1f0efd87-8214-4474-a513-618b40213d42')
      const foreign = await leaveCandidate(base, { ...previous, container_id: OTHER_CONTAINER, host: OTHER_CONTAINER.slice(0, 12) }, '2a0efd87-8214-4474-a513-618b40213d42')
      const unknown = await leaveCandidate(base, undefined, '3b0efd87-8214-4474-a513-618b40213d42')
      const recovered = await recoverEndedIncarnationLocks([base], Promise.resolve(self))
      expect(recovered).toEqual([{ lock: `${base}.lock`, candidates: 1, reason: 'ended-incarnation-candidates' }])
      expect(await exists(ended)).toBeFalse()
      for (const kept of [live, foreign, unknown]) expect(await exists(kept)).toBeTrue()
    })
  })

  test('publisher boot clears a lock that an earlier namespace of this container left', async () => {
    await withDir(async (dir) => {
      // The lock paths come from the bootstrap file. The process environment names no state file.
      const state = join(dir, 'state.json'), bootstrap = join(dir, 'bootstrap.json')
      await writeFile(bootstrap, JSON.stringify({ redis_url: 'redis://127.0.0.1:1', deployment_id: 'dev', requester_id: 'research-publisher',
        trust_file: join(dir, 'trust.json'), state_file: state, state_key_file: join(dir, 'state.key'),
        anchor_file: join(dir, 'anchor.json'), anchor_key_file: join(dir, 'anchor.key') }), { mode: 0o600 })
      // The previous owner: a record without container id, in the Docker default hostname.
      await leaveLock(`${state}.last-good`, { pid: 7, host: self.host, namespace: previous.namespace })
      const lines: string[] = []
      const boot = startManagedResearchReader(bootstrap, (path) => recoverResearchReaderLocks(path,
        (paths) => recoverEndedIncarnationLocks(paths, Promise.resolve(self)), line => lines.push(line)))
      // No trust file and no Redis exist, so the boot fails after the recovery step.
      await expect(boot).rejects.toThrow()
      expect(await exists(`${state}.last-good.lock`)).toBeFalse()
      expect(lines.map(line => JSON.parse(line))).toEqual([{ event: 'runtime_config_lock_recovered', lock: `${state}.last-good.lock`, owner_namespace: previous.namespace, reason: 'ended-incarnation' }])
    })
  })
})
