import { expect, test } from 'bun:test'
import { chmod, link, lstat, mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { enrollConsumer } from '../portable/companion-authority.ts'
import { withCompanionAnchorLock } from '../src/companion/companion_anchor_lock.ts'
import { FileProjectionConsumerStateStore } from '../src/runtime/runtime_config_consumer.ts'

test('Local Companion excludes live readers and retains the signed floor across SIGKILL and re-enrollment', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'companion-lock-'))
  try {
    const writer = Buffer.alloc(32, 1).toString('base64')
    const files = await enrollConsumer(dir, writer, true)
    const store = new FileProjectionConsumerStateStore(files.state_file, files.state_key_file, {
      anchorPath: files.anchor_file, anchorKeyPath: files.anchor_key_file, allowBootstrap: false,
      withAnchorLock: withCompanionAnchorLock, lockTimeoutMs: 150,
    })
    const state = await store.load('dev')
    await store.advance('dev', { ...state, revision_floor: 7 })
    const lock = files.anchor_file + '.lock'
    const initial = await lstat(lock)
    expect(initial.mode & 0o777).toBe(0o600)
    const child = Bun.spawn([process.execPath, '-e', `
      import { withCompanionAnchorLock } from './src/companion/companion_anchor_lock.ts'
      await withCompanionAnchorLock(process.env.ANCHOR, 2000, async () => {
        console.log('locked')
        await Bun.sleep(15000)
      })
    `], { cwd: join(import.meta.dir, '..'), env: { ANCHOR: files.anchor_file }, stdout: 'pipe' })
    try {
      const ready = await child.stdout.getReader().read()
      expect(new TextDecoder().decode(ready.value).trim()).toBe('locked')
      await expect(store.load('dev')).rejects.toThrow('runtime_config_consumer_state_lock_timeout')
    } finally {
      child.kill('SIGKILL')
      await child.exited
    }
    expect(child.signalCode).toBe('SIGKILL')
    await enrollConsumer(dir, writer, false)
    expect((await store.load('dev')).revision_floor).toBe(7)
    await store.advance('dev', { ...state, revision_floor: 8 })
    expect((await store.load('dev')).revision_floor).toBe(8)
    expect((await lstat(lock)).ino).toBe(initial.ino)
  } finally { await rm(dir, { recursive: true, force: true }) }
})

test('Local Companion refuses legacy locks, links and unsafe files without taking ownership', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'companion-lock-'))
  try {
    await mkdir(dir + '/legacy.lock')
    await writeFile(dir + '/wide.lock', '', { mode: 0o644 })
    await chmod(dir + '/wide.lock', 0o644)
    await writeFile(dir + '/target', '', { mode: 0o600 })
    await symlink(dir + '/target', dir + '/symlink.lock')
    await link(dir + '/target', dir + '/hardlink.lock')
    let calls = 0
    for (const file of ['legacy', 'wide', 'symlink', 'hardlink']) {
      const path = join(dir, file)
      const before = await lstat(path + '.lock')
      await expect(withCompanionAnchorLock(path, 100, async () => ++calls)).rejects.toThrow()
      expect((await lstat(path + '.lock')).ino).toBe(before.ino)
    }
    expect(calls).toBe(0)
  } finally { await rm(dir, { recursive: true, force: true }) }
})
