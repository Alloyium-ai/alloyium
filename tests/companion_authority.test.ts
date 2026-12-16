import { expect, test } from 'bun:test'
import { mkdtemp, mkdir, lstat, readFile, rm, writeFile } from 'node:fs/promises'
import { randomBytes, randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { enrollConsumer, localIdentity, planLocalRevision } from '../portable/companion-authority.ts'
import { buildCompanionProfile } from '../portable/companion-profile.ts'
import { snapshotSha256 } from '../src/runtime/runtime_config_plane.ts'

async function installation(run: (authority: string, root: string) => Promise<void>) {
  const root = await mkdtemp(join(tmpdir(), 'companion-authority-'))
  const authority = root + '/authority'
  try {
    for (const dir of ['authority', 'peer', 'peer/key', 'core', 'audit']) {
      await mkdir(join(root, dir), { mode: 0o700 })
    }
    await run(authority, root)
  } finally { await rm(root, { recursive: true, force: true }) }
}

test('Companion generates independent identities and anchors and verifies them on restart', () => installation(async (authority, root) => {
  await expect(localIdentity(authority, root, false)).rejects.toThrow('companion_authority_missing')
  const id = await localIdentity(authority, root, true)
  expect(new Set([id.writer, id.peer, id.core]).size).toBe(3)
  for (const key of ['authority/signing.seed', 'peer/key/signing.seed', 'core/signing.seed', 'audit/digest-key.json',
    'core/mcp-events.key']) {
    expect((await lstat(join(root, key))).mode & 0o777).toBe(0o600)
  }
  const peer = await enrollConsumer(root + '/peer', id.writer, true)
  const core = await enrollConsumer(root + '/core', id.writer, true)
  for (const key of ['state_key_file', 'anchor_key_file'] as const) {
    expect((await readFile(peer[key])).equals(await readFile(core[key]))).toBe(false)
  }
  expect(await localIdentity(authority, root, false)).toEqual(id)
  expect(await enrollConsumer(root + '/peer', id.writer, false)).toEqual(peer)
  await expect(enrollConsumer(root + '/peer', id.core, false)).rejects.toThrow('companion_trust_mismatch')
  await writeFile(root + '/peer/key/signing.seed', randomBytes(32).toString('base64'))
  await expect(localIdentity(authority, root, true)).rejects.toThrow('companion_identity_mismatch')
}))

test('Partial installations never implicitly rotate signing keys', () => installation(async (authority, root) => {
  const path = root + '/peer/key/signing.seed'
  await writeFile(path, 'placeholder', { mode: 0o600 })
  await expect(localIdentity(authority, root, true)).rejects.toThrow('companion_partial_install')
  expect(await readFile(path, 'utf8')).toBe('placeholder')
}))

test('Restart keeps the signed revision stable, including between local commit and activation', async () => {
  const requestId = randomUUID(), peerPublicKeyB64 = randomBytes(32).toString('base64')
  const render = (peers: string[]) => async (revision: number, recordedAt: string) => buildCompanionProfile({
    peers, revision, recordedAt, requestId, peerPublicKeyB64,
    source: 'a'.repeat(40), tunnelId: 'tunnel_' + 'b'.repeat(32), digest: 'c'.repeat(64),
  })
  const first = render(['a2a-portal']), changed = render(['second-peer'])
  const { next, publish } = await planLocalRevision(null, undefined, first)
  expect(publish).toBe(true)
  const saved = next.snapshot
  const pointer = { revision: 1, snapshot_sha256: snapshotSha256(saved) }
  expect((await planLocalRevision(saved, undefined, first)).next.snapshot).toEqual(saved)
  expect((await planLocalRevision(saved, pointer, first)).publish).toBe(false)
  const update = await planLocalRevision(saved, pointer, changed)
  expect(update.publish).toBe(true)
  expect(update.next.snapshot.revision).toBe(2)
  expect(update.next.snapshot.parent_revision).toBe(1)
  expect(update.next.enrollment).toEqual(next.enrollment)
  expect((await planLocalRevision(update.next.snapshot, pointer, changed)).next.snapshot).toEqual(update.next.snapshot)
  await expect(planLocalRevision(null, pointer, first)).rejects.toThrow('companion_source_missing')
  await expect(planLocalRevision(update.next.snapshot, pointer, first)).rejects.toThrow('companion_source_changed_during_publication')
  await expect(planLocalRevision(saved, { ...pointer, revision: 4 }, first)).rejects.toThrow('companion_source_conflict')
  await expect(planLocalRevision(saved, { ...pointer, snapshot_sha256: 'f'.repeat(64) }, first)).rejects.toThrow('companion_source_conflict')
})
