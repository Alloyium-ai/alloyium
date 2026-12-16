import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, mkdir, chmod, stat, writeFile, readFile, readdir, rm, symlink } from 'node:fs/promises'
import { join } from 'node:path'
import { privateDirectory, writePrivateFile, writePrivateScreenshot } from './private-output.mjs'

async function fixture(run) {
  assert(process.env.AGENTGATE_TEST_SCRATCH, 'An owned test scratch path is required')
  const root = await mkdtemp(join(process.env.AGENTGATE_TEST_SCRATCH, 'private-output-'))
  try { await run(root) } finally { await rm(root, { recursive: true, force: true }) }
}

test('sets private modes on existing directories and atomically replaces permissive output files', () => fixture(async root => {
  const output = join(root, 'output'), path = join(output, 'capture.json')
  await mkdir(output, { mode: 0o777 })
  await chmod(output, 0o777)
  await writeFile(path, 'old public data', { mode: 0o666 })
  await chmod(path, 0o666)
  const oldInode = (await stat(path)).ino
  await writePrivateFile(path, 'new private data')
  assert.equal((await stat(output)).mode & 0o777, 0o700)
  assert.equal((await stat(path)).mode & 0o777, 0o600)
  assert.notEqual((await stat(path)).ino, oldInode)
  assert.equal(await readFile(path, 'utf8'), 'new private data')
  assert.deepEqual(await readdir(output), ['capture.json'])
}))

test('writes screenshots through the same atomic private path without a browser pathname', () => fixture(async root => {
  const path = join(root, 'screen.png')
  await writeFile(path, 'old', { mode: 0o644 })
  await chmod(path, 0o644)
  const page = { screenshot: async options => {
    assert.deepEqual(options, { fullPage: true })
    return Buffer.from('synthetic screenshot')
  } }
  await writePrivateScreenshot(page, path)
  assert.equal((await stat(path)).mode & 0o777, 0o600)
  assert.equal(await readFile(path, 'utf8'), 'synthetic screenshot')
}))

test('rejects symlink files and directories without changing their targets', () => fixture(async root => {
  const target = join(root, 'target'), link = join(root, 'link')
  await writeFile(target, 'keep')
  await symlink(target, link)
  await assert.rejects(writePrivateFile(link, 'replace'), /regular private output/)
  assert.equal(await readFile(target, 'utf8'), 'keep')
  const directory = join(root, 'directory'), directoryLink = join(root, 'directory-link')
  await mkdir(directory, { mode: 0o755 })
  await symlink(directory, directoryLink)
  await assert.rejects(privateDirectory(directoryLink), /private output directory/)
  assert.equal((await stat(directory)).mode & 0o777, 0o755)
}))
