// Root-only setup, with no network. Never read or print existing fleet keys.
// Use distinct Docker volumes so the tunnel cannot mount the authority's private key.
import { constants, fchmodSync, fchownSync, closeSync, openSync, fstatSync, readFileSync, unlinkSync, renameSync, writeFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'

const directories = ['input', 'authority', 'peer', 'signing', 'audit', 'client', 'access',
  'core', 'client-state', 'core-state', 'socket']

function privateInput(name: string): Buffer {
  const fd = openSync('/operator/' + name, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const info = fstatSync(fd)
    if (!info.isFile() || info.nlink !== 1 || info.size < 1 || info.size > 16384 || (info.mode & 0o077))
      throw new Error('invalid input')
    return readFileSync(fd)
  } finally { closeSync(fd) }
}

function replace(directory: string, name: string, value: Buffer) {
  const path = '/' + directory + '/' + randomUUID()
  const fd = openSync(path, 'wx', 0o600)
  try {
    writeFileSync(fd, value)
    fchownSync(fd, 1000, 1000)
  } finally { closeSync(fd) }
  renameSync(path, '/' + directory + '/' + name)
}

try {
  if (process.getuid?.() !== 0) throw new Error('expected init container')
  if (process.argv[2] === '--clear-access') {
    try { unlinkSync('/access/runtime-access') }
    catch (error: any) { if (error.code !== 'ENOENT') throw error }
    process.exit(0)
  }
  let reviews = Buffer.from('{}')
  try { reviews = privateInput('reviews.json') }
  catch (error: any) { if (error.code !== 'ENOENT') throw error }
  const id = privateInput('tunnel-id'), peers = privateInput('peers'), access = privateInput('runtime-access')
  if (!/^[!-~]+\n?$/.test(access.toString('utf8'))) throw new Error('expected one credential')
  for (const dir of directories) {
    const fd = openSync('/' + dir, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW)
    try {
      fchmodSync(fd, 0o700)
      fchownSync(fd, 1000, 1000)
    } finally { closeSync(fd) }
  }
  replace('input', 'tunnel-id', id)
  replace('input', 'peers', peers)
  replace('input', 'reviews.json', reviews)
  replace('access', 'runtime-access', Buffer.from(access.toString('utf8').trimEnd()))
  console.log('Companion volumes ready')
} catch {
  console.error('Companion initialization failed. Check private config files and volume permissions.')
  process.exit(1)
}
