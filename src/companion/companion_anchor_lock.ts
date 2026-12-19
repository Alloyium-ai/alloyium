import { constants } from 'node:fs'
import { lstat, open } from 'node:fs/promises'
import { installCommand } from './companion_package.ts'

// The authority, core and client share local volumes but cannot prove one
// another's PID lifetimes. Use the SAME path as the directory protocol so
// mixed versions fail closed. Never unlink the inode, even after unlocking.
export async function withCompanionAnchorLock<T>(anchor: string, timeoutMs: number, operation: () => Promise<T>): Promise<T> {
  const path = `${anchor}.lock`
  const handle = await open(path, constants.O_RDWR | constants.O_CREAT | constants.O_NOFOLLOW | constants.O_NONBLOCK, 0o600)
  try {
    const info = await handle.stat({ bigint: true })
    if (!info.isFile() || Number(info.uid) !== process.getuid?.() || info.nlink !== 1n || (info.mode & 0o7777n) !== 0o600n) {
      throw new Error('companion_anchor_lock_unsafe')
    }
    // FD 3 shares our open file description. Linux releases the lock on
    // the last close, even if Docker kills a health probe mid-read.
    const result = await installCommand('/usr/bin/flock', ['--exclusive', '--timeout', String(timeoutMs / 1000), '3'], handle.fd)
    if (result === 1) throw new Error('runtime_config_consumer_state_lock_timeout')
    if (result !== 0) throw new Error('companion_anchor_lock_failed')
    const current = await lstat(path, { bigint: true })
    if (current.dev !== info.dev || current.ino !== info.ino || current.nlink !== 1n
        || current.mode !== info.mode || current.uid !== info.uid) throw new Error('companion_anchor_lock_unsafe')
    return await operation()
  } finally { await handle.close() }
}
