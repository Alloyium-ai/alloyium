import { constants } from 'node:fs'
import { open, type FileHandle } from 'node:fs/promises'

export type OpenedSecretFile = { handle: FileHandle; device: bigint; inode: bigint; bytes: Buffer }

async function openChecked(path: string) {
  // O_NONBLOCK: a FIFO at this path must fail the type check below. It must not hold the caller in open().
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
  try {
    const stat = await handle.stat({ bigint: true })
    // 0600 and the current UID are Unix access-control invariants, not tunables.
    if (!stat.isFile() || (stat.mode & 0o077n) !== 0n || Number(stat.uid) !== process.getuid?.()) throw new Error('tunnel_secret_permissions')
    return { handle, stat }
  } catch (error) { await handle.close().catch(() => {}); throw error }
}

/** Read the bytes that an open descriptor holds now, from the start of the file, and at most `maxBytes` of them. */
export async function readTunnelSecretHandle(handle: FileHandle, maxBytes: number): Promise<Buffer> {
  // A size check before the read does not bound a file that grows. Read at most one byte past the limit and refuse that byte.
  const buffer = Buffer.alloc(maxBytes + 1)
  let length = 0
  while (length < buffer.length) {
    const { bytesRead } = await handle.read(buffer, length, buffer.length - length, length)
    if (bytesRead === 0) break
    length += bytesRead
  }
  if (length > maxBytes) throw new Error('tunnel_secret_size')
  return buffer.subarray(0, length)
}

/**
 * Open a regular private file of this service as one identity and read at most `maxBytes` of it.
 * The bytes, the device and the inode belong to the returned descriptor. The caller closes the handle.
 */
export async function openTunnelSecretFile(path: string, maxBytes: number): Promise<OpenedSecretFile> {
  const { handle, stat } = await openChecked(path)
  try { return { handle, device: stat.dev, inode: stat.ino, bytes: await readTunnelSecretHandle(handle, maxBytes) } }
  catch (error) { await handle.close().catch(() => {}); throw error }
}

/** Read a Vault-materialized regular secret owned by this service, without following symlinks. */
export async function readTunnelSecretFile(path: string, maxBytes?: number): Promise<string> {
  if (maxBytes !== undefined) {
    const opened = await openTunnelSecretFile(path, maxBytes)
    try { return opened.bytes.toString('utf8').trim() } finally { await opened.handle.close() }
  }
  const { handle } = await openChecked(path)
  try { return (await handle.readFile('utf8')).trim() } finally { await handle.close() }
}
