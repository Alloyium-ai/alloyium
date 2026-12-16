import { randomUUID } from 'node:crypto'
import { mkdir, lstat, chmod, open, rename, unlink } from 'node:fs/promises'
import { dirname, basename, join } from 'node:path'

function owned(stat) {
  if (stat.uid !== process.getuid()) throw new Error('Private output ownership is required')
}

export async function privateDirectory(path) {
  await mkdir(path, { recursive: true, mode: 0o700 })
  const stat = await lstat(path)
  owned(stat)
  if (!stat.isDirectory()) throw new Error('A private output directory is required')
  await chmod(path, 0o700)
}

export async function writePrivateFile(path, data) {
  const directory = dirname(path)
  await privateDirectory(directory)
  try {
    const stat = await lstat(path)
    owned(stat)
    if (!stat.isFile()) throw new Error('A regular private output file is required')
    await chmod(path, 0o600)
  } catch (error) { if (error.code !== 'ENOENT') throw error }
  const temporary = join(directory, '.' + basename(path) + '.' + randomUUID())
  let handle
  try {
    handle = await open(temporary, 'wx', 0o600)
    await handle.chmod(0o600)
    await handle.writeFile(data)
    await handle.sync()
    await handle.close()
    handle = undefined
    await rename(temporary, path)
  } finally {
    await handle?.close()
    await unlink(temporary).catch(error => { if (error.code !== 'ENOENT') throw error })
  }
}

export async function writePrivateScreenshot(page, path) {
  await writePrivateFile(path, await page.screenshot({ fullPage: true }))
}
