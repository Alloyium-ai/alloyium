import { constants, closeSync, fstatSync, lstatSync, openSync, readdirSync, readlinkSync, readSync, type Stats } from 'node:fs'
import { isAbsolute, resolve } from 'node:path'
import { RuntimeConfigImportError } from './runtime_config_import_error.ts'

/** All legacy input files are regular, non-symlink UTF-8 files of at most 8 MiB. */
export const MAX_IMPORT_FILE_BYTES = 8 * 1024 * 1024

/** Check each component without normalizing away a symlink before a `..`. */
function checkedImportPath(path: string): { expected: string; entry: Stats } {
  const absolute = isAbsolute(path) ? path : `${process.cwd()}/${path}`
  let current = '/'
  let entry = lstatSync(current)
  const components = absolute.split('/').filter(Boolean)
  for (const [index, component] of components.entries()) {
    current += (current.endsWith('/') ? '' : '/') + component
    entry = lstatSync(current)
    if (entry.isSymbolicLink() || index < components.length - 1 && !entry.isDirectory()) {
      throw new RuntimeConfigImportError('unsafe_input_file')
    }
  }
  return { expected: resolve(absolute), entry }
}

/** Open only the checked entry and confirm where the kernel resolved every ancestor. */
function withImportDescriptor<T>(path: string, directory: boolean, consume: (descriptor: number) => T): T {
  let descriptor: number | undefined
  try {
    const { expected, entry: before } = checkedImportPath(path)
    if (directory ? !before.isDirectory() : !before.isFile()) throw new RuntimeConfigImportError('unsafe_input_file')
    if (!directory && before.size > MAX_IMPORT_FILE_BYTES) throw new RuntimeConfigImportError('input_file_too_large')
    descriptor = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    const opened = fstatSync(descriptor)
    if ((directory ? !opened.isDirectory() : !opened.isFile()) || opened.dev !== before.dev || opened.ino !== before.ino) {
      throw new RuntimeConfigImportError('unsafe_input_file')
    }
    // Bun has no openat. The descriptor path rejects an ancestor swap even if it
    // leads to the same inode through a renamed directory and a new symlink.
    if (readlinkSync(`/proc/self/fd/${descriptor}`) !== expected) throw new RuntimeConfigImportError('unsafe_input_file')
    const after = checkedImportPath(path).entry
    if (after.dev !== opened.dev || after.ino !== opened.ino) throw new RuntimeConfigImportError('unsafe_input_file')
    if (!directory && opened.size > MAX_IMPORT_FILE_BYTES) throw new RuntimeConfigImportError('input_file_too_large')
    return consume(descriptor)
  } catch (error) {
    if (error instanceof RuntimeConfigImportError) throw error
    // OS errors can quote paths. Neither paths nor OS messages are safe report details.
    throw new RuntimeConfigImportError('unreadable_file')
  } finally {
    if (descriptor !== undefined) closeSync(descriptor)
  }
}

/** Read names from the checked directory itself, even if its path later changes. */
export function readImportDirectoryNames(path: string): string[] {
  return withImportDescriptor(path, true, descriptor => readdirSync(`/proc/self/fd/${descriptor}`))
}

/** Read through a checked descriptor, bounding allocation even if the file grows. */
export function readBoundedImportFile(path: string): string {
  return withImportDescriptor(path, false, descriptor => {
    const chunks: Buffer[] = []
    let bytes = 0
    for (;;) {
      const chunk = Buffer.alloc(Math.min(64 * 1024, MAX_IMPORT_FILE_BYTES + 1 - bytes))
      const count = readSync(descriptor, chunk, 0, chunk.length, null)
      if (!count) break
      bytes += count
      if (bytes > MAX_IMPORT_FILE_BYTES) throw new RuntimeConfigImportError('input_file_too_large')
      chunks.push(chunk.subarray(0, count))
    }
    try {
      return new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks, bytes))
    } catch {
      throw new RuntimeConfigImportError('input_file_bad_utf8')
    }
  })
}

/** Parse JSON without exposing the parser's excerpt of untrusted source material. */
export function readImportJson(path: string): unknown {
  const text = readBoundedImportFile(path)
  try { return JSON.parse(text) } catch {
    throw new RuntimeConfigImportError('bad_json', [`bytes:${Buffer.byteLength(text)}`])
  }
}
