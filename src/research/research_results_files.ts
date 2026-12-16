import { closeSync, constants, fstatSync, openSync, readFileSync, readdirSync } from 'node:fs'
import { isAbsolute } from 'node:path'
import { Database, constants as sqlite } from 'bun:sqlite'
import { bytesHash } from './quant_research_contract.ts'

// A configured path is absolute, has no parent segment and no URI metacharacter.
const SAFE_PATH = /^\/[A-Za-z0-9._\/-]{1,1024}$/

export function assertSafePath(path: string): string {
  if (!isAbsolute(path) || !SAFE_PATH.test(path) || path.split('/').includes('..')) throw new Error('research_results_path_unsafe')
  return path
}

/** Read one regular file without following a link and within a byte budget. */
export function readBounded(path: string, maxBytes: number): Buffer {
  const fd = openSync(assertSafePath(path), constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const stat = fstatSync(fd)
    if (!stat.isFile() || stat.size > maxBytes) throw new Error('research_results_file_rejected')
    const bytes = readFileSync(fd)
    if (bytes.length > maxBytes) throw new Error('research_results_file_rejected')
    return bytes
  } finally { closeSync(fd) }
}

// A JSON string literal, or one of the non-finite tokens that Python's json module writes by default.
const STRING_OR_NON_FINITE = /"(?:[^"\\]|\\.)*"|-?Infinity|NaN/g

/** Parse Python-written JSON. NaN and Infinity outside strings become null; the index stores finite numbers only. */
export function parsePythonJson(text: string): unknown {
  if (!text.includes('NaN') && !text.includes('Infinity')) return JSON.parse(text)
  return JSON.parse(text.replace(STRING_OR_NON_FINITE, token => token.startsWith('"') ? token : 'null'))
}

export function readJson(path: string, maxBytes: number): { value: unknown; sha256: string } {
  const bytes = readBounded(path, maxBytes)
  return { value: parsePythonJson(bytes.toString('utf8')), sha256: bytesHash(bytes) }
}

/** List direct entries that match a fixed name pattern, sorted, newest name last. */
export function listNames(dir: string, pattern: RegExp, cap: number): string[] {
  const names = readdirSync(assertSafePath(dir)).filter(name => pattern.test(name)).sort()
  return names.slice(Math.max(0, names.length - cap))
}

/**
 * Open a SQLite file read-only. The engine refuses every write on this connection.
 * `immutable=1` is correct only for files that are never changed in place: the nightly
 * ledger backups and the index, which is replaced by rename.
 */
export function openReadOnly(path: string): Database {
  const uri = 'file:' + assertSafePath(path) + '?mode=ro&immutable=1'
  const db = new Database(uri, sqlite.SQLITE_OPEN_READONLY | sqlite.SQLITE_OPEN_URI | sqlite.SQLITE_OPEN_NOFOLLOW)
  db.exec('PRAGMA query_only = ON')
  return db
}
