import { writeSync } from 'node:fs'

// These are operating-system error names. Never report a path or an upstream message.
const IO_CODES = new Set(['ENOSPC', 'EDQUOT', 'EIO', 'EROFS', 'EACCES', 'EPERM', 'EMFILE', 'ENFILE', 'ENOMEM', 'ENOENT'])

/** Reduce an error to a fixed service code. Any other message can hold a path or an upstream payload. */
export function serviceFailureCode(error: unknown, fallback: string): string {
  return error instanceof Error && /^(?:companion|tunnel)_[a-z_]+$/.test(error.message) ? error.message : fallback
}

/** Name the operating-system cause when it is one of the fixed names above. */
export function serviceFailureErrno(error: unknown): string | undefined {
  return error && typeof error === 'object' && 'code' in error && IO_CODES.has(String(error.code)) ? String(error.code) : undefined
}

/** Exit even when a failed supervisor retains child processes, sockets, or timers. */
export function exitServiceFailure(error: unknown, fallback: string): never {
  const code = serviceFailureCode(error, fallback)
  const errno = serviceFailureErrno(error)
  try { writeSync(2, `${JSON.stringify({ ok: false, error: code, ...(errno ? { errno } : {}) })}\n`) }
  finally { process.exit(1) }
}
