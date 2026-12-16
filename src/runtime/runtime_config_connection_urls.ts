import { closeSync, constants, fstatSync, openSync, readSync } from 'node:fs'
import { normalizeDeploymentFlag } from '../../deployment_contract.ts'

export const MAX_RUNTIME_CONFIG_URL_BYTES = 16 * 1024

type ConnectionKind = 'database' | 'redis'
type UrlErrorSuffix = 'file_unreadable' | 'file_type' | 'file_mode' | 'file_owner' | 'file_size' | 'file_invalid' | 'conflict' | 'raw_forbidden' | 'file_required' | 'required'
export type RuntimeConfigUrlErrorCode = `${ConnectionKind}_url_${UrlErrorSuffix}` | 'runtime_config_managed_flag_invalid'

/** Carries only a closed error code, never a URL, file content or underlying cause. */
export class RuntimeConfigUrlError extends Error {
  constructor(readonly code: RuntimeConfigUrlErrorCode) {
    super(code)
    this.name = 'RuntimeConfigUrlError'
  }
}

/** Read a private URL file through one non-blocking, no-follow descriptor. */
export function readRuntimeConfigUrlFile(path: string, kind: ConnectionKind, expectedOwner = process.getuid!()): string {
  let descriptor: number | undefined
  try {
    descriptor = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
    const stat = fstatSync(descriptor)
    if (!stat.isFile()) throw new RuntimeConfigUrlError(`${kind}_url_file_type`)
    if ((stat.mode & 0o077) !== 0) throw new RuntimeConfigUrlError(`${kind}_url_file_mode`)
    if (stat.uid !== expectedOwner) throw new RuntimeConfigUrlError(`${kind}_url_file_owner`)
    if (stat.size < 1 || stat.size > MAX_RUNTIME_CONFIG_URL_BYTES) throw new RuntimeConfigUrlError(`${kind}_url_file_size`)
    // One extra byte detects growth after fstat without allocating or reading unbounded data.
    const bytes = Buffer.alloc(MAX_RUNTIME_CONFIG_URL_BYTES + 1)
    let length = 0
    while (length < bytes.length) {
      const count = readSync(descriptor, bytes, length, bytes.length - length, null)
      if (count === 0) break
      length += count
    }
    if (length < 1 || length > MAX_RUNTIME_CONFIG_URL_BYTES) throw new RuntimeConfigUrlError(`${kind}_url_file_size`)
    let value: string
    try {
      value = new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(0, length)).replace(/\r?\n$/, '')
    } catch {
      throw new RuntimeConfigUrlError(`${kind}_url_file_invalid`)
    }
    if (!value || /\s|[\x00-\x1f\x7f]/u.test(value)) throw new RuntimeConfigUrlError(`${kind}_url_file_invalid`)
    try {
      const url = new URL(value)
      const schemes = kind === 'database' ? ['postgres:', 'postgresql:'] : ['redis:', 'rediss:']
      if (!schemes.includes(url.protocol) || !url.hostname || !value.startsWith(`${url.protocol}//`)) {
        throw new RuntimeConfigUrlError(`${kind}_url_file_invalid`)
      }
    } catch {
      throw new RuntimeConfigUrlError(`${kind}_url_file_invalid`)
    }
    return value
  } catch (error) {
    if (error instanceof RuntimeConfigUrlError) throw error
    throw new RuntimeConfigUrlError(`${kind}_url_file_unreadable`)
  } finally {
    if (descriptor !== undefined) closeSync(descriptor)
  }
}

/** Resolve path inputs, refusing conflicts even for an optional connection. */
export function runtimeConfigConnectionUrls(options: {
  flags?: ReadonlyMap<string, string | true>
  env?: NodeJS.ProcessEnv
  requireRedis: boolean
}): { databaseUrl: string; redisUrl?: string } {
  const env = options.env ?? process.env
  const flags = options.flags ?? new Map<string, string | true>()
  const managed = normalizeDeploymentFlag(env.ALLOYIUM_CONTRACT_REQUIRED)
  if (managed === undefined) throw new RuntimeConfigUrlError('runtime_config_managed_flag_invalid')
  // Check both kinds before opening anything. Even migrate must refuse a Redis conflict.
  for (const kind of ['database', 'redis'] as const) {
    const prefix = kind.toUpperCase()
    const fileSet = flags.has(`${kind}-url-file`) || env[`${prefix}_URL_FILE`] !== undefined
    const rawSet = flags.has(`${kind}-url`) || env[`${prefix}_URL`] !== undefined
    if (fileSet && rawSet) throw new RuntimeConfigUrlError(`${kind}_url_conflict`)
    if (managed && rawSet) throw new RuntimeConfigUrlError(`${kind}_url_raw_forbidden`)
  }
  function select(kind: ConnectionKind, required: boolean): string | undefined {
    const prefix = kind.toUpperCase()
    const flag = flags.get(`${kind}-url-file`)
    const file = flag ?? env[`${prefix}_URL_FILE`]
    if (file !== undefined) {
      if (typeof file !== 'string' || !file) throw new RuntimeConfigUrlError(`${kind}_url_file_invalid`)
      return readRuntimeConfigUrlFile(file, kind)
    }
    if (managed && required) throw new RuntimeConfigUrlError(`${kind}_url_file_required`)
    const raw = flags.get(`${kind}-url`) ?? env[`${prefix}_URL`]
    if (typeof raw === 'string' && raw) return raw
    if (required) throw new RuntimeConfigUrlError(`${kind}_url_required`)
    return undefined
  }
  const databaseUrl = select('database', true)!
  const redisUrl = options.requireRedis ? select('redis', true) : undefined
  return { databaseUrl, redisUrl }
}

/** Split an inline argument once, preserving every equals sign in its value. */
export function splitRuntimeConfigInlineFlag(token: string): [string, string | undefined] {
  const separator = token.indexOf('=')
  return separator === -1 ? [token, undefined] : [token.slice(0, separator), token.slice(separator + 1)]
}

/** Projector arguments contain connection inputs only; diagnostics never echo tokens. */
export function runtimeConfigConnectionFlags(argv: string[]): Map<string, string | true> {
  const flags = new Map<string, string | true>()
  const allowed = new Set(['--database-url-file', '--redis-url-file', '--database-url', '--redis-url'])
  for (let index = 0; index < argv.length; index++) {
    const [flag, inline] = splitRuntimeConfigInlineFlag(argv[index])
    if (!allowed.has(flag)) throw new Error('runtime_config_projector_argument_invalid')
    const next = argv[index + 1]
    if (inline !== undefined) flags.set(flag.slice(2), inline)
    else if (next !== undefined && !next.startsWith('--')) { flags.set(flag.slice(2), next); index++ }
    else flags.set(flag.slice(2), true)
  }
  return flags
}
