import { installManifestSchema, packageRegistry } from './companion_package.ts'

const WRITER = Symbol('companion.package-writer')
const owner = installManifestSchema.shape.owner.value
export type PackageWriterAuth = Readonly<{ owner: typeof owner; authorization: string; [WRITER]: true }>

/** The organization publisher uses its approved CI writer login, separate from package ownership. */
export function packageWriterAuthFromEnv(env: Record<string, string | undefined>): PackageWriterAuth {
  const username = env.REGISTRY_USERNAME, password = env.REGISTRY_PASSWORD
  if (!username || !password) throw new Error('companion_registry_writer_required')
  if (username !== packageRegistry.writer_username) throw new Error('companion_registry_writer_owner')
  if (password.trim() !== password || /[\0\r\n]/.test(password)) throw new Error('companion_registry_writer_invalid')
  return Object.freeze({ owner, authorization: `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`, [WRITER]: true as const })
}

/** Refuse a raw metadata token before any package probe or mutation. Never log credential values. */
export function packageWriterHeaders(writer: PackageWriterAuth): Record<string, string> {
  if (!writer || writer[WRITER] !== true || writer.owner !== owner) throw new Error('companion_registry_writer_required')
  return { Authorization: writer.authorization }
}
