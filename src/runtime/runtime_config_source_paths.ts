import { absolutePath } from '../companion/companion_package.ts'

type ObserverPaths = { database_url_file: string; database_ca_file: string; redis_url_file: string;
  trust_file: string; signing_key_file: string; temp_dir: string; health_file: string }

const sensitiveComponent = /^(?:\.ssh|\.gnupg|\.aws|\.kube|\.docker|\.git|git|workspace|workspaces|docker\.sock|bootstrap-token|admin-issuer(?:[.-].*)?|admin-credential(?:[.-].*)?)$/i
const credentialDirectory = /^(?:secrets?|credentials?|custody(?:[.-].*)?)$/i

function requireNarrowPath(path: string): void {
  absolutePath.parse(path)
  const components = path.split('/').filter(Boolean)
  if (path.endsWith('/') || path.startsWith('/tmp/') || path === '/tmp' || path.startsWith('/opt/') || path === '/opt'
    || components.some(component => sensitiveComponent.test(component))
    || credentialDirectory.test(components.at(-1)!)) throw new Error('runtime_config_source_role_mount')
}

function overlaps(left: string, right: string): boolean {
  return left === right || left.startsWith(`${right}/`) || right.startsWith(`${left}/`)
}

/** Keep writable state in one role; every bind remains distinct and excludes sensitive custody. */
export function sourceObserverMountPaths(config: ObserverPaths, bootstrapFile?: string): {
  root: string; files: string[]; writable: string[];
} {
  const root = config.temp_dir.slice(0, config.temp_dir.lastIndexOf('/'))
  if (!/^\/home\/[a-z_][a-z0-9_-]{0,63}\/\.config\/alloyium\/companion-source$/.test(root)
    || config.temp_dir !== `${root}/scratch` || config.health_file !== `${root}/state/health.json`
    || bootstrapFile !== undefined && bootstrapFile !== `${root}/bootstrap.json`) throw new Error('runtime_config_source_role_mount')
  const files = [bootstrapFile ?? `${root}/bootstrap.json`, config.database_url_file, config.database_ca_file,
    config.redis_url_file, config.trust_file, config.signing_key_file]
  const writable = [config.temp_dir, `${root}/state`], paths = [...files, ...writable]
  for (const path of [...paths, config.health_file]) requireNarrowPath(path)
  for (let index = 0; index < paths.length; index++) {
    if (paths.slice(index + 1).some(path => overlaps(paths[index]!, path))) throw new Error('runtime_config_source_role_mount')
  }
  return { root, files, writable }
}

/** Inspect original host paths before Docker resolves bind sources or Compose receives them. */
async function verifySourceObserverMounts(config: ObserverPaths & { user_id: number }, bootstrapFile: string, host: boolean): Promise<void> {
  const { root, files, writable } = sourceObserverMountPaths(config, bootstrapFile)
  const { lstat } = await import('node:fs/promises')
  const { safePath } = await import('../companion/companion_package.ts')
  for (const path of [...files, ...writable, root, config.health_file]) await safePath(path)
  for (const path of files) {
    const info = await lstat(path)
    const publicCa = path === config.database_ca_file
    if (!info.isFile() || (publicCa ? info.mode & 0o022 || ![0, config.user_id].includes(info.uid)
      : info.mode & 0o077 || info.uid !== config.user_id)) throw new Error('runtime_config_source_file_permissions')
  }
  for (const path of [...(host ? [root] : []), ...writable]) {
    const info = await lstat(path)
    if (!info.isDirectory() || info.uid !== config.user_id || info.mode & 0o077) throw new Error('runtime_config_source_private_directory')
  }
}

export const verifySourceObserverHostMounts = (config: ObserverPaths & { user_id: number }, bootstrapFile: string) =>
  verifySourceObserverMounts(config, bootstrapFile, true)

// Docker creates unmounted parent directories as root. Only the original host renderer checks that role root.
export const verifySourceObserverRuntimeMounts = (config: ObserverPaths & { user_id: number }, bootstrapFile: string) =>
  verifySourceObserverMounts(config, bootstrapFile, false)

/** Public CA files retain their approved read-only mode and still refuse symlinks and writable custody. */
export async function readSourceObserverCa(path: string, userId: number): Promise<string> {
  const { constants } = await import('node:fs')
  const { open } = await import('node:fs/promises')
  const { safePath } = await import('../companion/companion_package.ts')
  await safePath(path)
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const info = await handle.stat()
    if (!info.isFile() || info.mode & 0o022 || ![0, userId].includes(info.uid) || info.size > 65_536) {
      throw new Error('runtime_config_source_file_permissions')
    }
    return await handle.readFile('utf8')
  } finally { await handle.close() }
}
