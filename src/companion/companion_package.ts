import { z } from 'zod'
import pin from '../../config/companion-upstream-pin.json'

import { constants } from 'node:fs'
import { chmod, lstat, mkdir, mkdtemp, open, readdir, realpath, rm } from 'node:fs/promises'
import { spawn } from 'node:child_process'
import { dirname, join } from 'node:path'
import { sha256 } from './tunnel_policy.ts'

export const packageRegistry = Object.freeze(pin.registry)
export const genericPackageRoot = `${packageRegistry.origin}/api/packages/${packageRegistry.owner}/generic`

export const sourceSha = z.string().regex(/^[a-f0-9]{40}$/)
export const digest = z.string().regex(/^[a-f0-9]{64}$/)
export const absolutePath = z.string().regex(/^\/[A-Za-z0-9_./-]+$/).refine(value =>
  !value.includes('//') && !value.split('/').some(part => part === '.' || part === '..'))
export const packageFile = z.string().regex(/^[A-Za-z0-9_.-]+(?:\/[A-Za-z0-9_.-]+)*$/)
  .refine(value => !value.split('/').some(part => part === '.' || part === '..'))
/** The managed release path pins the exact image owner and digest. */
export function registryImage(name: 'alloyium-a2a-core' | 'companion-client') {
  const prefix = `${new URL(packageRegistry.origin).host}/${packageRegistry.writer_username}/${name}@sha256:`
  return z.string().refine(value => value.startsWith(prefix) && digest.safeParse(value.slice(prefix.length)).success)
}

export const installManifestSchema = z.strictObject({
  schema: z.literal('alloyium.companion.install.v1'), source_sha: sourceSha,
  package_origin: z.literal(packageRegistry.origin), owner: z.literal(packageRegistry.owner),
  package_name: z.literal(packageRegistry.package_name), package_version: sourceSha,
  download_base: z.string().url(),
  core_image: registryImage('alloyium-a2a-core'),
  core_source_sha: sourceSha, upstream_version: z.literal('v0.0.16'),
  service_archive: z.strictObject({ file: z.literal('companion-linux-amd64.tar.gz'), sha256: digest, bytes: z.number().int().positive() }),
  artifacts: z.array(z.strictObject({ file: packageFile.refine(value => !value.includes('/')), sha256: digest, bytes: z.number().int().positive() })).min(1),
  files: z.array(z.strictObject({ path: packageFile, sha256: digest, bytes: z.number().int().positive(), executable: z.boolean() })).min(1),
}).superRefine((value, ctx) => {
  if (value.source_sha !== value.package_version || value.core_source_sha !== value.source_sha
    || new Set(value.files.map(file => file.path)).size !== value.files.length
    || value.download_base !== `${value.package_origin}/api/packages/${value.owner}/generic/${value.package_name}/${value.package_version}`
    || new Set(value.artifacts.map(file => file.file)).size !== value.artifacts.length
    || !value.artifacts.some(file => file.file === value.service_archive.file && file.sha256 === value.service_archive.sha256 && file.bytes === value.service_archive.bytes)) {
    ctx.addIssue({ code: 'custom', message: 'companion_manifest_identity' })
  }
})
export type InstallManifest = z.infer<typeof installManifestSchema>

/** The all-in-one local image has neither a release registry nor a second core image.
 * Never accept this schema in registry, package promotion or Compose completion code. */
export const imageManifestSchema = z.strictObject({
  schema: z.literal('alloyium.companion.image.v1'), source_sha: sourceSha,
  upstream_version: z.literal(pin.version), upstream_archive_sha256: z.literal(pin.archive_sha256),
  files: installManifestSchema.shape.files,
}).refine(({ files }) => {
  const inventory = new Map(files.map(file => [file.path, file]))
  const bins = ['bin/a2a-shim', 'bin/companion', 'bin/tunnel-client', 'bin/tunnel-stdio']
  return inventory.size === files.length && bins.every(name => inventory.get(name)?.executable)
    && inventory.get('bin/tunnel-client')?.sha256 === pin.executable_sha256
    && files.every(file => file.executable === bins.includes(file.path))
    && ['licenses/openai/LICENSE', 'licenses/openai/NOTICE', 'licenses/LICENSE', 'alloyium-source.tar.gz']
      .every(path => inventory.has(path))
}, 'companion_image_inventory')
export type ClientManifest = InstallManifest | z.infer<typeof imageManifestSchema>

/** Reject symlinks in every path component, including missing leaf destinations. */
export async function safePath(path: string): Promise<void> {
  absolutePath.parse(path)
  let current = ''
  for (const component of path.split('/').filter(Boolean)) {
    current += `/${component}`
    try { if ((await lstat(current)).isSymbolicLink()) throw new Error('companion_path_symlink') }
    catch (error: any) { if (error.code !== 'ENOENT') throw error }
  }
}

/** Validate a pinned manifest before trusting package file names or hashes. */
async function manifestDocument(directory: string, expected: string) {
  digest.parse(expected)
  await safePath(directory)
  const raw = await readRegular(join(directory, 'install-manifest.json'))
  if (sha256(raw) !== expected) throw new Error('companion_manifest_digest')
  return JSON.parse(raw.toString())
}

export async function readInstallManifest(directory: string, expected: string): Promise<InstallManifest> {
  return installManifestSchema.parse(await manifestDocument(directory, expected))
}

export async function readClientManifest(directory: string, expected: string): Promise<ClientManifest> {
  const doc = await manifestDocument(directory, expected)
  if (doc?.schema !== 'alloyium.companion.image.v1') return installManifestSchema.parse(doc)
  const manifest = imageManifestSchema.parse(doc)
  if (directory !== `/opt/alloyium/companion/${manifest.source_sha}`
    || (await readRegular('/opt/alloyium/manifest.sha256')).toString().trim() !== expected)
    throw new Error('companion_image_binding')
  return manifest
}

async function readRegular(path: string): Promise<Buffer> {
  await safePath(path)
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
  try {
    const info = await handle.stat()
    if (!info.isFile() || info.mode & 0o022) throw new Error('companion_file_unsafe')
    return await handle.readFile()
  } finally { await handle.close() }
}

/** Check every installed executable before any package entrypoint starts. */
export async function verifyPackage(directory: string, manifest: ClientManifest): Promise<void> {
  if (manifest.schema === 'alloyium.companion.image.v1') {
    const allowed = new Set(['install-manifest.json', ...manifest.files.map(file => file.path)])
    if ((await listFiles(directory)).some(file => !allowed.has(file))) throw new Error('companion_package_extra_file')
  }
  for (const file of manifest.files) {
    const path = join(directory, file.path)
    if (directory.startsWith('/opt/')) {
      let current = path
      while (current !== '/') {
        const info = await lstat(current)
        if (info.uid !== 0 || info.mode & 0o022 || info.isSymbolicLink()) throw new Error('companion_immutable_owner')
        current = dirname(current)
      }
    }
    const raw = await readRegular(path)
    if (raw.length !== file.bytes || sha256(raw) !== file.sha256) throw new Error('companion_package_integrity')
    if (file.executable && !((await lstat(join(directory, file.path))).mode & 0o111)) throw new Error('companion_executable_mode')
  }
}

async function listFiles(directory: string, prefix = ''): Promise<string[]> {
  const files: string[] = []
  for (const entry of await readdir(join(directory, prefix), { withFileTypes: true })) {
    const path = prefix ? `${prefix}/${entry.name}` : entry.name
    if (entry.isDirectory()) files.push(...await listFiles(directory, path))
    else if (entry.isFile()) files.push(path)
    else throw new Error('companion_package_file_type')
  }
  return files
}

/** Install a verified package once. A published source version cannot be overwritten. */
export async function installPackage(source: string, expected: string, root: string): Promise<string> {
  const manifest = await readInstallManifest(source, expected)
  await verifyPackage(source, manifest)
  await safePath(root)
  const destination = join(root, manifest.source_sha)
  try { await lstat(destination); throw new Error('companion_version_exists') }
  catch (error: any) { if (error.code !== 'ENOENT') throw error }
  const allowed = new Set(['install-manifest.json', ...manifest.files.map(file => file.path)])
  if ((await listFiles(source)).some(file => !allowed.has(file))) throw new Error('companion_package_extra_file')
  await mkdir(root, { recursive: true, mode: 0o755 })
  const stagingRoot = join(root, '.install-staging')
  await mkdir(stagingRoot, { recursive: true, mode: 0o700 })
  await safePath(stagingRoot)
  const info = await lstat(stagingRoot)
  if (!info.isDirectory() || info.uid !== process.getuid?.() || info.mode & 0o077) throw new Error('companion_stage_unsafe')
  await syncDirectory(root)
  const stage = await mkdtemp(join(stagingRoot, 'package-'))
  try {
    await writePackageStage(source, stage, manifest, expected)
    await verifyPackage(stage, manifest)
    await readInstallManifest(stage, expected)
    await chmod(stage, 0o755)
    await syncTreeDirectories(stage)
    await syncDirectory(stagingRoot)
    await promotePackageStage(stage, destination, stagingRoot)
    return destination
  } finally {
    // A failed stage never consumes the final immutable version name.
    await rm(stage, { recursive: true, force: true })
    await syncDirectory(stagingRoot)
  }
}

async function writePackageStage(source: string, stage: string, manifest: InstallManifest, expected: string): Promise<void> {
  for (const file of [...manifest.files, { path: 'install-manifest.json', executable: false, sha256: expected }]) {
    const target = join(stage, file.path)
    // Hash the O_NOFOLLOW source handle before writing any bytes to the public installation.
    const raw = await readRegular(join(source, file.path))
    if (sha256(raw) !== file.sha256) throw new Error('companion_package_integrity')
    await mkdir(dirname(target), { recursive: true, mode: 0o755 })
    const handle = await open(target, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
    try {
      await handle.writeFile(raw)
      await handle.chmod(file.executable ? 0o555 : 0o444)
      await handle.sync()
    } finally { await handle.close() }
  }
  if (await realpath(stage) !== stage) throw new Error('companion_path_symlink')
}

export async function syncDirectory(path: string): Promise<void> {
  const handle = await open(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW)
  try { await handle.sync() } finally { await handle.close() }
}

async function syncTreeDirectories(directory: string): Promise<void> {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await syncTreeDirectories(join(directory, entry.name))
  }
  await syncDirectory(directory)
}

/** Run a fixed system command. An inherited descriptor arrives in the child as descriptor 3. */
export async function installCommand(command: string, args: string[], inheritedFd?: number): Promise<number> {
  const child = spawn(command, args, { env: { PATH: '/usr/bin:/bin' },
    stdio: inheritedFd === undefined ? ['ignore', 'ignore', 'ignore'] : ['ignore', 'ignore', 'ignore', inheritedFd] })
  return new Promise((resolve, reject) => {
    child.once('error', reject)
    child.once('exit', code => resolve(code ?? -1))
  })
}

/** Linux flock releases on process exit; GNU mv refuses replacement atomically on the same filesystem. */
export async function promotePackageStage(stage: string, destination: string, stagingRoot: string): Promise<void> {
  const lock = await open(join(stagingRoot, 'promotion.lock'), constants.O_RDWR | constants.O_CREAT | constants.O_NOFOLLOW, 0o600)
  try {
    const info = await lock.stat()
    if (!info.isFile() || info.uid !== process.getuid?.() || info.mode & 0o077) throw new Error('companion_stage_unsafe')
    // The inherited descriptor shares the lock with this process until lock.close().
    if (await installCommand('/usr/bin/flock', ['--exclusive', '--nonblock', '3'], lock.fd) !== 0) throw new Error('companion_install_busy')
    try { await lstat(destination); throw new Error('companion_version_exists') }
    catch (error: any) { if (error.code !== 'ENOENT') throw error }
    if (await installCommand('/usr/bin/mv', ['--no-clobber', '--no-target-directory', '--', stage, destination]) !== 0) throw new Error('companion_promote_failed')
    // mv --no-clobber reports success for a refused move. The retained stage proves that refusal.
    try { await lstat(stage); throw new Error('companion_version_exists') }
    catch (error: any) { if (error.code !== 'ENOENT') throw error }
    await syncDirectory(dirname(destination))
    await syncDirectory(stagingRoot)
  } finally { await lock.close() }
}
