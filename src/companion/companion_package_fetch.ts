import { constants } from 'node:fs'
import { lstat, mkdir, mkdtemp, open, rm, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { hostname } from 'node:os'
import { z } from 'zod'
import { composeCompletionSchema, composeCompletionUrl, verifiedArchive, type RegistryGet } from './companion_container_release.ts'
import { genericPackageRoot, installManifestSchema, packageRegistry, safePath, absolutePath, promotePackageStage } from './companion_package.ts'
import { clientSettingsSchema, readClientSettings, type ClientSelection } from './companion_runtime_config.ts'
import { openTunnelBootstrap } from './tunnel_bootstrap.ts'
import { canonicalAlloyiumHostId } from '../../deployment_contract.ts'
import { sha256 } from './tunnel_policy.ts'

/** Resolve the enrolled consumer directly. Fetch must work before the selected package is installed. */
export async function fetchConfiguredPackage(bootstrapFile: string, directory: string) {
  await safePath(bootstrapFile)
  const context = await openTunnelBootstrap(bootstrapFile, undefined, { requireLiveSourceObservation: true })
  try {
    const selection = await readClientSettings({ ...context, peerId: context.subject, physicalHost: canonicalAlloyiumHostId(hostname()) })
    if (selection.settings.bootstrap_file !== bootstrapFile) throw new Error('companion_fetch_bootstrap_binding')
    return await fetchSelectedPackage(selection, directory)
  } finally { context.redis.close() }
}

/** Docker auth JSON supplies Basic authentication to fetch. No writer or environment credential fallback exists. */
async function readerAuthorization(file: string, privateRoot: string, login: string, maxBytes: number): Promise<string> {
  try {
    absolutePath.parse(file)
    const flags = constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK
    let parent = await open('/', flags | constants.O_DIRECTORY)
    let raw: string
    try {
      const rootOwner = (await parent.stat()).uid, uid = process.getuid?.()
      const parts = file.slice(1).split('/'), leaf = parts.pop()!
      let path = ''
      for (const part of parts) {
        // /proc resolves the held descriptor, so a renamed parent cannot redirect the next open.
        const next = await open(`/proc/self/fd/${parent.fd}/${part}`, flags | constants.O_DIRECTORY)
        await parent.close(); parent = next
        const info = await parent.stat()
        path += `/${part}`
        if (!info.isDirectory() || ![rootOwner, uid].includes(info.uid) || info.mode & 0o022
          || (path === privateRoot || path.startsWith(`${privateRoot}/`)) && (info.uid !== uid || info.mode & 0o077)) throw new Error('parent')
      }
      const handle = await open(`/proc/self/fd/${parent.fd}/${leaf}`, flags)
      try {
        const info = await handle.stat()
        const safe = (stat: typeof info) => stat.isFile() && (stat.mode & 0o7777) === 0o600 && stat.uid === uid
          && stat.nlink === 1 && stat.size <= maxBytes
        if (!safe(info)) throw new Error('unsafe')
        // Read at most the configured limit plus one byte, even if the file grows after stat.
        const chunk = Buffer.alloc(Math.min(65536, maxBytes + 1)), chunks: Buffer[] = []
        let bytes = 0
        while (true) {
          const read = await handle.read(chunk, 0, Math.min(chunk.length, maxBytes - bytes + 1), null)
          if (!read.bytesRead) break
          bytes += read.bytesRead
          if (bytes > maxBytes) throw new Error('oversized')
          chunks.push(Buffer.from(chunk.subarray(0, read.bytesRead)))
        }
        const after = await handle.stat()
        if (!safe(after) || info.size !== after.size || info.mtimeMs !== after.mtimeMs || info.ctimeMs !== after.ctimeMs) throw new Error('changed')
        raw = Buffer.concat(chunks).toString('utf8')
      } finally { await handle.close() }
    } finally { await parent.close() }
    const host = new URL(packageRegistry.origin).host
    const config = z.strictObject({ auths: z.record(z.string(), z.strictObject({ auth: z.string().min(1) })) }).parse(JSON.parse(raw))
    if (Object.keys(config.auths).length !== 1 || !config.auths[host]) throw new Error('origin')
    const encoded = config.auths[host].auth
    const decoded = Buffer.from(encoded, 'base64')
    if (decoded.toString('base64') !== encoded) throw new Error('encoding')
    const text = decoded.toString('utf8'), separator = text.indexOf(':')
    if (Buffer.from(text).compare(decoded) || separator <= 0 || separator === text.length - 1
      || text.slice(0, separator) !== login || login === packageRegistry.writer_username
      || /[\x00-\x20\x7f]/.test(text)) throw new Error('credential')
    return `Basic ${encoded}`
  } catch { throw new Error('companion_fetch_credential_invalid') }
}

/** Fetch only pinned organization objects. Verify all bytes before writing an immutable payload. */
export async function fetchSelectedPackage(selection: ClientSelection, directory: string, get: RegistryGet = fetch) {
  const settings = clientSettingsSchema.parse(selection.settings)
  const config = settings.package_fetch
  if (!config) throw new Error('companion_fetch_config_required')
  if (process.getuid?.() !== settings.core.user_id) throw new Error('companion_fetch_service_uid')
  const fresh = () => {
    if (selection.valid_until_ms <= Date.now()) throw new Error('companion_fetch_authority_expired')
  }
  fresh()
  const authorization = await readerAuthorization(config.access_file, settings.core.private_dir, packageRegistry.reader_username, config.max_access_bytes)
  const read = async (url: string, expectedBytes?: number): Promise<Buffer> => {
    fresh()
    if (!url.startsWith(`${genericPackageRoot}/`) || new URL(url).origin !== packageRegistry.origin)
      throw new Error('companion_fetch_origin')
    if (expectedBytes !== undefined && expectedBytes > config.max_object_bytes) throw new Error('companion_fetch_object_limit')
    const timeout = Math.min(config.request_timeout_ms, selection.valid_until_ms - Date.now())
    if (timeout <= 0) throw new Error('companion_fetch_authority_expired')
    let response: Response
    try { response = await get(url, { method: 'GET', headers: { Authorization: authorization }, redirect: 'error', signal: AbortSignal.timeout(timeout) }) }
    catch { throw new Error('companion_fetch_request_failed') }
    try {
      if (!response.ok || response.redirected) throw new Error('companion_fetch_status')
      const size = response.headers.get('content-length')
      if (size !== null && (!/^\d+$/.test(size) || Number(size) > config.max_object_bytes)) throw new Error('companion_fetch_object_limit')
      if (!response.body) throw new Error('companion_fetch_body')
      const chunks: Uint8Array[] = [], reader = response.body.getReader()
      let bytes = 0
      try {
        while (true) {
          const chunk = await reader.read()
          if (chunk.done) break
          bytes += chunk.value.length
          if (bytes > (expectedBytes ?? config.max_object_bytes)) throw new Error('companion_fetch_object_limit')
          chunks.push(chunk.value)
        }
      } finally { await reader.cancel().catch(() => {}); reader.releaseLock() }
      fresh()
      if (expectedBytes !== undefined && bytes !== expectedBytes) throw new Error('companion_fetch_integrity')
      return Buffer.concat(chunks)
    } catch { throw new Error('companion_fetch_response_invalid') }
    finally { await response.body?.cancel().catch(() => {}) }
  }
  const source = settings.source_sha
  const completionRaw = await read(composeCompletionUrl(source))
  const completion = composeCompletionSchema.parse(JSON.parse(completionRaw.toString('utf8')))
  if (completion.source_sha !== source) throw new Error('companion_fetch_source_binding')
  const manifestRaw = await read(`${genericPackageRoot}/${packageRegistry.package_name}/${source}/install-manifest.json`)
  if (sha256(manifestRaw) !== completion.install_manifest_sha256) throw new Error('companion_fetch_integrity')
  const manifest = installManifestSchema.parse(JSON.parse(manifestRaw.toString('utf8')))
  if (manifest.source_sha !== source || manifest.core_image !== completion.core_image
    || manifest.service_archive.sha256 !== completion.service_archive_sha256) throw new Error('companion_fetch_source_binding')
  const artifacts = new Map<string, Buffer>()
  for (const object of manifest.artifacts) {
    const bytes = await read(`${manifest.download_base}/${object.file}`, object.bytes)
    if (sha256(bytes) !== object.sha256) throw new Error('companion_fetch_integrity')
    artifacts.set(object.file, bytes)
  }
  const contents = verifiedArchive(artifacts.get(manifest.service_archive.file)!, manifest)
  fresh()
  const proof = { schema: 'alloyium.companion.fetch-proof.v1', source_sha: source, owner: manifest.owner,
    revision: selection.revision, projection_sha256: selection.projection_sha256,
    completion_sha256: sha256(completionRaw), manifest_sha256: sha256(manifestRaw),
    core_image: completion.core_image, client_image: completion.client_image, artifacts: manifest.artifacts }
  await safePath(directory)
  const parent = await lstat(dirname(directory))
  if (!parent.isDirectory() || parent.uid !== process.getuid?.() || parent.mode & 0o077) throw new Error('companion_fetch_output_parent')
  const stagingRoot = join(dirname(directory), '.companion-fetch-staging')
  await mkdir(stagingRoot, { recursive: true, mode: 0o700 })
  await safePath(stagingRoot)
  const stagingInfo = await lstat(stagingRoot)
  if (!stagingInfo.isDirectory() || stagingInfo.uid !== process.getuid?.() || stagingInfo.mode & 0o077) throw new Error('companion_fetch_output_parent')
  const stage = await mkdtemp(join(stagingRoot, 'fetch-'))
  try {
    const payload = join(stage, 'payload')
    await mkdir(payload, { mode: 0o700 })
    for (const file of manifest.files) {
      const path = join(payload, file.path)
      await mkdir(dirname(path), { recursive: true, mode: 0o700 })
      await writeFile(path, contents.get(file.path)!, { flag: 'wx', mode: file.executable ? 0o555 : 0o444 })
    }
    await writeFile(join(payload, 'install-manifest.json'), manifestRaw, { flag: 'wx', mode: 0o444 })
    await writeFile(join(stage, 'compose-completion.json'), completionRaw, { flag: 'wx', mode: 0o444 })
    await writeFile(join(stage, 'fetch-proof.json'), `${JSON.stringify(proof, null, 2)}\n`, { flag: 'wx', mode: 0o444 })
    fresh()
    await promotePackageStage(stage, directory, stagingRoot)
    return proof
  } finally { await rm(stage, { recursive: true, force: true }) }
}
