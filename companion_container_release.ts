import { z } from 'zod'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { gunzipSync } from 'node:zlib'
import { digest, genericPackageRoot, installManifestSchema, safePath, sourceSha, type InstallManifest } from './companion_package.ts'
import { sha256 } from './tunnel_policy.ts'
import { packageWriterHeaders, type PackageWriterAuth } from './companion_registry_auth.ts'

export const composeCompletionSchema = z.strictObject({ schema: z.literal('alloyium.companion.compose-completion.v1'),
  source_sha: sourceSha, core_source_sha: sourceSha, client_source_sha: sourceSha,
  install_manifest_sha256: digest, service_archive_sha256: digest,
  core_image: installManifestSchema.shape.core_image,
  client_image: z.string().regex(/^forge\.example\.invalid\/sample-owner\/companion-client@sha256:[a-f0-9]{64}$/),
  upstream_version: z.literal('v0.0.16'), released: z.literal(true),
}).refine(value => value.source_sha === value.core_source_sha && value.source_sha === value.client_source_sha)
export type ComposeCompletion = z.infer<typeof composeCompletionSchema>
export type RegistryGet = (url: string, init?: RequestInit) => Promise<Response>
const origin = genericPackageRoot
export const composeCompletionUrl = (source: string) => `${origin}/companion-compose/${sourceSha.parse(source)}/compose-completion.json`

/** Accept only regular inventoried files and their directories from the verified GNU tar payload. */
export function verifiedArchive(archive: Uint8Array, manifest: InstallManifest): Map<string, Buffer> {
  if (archive.length !== manifest.service_archive.bytes || sha256(archive) !== manifest.service_archive.sha256) throw new Error('companion_package_integrity')
  const raw = gunzipSync(archive, { maxOutputLength: 512 * 1024 * 1024 })
  const allowed = new Map(manifest.files.map(file => [file.path, file]))
  const result = new Map<string, Buffer>()
  for (let offset = 0; offset + 512 <= raw.length;) {
    const header = raw.subarray(offset, offset + 512)
    if (header.every(byte => byte === 0)) break
    const text = (start: number, length: number) => header.subarray(start, start + length).toString().split('\0')[0]!
    const number = (start: number, length: number) => {
      const field = text(start, length).trim()
      if (!/^[0-7]+$/.test(field)) throw new Error('companion_archive_header')
      return parseInt(field, 8)
    }
    const checksum = header.reduce((total, byte, index) => total + (index >= 148 && index < 156 ? 32 : byte), 0)
    if (number(148, 8) !== checksum) throw new Error('companion_archive_header')
    const name = text(0, 100).replace(/^\.\//, '')
    const type = text(156, 1), size = number(124, 12)
    if (text(345, 155) || offset + 512 + size > raw.length) throw new Error('companion_archive_header')
    if (type === '5') {
      const directory = name.replace(/\/$/, '')
      if (size || directory && !manifest.files.some(file => file.path.startsWith(`${directory}/`))) throw new Error('companion_archive_directory')
    } else {
      const file = allowed.get(name)
      if (!['', '0'].includes(type) || !file || result.has(name)) throw new Error('companion_archive_file')
      const content = raw.subarray(offset + 512, offset + 512 + size)
      if (size !== file.bytes || sha256(content) !== file.sha256) throw new Error('companion_package_integrity')
      result.set(name, content)
    }
    offset += 512 + Math.ceil(size / 512) * 512
  }
  if (result.size !== allowed.size) throw new Error('companion_archive_missing_file')
  return result
}

async function registryBytes(url: string, headers: Record<string, string>, get: RegistryGet): Promise<Buffer | null> {
  const response = await get(url, { headers, redirect: 'error', signal: AbortSignal.timeout(120000) })
  if (!response.ok) {
    await response.body?.cancel()
    if (response.status === 404) return null
    throw new Error(`companion_registry_status_${response.status}`)
  }
  return Buffer.from(await response.arrayBuffer())
}

/** Resume after generic completion. Published bytes stay unchanged and supply the image build input. */
export async function retrievePublishedPayload(source: string, coreImage: string, directory: string, writer: PackageWriterAuth,
  get: RegistryGet = fetch): Promise<InstallManifest | null> {
  const headers = packageWriterHeaders(writer)
  sourceSha.parse(source)
  const raw = await registryBytes(`${origin}/companion/${source}/install-manifest.json`, headers, get)
  if (!raw) return null
  const manifest = installManifestSchema.parse(JSON.parse(raw.toString()))
  if (manifest.source_sha !== source || manifest.core_image !== coreImage) throw new Error('companion_release_binding')
  let archive: Buffer | undefined
  for (const object of manifest.artifacts) {
    const bytes = await registryBytes(`${manifest.download_base}/${object.file}`, headers, get)
    if (!bytes || bytes.length !== object.bytes || sha256(bytes) !== object.sha256) throw new Error('companion_publish_readback')
    if (object.file === manifest.service_archive.file) archive = bytes
  }
  const contents = verifiedArchive(archive!, manifest)
  await safePath(directory)
  await mkdir(directory, { recursive: true })
  for (const file of manifest.files) {
    const path = join(directory, file.path)
    await safePath(path); await mkdir(dirname(path), { recursive: true })
    await writeFile(path, contents.get(file.path)!, { flag: 'wx', mode: file.executable ? 0o555 : 0o444 })
  }
  await writeFile(join(directory, 'install-manifest.json'), raw, { flag: 'wx', mode: 0o444 })
  return manifest
}

/** The separate last object binds the two OCI digests to the existing immutable package. */
export async function publishComposeCompletion(directory: string, clientImage: string, writer: PackageWriterAuth, get: RegistryGet = fetch): Promise<ComposeCompletion> {
  const headers = packageWriterHeaders(writer)
  const raw = await readFile(join(directory, 'install-manifest.json'))
  const manifest = installManifestSchema.parse(JSON.parse(raw.toString()))
  const completion = composeCompletionSchema.parse({ schema: 'alloyium.companion.compose-completion.v1', source_sha: manifest.source_sha,
    core_source_sha: manifest.source_sha, client_source_sha: manifest.source_sha, install_manifest_sha256: sha256(raw),
    service_archive_sha256: manifest.service_archive.sha256, core_image: manifest.core_image, client_image: clientImage,
    upstream_version: manifest.upstream_version, released: true })
  const bytes = Buffer.from(`${JSON.stringify(completion, null, 2)}\n`)
  const url = composeCompletionUrl(manifest.source_sha)
  const existing = await registryBytes(url, headers, get)
  if (existing) {
    if (!existing.equals(bytes)) throw new Error('companion_compose_version_exists')
    return completion
  }
  const response = await get(url, { method: 'PUT', headers, body: bytes,
    redirect: 'error', signal: AbortSignal.timeout(120000) })
  await response.body?.cancel()
  if (response.status !== 201) throw new Error(`companion_publish_status_${response.status}`)
  if (!(await registryBytes(url, headers, get))?.equals(bytes)) throw new Error('companion_publish_readback')
  return completion
}
