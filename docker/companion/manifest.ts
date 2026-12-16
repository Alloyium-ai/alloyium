import { chmod, readFile, readdir, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { imageManifestSchema, sourceSha } from '../../src/companion/companion_package.ts'
import { sha256 } from '../../src/companion/tunnel_policy.ts'
import pin from '../../config/companion-upstream-pin.json'

const revision = sourceSha.parse(process.env.COMPANION_SOURCE_SHA)
const root = `/opt/alloyium/companion/${revision}`
const files = []
for (const path of (await readdir(root, { recursive: true })).sort()) {
  const filename = join(root, path)
  if ((await Bun.file(filename).stat()).isDirectory()) continue
  const raw = await readFile(filename)
  const executable = path.startsWith('bin/')
  await chmod(filename, executable ? 0o555 : 0o444)
  files.push({ path, bytes: raw.length, executable, sha256: sha256(raw) })
}
const manifest = imageManifestSchema.parse({
  schema: 'alloyium.companion.image.v1', source_sha: revision,
  upstream_version: pin.version, upstream_archive_sha256: pin.archive_sha256, files,
})
const raw = JSON.stringify(manifest, null, 2) + '\n'
await writeFile(join(root, 'install-manifest.json'), raw, { mode: 0o444, flag: 'wx' })
await writeFile('/opt/alloyium/manifest.sha256', sha256(raw) + '\n', { mode: 0o444, flag: 'wx' })
