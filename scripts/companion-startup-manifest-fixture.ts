import { packageRegistry, genericPackageRoot } from '../src/companion/companion_package.ts'
import { writeFile } from 'node:fs/promises'
import { dedicatedSettings } from '../tests/fixtures/companion_core_fixture.ts'
import { installManifestSchema } from '../src/companion/companion_package.ts'
import { sha256 } from '../src/companion/tunnel_policy.ts'

// Build-only fixture metadata proves installed-file validation. It grants no release authority.
if (process.env.COMPANION_TEST_MANIFEST_FIXTURE !== '1' || process.getuid?.() !== 0) throw new Error('fixture_manifest_opt_in_required')
const profile = dedicatedSettings(), files = []
for (const path of ['bin/a2a-shim', 'bin/tunnel-stdio']) {
  const bytes = await Bun.file(`${profile.package_dir}/${path}`).bytes()
  files.push({ path, bytes: bytes.length, sha256: sha256(bytes), executable: true })
}
const archive = { file: 'companion-linux-amd64.tar.gz', bytes: 1, sha256: sha256('fixture archive reference') }
const manifest = installManifestSchema.parse({ schema: 'alloyium.companion.install.v1', source_sha: profile.source_sha,
  package_origin: packageRegistry.origin, owner: packageRegistry.owner, package_name: packageRegistry.package_name, package_version: profile.source_sha,
  download_base: `${genericPackageRoot}/${packageRegistry.package_name}/${profile.source_sha}`,
  core_source_sha: profile.source_sha, core_image: `forge.example.invalid/sample-owner/alloyium-a2a-core@sha256:${'a'.repeat(64)}`,
  upstream_version: 'v0.0.16', service_archive: archive, artifacts: [archive], files })
await writeFile(`${profile.package_dir}/install-manifest.json`, JSON.stringify(manifest), { mode: 0o444 })
