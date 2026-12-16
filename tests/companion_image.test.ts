import { expect, test } from 'bun:test'
import pin from '../config/companion-upstream-pin.json'
import { imageManifestSchema, installManifestSchema, packageRegistry } from '../src/companion/companion_package.ts'
import { composeCompletionSchema } from '../src/companion/companion_container_release.ts'

function localManifest() {
  return {
    schema: 'alloyium.companion.image.v1',
    source_sha: 'b'.repeat(40),
    upstream_version: pin.version,
    upstream_archive_sha256: pin.archive_sha256,
    files: [
      'bin/a2a-shim', 'bin/companion', 'bin/tunnel-stdio', 'bin/tunnel-client',
      'licenses/LICENSE', 'licenses/openai/LICENSE', 'licenses/openai/NOTICE', 'alloyium-source.tar.gz',
    ].map(path => ({
      path, bytes: 42, executable: path.startsWith('bin/'),
      sha256: path === 'bin/tunnel-client' ? pin.executable_sha256 : 'a'.repeat(64),
    })),
  }
}

test('local image verification is distinct from registry release authorization', () => {
  const manifest = localManifest()
  expect(imageManifestSchema.safeParse(manifest).success).toBe(true)
  expect(installManifestSchema.safeParse(manifest).success).toBe(false)
  expect(composeCompletionSchema.safeParse(manifest).success).toBe(false)
})

test('an image requires pinned upstream content, executable set, notices and source', () => {
  const manifest = localManifest()
  const { files } = manifest
  for (const item of files) {
    expect(imageManifestSchema.safeParse({ ...manifest, files: files.filter(f => f !== item) }).success).toBe(false)
  }
  for (const change of [
    { upstream_archive_sha256: '1'.repeat(64) },
    { files: [...files, files[0]] },
    { files: [...files, { ...files[0], path: 'bin/unlisted' }] },
    { files: files.map(f => ({ ...f, sha256: '1'.repeat(64) })) },
    { files: files.map(f => ({ ...f, executable: false })) },
  ]) expect(imageManifestSchema.safeParse({ ...manifest, ...change }).success).toBe(false)
})

test('managed core and client images require exact configured owner and digest', () => {
  const registry = new URL(packageRegistry.origin).host + '/' + packageRegistry.writer_username
  for (const [name, schema] of [
    ['alloyium-a2a-core', installManifestSchema.shape.core_image],
    ['companion-client', composeCompletionSchema.shape.client_image],
  ] as const) {
    const image = `${registry}/${name}@sha256:${'0'.repeat(64)}`
    expect(schema.safeParse(image).success).toBe(true)
    for (const wrong of ['other-' + image, image + '0', image.slice(0, -1), image + ':latest']) {
      expect(schema.safeParse(wrong).success).toBe(false)
    }
  }
})
