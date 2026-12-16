#!/usr/bin/env bun
import { installPackage, readClientManifest, readInstallManifest, safePath, verifyPackage } from '../src/companion/companion_package.ts'
import { serviceMain } from '../src/companion/companion_service.ts'
import { containerCoreBootstrap, renderContainerCompose, runContainerClient } from '../src/companion/companion_container.ts'
import { openService } from '../src/companion/companion_service.ts'
import { composeCompletionSchema } from '../src/companion/companion_container_release.ts'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { requestDrain } from '../src/companion/companion_lifecycle.ts'
import { exitServiceFailure } from '../src/companion/companion_failure.ts'

export async function main(args: string[]): Promise<void> {
  if (args[0] === 'fetch' && args.length === 3) {
    const { fetchConfiguredPackage } = await import('../src/companion/companion_package_fetch.ts')
    process.stdout.write(`${JSON.stringify(await fetchConfiguredPackage(args[1]!, args[2]!))}\n`)
  } else if (args[0] === 'container-health' && (args.length === 5 || args.length === 6 || args.length === 8)) {
    const { checkCompanionClientHealth } = await import('../src/companion/companion_health.ts')
    // The marker form reads signed bounds for each check. Numeric bounds support isolated health fixtures.
    if (args.length === 6 || args.length === 8) {
      const { evidenceHealth } = await import('../src/companion/companion_evidence.ts')
      const { lifecycleStalePrefix } = await import('../src/companion/companion_lifecycle.ts')
      const { dirname } = await import('node:path')
      // A failed settings or evidence read fails health.
      let bounds: { warn_bytes: number; max_bytes: number }
      if (args.length === 6) {
        const { openTunnelBootstrap } = await import('../src/companion/tunnel_bootstrap.ts')
        const { readClientSettings } = await import('../src/companion/companion_runtime_config.ts')
        const { lifecycleEvidence } = await import('../src/companion/companion_evidence.ts')
        const { hostname } = await import('node:os')
        const { canonicalAlloyiumHostId } = await import('../deployment_contract.ts')
        const context = await openTunnelBootstrap(args[1]!, undefined, { requireLiveSourceObservation: true })
        try { bounds = lifecycleEvidence((await readClientSettings({ ...context, peerId: context.subject, physicalHost: canonicalAlloyiumHostId(hostname()) })).settings.lifecycle.evidence) }
        finally { context.redis.close() }
      } else bounds = { warn_bytes: Number(args[6]), max_bytes: Number(args[7]) }
      const line = await evidenceHealth('client', dirname(args[5]!), lifecycleStalePrefix(args[5]!), bounds.warn_bytes, bounds.max_bytes)
      if (line) process.stdout.write(`${JSON.stringify(line)}\n`)
    }
    await checkCompanionClientHealth(args[1]!, args[2]!, Number(args[3]), Number(args[4]))
  } else if (args[0] === 'install' && args.length === 4) {
    if (process.getuid?.() !== 0 || args[3] !== '/opt/alloyium/companion') throw new Error('companion_install_root_required')
    process.stdout.write(`${await installPackage(args[1]!, args[2]!, args[3]!)}\n`)
  } else if (args[0] === 'verify-payload' && args.length === 3) {
    await verifyPackage(args[1]!, await readClientManifest(args[1]!, args[2]!))
  } else if (args[0] === 'render-source-observer' && args.length === 7) {
    const { sourceObserverBootstrapSchema } = await import('../src/runtime/runtime_config_source_bootstrap.ts')
    const { renderSourceObserverCompose } = await import('../src/runtime/runtime_config_source_compose.ts')
    const { sha256 } = await import('../src/companion/tunnel_policy.ts')
    await safePath(args[1]!)
    const { readTunnelSecretFile } = await import('../src/companion/tunnel_secret_file.ts')
    const config = sourceObserverBootstrapSchema.parse(JSON.parse(await readTunnelSecretFile(args[1]!)))
    const manifest = await readInstallManifest(args[2]!, args[3]!)
    await verifyPackage(args[2]!, manifest)
    const raw = await readFile(args[4]!)
    if (sha256(raw) !== args[5]) throw new Error('companion_compose_completion_digest')
    const completion = composeCompletionSchema.parse(JSON.parse(raw.toString('utf8')))
    const { verifySourceObserverHostMounts } = await import('../src/runtime/runtime_config_source_paths.ts')
    await verifySourceObserverHostMounts(config, args[1]!)
    const rendered = renderSourceObserverCompose(config, args[1]!, manifest, completion, args[3]!)
    await safePath(args[6]!); await writeFile(args[6]!, rendered, { flag: 'wx', mode: 0o600 })
  } else if (args[0] === 'container-client' && args.length === 2) await runContainerClient(args[1]!)
  else if (args[0] === 'container-drain' && args.length === 2) {
    const service = await openService(args[1]!, true, 'client')
    if (service.selection.enabled) throw new Error('companion_disable_revision_required')
    await requestDrain(service.selection.settings.lifecycle_file, service.selection.settings.lifecycle)
  } else if (args[0] === 'render-compose' && args.length === 5) {
    const service = await openService(args[1]!, true, 'client')
    const completion = composeCompletionSchema.parse(JSON.parse(await readFile(args[2]!, 'utf8')))
    const { sha256 } = await import('../src/companion/tunnel_policy.ts')
    if (sha256(await readFile(args[2]!)) !== args[3]) throw new Error('companion_compose_completion_digest')
    const manifestSha = sha256(await readFile(join(service.selection.settings.package_dir, 'install-manifest.json')))
    if (service.manifest.schema !== 'alloyium.companion.install.v1') throw new Error('companion_registry_required')
    const compose = renderContainerCompose(service.selection, service.manifest, completion, manifestSha)
    await safePath(args[4]!); await mkdir(args[4]!, { mode: 0o700 })
    await writeFile(join(args[4]!, 'compose.yaml'), compose, { flag: 'wx', mode: 0o600 })
    await writeFile(join(args[4]!, 'core-container-bootstrap.json'), JSON.stringify(containerCoreBootstrap(service.selection.settings)), { flag: 'wx', mode: 0o600 })
  } else if (args.length >= 2 && args.length <= 3) await serviceMain(args[0]!, args[1]!, args[2])
  else throw new Error('companion_argument_invalid')
}
if (import.meta.main) main(process.argv.slice(2)).catch(error => {
  exitServiceFailure(error, 'companion_service_failed')
})
