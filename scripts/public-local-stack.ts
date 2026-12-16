#!/usr/bin/env bun
import { openLiveConfig } from '../src/runtime/live_config_bootstrap.ts'
import { assertRegistryPackage, prepareLocalDirectories, readPublicLocalStack, runLocalCompose, stopLocalWorkers, verifyLocalPeer, type LocalTarget } from '../src/runtime/public_local_stack.ts'
import { readCoreOperations } from '../src/runtime/core_operation_runtime_config.ts'
import { spawnSync } from 'node:child_process'

const [command, requestedTarget] = process.argv.slice(2)
const target = (requestedTarget ?? (command === 'verify' || command === 'launch' ? 'full-codex' : 'core')) as LocalTarget
if (!['core', 'full-codex'].includes(target)) throw new Error('public_local_bad_target')
if (process.argv.length > (requestedTarget ? 4 : 3)) throw new Error('public_local_unknown_argument')
const file = process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE
if (!file) throw new Error('public_local_bootstrap_file_required')
if (['init', 'up', 'launch'].includes(command)) assertRegistryPackage(import.meta.dir)
const consumer = openLiveConfig(file)
try {
  const config = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
  if (['init', 'up'].includes(command)) await readCoreOperations(consumer.resolver, consumer.requesterId)
  prepareLocalDirectories(config)
  const compose = (args: string[], resolvedConfig = config) => {
    const result = runLocalCompose(resolvedConfig, target, args)
    process.stdout.write(result.stdout ?? '')
    process.stderr.write(result.stderr ?? '')
    if (result.status !== 0) throw new Error('public_local_compose_failed')
  }
  switch (command) {
    case 'init': console.log('Validated live configuration and prepared private data directories'); break
    case 'config': compose(['config']); break
    case 'ps': compose(['ps']); break
    case 'up':
      compose(['pull']);
      compose(['up', '-d', '--no-build', '--no-recreate']);
      // This command is the immutable registry package's entrypoint layout.
      if (target === 'full-codex') compose(['exec', '-T', 'a2a-launcher', 'bun', 'scripts/public-local-launch.ts']);
      break
    case 'launch': compose(['exec', '-T', 'a2a-launcher', 'bun', 'scripts/public-local-launch.ts']); break
    case 'verify': {
      const response = await fetch(new URL('/api/presence', config.portalUrl), { signal: AbortSignal.timeout(config.requestTimeoutMs) })
      if (!response.ok) throw new Error('public_local_portal_unreachable')
      const inspection = spawnSync('docker', ['inspect', config.peerContainer], {
        encoding: 'utf8', timeout: config.commandTimeoutMs, maxBuffer: config.commandOutputBytes,
      })
      if (inspection.status !== 0) throw new Error('public_local_peer_container_missing')
      verifyLocalPeer(config, await response.json(), JSON.parse(inspection.stdout))
      console.log('Verified full local peer: presence, pinned image, shim tools, write access, workspace and GPUs');
      break
    }
    case 'down':
      await stopLocalWorkers(config, { target, stopCompose: (workerServices) => {
        // Redis must remain available to clear verified work-free drain/lifecycle
        // records after the workers stop, before the bus and network are removed.
        // A core target may share a project/bus with full-stack static peers.
        // Include exactly those peers whose current lifecycle guarded this stop.
        const selected = config.targets[target]
        const services = { ...selected.services, ...Object.fromEntries(workerServices
          .map(name => [name, config.targets['full-codex'].services[name]])) }
        const stoppingConfig = { ...config, targets: { ...config.targets,
          [target]: { ...selected, services },
        } }
        const stoppedNames = Object.keys(services).filter(name => name !== 'redis')
        if (stoppedNames.length) compose(['stop', ...stoppedNames], stoppingConfig)
      } })
      compose(['down'])
      break
    default: throw new Error('public_local_bad_command')
  }
} finally { consumer.close() }
