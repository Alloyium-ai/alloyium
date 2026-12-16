#!/usr/bin/env bun
import { hostname } from 'node:os'
import { exitServiceFailure } from '../src/companion/companion_failure.ts'
import { openTunnelBootstrap } from '../src/companion/tunnel_bootstrap.ts'
import { canonicalAlloyiumHostId } from '../deployment_contract.ts'
import { readTunnelShimConfig, verifyTunnelShimArtifact, writeTunnelShimCapsule } from '../src/companion/tunnel_shim_config.ts'
import { readLifecycle, requireRestartSafe, writeLifecycle } from '../src/companion/companion_lifecycle.ts'

/** Registry package entrypoint: verified config to private live IPC to existing Rust shim. */
export async function tunnelStdioMain(args: string[]): Promise<void> {
  if (args.length === 1 && args[0] === '--help') { process.stdout.write('tunnel-stdio --bootstrap <secret-file> [--lifecycle-file <private-file>]\n'); return }
  if (![2, 4].includes(args.length) || args[0] !== '--bootstrap' || !args[1] || args[1].startsWith('--')
    || args.length === 4 && (args[2] !== '--lifecycle-file' || !args[3] || args[3].startsWith('--'))) throw new Error('tunnel_stdio_argument_invalid')
  const lifecycleFile = args[3]
  if (lifecycleFile) {
    if (await readLifecycle(lifecycleFile) !== 'starting') await requireRestartSafe(lifecycleFile)
    await writeLifecycle(lifecycleFile, 'running')
  }
  const context = await openTunnelBootstrap(args[1], undefined, { requireLiveSourceObservation: true })
  const input = { ...context, peerId: context.subject, physicalHost: canonicalAlloyiumHostId(hostname()) }
  let stopped = false
  const stop = new AbortController()
  try {
    let selected = await readTunnelShimConfig(input)
    await verifyTunnelShimArtifact(selected.settings)
    const capsuleFile = context.capsuleFile
    if (!capsuleFile) throw new Error('tunnel_stdio_capsule_required')
    const artifact = JSON.stringify([selected.settings.artifact.path, selected.settings.artifact.sha256_fingerprint])
    await writeTunnelShimCapsule(capsuleFile, selected.capsule)
    const child = Bun.spawn([selected.settings.artifact.path, '--tunnel-config', capsuleFile], { env: {}, stdin: 'pipe', stdout: 'pipe', stderr: 'pipe' })
    let unresolved = false
    let draining = false
    const stderr = (async () => {
      let tail = ''
      for await (const chunk of child.stderr) {
        // The shim emits fixed error codes. Forward no arbitrary upstream payload.
        tail = (tail + new TextDecoder().decode(chunk)).slice(-256)
        if (tail.includes('tunnel_drain_unresolved')) unresolved = true
      }
    })()
    const reader = Bun.stdin.stream().getReader()
    const refresh = (async () => {
      while (!stopped) {
        await new Promise<void>(resolve => {
          const finish = () => { clearTimeout(timer); stop.signal.removeEventListener('abort', finish); resolve() }
          const timer = setTimeout(finish, selected.settings.limits.poll_ms)
          stop.signal.addEventListener('abort', finish, { once: true })
        })
        if (stopped) break
        if (lifecycleFile && await readLifecycle(lifecycleFile) === 'drain_requested') {
          draining = true
          await writeLifecycle(lifecycleFile, 'draining')
          await writeTunnelShimCapsule(capsuleFile, { revoked: true })
          await reader.cancel()
          break
        }
        try {
          const next = await readTunnelShimConfig(input)
          // An installed binary change belongs to a drained owner deployment,
          // while timers, queues, endpoints and grants update in this process.
          if (JSON.stringify([next.settings.artifact.path, next.settings.artifact.sha256_fingerprint]) !== artifact) throw new Error('tunnel_stdio_release_changed')
          await writeTunnelShimCapsule(capsuleFile, next.capsule)
          selected = next
        } catch {
          await writeTunnelShimCapsule(capsuleFile, { revoked: true })
          process.stderr.write('{"event":"tunnel_config_denied"}\n')
        }
      }
    })()
    // Observe failures immediately; the awaited cleanup below still reports them.
    void refresh.catch(error => exitServiceFailure(error, 'tunnel_stdio_failed'))
    const pump = (async () => {
      try { while (true) { const next = await reader.read(); if (next.done) break; child.stdin.write(next.value); await child.stdin.flush() } }
      finally { await child.stdin.end() }
    })()
    void pump.catch(() => {})
    const output = Bun.stdout.writer()
    for await (const chunk of child.stdout) { output.write(chunk); await output.flush() }
    const code = await child.exited
    await stderr
    stopped = true; stop.abort()
    await writeTunnelShimCapsule(capsuleFile, { revoked: true })
    // EOF owns shutdown; no signal-based restart or replay of a working call.
    await refresh
    if (lifecycleFile) {
      // Only successful EOF drain proves all admitted downstream calls settled.
      const previous = await readLifecycle(lifecycleFile)
      await writeLifecycle(lifecycleFile, code === 0 && draining && !unresolved && previous !== 'tunnel_drain_unresolved' ? 'drained' : 'tunnel_drain_unresolved')
    }
    if (code !== 0) throw new Error(unresolved ? 'tunnel_drain_unresolved' : 'tunnel_stdio_child_failed')
  } catch (error) {
    if (lifecycleFile) await writeLifecycle(lifecycleFile, 'tunnel_drain_unresolved')
    throw error
  } finally { stopped = true; stop.abort(); context.redis.close() }
}
if (import.meta.main) tunnelStdioMain(process.argv.slice(2)).catch(error => exitServiceFailure(error, 'tunnel_stdio_failed'))
