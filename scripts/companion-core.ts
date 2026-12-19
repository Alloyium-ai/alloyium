#!/usr/bin/env bun
import { writeSync } from 'node:fs'
import { lifecycleStalePrefix, lifecycleSummary, ownerServingAs, reportLifecycle, writeLifecycle } from '../src/companion/companion_lifecycle.ts'
import { evidenceHealth } from '../src/companion/companion_evidence.ts'
import { dirname } from 'node:path'
import { serviceFailureCode } from '../src/companion/companion_failure.ts'

/** Dedicated image entrypoint. A marker of an ended owner moves aside; every other unsafe marker holds the start in process. */
export async function coreContainerMain(args: string[]): Promise<void> {
  if ((args.length === 2 || args.length === 3 || args.length === 4) && args[0] === '--health') {
    // Health is the readiness of one process: by default the init process of this container, which is this entrypoint.
    // A fixture names the process that it started. A marker or a lock of another process never makes this command pass.
    const pid = args.length === 3 ? Number(args[2]) : 1
    // The bootstrap form reads live signed bounds. Numeric bounds support isolated health fixtures.
    // A failed settings or evidence read fails health. Valid evidence states do not change owner readiness.
    if (args.length === 4) {
      let bounds: { warn_bytes: number; max_bytes: number }
      if (args[2] === '--bootstrap') {
        // While PID 1 is establishing its signed floor, probing that same store races it
        // and may leave a lock if Docker kills a slow probe. A marker can only deny here.
        const marker = await lifecycleSummary(args[1]!)
        writeSync(1, JSON.stringify({ event: 'companion_core_probe', ...marker }) + '\n')
        if (marker.state !== 'running') throw new Error('companion_core_not_running')
        const { openContainerCore } = await import('../src/companion/companion_container.ts')
        const { openCompanionCoreReader } = await import('../src/companion/companion_core_runtime_config.ts')
        const config = await openContainerCore(args[3]!)
        if (config.core_lifecycle !== args[1]) throw new Error('companion_core_lifecycle_binding')
        const reader = await openCompanionCoreReader(config)
        try { bounds = await reader.evidence() } finally { reader.close() }
      } else bounds = { warn_bytes: Number(args[2]), max_bytes: Number(args[3]) }
      const line = await evidenceHealth('core', dirname(args[1]!), lifecycleStalePrefix(args[1]!), bounds.warn_bytes, bounds.max_bytes)
      writeSync(1, `${JSON.stringify(line)}\n`)
    }
    // A value that is no process number equals no recorded owner.
    if (!await ownerServingAs(args[1]!, pid)) throw new Error('companion_core_unhealthy')
    return
  }
  if (args.length !== 1) throw new Error('companion_argument_invalid')
  // A health probe must not load the server, integration adapters or their startup hooks.
  const { runA2ACore } = await import('../a2a_core.ts')
  const { containerCoreEnv, openContainerCore, ownCoreLifecycle, startContainerCore, writeCoreTunnelBootstrap } =
    await import('../src/companion/companion_container.ts')
  const { openCompanionCoreReader, readCoreStartupProjection } = await import('../src/companion/companion_core_runtime_config.ts')
  const { openEventStore } = await import('../src/companion/companion_events_store.ts')
  const { CompanionEvents } = await import('../src/companion/companion_events.ts')
  const config = await openContainerCore(args[0]!)
  process.umask(0o077)
  Object.assign(process.env, containerCoreEnv(config))
  let stopping = false
  const core = (async () => {
    const reader = await openCompanionCoreReader(config)
    try {
      await readCoreStartupProjection(reader.evidence, () => stopping)
      await ownCoreLifecycle(config, { report: reportLifecycle, stopped: () => stopping, evidence: () => reader.evidence() })
      await writeCoreTunnelBootstrap(config)
      // Authority is a preflight read. No service intent or connection starts before it succeeds.
      const initial = await readCoreStartupProjection(async () => {
        await reader.read()
        return reader.policy()
      }, () => stopping)
      const store = await openEventStore(`${config.private_dir}/core/a2a-inbox.sqlite3`, `${config.private_dir}/core/mcp-events.key`)
      const events = new CompanionEvents(config.peer_id, store, async () => (await reader.policy()).value,
        undefined, Date.now, initial.value.events?.poll_ms ?? initial.value.limits.catalog_poll_ms)
      try {
        const service = await startContainerCore(config, () => runA2ACore(`${config.socket_dir}/core.sock`,
          { companionCoreReader: reader, companionEvents: events, companionInboxStore: store.inbox }))
        events.start()
        return { async stop() { try { await service.stop() } finally { await events.stop() } } }
      } catch (error) { await events.stop(); throw error }
    } catch (error) { reader.close(); throw error }
  })()
  const stopAfterStartup = () => {
    if (stopping) return
    stopping = true
    void core.then(service => {
      void service.stop().then(() => process.exit(0)).catch(async () => {
        await writeLifecycle(config.core_lifecycle, 'tunnel_drain_unresolved')
        process.stderr.write('{"error":"tunnel_drain_unresolved"}\n')
        // Docker's eventual kill preserves this marker. The next start moves it aside after this process ends.
      })
    }, () => {}) // Failed startup keeps its original error and persistent evidence.
  }
  // startContainerCore yields before startup. Register shutdown before it publishes running.
  for (const signal of ['SIGTERM', 'SIGINT'] as const) process.on(signal, stopAfterStartup)
  try { await core } catch (error) {
    for (const signal of ['SIGTERM', 'SIGINT'] as const) process.off(signal, stopAfterStartup)
    throw error
  }
}
if (import.meta.main) {
  const args = process.argv.slice(2)
  try {
    await coreContainerMain(args)
    // Probes are one-shot even if a library retained a timer or socket.
    if (args[0] === '--health') process.exit(0)
  } catch (error) {
    const cause = serviceFailureCode(error, 'companion_core_failed')
    writeSync(2, JSON.stringify({ error: 'companion_core_preflight_failed', cause }) + '\n')
    process.exit(1)
  }
}
