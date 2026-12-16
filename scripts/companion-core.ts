#!/usr/bin/env bun
import { openCompanionCoreReader } from '../src/companion/companion_core_runtime_config.ts'
import { runA2ACore } from '../a2a_core.ts'
import { containerCoreEnv, openContainerCore, ownCoreLifecycle, startContainerCore, writeCoreTunnelBootstrap } from '../src/companion/companion_container.ts'
import { lifecycleStalePrefix, ownerServingAs, reportLifecycle, writeLifecycle } from '../src/companion/companion_lifecycle.ts'
import { evidenceHealth } from '../src/companion/companion_evidence.ts'
import { dirname } from 'node:path'
import { serviceFailureCode } from '../src/companion/companion_failure.ts'
import { openEventStore } from '../src/companion/companion_events_store.ts'
import { CompanionEvents } from '../src/companion/companion_events.ts'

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
        const reader = await openCompanionCoreReader(await openContainerCore(args[3]!))
        try { bounds = await reader.evidence() } finally { reader.close() }
      } else bounds = { warn_bytes: Number(args[2]), max_bytes: Number(args[3]) }
      const line = await evidenceHealth('core', dirname(args[1]!), lifecycleStalePrefix(args[1]!), bounds.warn_bytes, bounds.max_bytes)
      if (line) process.stdout.write(`${JSON.stringify(line)}\n`)
    }
    // A value that is no process number equals no recorded owner.
    if (!await ownerServingAs(args[1]!, pid)) throw new Error('companion_core_unhealthy')
    return
  }
  if (args.length !== 1) throw new Error('companion_argument_invalid')
  const config = await openContainerCore(args[0]!)
  process.umask(0o077)
  Object.assign(process.env, containerCoreEnv(config))
  let stopping = false
  const core = (async () => {
    const reader = await openCompanionCoreReader(config)
    try {
      // Fail boot preflight before the lifecycle wait can retry an unavailable signed source.
      await reader.evidence()
      await ownCoreLifecycle(config, { report: reportLifecycle, stopped: () => stopping, evidence: () => reader.evidence() })
      await writeCoreTunnelBootstrap(config)
      // Authority is a preflight read. No service intent or connection starts before it succeeds.
      await reader.read()
      const store = await openEventStore(`${config.private_dir}/core/a2a-inbox.sqlite3`, `${config.private_dir}/core/mcp-events.key`)
      const initial = await reader.policy()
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
if (import.meta.main) coreContainerMain(process.argv.slice(2)).catch(error => {
  // The cause is a fixed code. It never holds a path or an upstream message.
  process.stderr.write(`${JSON.stringify({ error: 'companion_core_preflight_failed', cause: serviceFailureCode(error, 'companion_core_failed') })}\n`)
  process.exitCode = 1
})
