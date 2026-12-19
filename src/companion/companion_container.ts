import { z } from 'zod'
import { companionHealthPollAge } from './companion_health.ts'
import { hostname } from 'node:os'
import { stat } from 'node:fs/promises'
import { stringify } from 'yaml'
import { absolutePath, digest, safePath, sourceSha, type InstallManifest } from './companion_package.ts'
import { canonicalAlloyiumHostId, DEPLOYMENT_DEFINITIONS } from '../../deployment_contract.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { ownerServing, ownerUnsettled, ownLifecycle, reportLifecycle, requireRestartSafe, waitForLifecycle, waitForRestartSafe, writeLifecycle,
  type LifecycleWait } from './companion_lifecycle.ts'
import { openService, runClient } from './companion_service.ts'
import type { ClientSelection, ClientSettings } from './companion_runtime_config.ts'
import { composeCompletionSchema, type ComposeCompletion } from './companion_container_release.ts'
import { writeTunnelPrivateFile } from './tunnel_shim_config.ts'
import { lifecycleEvidence, lifecycleEvidenceSchema } from './companion_evidence.ts'

const coreBootstrapSchema = z.strictObject({ schema: z.literal('alloyium.companion.container-core.v1'),
  source_sha: sourceSha, host_id: z.literal('nodeb'), peer_id: z.string().regex(/^companion-[a-z0-9-]+$/), agent_id: z.string().regex(/^a2a-core-companion-[a-z0-9-]+$/),
  user_id: z.number().int().positive(), group_id: z.number().int().positive(), private_dir: absolutePath,
  bootstrap_file: absolutePath, signing_key_file: absolutePath, socket_dir: absolutePath, temp_dir: absolutePath,
  receiver: z.strictObject({ signing_key_file: absolutePath, max_deliver: z.literal(-1) }).optional(),
  client_lifecycle: absolutePath, client_drain: z.strictObject({ poll_ms: z.number().int().positive().max(2_147_483_647),
    drain_timeout_ms: z.number().int().positive().max(2_147_483_647) }), evidence: lifecycleEvidenceSchema,
  core_lifecycle: absolutePath, stop_timeout_sec: z.number().int().positive() })
export type ContainerCoreBootstrap = z.infer<typeof coreBootstrapSchema>

/** Container paths prevent a shared mount from exposing another role's credentials. */
export function validateContainerSettings(settings: ClientSettings): void {
  const root = settings.core.private_dir
  if (settings.core.host_id !== 'nodeb' || settings.lifecycle_file !== `${root}/state/client/lifecycle.json`
    || !settings.evidence_file.startsWith(`${root}/client/`)
    || settings.core.stop_timeout_sec * 1000 <= settings.lifecycle.drain_timeout_ms) throw new Error('companion_container_settings')
}

export function containerCoreBootstrap(settings: ClientSettings): ContainerCoreBootstrap {
  validateContainerSettings(settings)
  return coreBootstrapSchema.parse({ schema: 'alloyium.companion.container-core.v1', source_sha: settings.source_sha, peer_id: settings.peer_id,
    ...Object.fromEntries(['host_id', 'agent_id', 'user_id', 'group_id', 'private_dir', 'bootstrap_file',
      'signing_key_file', 'socket_dir', 'temp_dir', 'stop_timeout_sec'].map(key => [key, settings.core[key as keyof typeof settings.core]])),
    // Bind identity and durable-delivery invariants. Cache and backoff remain live operational settings.
    ...(settings.core.receiver ? { receiver: { signing_key_file: settings.core.receiver.signing_key_file,
      max_deliver: settings.core.receiver.max_deliver } } : {}),
    client_lifecycle: settings.lifecycle_file, client_drain: { poll_ms: settings.lifecycle.poll_ms, drain_timeout_ms: settings.lifecycle.drain_timeout_ms },
    evidence: settings.lifecycle.evidence, core_lifecycle: `${settings.core.private_dir}/state/core/lifecycle.json` })
}

async function privateDirectory(path: string): Promise<void> {
  await safePath(path)
  const info = await stat(path)
  if (!info.isDirectory() || info.uid !== process.getuid?.() || info.mode & 0o077) throw new Error('companion_private_directory')
}

/** Validate only the core consumer. This path reads no peer seed or upstream credential. */
export async function openContainerCore(file: string, env = process.env): Promise<ContainerCoreBootstrap> {
  await safePath(file)
  const value = JSON.parse(await readTunnelSecretFile(file))
  lifecycleEvidence(value?.evidence)
  const config = coreBootstrapSchema.parse(value)
  const root = config.private_dir
  if (!/^\/home\/[^/]+\/\.config\/alloyium\/companion$/.test(root)
    || config.source_sha !== env.COMPANION_SOURCE_SHA || config.host_id !== canonicalAlloyiumHostId(hostname())
    || config.user_id !== process.getuid?.() || config.group_id !== process.getgid?.()
    || ![config.bootstrap_file, config.signing_key_file, config.temp_dir].every(path => path.startsWith(`${root}/core/`))
    || config.stop_timeout_sec * 1000 <= config.client_drain.drain_timeout_ms
    || config.client_lifecycle !== `${root}/state/client/lifecycle.json` || config.core_lifecycle !== `${root}/state/core/lifecycle.json`
    || !/^\/home\/[^/]+\/\.run\/alloyium\/dev\/companion-core$/.test(config.socket_dir)) throw new Error('companion_container_core_binding')
  for (const path of [`${root}/core`, `${root}/audit`, `${root}/state/client`, `${root}/state/core`, config.temp_dir, config.socket_dir]) await privateDirectory(path)
  const bootstrap = JSON.parse(await readTunnelSecretFile(config.bootstrap_file))
  if (bootstrap.requester_id !== config.agent_id || bootstrap.deployment_id !== 'dev'
    || bootstrap.redis_url !== DEPLOYMENT_DEFINITIONS.dev.redisUrl) throw new Error('companion_core_consumer')
  for (const key of ['trust_file', 'state_file', 'state_key_file', 'anchor_file', 'anchor_key_file']) {
    if (typeof bootstrap[key] !== 'string' || !bootstrap[key].startsWith(`${root}/core/`)) throw new Error('companion_consumer_reference')
    await safePath(bootstrap[key]); await readTunnelSecretFile(bootstrap[key])
  }
  await safePath(config.signing_key_file); await readTunnelSecretFile(config.signing_key_file)
  if (config.receiver) {
    if (!config.receiver.signing_key_file.startsWith(`${root}/peer/`) || config.receiver.signing_key_file === config.signing_key_file)
      throw new Error('companion_receiver_key_reference')
    await safePath(config.receiver.signing_key_file); await readTunnelSecretFile(config.receiver.signing_key_file)
  }
  return config
}

export function containerCoreEnv(config: ContainerCoreBootstrap): Record<string, string> {
  const definition = DEPLOYMENT_DEFINITIONS.dev
  return { PATH: '/usr/local/bin:/usr/bin:/bin', ...definition.namespace, ALLOYIUM_CONTRACT_REQUIRED: '1',
    ALLOYIUM_DEPLOYMENT_ID: 'dev', ALLOYIUM_BUS_ID: definition.busId, ALLOYIUM_HOST_ID: config.host_id,
    NATS_URL: definition.natsUrl, REDIS_URL: definition.redisUrl, A2A_CORE_AGENT_ID: config.agent_id,
    A2A_CORE_SIGNING_KEY: config.signing_key_file, RUNTIME_CONFIG_BOOTSTRAP_FILE: config.bootstrap_file,
    TUNNEL_CORE_BOOTSTRAP_FILE: `${config.private_dir}/core/tunnel-bootstrap.json`,
    A2A_UDS_SOCKET_PATH: `${config.socket_dir}/core.sock`, A2A_INBOX_DB: `${config.private_dir}/core/a2a-inbox.sqlite3`, TMPDIR: config.temp_dir }
}

/** Reuse the enrolled core consumer for tunnel policy validation without peer custody. */
export async function coreTunnelBootstrap(config: ContainerCoreBootstrap) {
  const bootstrap = JSON.parse(await readTunnelSecretFile(config.bootstrap_file))
  return { schema: 'alloyium.mcp.tunnel.bootstrap.v1',
    redis_url: bootstrap.redis_url, deployment_id: bootstrap.deployment_id, subject: bootstrap.requester_id, source_observation_required: true,
    ...Object.fromEntries(['trust_file', 'state_file', 'state_key_file', 'anchor_file', 'anchor_key_file'].map(key => [key, bootstrap[key]])) }
}

/** Write the core adapter only after lifecycle ownership succeeds. */
export async function writeCoreTunnelBootstrap(config: ContainerCoreBootstrap): Promise<void> {
  const file = `${config.private_dir}/core/tunnel-bootstrap.json`
  await safePath(file)
  await writeTunnelPrivateFile(file, JSON.stringify(await coreTunnelBootstrap(config)))
}

/** Take the core marker, then hold the start until the client is settled. Lifecycle state never ends this process. */
export async function ownCoreLifecycle(config: ContainerCoreBootstrap, wait: Omit<LifecycleWait, 'poll_ms'>): Promise<void> {
  const bounds = { ...wait, poll_ms: config.client_drain.poll_ms, evidence: wait.evidence ?? (() => lifecycleEvidence(config.evidence)) }
  // The core holds its admitted work in its own process. Its end ends that work.
  await ownLifecycle('core', config.core_lifecycle, true, bounds)
  await waitForLifecycle('core', () => ownerUnsettled(config.client_lifecycle), bounds)
}

/** Persist the crash marker before any core connection or operation can start. */
export async function startContainerCore(config: ContainerCoreBootstrap, start: () => Promise<{ stop(): Promise<void> }>): Promise<{ stop(): Promise<void> }> {
  await requireRestartSafe(config.core_lifecycle)
  if (await ownerUnsettled(config.client_lifecycle)) throw new Error('tunnel_drain_unresolved')
  await writeLifecycle(config.core_lifecycle, 'starting')
  const core = await start()
  await writeLifecycle(config.core_lifecycle, 'running')
  return { async stop() {
    await waitForRestartSafe(config.client_lifecycle, config.client_drain)
    await core.stop()
    await writeLifecycle(config.core_lifecycle, 'drained')
  } }
}

const coreLifecycleFile = (settings: ClientSettings): string => `${settings.core.private_dir}/state/core/lifecycle.json`

/**
 * Wait for a serving core, then take the client marker. `init` states that this process is the container init
 * process: only then does its end also end every child that held admitted work. Returns true after a wait.
 */
export async function ownClientLifecycle(settings: ClientSettings, init: boolean, wait: Omit<LifecycleWait, 'poll_ms'>): Promise<boolean> {
  const bounds = { ...wait, poll_ms: settings.lifecycle.poll_ms, evidence: wait.evidence ?? (() => lifecycleEvidence(settings.lifecycle.evidence)) }
  // The client takes its lock after the core serves. A waiting client then never blocks the core gate.
  const waited = await waitForLifecycle('client', async () => await ownerServing(coreLifecycleFile(settings)) ? null : 'companion_container_core_unavailable', bounds)
  return await ownLifecycle('client', settings.lifecycle_file, init, bounds) || waited
}

/** The settings that the container checks and the paths that its ownership covers. */
function containerBinding(settings: ClientSettings): string {
  validateContainerSettings(settings)
  if (settings.core.user_id !== process.getuid?.() || settings.core.group_id !== process.getgid?.()) throw new Error('companion_container_core_unavailable')
  return JSON.stringify([settings.lifecycle_file, coreLifecycleFile(settings), settings.core.private_dir, settings.core.user_id, settings.core.group_id])
}

export type ContainerClientParts = { openService: typeof openService; runClient: typeof runClient; init: boolean; report: LifecycleWait['report'] }

export async function containerClientMain(bootstrap: string, parts: Partial<ContainerClientParts> = {}): Promise<void> {
  const use: ContainerClientParts = { openService, runClient, init: process.pid === 1, report: reportLifecycle, ...parts }
  let service = await use.openService(bootstrap, true, 'client')
  const settings = service.selection.settings
  const binding = containerBinding(settings)
  // The kernel ignores an unhandled stop signal for a container init process. End a wait on the signal.
  let stopped = false
  const stop = () => { stopped = true }
  for (const signal of ['SIGTERM', 'SIGINT'] as const) process.on(signal, stop)
  let waited: boolean
  // The core wait can outlast the first settings snapshot. Read signed bounds at the first use and every later poll.
  const evidence = async () => lifecycleEvidence((await use.openService(bootstrap, false, 'client')).selection.settings.lifecycle.evidence)
  try { waited = await ownClientLifecycle(settings, use.init, { report: use.report, stopped: () => stopped, evidence }) }
  finally { for (const signal of ['SIGTERM', 'SIGINT'] as const) process.off(signal, stop) }
  if (waited) {
    // A wait can outlast the signed authority that this start read. Read it again before any client work.
    service = await use.openService(bootstrap, false, 'client')
    // The checks and the ownership above cover the first settings. Changed settings need a new start that checks and owns them.
    if (containerBinding(service.selection.settings) !== binding) throw new Error('companion_container_settings_changed')
  }
  await use.runClient(service, bootstrap, 'client')
}

/**
 * Process 1 of the client container. The client work returns after a drain: lost signed authority, changed
 * settings or a stop signal. The process then ends, also when a lock descriptor, a socket or a timer stays open.
 * Only the end of process 1 lets the restart policy start a new owner, which waits for the core and for fresh
 * signed settings. Docker takes no action on an unhealthy state. A failure reaches the caller, which exits 1.
 */
export async function runContainerClient(bootstrap: string, start: (bootstrap: string) => Promise<void> = containerClientMain,
  exit: (code: number) => never = code => process.exit(code)): Promise<never> {
  await start(bootstrap)
  // Exit code 0 is the POSIX success status: the drain settled every admitted call.
  return exit(0)
}

/** Render digest-only services. The owner supplies existing private bind directories. */
export function renderContainerCompose(selection: ClientSelection, manifest: InstallManifest, completion: ComposeCompletion,
  manifestSha256: string): string {
  digest.parse(manifestSha256); composeCompletionSchema.parse(completion)
  const { settings } = selection
  validateContainerSettings(settings)
  if (selection.enabled || completion.source_sha !== manifest.source_sha || settings.source_sha !== manifest.source_sha
    || completion.install_manifest_sha256 !== manifestSha256 || completion.core_image !== manifest.core_image
    || completion.service_archive_sha256 !== manifest.service_archive.sha256) throw new Error('companion_compose_release_binding')
  const root = settings.core.private_dir
  const mount = (path: string, readOnly = false) => ({ type: 'bind', source: path, target: path, read_only: readOnly, bind: { create_host_path: false } })
  const common = (bounds: { cpus: number; memory_bytes: number; pids_limit: number }) => ({
    hostname: 'nodeb', user: `${settings.core.user_id}:${settings.core.group_id}`, read_only: true,
    cap_drop: ['ALL'], security_opt: ['no-new-privileges:true'], restart: 'unless-stopped',
    cpus: bounds.cpus, mem_limit: bounds.memory_bytes, pids_limit: bounds.pids_limit,
    stop_signal: 'SIGTERM', stop_grace_period: `${settings.core.stop_timeout_sec}s`,
    logging: { driver: 'json-file', options: { 'max-size': '10m', 'max-file': '3' } },
  })
  return stringify({ name: 'alloyium-companion', services: {
    core: { ...common(settings.core), image: completion.core_image,
      entrypoint: ['bun', '/app/scripts/companion-core.ts'], command: [`${root}/core/container-bootstrap.json`],
      environment: { ...containerCoreEnv(containerCoreBootstrap(settings)), COMPANION_SOURCE_SHA: manifest.source_sha },
      volumes: [mount(`${root}/core`), mount(`${root}/audit`, true), mount(`${root}/state/core`),
        mount(`${root}/state/client`, true), mount(settings.core.socket_dir),
        ...(settings.core.receiver ? [mount(settings.core.receiver.signing_key_file, true)] : [])],
      // Process 1 must be the serving owner. The bootstrap lets health read the current signed evidence bounds.
      healthcheck: { test: ['CMD', 'bun', '/app/scripts/companion-core.ts', '--health', `${root}/state/core/lifecycle.json`,
        '--bootstrap', `${root}/core/container-bootstrap.json`], interval: '5s', timeout: '20s', start_period: '45s', retries: 6 },
    },
    client: { ...common(settings.client_resources), image: completion.client_image,
      environment: { COMPANION_SERVICE_BOOTSTRAP: `${root}/client/service-bootstrap.json` },
      depends_on: { core: { condition: 'service_healthy' } },
      healthcheck: { test: ['CMD', `${settings.package_dir}/bin/companion`, 'container-health', settings.bootstrap_file,
        `http://${settings.health_listen_addr}`, String(companionHealthPollAge(settings.control_plane.poll_timeout, settings.control_plane.poll_deadline_guardrail)),
        String(settings.lifecycle.poll_ms), settings.lifecycle_file], interval: `${settings.lifecycle.poll_ms * 5}ms`, timeout: `${settings.lifecycle.poll_ms * 2}ms`,
        start_period: `${settings.lifecycle.drain_timeout_ms}ms`, retries: Math.max(1, Math.ceil(settings.lifecycle.drain_timeout_ms / (settings.lifecycle.poll_ms * 5))) },
      volumes: [mount(`${root}/client`), mount(`${root}/peer`), mount(`${root}/audit`, true),
        mount(`${root}/state/client`), mount(`${root}/state/core`, true), mount(settings.core.socket_dir, true)],
    },
  } })
}
