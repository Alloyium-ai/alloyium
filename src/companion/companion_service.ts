import { z } from 'zod'
import { hostname } from 'node:os'
import { mkdir, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { absolutePath, digest, readClientManifest, readInstallManifest, safePath, verifyPackage, type ClientManifest } from './companion_package.ts'
import { openTunnelBootstrap } from './tunnel_bootstrap.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { canonicalAlloyiumHostId, DEPLOYMENT_DEFINITIONS, LOCAL_COMPANION } from '../../deployment_contract.ts'
import { readClientSettings, renderClientProfile, type ClientSelection } from './companion_runtime_config.ts'
import { readLifecycle, requestDrain, requireRestartSafe, writeLifecycle } from './companion_lifecycle.ts'
import { writeTunnelPrivateFile } from './tunnel_shim_config.ts'

const serviceBootstrapSchema = z.strictObject({ schema: z.literal('alloyium.companion.service-bootstrap.v1'),
  package_dir: absolutePath, manifest_sha256: digest, tunnel_bootstrap_file: absolutePath })
export type Service = { selection: ClientSelection; manifest: ClientManifest }

/** Retain only the transport process during a bounded source transition. Calls still require fresh policy. */
export function clientMustDrain(error: unknown, authorizedUntil: number, now = Date.now()): boolean {
  const transient = error instanceof Error && ['companion_projection_unavailable', 'tunnel_projection_unavailable',
    'tunnel_shim_projection_unavailable', 'tunnel_shim_policy_changed', 'companion_revision_transition'].includes(error.message)
  return !transient || now >= authorizedUntil
}

/** Verify the immutable package and fresh private consumer before every service action. */
export async function openService(file: string, verifyArtifacts = true, role: 'host' | 'client' = 'host'): Promise<Service> {
  await safePath(file)
  const bootstrap = serviceBootstrapSchema.parse(JSON.parse(await readTunnelSecretFile(file)))
  const readManifest = role === 'client' ? readClientManifest : readInstallManifest
  const manifest = await readManifest(bootstrap.package_dir, bootstrap.manifest_sha256)
  if (verifyArtifacts) await verifyPackage(bootstrap.package_dir, manifest)
  const context = await openTunnelBootstrap(bootstrap.tunnel_bootstrap_file, undefined, { requireLiveSourceObservation: true })
  try {
    const selection = await readClientSettings({ ...context, peerId: context.subject, physicalHost: canonicalAlloyiumHostId(hostname()) })
    if (selection.settings.package_dir !== bootstrap.package_dir || selection.settings.source_sha !== manifest.source_sha
      || selection.settings.bootstrap_file !== bootstrap.tunnel_bootstrap_file) throw new Error('companion_release_binding')
    await validatePrivatePaths(selection, role)
    if (selection.valid_until_ms <= Date.now()) throw new Error('companion_projection_unavailable')
    return { selection, manifest }
  } finally { context.redis.close() }
}

export async function validatePrivatePaths({ settings }: ClientSelection, role: 'host' | 'client' = 'host'): Promise<void> {
  const roots = role === 'client'
    ? [`${settings.core.private_dir}/peer`, `${settings.core.private_dir}/client`, `${settings.core.private_dir}/audit`,
      `${settings.core.private_dir}/state/client`, `${settings.core.private_dir}/state/core`, settings.core.socket_dir, settings.temp_dir]
    : [settings.core.private_dir, `${settings.core.private_dir}/core`, `${settings.core.private_dir}/audit`,
      settings.core.socket_dir, settings.temp_dir, settings.core.temp_dir]
  for (const root of roots) {
    await safePath(root)
    const info = await stat(root)
    if (!info.isDirectory() || info.uid !== process.getuid?.() || info.mode & 0o077) throw new Error('companion_private_directory')
  }
  const references = [settings.bootstrap_file, settings.control_plane.access_file,
    ...(role === 'host' ? [settings.core.bootstrap_file, settings.core.signing_key_file] : [])]
  for (const path of references) {
    await safePath(path)
    const info = await stat(path)
    if (!info.isFile() || info.uid !== process.getuid?.() || info.mode & 0o077) throw new Error('companion_private_reference')
  }
  const peer = JSON.parse(await readTunnelSecretFile(settings.bootstrap_file))
  const core = role === 'host' ? JSON.parse(await readTunnelSecretFile(settings.core.bootstrap_file)) : null
  if (peer.deployment_id !== 'dev' || peer.redis_url !== DEPLOYMENT_DEFINITIONS.dev.redisUrl
    || peer.subject !== settings.peer_id || core && (core.requester_id !== settings.core.agent_id
    || core.deployment_id !== 'dev' || core.redis_url !== peer.redis_url)) throw new Error('companion_core_consumer')
  for (const value of core ? [core, peer] : [peer]) {
    for (const key of ['trust_file', 'state_file', 'state_key_file', 'anchor_file', 'anchor_key_file']) {
      const consumerDir = value === core ? 'core' : 'peer'
      if (typeof value[key] !== 'string' || !value[key].startsWith(`${settings.core.private_dir}/${consumerDir}/`)) throw new Error('companion_consumer_reference')
      await safePath(value[key])
      const info = await stat(value[key])
      if (!info.isFile() || info.uid !== process.getuid?.() || info.mode & 0o077) throw new Error('companion_consumer_reference')
    }
  }
  for (const key of ['state_file', 'state_key_file', 'anchor_file', 'anchor_key_file']) {
    if (core && core[key] === peer[key]) throw new Error('companion_consumer_shared')
  }
  if (!peer.capsule_file?.startsWith(`${settings.core.private_dir}/peer/`)) throw new Error('companion_consumer_reference')
}

/** Keep permanent service commands outside checkouts and refuse automatic replay after a crash. */
export function renderServiceUnits(selection: ClientSelection, serviceBootstrap: string): Record<string, string> {
  absolutePath.parse(serviceBootstrap)
  const { settings } = selection
  const binary = `${settings.package_dir}/bin/companion`
  const common = (resources: { cpus: number; memory_bytes: number; pids_limit: number }) => `[Service]\nType=simple\nUser=${settings.core.user_id}\nGroup=${settings.core.group_id}\nUMask=0077\nRestart=no\nKillMode=none\nSendSIGKILL=no\nTimeoutStopSec=${Math.ceil(settings.lifecycle.drain_timeout_ms / 1000)}\nCPUQuota=${resources.cpus * 100}%\nMemoryMax=${resources.memory_bytes}\nTasksMax=${resources.pids_limit}\nNoNewPrivileges=yes\nProtectSystem=strict\nProtectHome=read-only\nReadOnlyPaths=${settings.package_dir}\nReadWritePaths=${settings.core.private_dir} ${settings.core.socket_dir}\nPrivateDevices=yes\nRestrictSUIDSGID=yes\nExecStartPre=${binary} preflight ${serviceBootstrap}\n`
  const core = `[Unit]\nDescription=Dedicated Companion core\nAfter=network-online.target docker.service\nWants=network-online.target\nRequires=docker.service\n\n${common(settings.core)}ExecStart=${binary} core ${serviceBootstrap}\nExecStop=${binary} stop-core ${serviceBootstrap}\n\n[Install]\nWantedBy=multi-user.target\n`
  const client = `[Unit]\nDescription=Companion private tunnel client\nAfter=network-online.target alloyium-companion-core.service\nRequires=alloyium-companion-core.service\n\n${common(settings.client_resources)}ExecStart=${binary} client ${serviceBootstrap}\nExecStop=${binary} drain ${serviceBootstrap}\n\n[Install]\nWantedBy=multi-user.target\n`
  return { 'alloyium-companion-core.service': core, 'alloyium-companion-tunnel.service': client }
}

async function bounded<T>(work: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout>
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('tunnel_drain_unresolved')), timeoutMs)
    })])
  } finally { clearTimeout(timer!) }
}

async function command(args: string[], timeoutMs: number): Promise<string> {
  const child = Bun.spawn(args, { env: { PATH: '/usr/bin:/bin' }, stdin: 'ignore', stdout: 'pipe', stderr: 'ignore' })
  const completed = (async () => {
    const output = await new Response(child.stdout).text()
    if (await child.exited !== 0) throw new Error('companion_service_command_failed')
    return output.trim()
  })()
  // This is the CLI process only. The dedicated container receives no timeout kill here.
  try { return await bounded(completed, timeoutMs) }
  catch (error) { child.kill('SIGTERM'); throw error }
}

async function verifyCoreImage(service: Service): Promise<void> {
  if (service.manifest.schema !== 'alloyium.companion.install.v1') throw new Error('companion_registry_required')
  const timeout = service.selection.settings.lifecycle.drain_timeout_ms
  await command(['docker', 'pull', service.manifest.core_image], timeout)
  const label = await command(['docker', 'image', 'inspect', service.manifest.core_image, '--format', '{{index .Config.Labels "org.opencontainers.image.revision"}}'], timeout)
  if (label !== service.manifest.core_source_sha) throw new Error('companion_core_source')
}

async function runCore(service: Service): Promise<void> {
  if (service.manifest.schema !== 'alloyium.companion.install.v1') throw new Error('companion_registry_required')
  const { settings } = service.selection
  await requireRestartSafe(settings.lifecycle_file)
  await verifyCoreImage(service)
  const definition = DEPLOYMENT_DEFINITIONS.dev
  const env = { ...definition.namespace, ALLOYIUM_CONTRACT_REQUIRED: '1', ALLOYIUM_DEPLOYMENT_ID: 'dev',
    ALLOYIUM_BUS_ID: definition.busId, ALLOYIUM_HOST_ID: settings.core.host_id, NATS_URL: definition.natsUrl,
    REDIS_URL: definition.redisUrl, A2A_CORE_AGENT_ID: settings.core.agent_id,
    A2A_CORE_SIGNING_KEY: settings.core.signing_key_file, RUNTIME_CONFIG_BOOTSTRAP_FILE: settings.core.bootstrap_file,
    A2A_UDS_SOCKET_PATH: `${settings.core.socket_dir}/core.sock`, TMPDIR: settings.core.temp_dir }
  const child = Bun.spawn(['docker', 'run', '--rm', '--name', 'alloyium-companion-core', '--network', 'host',
    '--read-only', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--user', `${settings.core.user_id}:${settings.core.group_id}`,
    '--cpus', String(settings.core.cpus), '--memory', String(settings.core.memory_bytes), '--pids-limit', String(settings.core.pids_limit),
    '--mount', `type=bind,src=${settings.core.private_dir}/core,dst=${settings.core.private_dir}/core`,
    '--mount', `type=bind,src=${settings.core.private_dir}/audit,dst=${settings.core.private_dir}/audit,readonly`,
    '--mount', `type=bind,src=${settings.core.socket_dir},dst=${settings.core.socket_dir}`,
    ...Object.entries(env).flatMap(([key, value]) => ['--env', `${key}=${value}`]), service.manifest.core_image],
    { env: { PATH: '/usr/bin:/bin' }, stdin: 'ignore', stdout: 'ignore', stderr: 'ignore' })
  if (await child.exited !== 0) {
    await writeLifecycle(settings.lifecycle_file, 'tunnel_drain_unresolved')
    throw new Error('companion_core_exit')
  }
}

export async function runClient(service: Service, bootstrap: string, role: 'host' | 'client' = 'host'): Promise<void> {
  const { selection } = service
  const { settings } = selection
  if (!selection.enabled) throw new Error('companion_activation_disabled')
  await requireRestartSafe(settings.lifecycle_file)
  const rendered = renderClientProfile(settings)
  let authorizedUntil = selection.valid_until_ms
  await writeTunnelPrivateFile(settings.profile_file, rendered.profile)
  await writeTunnelPrivateFile(settings.evidence_file, JSON.stringify({ source_sha: service.manifest.source_sha, revision: selection.revision,
    projection_sha256: selection.projection_sha256, profile_sha256: rendered.sha256, settings_sha256: rendered.settings_sha256 }))
  await writeLifecycle(settings.lifecycle_file, 'starting')
  const child = Bun.spawn([`${settings.package_dir}/bin/tunnel-client`, 'run', '--profile-file', settings.profile_file], {
    // tunnel-client inherits this allowlist into the tunnel-stdio command.
    env: { PATH: '/usr/bin:/bin', TMPDIR: settings.temp_dir, HOME: settings.core.private_dir,
      ...(LOCAL_COMPANION ? { ALLOYIUM_COMPANION_LOCAL: '1' } : {}) },
    stdin: 'ignore', stdout: 'ignore', stderr: 'ignore',
  })
  let exited = false
  void child.exited.then(() => { exited = true })
  // Docker signals the supervisor. EOF drain closes admission before the child stops.
  const stop = () => { void requestDrain(settings.lifecycle_file, settings.lifecycle).catch(() => {}) }
  for (const signal of ['SIGTERM', 'SIGINT'] as const) process.on(signal, stop)
  try { while (!exited) {
    await Bun.sleep(settings.lifecycle.poll_ms)
    if (await readLifecycle(settings.lifecycle_file) === 'drained') {
      child.kill('SIGTERM')
      break
    }
    try {
      // Startup verifies the immutable payload. Polling reads the small pinned manifest and fresh projection.
      const fresh = await openService(bootstrap, false, role)
      authorizedUntil = fresh.selection.valid_until_ms
      const next = renderClientProfile(fresh.selection.settings)
      // Upstream v0.0.16 loads profile and secrets at startup. Never fabricate live reload.
      if (!fresh.selection.enabled || next.settings_sha256 !== rendered.settings_sha256) await requestDrain(settings.lifecycle_file, settings.lifecycle)
    } catch (error) {
      const state = await readLifecycle(settings.lifecycle_file)
      if (state === 'running' && clientMustDrain(error, authorizedUntil)) await requestDrain(settings.lifecycle_file, settings.lifecycle)
      if (state === 'tunnel_drain_unresolved') throw new Error('tunnel_drain_unresolved')
    }
  }
  await bounded(child.exited, settings.lifecycle.drain_timeout_ms)
  if (await readLifecycle(settings.lifecycle_file) !== 'drained') {
    await writeLifecycle(settings.lifecycle_file, 'tunnel_drain_unresolved')
    throw new Error('tunnel_drain_unresolved')
  }
  } finally { for (const signal of ['SIGTERM', 'SIGINT'] as const) process.off(signal, stop) }
}

/** The CLI never calls doctor, provisions a peer, enables units, or changes a grant. */
export async function serviceMain(action: string, bootstrap: string, output?: string): Promise<void> {
  const service = await openService(bootstrap)
  const { selection } = service
  const { settings } = selection
  if (action === 'drain') {
    if (selection.enabled) throw new Error('companion_disable_revision_required')
    await requestDrain(settings.lifecycle_file, settings.lifecycle)
  } else if (action === 'stop-core') {
    if (selection.enabled || await readLifecycle(settings.lifecycle_file) !== 'drained') throw new Error('tunnel_drain_unresolved')
    await command(['docker', 'stop', '--time', String(settings.core.stop_timeout_sec), 'alloyium-companion-core'], settings.lifecycle.drain_timeout_ms)
  } else if (action === 'preflight') {
    await requireRestartSafe(settings.lifecycle_file)
  } else if (action === 'core') await runCore(service)
  else if (action === 'client') await runClient(service, bootstrap)
  else if (action === 'render-units' && output) {
    if (selection.enabled) throw new Error('companion_disable_revision_required')
    await safePath(output)
    await mkdir(output, { recursive: true, mode: 0o700 })
    for (const [name, contents] of Object.entries(renderServiceUnits(selection, bootstrap))) {
      await writeFile(join(output, name), contents, { flag: 'wx', mode: 0o600 })
    }
  } else throw new Error('companion_argument_invalid')
}
