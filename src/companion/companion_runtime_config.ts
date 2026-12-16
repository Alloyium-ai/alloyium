import { companionActivationAllowed } from './companion_discovery.ts'
import { z } from 'zod'
import { coreOperationsSchema } from '../runtime/core_operation_runtime_config.ts'
import { stringify } from 'yaml'
import { bindDirectRequester, canonicalJson, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { readTunnelPolicy, sha256 } from './tunnel_policy.ts'
import { readTunnelShimConfig } from './tunnel_shim_config.ts'
import { absolutePath, sourceSha } from './companion_package.ts'
import { isJobSiteTool, privateReference } from '../access/job_site_policy.ts'
import { validateCompanionSend } from './companion_send.ts'
import { lifecycleEvidence, lifecycleEvidenceSchema } from './companion_evidence.ts'

export const COMPANION_CLIENT_KEY = 'mcp.tunnel.client'
const positive = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
export const companionTransportLimitsSchema = z.strictObject({ max_send_bytes: positive })
const timer = positive.max(2_147_483_647)
const privateFile = absolutePath.refine(value => !value.startsWith('/opt/') && !value.startsWith('/tmp/'))
const duration = z.string().regex(/^[1-9][0-9]*(?:ms|s|m)$/)
export const clientSettingsSchema = z.strictObject({
  schema: z.literal('alloyium.companion.client.v1'), peer_id: z.string().regex(/^[a-z0-9-]{1,64}$/),
  source_sha: sourceSha, package_dir: absolutePath,
  package_fetch: z.strictObject({ access_file: privateFile, request_timeout_ms: timer,
    max_object_bytes: positive, max_access_bytes: positive }).optional(),
  control_plane: z.strictObject({ base_url: z.url().refine(value => { const url = new URL(value); return url.protocol === 'https:' && url.origin === value && !url.username && !url.password }),
    tunnel_id: z.string().regex(/^tunnel_[a-f0-9]{32}$/), access_file: privateFile,
    max_inflight_requests: positive.max(10000), poll_timeout: duration, poll_deadline_guardrail: duration }),
  mcp: z.strictObject({ connection_max_ttl: duration, max_concurrent_requests: positive }),
  health_listen_addr: z.string().regex(/^127\.0\.0\.1:(?:[1-9][0-9]{0,4})$/).refine(value => Number(value.split(':')[1]) <= 65535),
  log_level: z.enum(['debug', 'info', 'warn', 'error']),
  bootstrap_file: privateFile, profile_file: privateFile, evidence_file: privateFile, lifecycle_file: privateFile,
  pid_file: privateFile, temp_dir: privateFile,
  lifecycle: z.strictObject({ poll_ms: timer, drain_timeout_ms: timer, evidence: lifecycleEvidenceSchema }),
  client_resources: z.strictObject({ cpus: z.number().positive(), memory_bytes: positive, pids_limit: positive }),
  core: z.strictObject({ transport_auth: z.literal('none').optional(), transport_limits: companionTransportLimitsSchema.optional(),
    receiver: z.strictObject({ signing_key_file: privateFile, key_cache_ttl_sec: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
      max_deliver: z.literal(-1), nak_backoff_ms: timer }).optional(),
    operations: coreOperationsSchema.optional(), agent_id: z.string().regex(/^a2a-core-companion-[a-z0-9-]+$/), bootstrap_file: privateFile,
    signing_key_file: privateFile, private_dir: privateFile, socket_dir: privateFile,
    temp_dir: privateFile, host_id: z.string().regex(/^[a-z0-9-]{1,64}$/), user_id: z.number().int().positive(), group_id: z.number().int().positive(),
    cpus: z.number().positive(), memory_bytes: positive, pids_limit: positive, stop_timeout_sec: positive }),
}).superRefine((value, ctx) => {
  const fail = () => ctx.addIssue({ code: 'custom', message: 'companion_settings_binding' })
  if (value.package_dir !== `/opt/alloyium/companion/${value.source_sha}`) fail()
  const refs = [value.bootstrap_file, value.profile_file, value.evidence_file, value.lifecycle_file, value.pid_file,
    value.temp_dir, value.control_plane.access_file, value.core.bootstrap_file, value.core.signing_key_file, value.core.temp_dir]
  if (new Set(refs).size !== refs.length || refs.some(path => !path.startsWith(`${value.core.private_dir}/`))) fail()
  if (value.package_fetch && (!value.package_fetch.access_file.startsWith(`${value.core.private_dir}/package-reader/`)
    || refs.includes(value.package_fetch.access_file))) fail()
  if (!/^\/home\/[^/]+\/\.run\/alloyium\/dev\/companion-core$/.test(value.core.socket_dir)
    || !/^\/home\/[^/]+\/\.config\/alloyium\/companion$/.test(value.core.private_dir)) fail()
  if (![value.core.bootstrap_file, value.core.signing_key_file, value.core.temp_dir].every(path => path.startsWith(`${value.core.private_dir}/core/`))
    || ![value.control_plane.access_file, value.profile_file, value.pid_file, value.temp_dir].every(path => path.startsWith(`${value.core.private_dir}/client/`))
    || !value.bootstrap_file.startsWith(`${value.core.private_dir}/peer/`)) fail()
  if (value.core.receiver && (!value.core.receiver.signing_key_file.startsWith(`${value.core.private_dir}/peer/`)
    || refs.includes(value.core.receiver.signing_key_file))) fail()
})
export type ClientSettings = z.infer<typeof clientSettingsSchema>
// Public fingerprint references preserve the configuration store's secret policy.
// Raw Git hashes and tunnel IDs never enter arbitrary signed config strings.
const sourceFingerprint = z.string().regex(/^(?:[a-f0-9]{2}:){19}[a-f0-9]{2}$/)
const tunnelFingerprint = z.string().regex(/^(?:[a-f0-9]{2}:){15}[a-f0-9]{2}$/)
const { source_sha: _source, package_dir: _package, control_plane: _control, core: _core, ...projectionFields } = clientSettingsSchema.shape
const { tunnel_id: _tunnel, ...controlFields } = clientSettingsSchema.shape.control_plane.shape
const { signing_key_file: _identity, receiver: _receiver, ...coreFields } = clientSettingsSchema.shape.core.shape
const referenceParts = z.array(z.string().regex(/^[A-Za-z0-9_.-]+$/).refine(part => part !== '.' && part !== '..')).min(1)
const joinReference = (parts: string[]) => `/${parts.join('/')}`
const splitReference = (path: string) => path.slice(1).split('/')
export const clientProjectionSchema = z.strictObject({
  ...projectionFields, source_fingerprint: sourceFingerprint, package_root: z.literal('/opt/alloyium/companion'),
  bootstrap_file: referenceParts, profile_file: referenceParts, evidence_file: referenceParts,
  package_fetch: z.strictObject({ ...clientSettingsSchema.shape.package_fetch.unwrap().shape,
    access_file: referenceParts }).optional(),
  lifecycle_file: referenceParts, pid_file: referenceParts, temp_dir: referenceParts,
  control_plane: z.strictObject({ ...controlFields, access_file: referenceParts, tunnel_fingerprint: tunnelFingerprint }),
  core: z.strictObject({ ...coreFields, bootstrap_file: referenceParts, private_dir: referenceParts,
    socket_dir: referenceParts, temp_dir: referenceParts, identity_file: referenceParts,
    receiver: z.strictObject({ identity_file: referenceParts, key_cache_ttl_sec: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
      max_deliver: z.literal(-1), nak_backoff_ms: timer }).optional() }),
}).transform(value => {
  const { source_fingerprint, package_root, control_plane, core, ...settings } = value
  const { tunnel_fingerprint, ...control } = control_plane
  const { identity_file, receiver, ...identity } = core
  const source = source_fingerprint.replaceAll(':', '')
  return clientSettingsSchema.parse({ ...settings, source_sha: source, package_dir: `${package_root}/${source}`,
    ...(settings.package_fetch ? { package_fetch: { ...settings.package_fetch,
      access_file: joinReference(settings.package_fetch.access_file) } } : {}),
    bootstrap_file: joinReference(settings.bootstrap_file), profile_file: joinReference(settings.profile_file),
    evidence_file: joinReference(settings.evidence_file), lifecycle_file: joinReference(settings.lifecycle_file),
    pid_file: joinReference(settings.pid_file), temp_dir: joinReference(settings.temp_dir),
    control_plane: { ...control, access_file: joinReference(control.access_file), tunnel_id: `tunnel_${tunnel_fingerprint.replaceAll(':', '')}` },
    core: { ...identity, bootstrap_file: joinReference(identity.bootstrap_file), private_dir: joinReference(identity.private_dir),
      socket_dir: joinReference(identity.socket_dir), temp_dir: joinReference(identity.temp_dir), signing_key_file: joinReference(identity_file),
      ...(receiver ? { receiver: { signing_key_file: joinReference(receiver.identity_file), key_cache_ttl_sec: receiver.key_cache_ttl_sec,
        max_deliver: receiver.max_deliver, nak_backoff_ms: receiver.nak_backoff_ms } } : {}) } })
})

/** Produce the non-secret audited representation for the existing config administration flow. */
export function projectClientSettings(value: ClientSettings): z.input<typeof clientProjectionSchema> {
  const { source_sha, package_dir: _directory, control_plane, core, ...settings } = clientSettingsSchema.parse(value)
  const { tunnel_id, ...control } = control_plane
  const { signing_key_file, receiver, ...identity } = core
  return { ...settings, source_fingerprint: source_sha.match(/../g)!.join(':'), package_root: '/opt/alloyium/companion',
    ...(settings.package_fetch ? { package_fetch: { ...settings.package_fetch,
      access_file: splitReference(settings.package_fetch.access_file) } } : {}),
    bootstrap_file: splitReference(settings.bootstrap_file), profile_file: splitReference(settings.profile_file),
    evidence_file: splitReference(settings.evidence_file), lifecycle_file: splitReference(settings.lifecycle_file),
    pid_file: splitReference(settings.pid_file), temp_dir: splitReference(settings.temp_dir),
    control_plane: { ...control, access_file: splitReference(control.access_file), tunnel_fingerprint: tunnel_id.slice('tunnel_'.length).match(/../g)!.join(':') },
    core: { ...identity, bootstrap_file: splitReference(identity.bootstrap_file), private_dir: splitReference(identity.private_dir),
      socket_dir: splitReference(identity.socket_dir), temp_dir: splitReference(identity.temp_dir), identity_file: splitReference(signing_key_file),
      ...(receiver ? { receiver: { key_cache_ttl_sec: receiver.key_cache_ttl_sec, max_deliver: receiver.max_deliver,
        nak_backoff_ms: receiver.nak_backoff_ms, identity_file: splitReference(receiver.signing_key_file) } } : {}) } }
}
export type ClientSelection = { settings: ClientSettings; revision: number; projection_sha256: string; valid_until_ms: number; enabled: boolean }

/** Resolve a fresh audited exact-subject entry with the existing tunnel authority. */
export async function readClientSettings(input: {
  resolver: RuntimeConfigResolver; redis: { get(key: string): Promise<string | null> }; peerId: string; physicalHost: string;
}, now = Date.now()): Promise<ClientSelection> {
  const read = await input.resolver.verifiedConfig({ requester: bindDirectRequester(input.peerId), key: COMPANION_CLIENT_KEY, target: input.peerId })
  if (!read.found || read.stale || read.fallback || read.wildcard_match || read.source !== 'redis'
    || read.migration_mode !== 'store' || !read.effective_revision || !read.projection_sha256
    || !read.authoritative_until_ms || read.authoritative_until_ms <= now) throw new Error('companion_projection_unavailable')
  lifecycleEvidence((read.value as any)?.lifecycle?.evidence)
  const settings = clientProjectionSchema.parse(read.value)
  if (settings.peer_id !== input.peerId || settings.core.host_id !== input.physicalHost) throw new Error('companion_subject_mismatch')
  const policy = await readTunnelPolicy(input.resolver, input.peerId)
  const shim = await readTunnelShimConfig(input, now)
  const broker = policy.value.job_sites
  const brokerActive = broker && broker.approval_mode !== 'disabled'
  const sender = policy.value.send?.delegation !== undefined
  if (sender) {
    try { validateCompanionSend(policy.value); readCompanionTransportBytes(settings.core) }
    catch { throw new Error('companion_initial_scope') }
  }
  if (policy.revision !== read.effective_revision || policy.sha256 !== read.projection_sha256
    || shim.capsule.revision !== policy.revision) throw new Error('companion_revision_transition')
  if (shim.settings.core_sock !== `${settings.core.socket_dir}/core.sock`
    || settings.core.receiver && settings.core.receiver.signing_key_file !== shim.settings.access_file
    || shim.settings.artifact.path !== `${settings.package_dir}/bin/a2a-shim`
    || !sender && (policy.value.writes_enabled || policy.value.send) || sender && brokerActive
    || policy.value.taskboard || policy.value.audit.read_failure !== 'deny'
    || !brokerActive && (policy.value.confirmation.actors.length || policy.value.confirmation.key_ids.length)
    || !companionActivationAllowed(policy.value)
    || !policy.value.audit.digest.file.startsWith(`${settings.core.private_dir}/audit/`)
    || policy.value.tools.some(tool => !['a2a_peers', 'a2a_peer_detail', 'a2a_peer_capabilities', 'a2a-inbox-messages'].includes(tool.name)
      && !(sender && tool.name === 'a2a_send')
      && !(brokerActive && isJobSiteTool(tool.name)))) throw new Error('companion_initial_scope')
  if (brokerActive) {
    const refs = [privateReference(broker.access_ref), privateReference(broker.locator_ref)]
    if (refs.some(ref => !ref.startsWith(`${settings.core.private_dir}/core/broker/`))
      || refs.includes(settings.core.signing_key_file) || refs.includes(policy.value.audit.digest.file)
      || refs.includes(settings.control_plane.access_file)) throw new Error('companion_broker_reference')
  }
  return { settings, revision: read.effective_revision, projection_sha256: read.projection_sha256,
    valid_until_ms: read.authoritative_until_ms, enabled: policy.value.enabled }
}

/** Dedicated transport capacity has no environment or worker-profile fallback. */
export function readCompanionTransportBytes(core: ClientSettings['core']): number {
  const parsed = companionTransportLimitsSchema.safeParse(core.transport_limits)
  if (!parsed.success) throw new Error('companion_core_transport_limit_required')
  return parsed.data.max_send_bytes
}

/** Render references only. This function never reads an upstream credential. */
export function renderClientProfile(settings: ClientSettings): { profile: string; sha256: string; settings_sha256: string } {
  settings = clientSettingsSchema.parse(settings)
  const profile = stringify({ config_version: 1,
    control_plane: { ...settings.control_plane, access_file: undefined, api_key: `file:${settings.control_plane.access_file}` },
    mcp: { ...settings.mcp, commands: [{ channel: 'main', command: `${settings.package_dir}/bin/tunnel-stdio --bootstrap ${settings.bootstrap_file} --lifecycle-file ${settings.lifecycle_file}` }],
      stdio_send_initialized_notification: false },
    health: { listen_addr: settings.health_listen_addr }, process: { pid_file: settings.pid_file },
    log: { level: settings.log_level, format: 'json' }, admin_ui: { allow_remote: false, open_browser: false },
  })
  return { profile, sha256: sha256(profile), settings_sha256: sha256(canonicalJson(settings)) }
}
