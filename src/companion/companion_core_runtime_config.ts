import { companionActivationAllowed } from './companion_discovery.ts'
import { bindDirectRequester } from '../runtime/runtime_config_plane.ts'
import { COMPANION_CLIENT_KEY, clientProjectionSchema, readCompanionTransportBytes, type ClientSettings } from './companion_runtime_config.ts'
import { containerCoreBootstrap, coreTunnelBootstrap, type ContainerCoreBootstrap } from './companion_container.ts'
import { openTunnelBootstrapValue } from './tunnel_bootstrap.ts'
import { readTunnelPolicy, validateTunnelBinding, type VerifiedTunnelPolicy, type TunnelEnrollment, type TunnelPolicy } from './tunnel_policy.ts'
import { readTunnelEnrollment } from './tunnel_enrollment_record.ts'
import { DEPLOYMENT_DEFINITIONS } from '../../deployment_contract.ts'
import { lifecycleEvidence, type LifecycleEvidence } from './companion_evidence.ts'
import { validateCompanionSend } from './companion_send.ts'

const VERIFIED = Symbol('companion.verified-core-reader')
export type CompanionCoreSettings = ClientSettings['core'] & {
  transport_auth: 'none'; operations: NonNullable<ClientSettings['core']['operations']>
}
export type CompanionCoreReader = { readonly [VERIFIED]: true; readonly peerId: string;
  read(): Promise<CompanionCoreSettings>; evidence(): Promise<LifecycleEvidence>; policy(): Promise<VerifiedTunnelPolicy>; close(): void }
export const isVerifiedCompanionCoreReader = (value: CompanionCoreReader): boolean => value?.[VERIFIED] === true

/**
 * Only retry a read before boot, never a started operation or an authorization decision.
 * Concurrent readers can advance the signed observation floor during a cold read. Each
 * attempt must verify the current store again. A binding or scope error is terminal.
 */
export async function readCoreStartupProjection<T>(read: () => Promise<T>, stopped: () => boolean,
  pause: (ms: number) => Promise<void> = ms => Bun.sleep(ms)): Promise<T> {
  const delays = [250, 1000, 3000]
  for (let attempt = 0; ; attempt++) {
    if (stopped()) throw new Error('companion_core_start_cancelled')
    try { return await read() } catch (error) {
      const delay = delays[attempt]
      if (!delay || !(error instanceof Error) ||
        !['companion_core_projection_unavailable', 'tunnel_projection_unavailable'].includes(error.message)) throw error
      await pause(delay)
    }
  }
}

/** Read the existing signed client profile through the core's separate enrolled consumer. */
export async function openCompanionCoreReader(config: ContainerCoreBootstrap): Promise<CompanionCoreReader> {
  const context = await openTunnelBootstrapValue(await coreTunnelBootstrap(config), undefined,
    { requireLiveSourceObservation: true })
  if (context.subject !== config.agent_id) { context.redis.close(); throw new Error('companion_core_consumer_binding') }
  const readSettings = async (): Promise<ClientSettings> => {
    const result = await context.resolver.verifiedConfig({ requester: bindDirectRequester(config.peer_id),
      key: COMPANION_CLIENT_KEY, target: config.peer_id })
    if (!result.found || result.stale || result.fallback || result.wildcard_match || result.source !== 'redis') {
      throw new Error('companion_core_projection_unavailable')
    }
    lifecycleEvidence((result.value as any)?.lifecycle?.evidence)
    const settings = clientProjectionSchema.parse(result.value)
    const policy = await readTunnelPolicy(context.resolver, config.peer_id)
    const enrollment = await readTunnelEnrollment(context.redis, config.peer_id)
    if (!enrollment || policy.revision !== result.effective_revision || policy.sha256 !== result.projection_sha256) {
      throw new Error('companion_core_policy_binding')
    }
    validateCompanionCoreProfile(config, settings, policy, enrollment)
    return settings
  }
  return Object.freeze({ [VERIFIED]: true as const, peerId: config.peer_id, close: () => context.redis.close(),
    async policy() {
      const policy = await readTunnelPolicy(context.resolver, config.peer_id)
      validateCompanionPolicyScope(policy.value)
      return policy
    },
    async read() { return (await readSettings()).core as CompanionCoreSettings },
    async evidence() { return lifecycleEvidence((await readSettings()).lifecycle.evidence) },
  })
}

/** Keep all dedicated role, source, socket and tool checks in one testable boundary. */
export function validateCompanionCoreProfile(config: ContainerCoreBootstrap, settings: ClientSettings,
  policy: VerifiedTunnelPolicy, enrollment: TunnelEnrollment): CompanionCoreSettings {
    // Evidence bounds remain live. All identity and durable delivery fields stay bound to the bootstrap.
    const { evidence: _current, ...current } = containerCoreBootstrap(settings)
    const { evidence: _initial, ...initial } = config
    if (JSON.stringify(current) !== JSON.stringify(initial)
      || !settings.core.operations || settings.core.transport_auth !== 'none') throw new Error('companion_core_profile_binding')
    validateTunnelBinding(enrollment, { peerId: config.peer_id, sessionId: 'core-bootstrap', deploymentId: 'dev',
      busId: DEPLOYMENT_DEFINITIONS.dev.busId, hostId: config.host_id }, policy.value)
    validateCompanionPolicyScope(policy.value)
    if (policy.value.send?.delegation) readCompanionTransportBytes(settings.core)
  return settings.core as CompanionCoreSettings
}

/** Check each current policy, including catalog refresh and an already connected session. */
export function validateCompanionPolicyScope(policy: TunnelPolicy): void {
    const names = policy.tools.map(tool => tool.name)
    const sender = policy.send?.delegation !== undefined
    if (sender) {
      try { validateCompanionSend(policy) } catch { throw new Error('companion_core_scope') }
    }
    const permitted = ['a2a_peer_capabilities', 'a2a_peer_detail', 'a2a_peers', 'a2a-inbox-messages', ...(sender ? ['a2a_send'] : [])]
    if (names.some(name => !permitted.includes(name)) || !['a2a_peer_capabilities', 'a2a_peer_detail', 'a2a_peers'].every(name => names.includes(name))
      || !sender && (policy.writes_enabled || policy.send)
      || policy.taskboard || policy.job_sites && policy.job_sites.approval_mode !== 'disabled'
      || policy.confirmation.actors.length || policy.confirmation.key_ids.length
      || policy.audit.read_failure !== 'deny' || !companionActivationAllowed(policy)) {
      throw new Error('companion_core_scope')
    }
}
