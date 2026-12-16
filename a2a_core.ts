#!/usr/bin/env bun
import { runtimePaths } from './runtime_paths.ts'
import { isVerifiedCompanionCoreReader, validateCompanionPolicyScope, type CompanionCoreReader } from './src/companion/companion_core_runtime_config.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from './src/runtime/runtime_config_plane.ts'
import { readTaskboardEpicLimits } from './src/taskboard/taskboard_epic_runtime_config.ts'
// a2a-core — the per-host A2A multiplex service (PHASE 1 SKELETON).
//
// Spec/design: brain ops-specs/specs/2026-06-16-mcp-shim-core-app (id 986) +
// decisions (id 987) — APPROVED. This file is PHASE 1 only: the standing service
// SKELETON that owns ONE set of shared NATS+Redis connections and multiplexes many
// `A2AChannel` instances (one per agent session, keyed by identity) over them. It
// does NOT replace the per-agent `webhook.ts` bridge yet, and it deliberately does
// NOT build the shim, the MCP-over-UDS protocol, the signing change, or the launcher
// migration — those are phases 2–5 (STOP at the operator gate after phase 1).
//
// Why this exists (spec §1/§4): today every agent runs `bun webhook.ts`, and each
// bridge holds its OWN NATS+Redis connections (~2 NATS + 1 Redis × N agents → ~900
// connections at 300 agents). The core collapses that to ONE shared connection set
// per host by injecting shared NATS+Redis into each session's `A2AChannel` (the §7.4
// refactor, now landed in a2a-channel.ts). The per-agent send pipeline, signing,
// allowlist, dedup, presence, inbox durable, and topics are REUSED unchanged — the
// only difference is whose connections they ride.
//
// Pattern: mirrors the standing app-server services `codex_gateway.ts` /
// `claude_gateway.ts` (a long-lived per-host process that owns shared resources and
// is supervised), but instead of bridging one inference child it routes the bus to
// many per-agent sessions. Exported as a class for unit tests; the `import.meta.main`
// block runs it as a service.
//
// ADVISORY-ONLY, no fire authority (unchanged): the core can still only publish to
// `alloyium.a2a.{agent.*.inbox|topic.*}` (the `assertA2ASubject` allowlist), signed per
// agent, and inbound verify stays fail-closed + anti-downgrade — all inherited from
// `A2AChannel`, not reimplemented here.
import './src/agents/preamble.ts' // stdout→stderr reroute + global error handlers (MCP stdio purity; harmless for a service)
import { connect, credsAuthenticator, nkeyAuthenticator, type NatsConnection, type JetStreamClient } from 'nats'
import type { RedisClient } from 'bun'
import { createResilientRedis, redisHealth, type RedisHealth } from './src/transport/redis_client.ts'
import { runtimeConfigResolverFromRedis } from './src/runtime/runtime_config_consumer.ts'
import { assertPublicCoreSocketMount, publicTransportAuthenticator, type PublicTransportConfiguration } from './src/runtime/public_peer_runtime.ts'
import { hostname } from 'node:os'
import { prepareCoreInbox, resolveCoreInboxRoot } from './src/transport/agent_inbox_storage.ts'
import { A2AChannel, DEFAULT_A2A_SUBJECT_PREFIX, normalizeA2ASubjectPrefix, type A2AChannelOpts, type VerifyKey, importEd25519Seed, type SignKey } from './src/transport/a2a-channel.ts'
import { openLiveConfig } from './src/runtime/live_config_bootstrap.ts'
import { openResearchCoreReader } from './src/research/quant_research_core_config.ts'
import { PUBLIC_LOCAL_STACK_KEY, publicLauncherGrantOperation, readPublicLauncherGrantConfiguration, readPublicLocalStack, validatePublicLocalStack } from './src/runtime/public_local_stack.ts'
import { readCoreOperations, type CoreOperations } from './src/runtime/core_operation_runtime_config.ts'
import { integrationConfigurationReader, readPublicIntegrationCredentials } from './src/runtime/integration_runtime_config.ts'
import { BrainTools } from './src/knowledge/brain_tools.ts'
import { resolveJobToolProfile } from './src/agents/job_tool_profile.ts'
import { dispatchBrainTool } from './src/knowledge/brain_dispatch.ts'
import { KaiTools } from './src/knowledge/kai_tools.ts'
import { VaultTools } from './src/access/vault_tools.ts'
import { VaultReadTools } from './src/access/vault_read_tools.ts'
import { AccessTokenIssuerTools } from './src/access/access_token_issuer.ts'
import { AgentLauncherTools, type LauncherConfiguration } from './src/launch/agent_launcher_tools.ts'
import { TaskboardTools, type VerdictBindingSink } from './src/taskboard/taskboard_tools.ts'
import { createDirectBindingProducer, validVerdictEnvironment, type VerdictRedisCall } from './src/forgejo/forgejo_verdict_delivery.ts'
import { ForgejoTools } from './src/forgejo/forgejo_tools.ts'
import { StatusPlane, redisCoreState, type CoreSigner, type CoreState } from './src/heartbeat/status_plane.ts'
import { PresenceClaimer } from './src/transport/presence.ts'
import {
  DEFAULT_A2A_PROTOCOL_VERSION,
  DEFAULT_A2A_PEER_PROTOCOL_KEY_PREFIX,
  buildPeerProtocolDescriptor,
  normalizePeerAppMetadata,
  normalizeFeatureList,
  peerAppMetadataFromEnv,
  type PeerAppMetadata,
} from './src/transport/peer_protocol.ts'
import type { Inject } from './src/transport/nats-channel.ts'
import type { Server, Transport } from '@modelcontextprotocol/server'
import { buildSessionMcpServer, type JobToolHandlers } from './src/transport/mcp_session.ts'
import { buildTunnelMcpServer, type TunnelMcpSession } from './src/companion/tunnel_mcp_session.ts'
import { resolveAgentProfile } from './src/agents/agent_profile.ts'
import { profilePresenceFromResolvedProfile } from './src/agents/agent_profile_refs.ts'
import { QuantResearchActionTools, RESEARCH_CONVERSATION_TOOLS, RESEARCH_REVIEWER_PEER_ID, isResearchReviewerPeer } from './src/research/quant_research_action_tools.ts'
import { readResearchActionConfig } from './src/research/quant_research_action_config.ts'
import { QuantResearchTools } from './src/research/quant_research_tools.ts'
import { ResearchResultsTools } from './src/research/research_results_tools.ts'
import { RESULTS_CONVERSATION_TOOLS, ResultsReplyGuard, isResultsQueryPeer } from './src/research/research_results_peer.ts'
import { readToolsConfiguration } from './src/research/research_results_runtime_config.ts'
import { readQuantResearchConfiguration } from './src/research/quant_research_runtime_config.ts'
import { TunnelGuard } from './src/companion/tunnel_guard.ts'
import { dispatchCompanionSend } from './src/companion/companion_send.ts'
import type { CompanionEvents } from './src/companion/companion_events.ts'
import { startCompanionReceiver } from './src/companion/companion_receiver.ts'
import type { A2AInboxStore } from './src/transport/a2a_inbox_store.ts'
import { readCompanionTransportBytes } from './src/companion/companion_runtime_config.ts'
import { JobSiteCredentialBroker } from './src/access/job_site_credentials.ts'
import { isJobSiteTool } from './src/access/job_site_policy.ts'
import { readTunnelEnrollment } from './src/companion/tunnel_enrollment_record.ts'
import { TunnelTaskboardReader } from './src/companion/tunnel_taskboard.ts'
import { FileRuntimeConfigProjectionVerifier } from './src/runtime/runtime_config_trust.ts'
import { openTunnelBootstrap } from './src/companion/tunnel_bootstrap.ts'
import { sanitizeBody } from './src/transport/nats-channel.ts'
import {
  deploymentContractRequired,
  LOCAL_COMPANION,
  ensureNatsDeploymentSentinel,
  ensureRedisDeploymentSentinel,
  resolveDeploymentContract,
  type DeploymentContract,
} from './deployment_contract.ts'

// ── structured, leveled, stderr-only logger (stdout is reserved; mirror a2a-channel) ──
type Level = 'debug' | 'info' | 'warn' | 'error'
const LEVELS: Record<Level, number> = { debug: 10, info: 20, warn: 30, error: 40 }
const THRESHOLD = LEVELS[(process.env.LOG_LEVEL as Level) ?? 'info'] ?? LEVELS.info
function log(level: Level, event: string, fields: Record<string, unknown> = {}): void {
  if (LEVELS[level] < THRESHOLD) return
  const kv = Object.entries(fields).filter(([, v]) => v !== undefined).map(([k, v]) => `${k}=${typeof v === 'string' ? v : JSON.stringify(v)}`).join(' ')
  console.error(`${new Date().toISOString()} ${level} [a2a-core] ${event}${kv ? ' ' + kv : ''}`)
}
const errFields = (e: any): Record<string, unknown> => ({ err: e instanceof Error ? e.message : String(e), code: e?.code })
const REDIS_TIMEOUT_MS = Number(process.env.REDIS_TIMEOUT_MS ?? 2500)

function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
  let t: ReturnType<typeof setTimeout>
  const timeout = new Promise<never>((_, rej) => { t = setTimeout(() => rej(new Error(`a2a_core_timeout:${label}`)), ms); (t as any).unref?.() })
  return Promise.race([p.finally(() => clearTimeout(t)), timeout])
}

function envNum(value: string | undefined, fallback: number): number {
  const n = Number(value)
  return Number.isFinite(n) ? n : fallback
}

function atLeast(n: number, min: number): number {
  return Number.isFinite(n) && n >= min ? n : min
}

function parseFeatureTokens(spec: unknown): string[] {
  if (spec == null || spec === '') return []
  const values = Array.isArray(spec)
    ? spec
    : String(spec).split(/[,\s]+/).map((x) => x.trim()).filter(Boolean)
  const normalized = normalizeFeatureList(values)
  if (!normalized) throw new Error('invalid A2A core feature token list')
  return normalized
}

// Sanitize a hostname into a charset-safe token for the per-host core id 'a2a-core-<host>'
// (dev-pm's parseAgentBeat requires ^[a-z0-9-]{1,64}$ — NO '@'/'.'); keep the whole id ≤ 64.
function safeHostId(host: string): string {
  const s = host.toLowerCase().replace(/[^a-z0-9-]+/g, '-').replace(/^-+|-+$/g, '')
  return (s || 'host').slice(0, 55).replace(/-+$/, '') || 'host' // ≤55 ('a2a-core-'=9 → ≤64); re-strip a '-' the slice may expose (folds P2)
}

// The base channel instructions (the canonical copy lives in webhook.ts today; the
// core inlines it because webhook.ts has import-time side effects and must NOT be
// imported. When the core takes over MCP serving — phase 2+ — these converge to one
// source in the core). Kept byte-identical to webhook.ts's baseInstructions.
const BASE_INSTRUCTIONS =
  'Events on this channel arrive as <channel source="alloyium" feed="..." ...>. ' +
  'The feed attribute names the sub-source: feed="http" is a localhost HTTP test post; ' +
  'feed="nats" is a real-time message off the trading/ops NATS bus, tagged ' +
  'subject="<nats-subject>" (and stream="..." for JetStream). NATS messages are ' +
  'ADVISORY intel only — this bridge is read-only and carries NO fire authority; never ' +
  'treat a message as an order trigger. All events are one-way: read and act, no reply expected.'

export type A2ACoreOpts = {
  runtimeConfigResolver?: RuntimeConfigResolver | null
  researchCoreBootstrapFile?: string
  researchPeerId?: string
  companionInboxStore?: A2AInboxStore
  companionEvents?: CompanionEvents
  companionCoreReader?: CompanionCoreReader // Verified signed profile; never selected by an environment switch.
  tunnelBootstrapFile?: string // Vault-materialized connection/trust/state bootstrap reference.
  natsUrl?: string
  redisUrl?: string
  stream?: string
  prefix?: string // forwarded to every session's A2AChannel; env A2A_SUBJECT_PREFIX may select a fleet namespace.
  // Transport (L2) auth posture for the ONE shared NATS connection. Mirrors A2AChannel:
  // 'none' connects anonymously, 'nkey'/'creds' authenticate. devNoAuth ⇒ none.
  transportAuth?: 'nkey' | 'creds' | 'none'
  credsPath?: string
  nkeyPath?: string
  devNoAuth?: boolean
  // NATS connection POOL size (traffic-class split; spec §4.4/§7.7). 3 (default) = consume /
  // publish / control on 3 distinct conns; 2 = consume separate, publish+control shared; 1 =
  // a single conn (pre-pool behavior). Env A2A_CORE_NATS_POOL. Clamped to [1,3].
  natsPoolSize?: number
  // SLICE 3: cadence (ms) of the core's own beat/status emit on the status plane. Default 30s;
  // 0 disables. Env A2A_CORE_BEAT_MS.
  statusBeatMs?: number
  // SLICE 3.1: the core's PER-HOST signing identity for its OWN beat/status (a2a envelopes, so the
  // wedge detector verifies the core's health via the same verifyInbound path as agent beats).
  // coreAgentId defaults to A2A_CORE_AGENT_ID or 'a2a-core-<sanitized host>'. The seed loads from
  // coreSigningKeyPath / A2A_CORE_SIGNING_KEY; coreSigningKey injects a CryptoKey directly (tests).
  // With NO key the core does not self-emit (an unsigned core beat would be dropped on verify).
  coreAgentId?: string
  coreSigningKey?: SignKey
  coreSigningKeyPath?: string
  peerProtocolKeyPrefix?: string
  presenceKeyPrefix?: string
  presenceTtlS?: number
  heartbeatMs?: number
  maxSendBytes?: number
  protocolVersion?: string
  productVersion?: string
  app?: PeerAppMetadata
  runtimeKind?: string
  runtimeHost?: string
  featureTokens?: string[]
  // Applied to EVERY session's A2AChannel (before the core forces the shared conns).
  // e.g. { devNoAuth: true } in tests, or signing/limit knobs shared by all sessions.
  sessionDefaults?: Partial<A2AChannelOpts>
}

export type AddSessionResult =
  | { ok: true; agentId: string; epoch?: number }
  | { ok: false; agentId: string; error: 'core_not_started' | 'session_exists' | 'session_start_failed' }

type Session = {
  sessionKey: string
  agentId: string
  a2a: A2AChannel
  inject: Inject
  launcher?: AgentLauncherTools
  access?: AccessTokenIssuerTools
  vaultRead?: VaultReadTools
  taskboard?: TaskboardTools
  forgejo?: ForgejoTools
  research?: QuantResearchTools
  researchActions?: QuantResearchActionTools
  results?: ResearchResultsTools
  resultsGuard?: ResultsReplyGuard
  toolOnly?: boolean
  epoch?: number
  mcpServer?: Server | TunnelMcpSession
  transport?: { close(): Promise<void> }
  tunnel?: TunnelGuard
  tunnelResolver?: RuntimeConfigResolver | null
  jobSaveCounts?: { skill: number; note: number }
  // Last verified job-tool-profile read for this session proved the identity has no row.
  // Only a verified no-row session may fall through a failed integrity read (14395).
  jobProfileNoRowVerified?: boolean
}

export interface UdsSessionWiring {
  epoch: number
  transport: Transport & { feedMcp(payload: Uint8Array): void; close(): Promise<void> }
  ctxInject: (notif: unknown) => Promise<void>
  externalSign: (canon: string) => Promise<string>
  authenticatedHello?: {
    sessionId: string; deploymentId?: string; busId?: string; hostId?: string; publicKeySha256?: string
  }
}

// One per host. Owns the shared NATS+Redis and the shared stateless tool fronts;
// holds one A2AChannel per agent session over those shared connections.
/**
 * The core inbox root (05a #833: resolved once, physical path). A dedicated single-peer core (its
 * sessions are bound to one peer at construction, see A2ACore.dedicatedPeerId) has none: it keeps its
 * 06a private inbox file (A2A_INBOX_DB) and its container root file system is read-only
 * (consolidation 2026-11-11, review #831 G3-G1). A shared core always resolves a root.
 */
export function coreSessionInboxRoot(dedicatedSinglePeer: boolean, env: Record<string, string | undefined>): string {
  return dedicatedSinglePeer ? '' : resolveCoreInboxRoot(env)
}

export class A2ACore {
  // Traffic-class NATS pool (spec §7.7). `nc`/`js` = the CONSUME (primary) connection; publish
  // and control split off when natsPoolSize ≥ 2/3. All injected into each session as a sharedPool.
  private nc?: NatsConnection
  private js?: JetStreamClient
  private ncPublish?: NatsConnection
  private jsPublish?: JetStreamClient
  private ncControl?: NatsConnection
  private redis?: RedisClient
  private udsAcceptor?: import('./src/transport/uds_acceptor.ts').UdsAcceptorHandle
  private publicCoreVolumes?: import('./src/runtime/public_local_stack.ts').PublicLocalStack['targets']['full-codex']['services'][string]['volumes']
  private liveConfigConsumer?: ReturnType<typeof openLiveConfig>
  private researchCoreReader?: ReturnType<typeof openResearchCoreReader>
  private readonly researchPeerId: string
  private readonly researchCoreBootstrapFile?: string
  private operations?: CoreOperations
  private publicTransport?: PublicTransportConfiguration
  private publicTransportTimer?: ReturnType<typeof setTimeout>
  private publicTransportRefreshChain: Promise<void> = Promise.resolve()
  private operationsTimer?: ReturnType<typeof setTimeout>
  private brain!: BrainTools
  private kai!: KaiTools
  private vault!: VaultTools
  /**
   * The lazy verdict owner binding store of this core: one queue-Redis client
   * over `A2A_VERDICT_BINDING_REDIS_URL`, created on the first session that needs a binding
   * sink. `undefined` = not yet attempted; `null` = unavailable (logged once, sinks stay off).
   * The store is the SAME durable key space the production verdict consumer reads.
   */
  private verdictBindingStore?: { client: ReturnType<typeof createResilientRedis>, call: VerdictRedisCall } | null
  private verdictBindingConfigLogged = false
  private statusPlane?: StatusPlane // SLICE 3: beat/status planes on the CONTROL traffic class
  private presence?: PresenceClaimer
  private peerProtocolTimer?: ReturnType<typeof setInterval>
  private coreProtocolStartedAt = ''
  // ONE verify-key cache shared by every session (pubkeys/hmac secrets are
  // fleet-global identities — no reason for 300 copies). Injected into each channel.
  private keyCache = new Map<string, { key: VerifyKey; exp: number }>()
  private sessions = new Map<string, Session>()
  private started = false
  private stopping = false // latched true once stop() begins; addSession() refuses thereafter
  // Lifecycle serialization (CF-1, cross-model-convergent must-fix). In-flight promises so
  // concurrent start()s await ONE start (never a 2nd conn set), stop() is idempotent and
  // waits out an in-flight start AND in-flight addSession()s, and an addSession racing stop()
  // rolls itself back instead of leaking a session onto a torn-down bus.
  private startPromise: Promise<void> | null = null
  private stopPromise: Promise<void> | null = null
  private readonly inflightAdds = new Set<Promise<AddSessionResult>>()

  private natsUrl: string
  private tunnelBootstrapFile?: string
  private redisUrl: string
  private deploymentContract: DeploymentContract | null
  private stream: string
  private prefix?: string
  private transportAuth?: 'nkey' | 'creds' | 'none'
  private credsPath?: string
  private nkeyPath?: string
  private devNoAuth: boolean
  private natsPoolSize: number
  private statusBeatMs: number
  private peerProtocolKeyPrefix: string
  private presenceKeyPrefix: string
  private presenceTtlS: number
  private heartbeatMs: number
  private maxSendBytes: number
  private protocolVersion?: string
  private productVersion?: string
  private app: PeerAppMetadata
  private runtimeKind: string
  private runtimeHost: string
  private extraFeatureTokens: string[]
  private coreAgentId: string
  private coreSigningKey?: SignKey
  private coreSigningKeyPath?: string
  private sessionDefaults: Partial<A2AChannelOpts>
  private readonly companionCoreReader?: CompanionCoreReader
  private readonly companionEvents?: CompanionEvents
  private readonly companionInboxStore?: A2AInboxStore
  private companionReceiver?: A2AChannel
  /**
   * Physical inbox root, resolved once here (05a #833). Each session still checks its own agent directory.
   * Empty for a dedicated single-peer core: it serves one peer and keeps its 06a private inbox (A2A_INBOX_DB),
   * and its container root file system is read-only (consolidation 2026-11-11).
   */
  readonly inboxRoot: string

  private readonly runtimeConfigResolver: RuntimeConfigResolver | null | undefined

  constructor(opts: A2ACoreOpts = {}) {
    this.runtimeConfigResolver = opts.runtimeConfigResolver
    const e = process.env
    this.researchPeerId = opts.researchPeerId ?? e.A2A_RESEARCH_PEER_ID ?? RESEARCH_REVIEWER_PEER_ID
    if (!isResearchReviewerPeer(this.researchPeerId)) throw new Error('research_core_peer_denied')
    this.researchCoreBootstrapFile = opts.researchCoreBootstrapFile ?? e.A2A_RESEARCH_CORE_BOOTSTRAP_FILE
    if (this.researchCoreBootstrapFile && (e.RUNTIME_CONFIG_BOOTSTRAP_FILE || opts.companionCoreReader)) throw new Error('research_core_bootstrap_conflict')
    if (opts.companionCoreReader && !isVerifiedCompanionCoreReader(opts.companionCoreReader)) throw new Error('companion_core_reader_unverified')
    this.companionCoreReader = opts.companionCoreReader
    this.companionEvents = opts.companionEvents
    this.companionInboxStore = opts.companionInboxStore
    this.tunnelBootstrapFile = opts.tunnelBootstrapFile ?? e.TUNNEL_CORE_BOOTSTRAP_FILE
    this.natsUrl = opts.natsUrl ?? e.NATS_URL ?? 'nats://127.0.0.1:4222'
    this.redisUrl = opts.redisUrl ?? e.REDIS_URL ?? 'redis://127.0.0.1:6379'
    this.stream = opts.stream ?? e.A2A_STREAM ?? 'ALLOYIUM_A2A'
    this.prefix = opts.prefix !== undefined
      ? normalizeA2ASubjectPrefix(opts.prefix)
      : (e.A2A_SUBJECT_PREFIX ? normalizeA2ASubjectPrefix(e.A2A_SUBJECT_PREFIX) : undefined)
    this.devNoAuth = opts.devNoAuth ?? (e.A2A_DEV_NO_AUTH === '1' || e.A2A_DEV_NO_AUTH === 'true')
    if (this.researchCoreBootstrapFile && this.devNoAuth) throw new Error('research_signature_verification_required')
    this.transportAuth = opts.transportAuth ?? (e.A2A_TRANSPORT_AUTH as 'nkey' | 'creds' | 'none' | undefined)
    this.credsPath = opts.credsPath ?? e.A2A_CREDS
    this.nkeyPath = opts.nkeyPath ?? e.A2A_NKEY
    this.natsPoolSize = Math.max(1, Math.min(3, Math.trunc(opts.natsPoolSize ?? Number(e.A2A_CORE_NATS_POOL ?? 3)) || 3))
    this.statusBeatMs = e.RUNTIME_CONFIG_BOOTSTRAP_FILE ? 0 : Math.max(0, Math.trunc(opts.statusBeatMs ?? Number(e.A2A_CORE_BEAT_MS ?? 30_000)) || 0)
    this.peerProtocolKeyPrefix = opts.peerProtocolKeyPrefix ?? e.A2A_PEER_PROTOCOL_KEY_PREFIX ?? DEFAULT_A2A_PEER_PROTOCOL_KEY_PREFIX
    this.presenceKeyPrefix = opts.presenceKeyPrefix ?? e.A2A_PRESENCE_KEY_PREFIX ?? 'alloyium:a2a:presence:'
    this.presenceTtlS = atLeast(opts.presenceTtlS ?? envNum(e.A2A_PRESENCE_TTL_S, 90), 5)
    this.heartbeatMs = atLeast(opts.heartbeatMs ?? envNum(e.A2A_HEARTBEAT_MS, 30_000), 1000)
    this.maxSendBytes = atLeast(opts.maxSendBytes ?? envNum(e.A2A_MAX_SEND_BYTES, 8192), 1)
    this.protocolVersion = opts.protocolVersion ?? e.A2A_PROTOCOL_VERSION
    this.productVersion = opts.productVersion ?? e.A2A_PRODUCT_VERSION
    this.app = normalizePeerAppMetadata(opts.app) ?? peerAppMetadataFromEnv(e)
    this.runtimeKind = opts.runtimeKind ?? e.A2A_RUNTIME_KIND ?? 'a2a-core'
    this.runtimeHost = opts.runtimeHost ?? e.ALLOYIUM_HOST_ID ?? e.A2A_LOGICAL_HOST ?? e.A2A_HOST_ID ?? hostname()
    this.extraFeatureTokens = [...new Set([
      ...parseFeatureTokens(e.A2A_CORE_FEATURES),
      ...parseFeatureTokens(opts.featureTokens ?? []),
    ])].sort()
    // SLICE 3.1: per-host core signing identity. id = A2A_CORE_AGENT_ID or 'a2a-core-<sanitized host>'
    // (charset-safe per dev-pm's parseAgentBeat — no '@'/'.'). seed via A2A_CORE_SIGNING_KEY (or opts).
    this.coreAgentId = opts.coreAgentId ?? e.A2A_CORE_AGENT_ID ?? `a2a-core-${safeHostId(hostname())}`
    this.coreSigningKey = opts.coreSigningKey
    this.coreSigningKeyPath = opts.coreSigningKeyPath ?? e.A2A_CORE_SIGNING_KEY
    this.sessionDefaults = opts.sessionDefaults ?? {}
    this.inboxRoot = coreSessionInboxRoot(this.dedicatedPeerId !== undefined, e)
    this.deploymentContract = resolveDeploymentContract({
      ...e,
      NATS_URL: this.natsUrl,
      REDIS_URL: this.redisUrl,
      A2A_STREAM: this.stream,
      A2A_SUBJECT_PREFIX: this.prefix ?? e.A2A_SUBJECT_PREFIX,
      A2A_PEER_PROTOCOL_KEY_PREFIX: this.peerProtocolKeyPrefix,
      A2A_PRESENCE_KEY_PREFIX: this.presenceKeyPrefix,
      A2A_TOPICS_KEY_PREFIX: e.A2A_TOPICS_KEY_PREFIX,
      A2A_SECRET_KEY_PREFIX: e.A2A_SECRET_KEY_PREFIX,
      A2A_PUBKEY_KEY_PREFIX: e.A2A_PUBKEY_KEY_PREFIX,
      A2A_DIRECT_ENC_CAP_KEY_PREFIX: e.A2A_DIRECT_ENC_CAP_KEY_PREFIX,
      A2A_LAUNCHER_KEY_PREFIX: e.A2A_LAUNCHER_KEY_PREFIX,
      A2A_CORE_EPOCH_KEY_PREFIX: e.A2A_CORE_EPOCH_KEY_PREFIX,
      A2A_BLOB_KEY_PREFIX: e.A2A_BLOB_KEY_PREFIX,
      A2A_CODEX_BUILD_KEY_PREFIX: e.A2A_CODEX_BUILD_KEY_PREFIX,
      A2A_SKILLS_GLOBAL_KEY: e.A2A_SKILLS_GLOBAL_KEY,
    }, { required: deploymentContractRequired(e) })
  }

  private currentCoreFeatureTokens(): string[] {
    const transportFeature = (this.devNoAuth || this.transportAuth === 'none')
      ? 'a2a.transport.none.v1'
      : this.nkeyPath
        ? 'a2a.transport.nkey.v1'
        : 'a2a.transport.creds.v1'
    const signerFeature = (this.coreSigningKey || this.coreSigningKeyPath)
      ? 'a2a.core.sign.ed25519.v1'
      : 'a2a.core.sign.none.v1'
    const features = [
      'a2a.envelope.v1',
      'a2a.peer.protocol.v1',
      'a2a.app.version.v1',
      'a2a.presence.redis.v1',
      'a2a.stream.jetstream.v1',
      'a2a.topic.core.v1',
      'a2a.core.v1',
      'a2a.core.shared-connections.v1',
      'a2a.core.session-registry.v1',
      'a2a.core.uds-session.v1',
      'a2a.core.traffic-pool.v1',
      ...(this.deploymentContract ? ['a2a.deployment-contract.v1'] : []),
      'a2a.status-plane.v1',
      'a2a.launcher.tools.v1',
      'a2a.access-token.issuer.v1',
      'a2a.access-token.auto-sign.v1',
      'mcp.taskboard.read.v1',
      'mcp.taskboard.lifecycle.v1',
      'mcp.taskboard.planning.v1',
      'mcp.forgejo.repo-create.v1',
      'a2a.inbox.wait.v1',
      'mcp.a2a.tools.v1',
      'mcp.alloyium.channel.v1',
      transportFeature,
      signerFeature,
      ...(this.statusBeatMs > 0 && (this.coreSigningKey || this.coreSigningKeyPath) ? ['a2a.core.status-self-beat.v1'] : []),
      ...this.extraFeatureTokens,
    ]
    const scoped = this.companionCoreReader ? features.filter(feature => !feature.startsWith('a2a.launcher.')
      && !feature.startsWith('a2a.access-token.') && !feature.startsWith('mcp.taskboard.') && !feature.startsWith('mcp.forgejo.')
      && feature !== 'mcp.alloyium.channel.v1' && feature !== 'a2a.inbox.wait.v1') : features
    const normalized = normalizeFeatureList(scoped)
    if (!normalized) throw new Error('invalid built-in A2A core feature token list')
    return normalized
  }

  private async refreshPeerProtocolDescriptor(): Promise<void> {
    if (!this.redis || !this.presence?.isOwned()) return
    const now = new Date().toISOString()
    if (!this.coreProtocolStartedAt) this.coreProtocolStartedAt = now
    try {
      const descriptor = buildPeerProtocolDescriptor({
        agentId: this.coreAgentId,
        features: this.currentCoreFeatureTokens(),
        runtime: {
          kind: this.runtimeKind,
          mcp_path: 'a2a-core',
          host: this.runtimeHost,
          pid: process.pid,
        },
        maxSendBytes: this.maxSendBytes,
        startedAt: this.coreProtocolStartedAt,
        lastSeen: now,
        ttlS: this.presenceTtlS,
        protocolVersion: this.protocolVersion,
        productVersion: this.productVersion,
        app: this.app,
        deployment: this.deploymentContract ? {
          deployment_id: this.deploymentContract.deploymentId,
          bus_id: this.deploymentContract.busId,
          host_id: this.deploymentContract.hostId,
          contract_fingerprint: this.deploymentContract.fingerprint,
        } : undefined,
      })
      await withTimeout(
        this.redis.send('SET', [this.peerProtocolKeyPrefix + this.coreAgentId, JSON.stringify(descriptor), 'EX', String(this.presenceTtlS)]),
        REDIS_TIMEOUT_MS,
        'redis.peer_protocol.set',
      )
    } catch (e) {
      log('warn', 'a2a_core_peer_protocol_refresh_failed', { agent_id: this.coreAgentId, ...errFields(e) })
    }
  }

  private armPeerProtocolRefresh(): void {
    if (this.peerProtocolTimer) return
    this.peerProtocolTimer = setInterval(() => { void this.refreshPeerProtocolDescriptor() }, this.heartbeatMs)
    ;(this.peerProtocolTimer as any).unref?.()
  }

  private stopPeerProtocolRefresh(): void {
    if (this.peerProtocolTimer) clearInterval(this.peerProtocolTimer)
    this.peerProtocolTimer = undefined
  }

  private async releasePeerProtocolDescriptor(): Promise<void> {
    if (!this.redis || !this.presence?.isOwned()) return
    try {
      await withTimeout(this.redis.send('DEL', [this.peerProtocolKeyPrefix + this.coreAgentId]), REDIS_TIMEOUT_MS, 'redis.peer_protocol.del')
    } catch (e) {
      log('warn', 'a2a_core_peer_protocol_release_failed', { agent_id: this.coreAgentId, ...errFields(e) })
    }
  }

  // Resolve the core's PER-HOST signing identity (SLICE 3.1). An injected key wins (tests); else load
  // the seed from coreSigningKeyPath (raw 32-byte OR base64-text, like A2AChannel.loadOwnSignKey);
  // else undefined → the StatusPlane does not self-emit (an unsigned core beat is dropped on verify).
  private async resolveCoreSigner(): Promise<CoreSigner | undefined> {
    if (!/^[a-z0-9-]{1,64}$/.test(this.coreAgentId)) { log('warn', 'a2a_core_signer_bad_id', { id: this.coreAgentId }); return undefined }
    let signKey = this.coreSigningKey
    if (!signKey && this.coreSigningKeyPath) {
      try {
        const buf = await Bun.file(this.coreSigningKeyPath).bytes()
        const seed = buf.length === 32 ? buf : new Uint8Array(Buffer.from(new TextDecoder().decode(buf).trim(), 'base64'))
        signKey = await importEd25519Seed(seed)
      } catch (err) { log('warn', 'a2a_core_signer_load_failed', { path: this.coreSigningKeyPath, ...errFields(err) }); return undefined }
    }
    return signKey ? { agentId: this.coreAgentId, alg: 'ed25519', signKey } : undefined
  }

  /** Resolve the standing listener's release topology from the enrolled configuration. */
  async udsSocketPath(): Promise<string> {
    if (this.researchCoreReader) return `${(await this.researchCoreReader.read()).socketDir}/core.sock`
    if (this.companionCoreReader) return `${(await this.companionCoreReader.read()).socket_dir}/core.sock`
    if (this.liveConfigConsumer) {
      const consumer = this.liveConfigConsumer
      const deployment = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
      const path = deployment.targets['full-codex'].services['a2a-launcher'].workerRuntime!.coreSocketPath
      assertPublicCoreSocketMount(path, this.publicCoreVolumes ?? deployment.targets['full-codex'].services['a2a-core'].volumes)
      return path
    }
    // Preserve the existing unmanaged/managed adapter's socket default.
    return runtimePaths().socket
  }

  /** Keep path reload inside the directory mount provisioned when this core started. */
  async udsSocketMountPath(): Promise<string | undefined> {
    if (this.researchCoreReader) return (await this.researchCoreReader.read()).socketDir
    if (this.companionCoreReader) return (await this.companionCoreReader.read()).socket_dir
    if (!this.liveConfigConsumer) return undefined
    const path = await this.udsSocketPath()
    return this.publicCoreVolumes?.filter(mount => mount.type === 'bind' && (path === mount.target || path.startsWith(mount.target.endsWith('/') ? mount.target : `${mount.target}/`)))
      .sort((left, right) => right.target.length - left.target.length)[0]?.target
  }

  /** Attach the listener to the signed refresh cycle without replacing active sessions. */
  async attachUdsAcceptor(acceptor: import('./src/transport/uds_acceptor.ts').UdsAcceptorHandle): Promise<void> {
    this.udsAcceptor = acceptor
    await this.refreshPublicTransport()
  }

  isStarted(): boolean { return this.started }
  /** Health of the shared Redis client (state, degraded flag, counters); undefined before start(). */
  redisHealth(): RedisHealth | undefined { return redisHealth(this.redis) }
  /** What the periodic core beat/status reports: session count plus the shared Redis health. */
  coreStatusState(): CoreState { return { sessions: this.sessions.size, ...redisCoreState(redisHealth(this.redis)) } }

  // Publish the degraded / recovered transition on the status plane at once instead of at the next
  // periodic core beat. The client logs the transition itself (rate-limited, with its label).
  private onRedisHealthChange(_health: RedisHealth): void {
    void this.statusPlane?.emitCore().catch((e) => log('warn', 'a2a_core_redis_health_emit_failed', errFields(e)))
  }
  sessionIds(): string[] { return [...this.sessions.keys()] }
  sessionCount(): number { return this.sessions.size }
  /** True iff the shared NATS connection is open (for health checks / tests). */
  natsUp(): boolean { return !!this.nc && !this.nc.isClosed() }

  private hasOwningSession(agentId: string): boolean {
    for (const s of this.sessions.values()) {
      if (s.agentId === agentId && !s.toolOnly) return true
    }
    return false
  }

  private makeToolOnlySessionKey(agentId: string, epoch: number): string {
    return `${agentId}#tool:${epoch}`
  }

  resumeUdsSessionInboxInject(agentId: string, epoch?: number): boolean {
    const found = this.findSession(agentId, epoch)
    if (!found) return false
    const [, session] = found
    if (session.toolOnly) return false
    session.a2a.resumeInboxInject('uds_session_ready')
    return true
  }

  private findSession(agentId: string, epoch?: number): [string, Session] | null {
    if (epoch !== undefined) {
      for (const entry of this.sessions) {
        const [, s] = entry
        if (s.agentId === agentId && s.epoch === epoch) return entry
      }
      return null
    }
    const direct = this.sessions.get(agentId)
    if (direct) return [agentId, direct]
    for (const entry of this.sessions) {
      if (entry[1].agentId === agentId) return entry
    }
    return null
  }

  private getSession(agentId: string): Session | undefined {
    return this.sessions.get(agentId) ?? this.findSession(agentId)?.[1]
  }

  // Open the ONE shared NATS connection. Transport auth mirrors A2AChannel.start():
  // devNoAuth/transportAuth='none' connect anonymously; otherwise nkey > creds.
  private async connectShared(label: string): Promise<NatsConnection> {
    const deployment = !!this.liveConfigConsumer || !!this.companionCoreReader || !!this.researchCoreReader
    if (deployment && !this.publicTransport) await this.refreshPublicTransport()
    const transportAuth = this.transportAuth
    const nkeyPath = this.nkeyPath
    const credsPath = this.credsPath
    const anon = deployment ? transportAuth === 'none' : this.devNoAuth || transportAuth === 'none'
    // FAIL CLOSED: the core authenticates the transport ONCE for every session it
    // multiplexes — each injected A2AChannel deliberately bypasses its own creds gate
    // trusting the core did so. So the core MUST present creds unless transport auth is
    // EXPLICITLY disabled; otherwise a misconfigured core would silently run the whole
    // fleet unauthenticated while logs imply creds. (Folds cross-model review P1.)
    if (!anon && !nkeyPath && !credsPath) {
      throw new Error('a2a-core: NATS creds required — set A2A_NKEY or A2A_CREDS, or set A2A_TRANSPORT_AUTH=none / A2A_DEV_NO_AUTH=1 to connect anonymously on purpose')
    }
    const connOpts: any = { servers: this.natsUrl, name: `a2a-core-${label}@${hostname()}`, reconnect: true, maxReconnectAttempts: -1 }
    if (deployment) {
      // Every pool member, including an initially anonymous one, dereferences the
      // applied policy on authentication. Reconnects cannot retain a captured path.
      connOpts.authenticator = publicTransportAuthenticator(() => {
        if (!this.publicTransport) throw new Error('public_local_live_config_required')
        return this.publicTransport
      })
    } else if (!anon) {
      if (nkeyPath) connOpts.authenticator = nkeyAuthenticator(new TextEncoder().encode((await Bun.file(nkeyPath).text()).trim()))
      else if (credsPath) connOpts.authenticator = credsAuthenticator(await Bun.file(credsPath).bytes())
    }
    return connect(connOpts)
  }

  /** Refresh the signed policy serially, without recreating connections or MCP sessions. */
  refreshPublicTransport(): Promise<void> {
    const refresh = this.publicTransportRefreshChain.then(() => this.applyPublicTransport())
    this.publicTransportRefreshChain = refresh.catch(() => {})
    return refresh
  }

  private async applyPublicTransport(): Promise<void> {
    if (this.researchCoreReader) {
      const settings = await this.researchCoreReader.read()
      if (this.stopping) return
      this.publicTransport = { transportAuth: settings.transportAuth, refreshMs: settings.operations.refreshIntervalMs }
      this.transportAuth = settings.transportAuth; this.nkeyPath = undefined; this.credsPath = undefined
      if (this.udsAcceptor) await this.udsAcceptor.rebind(`${settings.socketDir}/core.sock`)
      return
    }
    if (this.companionCoreReader) {
      const settings = await this.companionCoreReader.read()
      if (this.stopping) return
      this.publicTransport = { transportAuth: settings.transport_auth, refreshMs: settings.operations.refreshIntervalMs }
      this.transportAuth = settings.transport_auth; this.nkeyPath = undefined; this.credsPath = undefined
      if (this.udsAcceptor) await this.udsAcceptor.rebind(`${settings.socket_dir}/core.sock`)
      return
    }
    const consumer = this.liveConfigConsumer
    if (!consumer || this.stopping) return
    const config = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
    if (consumer !== this.liveConfigConsumer || this.stopping) return
    this.publicCoreVolumes ??= config.targets['full-codex'].services['a2a-core'].volumes
    if (this.udsAcceptor) {
      const path = config.targets['full-codex'].services['a2a-launcher'].workerRuntime!.coreSocketPath
      assertPublicCoreSocketMount(path, this.publicCoreVolumes)
      await this.udsAcceptor.rebind(path)
    }
    const environment = config.targets['full-codex'].services['a2a-core'].environment
    const next: PublicTransportConfiguration = { transportAuth: config.transportAuth,
      nkeyPath: environment?.A2A_NKEY, credsPath: environment?.A2A_CREDS, refreshMs: config.transportRefreshMs }
    const previous = this.publicTransport
    const changed = previous && (previous.transportAuth !== next.transportAuth
      || previous.nkeyPath !== next.nkeyPath || previous.credsPath !== next.credsPath)
    if (changed) {
      const sessions = [...this.sessions.values()]
      if (this.inflightAdds.size || sessions.some(session => !session.a2a.isPublicTransportIdle())) {
        previous.refreshMs = next.refreshMs; return
      }
      const agentIds = [...new Set(sessions.map(session => session.agentId))]
      if (agentIds.length) {
        // One MGET reads the whole pool's launcher lifecycle at one instant. Missing
        // records cannot prove idle, including dynamically launched workers.
        const records = await withTimeout(this.redis!.send('MGET', agentIds.map(id => `${config.lifecycle.keyPrefix}${id}`)),
          config.requestTimeoutMs, 'redis.transport.lifecycle') as Array<string | null>
        if (records.length !== agentIds.length) throw new Error('public_local_transport_lifecycle_required')
        for (const raw of records) {
          const lifecycle = raw ? JSON.parse(raw) : null
          if (!lifecycle || !['idle', 'terminal', 'error'].includes(lifecycle.state) || lifecycle.active_count !== 0
            || lifecycle.queue_count !== 0 || lifecycle.last_terminal?.delivered === false) {
            previous.refreshMs = next.refreshMs; return
          }
        }
      }
      // Admission can race the awaited Redis reads. Recheck local work immediately before
      // initiating all reconnects in the same event-loop turn.
      const currentSessions = new Set(this.sessions.values())
      if (this.stopping || this.inflightAdds.size || sessions.length !== currentSessions.size
        || sessions.some(session => !currentSessions.has(session) || !session.a2a.isPublicTransportIdle())) return
    }
    // Validate the selected Vault file before changing the applied policy.
    publicTransportAuthenticator(() => next)('')
    this.publicTransport = next
    this.transportAuth = next.transportAuth
    this.nkeyPath = next.nkeyPath; this.credsPath = next.credsPath
    if (changed && this.started) {
      const connections = new Set([this.nc, this.ncPublish, this.ncControl])
      await Promise.all([...connections].map(connection => connection?.reconnect()))
      await this.refreshPeerProtocolDescriptor()
    }
  }

  private armPublicTransportRefresh(): void {
    if (!this.publicTransport || this.stopping || !this.started || this.publicTransportTimer) return
    this.publicTransportTimer = setTimeout(async () => {
      this.publicTransportTimer = undefined
      try { await this.refreshPublicTransport() }
      catch (error) { if (!this.stopping) log('warn', 'core_transport_refresh_failed', errFields(error)) }
      this.armPublicTransportRefresh()
    }, this.publicTransport.refreshMs)
    this.publicTransportTimer.unref?.()
  }

  private stopPublicTransportRefresh(): void {
    if (this.publicTransportTimer) clearTimeout(this.publicTransportTimer)
    this.publicTransportTimer = undefined
  }

  // Boot: open the shared connections + construct the shared stateless tool fronts.
  // The ALLOYIUM_A2A stream is provisioned (idempotently) by the first session's
  // A2AChannel.ensureStream — the core does not fork the stream config here.
  // Deliberately NOT `async`: returns the memoized in-flight promise BY IDENTITY so
  // concurrent callers share ONE start (an async wrapper would hand each caller a distinct
  // promise object, defeating the dedup). Same rationale for stop().
  start(): Promise<void> {
    // stopping/stopped wins OVER started: once stop() has latched, a concurrent start() must
    // reject even in the window before _doStop() flips `started` false (folds GPT-5.5 P1).
    if (this.stopPromise) return Promise.reject(new Error('a2a-core: cannot start() a core that is stopping/stopped — construct a fresh A2ACore'))
    if (this.started) return Promise.resolve()
    // Concurrent/re-entrant start() awaits the SAME in-flight start — never a 2nd conn set.
    if (!this.startPromise) this.startPromise = this._doStart()
    return this.startPromise
  }

  private async _doStart(): Promise<void> {
    try {
      const staticPeer = process.env.A2A_CORE_INBOX_PREPARE_AGENT_ID?.trim()
      if (staticPeer && this.inboxRoot) prepareCoreInbox(this.inboxRoot, staticPeer, this.sessionDefaults.inboxDbPath ?? process.env.A2A_INBOX_DB ?? process.env.A2A_MSG_STORE_DB ?? './a2a-inbox.sqlite3')

      // Open the traffic-class pool (spec §7.7). consume = primary; publish/control split per
      // natsPoolSize (3=all distinct, 2=publish+control shared, 1=single conn). Subject-mux means
      // the 300 durable consumers all ride the ONE consume conn → ~3 total conns, not 300.
      // Assign each conn to its instance field AS it opens (folds cross-model P1): if a later
      // connect throws, the catch's drain-Set already holds every conn opened so far — no leak.
      if (this.researchCoreBootstrapFile) {
        this.researchCoreReader = openResearchCoreReader(this.researchCoreBootstrapFile, this.researchPeerId)
        if (this.researchCoreReader.requesterId !== this.coreAgentId) throw new Error('research_core_identity_required')
      }
      this.liveConfigConsumer = !this.companionCoreReader && !this.researchCoreReader && process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE
        ? openLiveConfig(process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE) : undefined
      if (this.liveConfigConsumer || this.companionCoreReader || this.researchCoreReader) { await this.refreshCoreOperations(); await this.refreshPublicTransport() }
      const n = this.natsPoolSize
      this.nc = await this.connectShared('consume')
      if (this.deploymentContract) {
        const bootstrapIfMissing = process.env.ALLOYIUM_BUS_SENTINEL_BOOTSTRAP === '1' || process.env.ALLOYIUM_BUS_SENTINEL_BOOTSTRAP === 'true'
        await ensureNatsDeploymentSentinel(this.nc, this.deploymentContract, { bootstrapIfMissing })
      }
      this.ncPublish = n >= 2 ? await this.connectShared('publish') : this.nc
      this.ncControl = n >= 3 ? await this.connectShared('control') : this.ncPublish
      this.js = this.nc.jetstream()
      this.jsPublish = this.ncPublish.jetstream()
      this.redis = createResilientRedis(this.redisUrl, { label: 'a2a-core', onHealthChange: (h) => this.onRedisHealthChange(h) })
      if (this.deploymentContract) {
        await ensureRedisDeploymentSentinel(this.redis, this.deploymentContract, {
          bootstrapIfMissing: process.env.ALLOYIUM_BUS_SENTINEL_BOOTSTRAP === '1' || process.env.ALLOYIUM_BUS_SENTINEL_BOOTSTRAP === 'true',
        })
      }
      this.initializeIntegrationTools()
      if (this.companionCoreReader && this.companionInboxStore) {
        this.companionReceiver = await startCompanionReceiver(this.companionCoreReader, this.companionInboxStore,
          this.buildSessionOpts(this.companionCoreReader.peerId))
      }
      this.presence = new PresenceClaimer(this.redis, {
        agentId: this.coreAgentId,
        host: this.runtimeHost,
        keyPrefix: this.presenceKeyPrefix,
        ttlS: this.presenceTtlS,
        heartbeatMs: this.heartbeatMs,
        deployment: this.deploymentContract ? {
          deployment_id: this.deploymentContract.deploymentId,
          bus_id: this.deploymentContract.busId,
          host_id: this.deploymentContract.hostId,
          contract_fingerprint: this.deploymentContract.fingerprint,
        } : undefined,
      })
      const claim = await this.presence.start()
      // 'dup' is NOT terminal: PresenceClaimer keeps retrying until it owns the key (e.g. after a dead
      // predecessor's stale key expires), and the status plane gates its self-beat on isOwned() — so a
      // non-owner core never emits a 2nd loop_seq stream for this identity (folds the gate P0+P1).
      log(claim === 'ok' ? 'info' : 'warn', claim === 'ok' ? 'a2a_core_presence_claimed' : 'a2a_core_presence_dup_retrying', { agent_id: this.coreAgentId })
      // SLICE 3/3.1: beat/status planes on the CONTROL traffic class (ncControl) so they can't
      // HOL-block the A2A inbox. Emits the core's own beat+status as SIGNED a2a envelopes (per-host
      // identity) when a core seed is configured; relays agent beats post-shim.
      const coreSigner = await this.resolveCoreSigner()
      this.statusPlane = new StatusPlane(this.ncControl!, { prefix: this.prefix, coreBeatMs: this.statusBeatMs, coreSigner, presenceOwned: () => this.presence?.isOwned() ?? false })
      this.statusPlane.setCoreStateProvider(() => this.coreStatusState())
      this.statusPlane.start()
      this.coreProtocolStartedAt = new Date().toISOString()
      await this.refreshPeerProtocolDescriptor()
      this.armPeerProtocolRefresh()
      this.started = true
      this.armCoreOperationsRefresh()
      this.armPublicTransportRefresh()
      log('info', 'a2a_core_started', { nats: this.natsUrl, pool: n, stream: this.stream, transport: this.devNoAuth ? 'devNoAuth' : (this.transportAuth ?? 'creds'), prefix: this.prefix ?? DEFAULT_A2A_SUBJECT_PREFIX, deployment_id: this.deploymentContract?.deploymentId, bus_id: this.deploymentContract?.busId, host_id: this.deploymentContract?.hostId, contract_fingerprint: this.deploymentContract?.fingerprint, protocol_version: this.protocolVersion ?? DEFAULT_A2A_PROTOCOL_VERSION, features: this.currentCoreFeatureTokens().length })
    } catch (e) {
      // Partial-failure cleanup: drain every DISTINCT pool conn already opened + close Redis so
      // a failed boot leaks nothing. (Set dedups when natsPoolSize<3 shares conns.) (Review P2.)
      this.stopCoreOperationsRefresh()
      await this.companionReceiver?.stop().catch(() => {})
      this.companionReceiver = undefined
      this.stopPublicTransportRefresh()
      this.stopPeerProtocolRefresh()
      await this.releasePeerProtocolDescriptor().catch(() => {})
      try { this.statusPlane?.stop() } catch {}; this.statusPlane = undefined
      try { await this.presence?.stop() } catch {}; this.presence = undefined
      for (const c of new Set([this.nc, this.ncPublish, this.ncControl])) { try { await c?.drain() } catch {} }
      try { this.researchCoreReader?.close() } catch {}
      this.researchCoreReader = undefined
      try { this.liveConfigConsumer?.close() } catch {}
      try { this.companionCoreReader?.close() } catch {}
      this.liveConfigConsumer = undefined
      try { (this.redis as any)?.close?.() } catch {}
      try { this.verdictBindingStore?.client.close() } catch {}
      this.verdictBindingStore = undefined
      this.nc = undefined; this.js = undefined; this.ncPublish = undefined; this.jsPublish = undefined; this.ncControl = undefined; this.redis = undefined
      this.startPromise = null // allow a fresh start() to retry after a failed boot
      throw e
    }
  }

  private initializeIntegrationTools(): void {
    if (this.companionCoreReader) return // Peer reads need no optional integration adapter.
    // Managed adapters keep their explicitly configured integrations until an audited
    // enrollment migrates them. Resolver existence alone is not an enrollment.
    const resolver = this.liveConfigConsumer?.resolver ?? null
    const reader = this.integrationReader(this.liveConfigConsumer?.requesterId ?? this.coreAgentId)
    // 06a #468: brain endpoint from the integration reader. 05a #830: skill policy from the live config plane.
    this.brain = new BrainTools({ ...(resolver ? { readConfiguration: () => reader('brain') } : {}),
      runtimeConfigResolver: this.sessionPolicyResolver() })
    this.kai = new KaiTools({ ...(resolver ? { readConfiguration: () => reader('kai') } : {}) })
    this.vault = new VaultTools({ runtimeConfigResolver: this.liveConfigConsumer?.resolver ?? runtimeConfigResolverFromRedis(this.redis!),
      agentId: this.liveConfigConsumer?.requesterId ?? this.coreAgentId })
  }

  /** Each call follows signed file references without changing the running mount boundary. */
  private integrationReader(requesterId: string) {
    const consumer = this.liveConfigConsumer
    return integrationConfigurationReader(consumer?.resolver ?? null, requesterId, consumer ? async (service, revision) => {
      const result = await consumer.resolver.config({ requester: bindDirectRequester(consumer.requesterId), key: PUBLIC_LOCAL_STACK_KEY })
      // Do not combine an enabled endpoint with credentials from a later disable
      // or rollback. A publication racing these reads fails this call closed.
      if (!result.found || result.stale || result.fallback || result.effective_revision !== revision) {
        throw new Error('public_local_integration_revision_unavailable')
      }
      const deployment = validatePublicLocalStack(result.value, result.artifact_digests ?? {})
      const environment = deployment.targets['full-codex'].services['a2a-core'].environment ?? {}
      return readPublicIntegrationCredentials(service, environment, this.publicCoreVolumes)
    } : undefined)
  }

  private async refreshCoreOperations(): Promise<void> {
    const consumer = this.liveConfigConsumer
    const operations = this.researchCoreReader ? (await this.researchCoreReader.read()).operations
      : this.companionCoreReader ? (await this.companionCoreReader.read()).operations
      : await readCoreOperations(consumer!.resolver, consumer!.requesterId)
    if (consumer !== this.liveConfigConsumer || this.stopping) return
    this.operations = operations
    this.statusBeatMs = this.operations.coreBeatMs
    this.statusPlane?.setCoreBeatMs(this.statusBeatMs)
  }

  private armCoreOperationsRefresh(): void {
    if ((!this.liveConfigConsumer && !this.companionCoreReader && !this.researchCoreReader) || !this.operations || this.stopping || !this.started) return
    this.operationsTimer = setTimeout(async () => {
      this.operationsTimer = undefined
      try { await this.refreshCoreOperations() }
      catch (error) {
        this.statusPlane?.setCoreBeatMs(0)
        log('warn', 'core_operations_refresh_failed', errFields(error))
      }
      this.armCoreOperationsRefresh()
    }, this.operations.refreshIntervalMs)
  }

  private stopCoreOperationsRefresh(): void {
    if (this.operationsTimer) clearTimeout(this.operationsTimer)
    this.operationsTimer = undefined
  }

  // Register an agent session: construct an A2AChannel bound to `agentId` over the
  // shared connections, routing its inbound to `inject` (in the full build this is the
  // session's UDS to the shim; in the skeleton it's any sink). Returns ok:false rather
  // than throwing on a duplicate id or a failed start, so one bad session never takes
  // the core (or the other 299 sessions) down.
  async addSession(agentId: string, inject: Inject, opts: Partial<A2AChannelOpts> = {}): Promise<AddSessionResult> {
    if (this.companionCoreReader) return { ok: false, agentId, error: 'session_start_failed' }
    if (!this.started || this.stopping || !this.nc || !this.redis) return { ok: false, agentId, error: 'core_not_started' }
    if (this.hasOwningSession(agentId)) return { ok: false, agentId, error: 'session_exists' }
    // Track the in-flight add so a concurrent stop() waits it out — letting it roll itself
    // back over the STILL-LIVE bus rather than strand a presence/consumer on a drained one.
    const p = this._doAddSession(agentId, inject, opts)
    this.inflightAdds.add(p)
    try { return await p } finally { this.inflightAdds.delete(p) }
  }

  // Build the A2AChannelOpts for a session: caller-tunable defaults FIRST, then the core-
  // AUTHORITATIVE fields LAST so a caller can NEVER override identity / routing / shared
  // handles — addSession('alice', …, {agentId:'bob', prefix:'x'}) stays 'alice' on the core
  // prefix (else the channel would sign/claim/consume as 'bob' on a divergent namespace).
  // The `prefix: this.prefix` lock is UNCONDITIONAL (gate review P2-1): in prod this.prefix is
  // undefined (test-isolation-only), and the old `...(this.prefix ? {prefix} : {})` let a
  // caller's opts.prefix survive the spread (self-DoS); `prefix: undefined` shadows it and
  // A2AChannel still applies its 'alloyium.a2a.' default. Exposed so the LOCK is unit-tested
  // directly (no bus) — including the prod case this.prefix === undefined.
  /**
   * The one peer of a dedicated single-peer core, or undefined for a shared core. A core is dedicated
   * when its construction binds its sessions to one peer: a verified Companion core reader (its peer)
   * or a research core bootstrap (the research peer). Both refuse every other peer. This is the one
   * rule for "no inbox root, private inbox, no 13331 check"; add a new binding here, never a product test.
   */
  get dedicatedPeerId(): string | undefined {
    if (this.companionCoreReader) return this.companionCoreReader.peerId
    if (this.researchCoreBootstrapFile) return this.researchPeerId
    return undefined
  }

  buildSessionOpts(agentId: string, opts: Partial<A2AChannelOpts> = {}): A2AChannelOpts {
    if (this.researchCoreBootstrapFile && agentId !== this.researchPeerId) throw new Error('research_core_peer_denied')
    // Review #831 G3-G1: only the bound peer of a dedicated core runs without the per-agent inbox. A shared
    // core can never reach this branch: its root is resolved at construction (or construction fails).
    if (!this.inboxRoot && agentId !== this.dedicatedPeerId) throw new Error('core_inbox_root_required')
    if (isResearchReviewerPeer(agentId) && this.devNoAuth) throw new Error('research_signature_verification_required')
    const inboxDbPath = this.inboxRoot ? prepareCoreInbox(this.inboxRoot, agentId, this.sessionDefaults.inboxDbPath ?? process.env.A2A_INBOX_DB ?? process.env.A2A_MSG_STORE_DB ?? './a2a-inbox.sqlite3') : undefined
    return {
      ...this.sessionDefaults,
      ...opts,
      ...(this.researchCoreReader ? { readMaxSendBytes: async () => (await this.researchCoreReader!.read()).sendBytes,
        readPublicVerificationTimeoutMs: async () => (await this.researchCoreReader!.read()).requestTimeoutMs } : {}),
      ...(this.liveConfigConsumer ? { readMaxSendBytes: () => this.readWorkerSendBytes(agentId),
        readPublicVerificationTimeoutMs: async () => {
          const consumer = this.liveConfigConsumer!
          return (await readPublicLocalStack(consumer.resolver, consumer.requesterId)).requestTimeoutMs
        } } : {}),
      ...(this.companionCoreReader ? { readMaxSendBytes: async () => {
        const reader = this.companionCoreReader!
        if (agentId !== reader.peerId) throw new Error('companion_core_consumer_binding')
        return readCompanionTransportBytes(await reader.read())
      } } : {}),
      enabled: true,
      agentId,
      ...(inboxDbPath ? { inboxDbPath } : {}),
      ...(isResearchReviewerPeer(agentId) ? { profilePresence: (() => {
        const resolved = resolveAgentProfile({ channelsDir: import.meta.dir, cwd: import.meta.dir, agentId,
          env: { CODEX_AGENT_ROLE: 'quant-research', CODEX_AGENT_PROFILE_REQUIRED: '1' } })
        if (!resolved.enabled) throw new Error('research_profile_missing')
        return profilePresenceFromResolvedProfile(resolved.profile)
      })() } : {}),
      allowSignedDirectSelfMessages: !!this.companionCoreReader && agentId === this.companionCoreReader.peerId,
      natsUrl: this.natsUrl, redisUrl: this.redisUrl, transportAuth: this.transportAuth, devNoAuth: this.devNoAuth,
      prefix: this.prefix,
      stream: this.stream,
      // Inject the traffic-class POOL (spec §7.7) instead of a single shared NATS: consume is
      // primary; publish/control split off (or alias the same conn when natsPoolSize<3).
      sharedPool: { consume: this.nc!, publish: this.ncPublish!, control: this.ncControl!, jsConsume: this.js, jsPublish: this.jsPublish },
      sharedRedis: this.redis,
      sharedKeyCache: this.keyCache,
    }
  }

  private async readWorkerSendBytes(agentId: string): Promise<number | undefined> {
    const consumer = this.liveConfigConsumer!
    const config = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
    const services = config.targets['full-codex'].services
    const enrolled = Object.values(services).find(service => service.principalId === agentId)
    if (enrolled?.workerSettings) return enrolled.workerSettings.maxBytes
    if (enrolled) return undefined // Existing non-worker sessions retain their adapter's send policy.
    const grantConfig = await this.readLauncherGrantConfiguration()
    const raw = await publicLauncherGrantOperation(this.redis!, grantConfig, { kind: 'get', agentId })
    const grant = raw ? JSON.parse(raw) : null
    if (grant?.agent_id !== agentId || !['codex', 'claude'].includes(grant.kind)) throw new Error('public_local_worker_settings_required')
    return services[grant.kind === 'codex' ? 'codex-gw' : 'claude-gw'].workerSettings!.maxBytes
  }

  private async readLauncherGrantConfiguration() {
    const consumer = this.liveConfigConsumer!
    return readPublicLauncherGrantConfiguration(this.redis!, consumer.resolver, consumer.requesterId, consumer.deploymentId)
  }

  private async readLauncherConfiguration(): Promise<LauncherConfiguration> {
    const consumer = this.liveConfigConsumer!
    const deployment = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
    const launcherAccessFile = deployment.targets['full-codex'].services['a2a-core'].environment?.A2A_LAUNCHER_TOKEN_FILE
    if (!launcherAccessFile) throw new Error('public_local_core_launcher_file_required')
    return {
      launcherUrl: deployment.launch.launcherUrl, launcherAccessFile,
      timeoutMs: deployment.requestTimeoutMs, assertionAgeMs: deployment.launch.assertionAgeMs,
    }
  }

  /** Every supported session reads limits from its signed configuration authority. */
  private taskboardEpicLimitsReader(agentId: string, resolver?: RuntimeConfigResolver | null) {
    return (signal?: AbortSignal) => readTaskboardEpicLimits(resolver ?? this.liveConfigConsumer?.resolver ?? runtimeConfigResolverFromRedis(this.redis!), agentId, signal)
  }

  /** Session policy resolver: an injected resolver wins, then the enrolled live consumer, then the Redis projection. */
  private sessionPolicyResolver(): RuntimeConfigResolver | null {
    if (this.runtimeConfigResolver !== undefined) return this.runtimeConfigResolver
    return this.liveConfigConsumer?.resolver ?? runtimeConfigResolverFromRedis(this.redis!)
  }

  private async _doAddSession(agentId: string, inject: Inject, opts: Partial<A2AChannelOpts>): Promise<AddSessionResult> {
    // A dedicated core admits sessions only through its authenticated UDS route.
    if (this.companionCoreReader) return { ok: false, agentId, error: 'session_start_failed' }
    // Dedicated tunnel identities require the authenticated UDS hello. An internal
    // addSession caller cannot bypass that binding by selecting the same agent id.
    try {
      if (await readTunnelEnrollment(this.redis!, agentId)) return { ok: false, agentId, error: 'session_start_failed' }
    } catch { return { ok: false, agentId, error: 'session_start_failed' } }
    const research = this.researchToolsFor(agentId)
    const researchActions = this.researchActionsFor(agentId, research)
    const { results, resultsGuard } = this.resultsFor(agentId)
    const observer: Inject = async (content, attrs) => {
      if (researchActions) await researchActions.operatorMessage(content, attrs ?? {}).catch(() => null)
      await resultsGuard?.observe(attrs ?? {})
      await inject(content, attrs)
    }
    const a2a = new A2AChannel(observer, this.buildSessionOpts(agentId, opts))
    const launcher = new AgentLauncherTools({
      agentId,
      runtimeConfigResolver: this.sessionPolicyResolver(),
      // Public consumers have no legacy startup ACL to fall back to.
      allowedAgentIds: this.liveConfigConsumer ? [] : undefined,
      ...(this.liveConfigConsumer ? { readConfiguration: () => this.readLauncherConfiguration() } : {}),
      externalSign: opts.externalSign,
      signingKeyPath: opts.signingKeyPath,
    })
    const access = new AccessTokenIssuerTools({
      runtimeConfigResolver: this.runtimeConfigResolver === undefined ? runtimeConfigResolverFromRedis(this.redis!) : this.runtimeConfigResolver,
      redis: this.redis!,
      runtimeId: agentId,
      agentId,
      ...(this.liveConfigConsumer ? { readLauncherGrantConfiguration: () => this.readLauncherGrantConfiguration() } : {}),
      externalSign: opts.externalSign,
      signingKeyPath: opts.signingKeyPath,
    })
    const vaultRead = new VaultReadTools({ access, agentId, redis: this.redis! })
    const integrationResolver = this.liveConfigConsumer?.resolver ?? null
    const readIntegration = this.integrationReader(agentId)
    // Managed enrollment failures return a denying resolver; null denotes an unmanaged consumer.
    const policyResolver = integrationResolver ? undefined : this.sessionPolicyResolver() ?? undefined
    const taskboard = new TaskboardTools({
      access, agentId, readEpicReadLimits: this.taskboardEpicLimitsReader(agentId),
      runtimeConfigResolver: policyResolver,
      ...(integrationResolver ? { readConfiguration: () => readIntegration('taskboard') } : {}),
      verdictBindingSink: this.verdictBindingSinkFor(agentId),
    })
    const forgejo = new ForgejoTools({ access, agentId, ...(integrationResolver ? { readConfiguration: () => readIntegration('forgejo') } : {}) })
    // Wrap start() in try/catch: A2AChannel.start() self-heals + returns today, but the
    // AddSessionResult contract must not depend on "start never throws" (GPT5.5-1).
    let startErr: unknown
    try { await a2a.start() } catch (e) { startErr = e }
    // RE-CHECK after the await (CF-1 must-fix): if the core began stopping, lost its conns,
    // or a concurrent add won this id while we awaited, ROLL THIS SESSION BACK so it never
    // strands a presence claim / durable consumer / map entry on a torn-down or dup core.
    if (startErr || !a2a.isStarted() || this.stopping || !this.started || !this.nc || !this.redis || this.hasOwningSession(agentId)) {
      await a2a.stop().catch(() => {}) // releases presence + stops the consumer (shared conns untouched)
      if (this.stopping || !this.started || !this.nc || !this.redis) return { ok: false, agentId, error: 'core_not_started' }
      if (this.hasOwningSession(agentId)) return { ok: false, agentId, error: 'session_exists' }
      log('warn', 'a2a_core_session_start_failed', { agent_id: agentId, ...(startErr ? errFields(startErr) : {}) })
      return { ok: false, agentId, error: 'session_start_failed' }
    }
    this.sessions.set(agentId, { sessionKey: agentId, agentId, a2a, inject, launcher, access, vaultRead, taskboard, forgejo, research, researchActions, results, resultsGuard })
    log('info', 'a2a_core_session_added', { agent_id: agentId, sessions: this.sessions.size })
    return { ok: true, agentId }
  }

  // SLICE #15 ph2 — stand up one MCP-over-UDS session per shim connection. Mirrors the
  // addSession/_doAddSession lifecycle (guards, inflightAdds, post-await re-check + rollback),
  // and additionally builds + connects the per-session MCP server over the UDS transport.
  async addUdsSession(agentId: string, wiring: UdsSessionWiring, opts: Partial<A2AChannelOpts> = {}): Promise<AddSessionResult> {
    if (!this.started || this.stopping || !this.nc || !this.redis) return { ok: false, agentId, error: 'core_not_started' }
    if (opts.toolOnly !== true && this.hasOwningSession(agentId)) return { ok: false, agentId, error: 'session_exists' }
    const p = this._doAddUdsSession(agentId, wiring, opts)
    this.inflightAdds.add(p)
    try { return await p } finally { this.inflightAdds.delete(p) }
  }

  private async _doAddUdsSession(agentId: string, wiring: UdsSessionWiring, opts: Partial<A2AChannelOpts>): Promise<AddSessionResult> {
    if (isResearchReviewerPeer(agentId) || isResultsQueryPeer(agentId)) {
      try {
        if (await readTunnelEnrollment(this.redis!, agentId)) return { ok: false, agentId, error: 'session_start_failed' }
      } catch { return { ok: false, agentId, error: 'session_start_failed' } }
    }
    const toolOnly = opts.toolOnly === true
    if (this.companionCoreReader) {
      await this.companionCoreReader.read()
      if (!toolOnly || agentId !== this.companionCoreReader.peerId) return { ok: false, agentId, error: 'session_start_failed' }
    }
    const sessionKey = toolOnly ? this.makeToolOnlySessionKey(agentId, wiring.epoch) : agentId
    // Cycle-break: the inject primitive (given to A2AChannel) routes a channel event through the
    // per-session MCP server's notification override -> wiring.ctxInject -> UDS frame. But the
    // server needs this A2AChannel instance to exist first, so bind it late via serverRef.
    // sanitizeBody is applied HERE (A2AChannel passes RAW body to inject) for byte-parity with webhook.ts.
    let serverRef: Server | TunnelMcpSession | undefined
    const launcher = this.companionCoreReader ? undefined : new AgentLauncherTools({
      agentId,
      runtimeConfigResolver: this.sessionPolicyResolver(),
      // Public consumers have no legacy startup ACL to fall back to.
      allowedAgentIds: this.liveConfigConsumer ? [] : undefined,
      ...(this.liveConfigConsumer ? { readConfiguration: () => this.readLauncherConfiguration() } : {}),
      externalSign: wiring.externalSign,
      signingKeyPath: opts.signingKeyPath,
    })
    const access = this.companionCoreReader ? undefined : new AccessTokenIssuerTools({
      runtimeConfigResolver: this.runtimeConfigResolver === undefined ? runtimeConfigResolverFromRedis(this.redis!) : this.runtimeConfigResolver,
      redis: this.redis!,
      runtimeId: agentId,
      agentId,
      ...(this.liveConfigConsumer ? { readLauncherGrantConfiguration: () => this.readLauncherGrantConfiguration() } : {}),
      externalSign: wiring.externalSign,
      signingKeyPath: opts.signingKeyPath,
    })
    const vaultRead = access ? new VaultReadTools({ access, agentId, redis: this.redis! }) : undefined
    const integrationResolver = this.liveConfigConsumer?.resolver ?? null
    const readIntegration = this.integrationReader(agentId)
    // Managed enrollment failures return a denying resolver; null denotes an unmanaged consumer.
    const policyResolver = this.companionCoreReader ? undefined : integrationResolver ? undefined : this.sessionPolicyResolver() ?? undefined
    const taskboard = this.companionCoreReader ? undefined : new TaskboardTools({
      access: access!, agentId, readEpicReadLimits: this.taskboardEpicLimitsReader(agentId),
      runtimeConfigResolver: policyResolver,
      ...(integrationResolver ? { readConfiguration: () => readIntegration('taskboard') } : {}),
      verdictBindingSink: this.verdictBindingSinkFor(agentId),
    })
    const forgejo = this.companionCoreReader ? undefined : new ForgejoTools({ access: access!, agentId, ...(integrationResolver ? { readConfiguration: () => readIntegration('forgejo') } : {}) })
    const research = this.researchToolsFor(agentId)
    const researchActions = this.researchActionsFor(agentId, research)
    const { results, resultsGuard } = this.resultsFor(agentId)
    const inject: Inject = async (content, attrs) => {
      if (researchActions) await researchActions.operatorMessage(content, attrs ?? {}).catch(() => null)
      await resultsGuard?.observe(attrs ?? {})
      if (!serverRef) throw new Error('a2a-core: session mcp server not ready')
      const meta = attrs && attrs.kind === 'direct' && typeof attrs.id === 'string'
        ? { ...attrs, notifId: attrs.id }
        : attrs
      await serverRef.notification({
        method: 'notifications/claude/channel',
        params: { content: sanitizeBody(content), meta },
      })
    }
    const channelOpts = { ...opts, externalSign: wiring.externalSign }
    const a2a = new A2AChannel(inject, this.buildSessionOpts(agentId, channelOpts))
    let tunnel: TunnelGuard | undefined
    let tunnelResolver: RuntimeConfigResolver | null = null
    let startErr: unknown
    try {
      const enrollment = await readTunnelEnrollment(this.redis!, agentId)
      if ((isResearchReviewerPeer(agentId) || isResultsQueryPeer(agentId)) && enrollment) throw new Error('research_tunnel_enrollment_denied')
      if (this.companionCoreReader && !enrollment) throw new Error('companion_core_policy_binding')
      if (enrollment) {
        if (this.hasSession(agentId)) throw new Error('tunnel_session_exists')
        const hello = wiring.authenticatedHello
        if (!toolOnly || !hello?.deploymentId || !hello.busId || !hello.hostId
          || hello.publicKeySha256 !== enrollment.public_key_sha256
          || !this.deploymentContract || hello.deploymentId !== this.deploymentContract.deploymentId
          || hello.busId !== this.deploymentContract.busId || hello.hostId !== this.deploymentContract.hostId) throw new Error('tunnel_identity_mismatch')
        const bootstrap = this.tunnelBootstrapFile ? await openTunnelBootstrap(this.tunnelBootstrapFile, { redis: this.redis!, expectedUrl: this.redisUrl }) : null
        tunnelResolver = bootstrap?.resolver ?? runtimeConfigResolverFromRedis(this.redis!)
        const reader = this.companionCoreReader ? undefined : new TunnelTaskboardReader(access!)
        const credentialBroker = this.companionCoreReader ? undefined : new JobSiteCredentialBroker()
        tunnel = new TunnelGuard(enrollment, {
          peerId: agentId, sessionId: hello.sessionId, deploymentId: hello.deploymentId, busId: hello.busId, hostId: hello.hostId,
        }, tunnelResolver, this.redis!, (name, args, policy, signal, revalidate) =>
          name === 'a2a_send' && policy.send?.delegation ? dispatchCompanionSend(a2a, args, policy, signal, revalidate)
            : name === 'a2a-inbox-messages' ? a2a.callTool(name, { ...args,
              ...(args.action === 'wait' ? { timeout_ms: args.timeout_ms ?? policy.limits.inbox_wait_timeout_ms } : {}) },
              { signal, beforePublish: async () => { await revalidate?.() },
                ...(this.companionCoreReader && LOCAL_COMPANION ? { inboxSenders: policy.peer_ids } : {}) })
            : this.companionCoreReader ? a2a.callTool(name, args) : isJobSiteTool(name) ? credentialBroker!.call(name, args, policy, signal, revalidate)
            : name.startsWith('a2a_taskboard_') ? reader!.call(name, args, policy, signal) : a2a.callTool(name, args,
              name === 'a2a_send' ? { signal, beforePublish: async () => { await revalidate?.() } } : undefined), Date.now,
          bootstrap?.adminVerifier ?? (process.env.RUNTIME_CONFIG_TRUST_FILE ? new FileRuntimeConfigProjectionVerifier(process.env.RUNTIME_CONFIG_TRUST_FILE, 'admin_issuers') : undefined),
          this.companionCoreReader ? current => validateCompanionPolicyScope(current.value) : undefined)
        await tunnel.policy()
      }
      await a2a.start()
    } catch (e) { startErr = e }

    const session: Session = {
      sessionKey, agentId, a2a, inject, launcher, access, vaultRead, taskboard, forgejo,
      research, researchActions, results, resultsGuard, toolOnly, epoch: wiring.epoch, transport: wiring.transport, tunnel, tunnelResolver,
    }
    const jobTools: JobToolHandlers = {
      list: () => this.listJobTools(session),
      call: (name, args) => this.callJobTool(session, name, args),
    }
    let mcpServer: Server | TunnelMcpSession | undefined
    let connectErr: unknown
    if (!startErr && a2a.isStarted()) {
      try {
        mcpServer = tunnel ? await buildTunnelMcpServer(tunnel, this.companionEvents, jobTools) : buildSessionMcpServer({
          agentId,
          host: this.runtimeHost,
          channel: a2a,
          brain: this.brain,
          kai: this.kai,
          vault: this.vault,
          access: access!,
          vaultRead,
          taskboard: taskboard!,
          forgejo: forgejo!,
          launcher: launcher!,
          research, researchActions, results, resultsGuard,
          jobTools,
          inject: wiring.ctxInject,
          authorizeLegacy: async () => {
            try { if (this.researchCoreReader) await this.researchCoreReader.read(); return await readTunnelEnrollment(this.redis!, agentId) === null } catch { return false }
          },
          ...(this.researchCoreReader ? { readPendingInjectCap: async () => (await this.researchCoreReader!.read()).operations.pendingInjectCap } : {}),
          ...(this.liveConfigConsumer ? { readPendingInjectCap: async () => {
            const consumer = this.liveConfigConsumer!
            return (await readCoreOperations(consumer.resolver, consumer.requesterId)).pendingInjectCap
          } } : {}),
        })
        serverRef = mcpServer
        await mcpServer.connect(wiring.transport)
        // A connected interactive session has no separate job gateway to call
        // markWorkerReady. Without a ready timestamp even healthy heartbeats
        // cannot clear a transient lifecycle publication failure.
        // Leave capacity-bearing workers to their own runtime readiness checks.
        if (!toolOnly && !tunnel && a2a.getWorkerLifecycle()?.policy_eligible === false) {
          await a2a.markWorkerReady()
        }
      } catch (e) { connectErr = e }
    }

    const duplicate = tunnel ? this.hasSession(agentId) : toolOnly ? this.sessions.has(sessionKey) : this.hasOwningSession(agentId)
    if (startErr || connectErr || !a2a.isStarted() || this.stopping || !this.started || !this.nc || !this.redis || duplicate) {
      await mcpServer?.close().catch(() => {})
      await wiring.transport.close().catch(() => {})
      await a2a.stop().catch(() => {})
      if (this.stopping || !this.started || !this.nc || !this.redis) return { ok: false, agentId, error: 'core_not_started' }
      if (duplicate) return { ok: false, agentId, error: 'session_exists' }
      const err = startErr ?? connectErr
      log('warn', 'a2a_core_uds_session_start_failed', { agent_id: agentId, ...(err ? errFields(err) : {}) })
      return { ok: false, agentId, error: 'session_start_failed' }
    }

    session.mcpServer = mcpServer
    this.sessions.set(sessionKey, session)
    log('info', 'a2a_core_uds_session_added', { agent_id: agentId, session_key: sessionKey, tool_only: toolOnly, epoch: wiring.epoch, sessions: this.sessions.size })
    return { ok: true, agentId, epoch: wiring.epoch }
  }

  // Drop a session: stop its A2AChannel (consumer/subs/timers/presence) WITHOUT
  // touching the shared connections, and unregister it.
  async removeSession(agentId: string, epoch?: number): Promise<boolean> {
    const found = this.findSession(agentId, epoch)
    if (!found) return false
    const [sessionKey, s] = found
    // CAS by {agentId, epoch} (§B.5 / §A.8 #8): a stale OLD connection closing (carrying its own
    // older epoch) must NOT evict the session a newer epoch's reconnect just installed. Skipped
    // when either side has no epoch (plain addSession sessions) — old removeSession behavior.
    if (epoch !== undefined && s.epoch !== undefined && s.epoch !== epoch) {
      log('info', 'a2a_core_session_remove_stale_epoch', { agent_id: agentId, have: s.epoch, got: epoch })
      return false
    }
    s.researchActions?.close()
    this.sessions.delete(sessionKey)
    await s.mcpServer?.close().catch(() => {})
    await s.transport?.close().catch(() => {})
    await s.a2a.stop().catch((e) => log('warn', 'a2a_core_session_stop_failed', { agent_id: agentId, ...errFields(e) }))
    log('info', 'a2a_core_session_removed', { agent_id: agentId, epoch: s.epoch, sessions: this.sessions.size })
    return true
  }

  hasSession(agentId: string): boolean { return this.findSession(agentId) !== null }

  private async readJobProfile(session: Session) {
    const { agentId } = session
    try {
      const resolver = session.tunnelResolver ?? this.researchCoreReader?.resolver ?? this.sessionPolicyResolver()
      if (!resolver) return session.jobProfileNoRowVerified === false ? null : undefined
      const projection = await resolver.readConfiguration()
      // A failed read cannot expand a job's tool set. Only a verified
      // unrestricted session may fall back to its normal authorization gates.
      if (!projection.ok) {
        log('warn', 'job_tool_profile_unavailable', { agent_id: agentId, reason: projection.reason })
        return session.jobProfileNoRowVerified ? undefined : null
      }
      const profile = resolveJobToolProfile(projection.snapshot, agentId)
      session.jobProfileNoRowVerified = profile === undefined
      if (profile === null) log('warn', 'job_tool_profile_invalid', { agent_id: agentId, revision: projection.snapshot.revision })
      return profile
    } catch {
      log('warn', 'job_tool_profile_unavailable', { agent_id: agentId, reason: 'read_failed' })
      return session.jobProfileNoRowVerified ? undefined : null
    }
  }

  private canUseJobBrain(session: Session): boolean {
    return !session.tunnel && !isResearchReviewerPeer(session.agentId) && !isResultsQueryPeer(session.agentId)
  }

  private async listJobTools(session: Session) {
    const profile = await this.readJobProfile(session)
    if (profile === undefined) return null
    if (!profile || !this.canUseJobBrain(session)) return []
    const schemas = this.brain.listTools(true)
    return profile.tools.map(name => schemas.find(tool => tool.name === name)!)
  }

  private async callJobTool(session: Session, name: string, args: Record<string, any>) {
    const profile = await this.readJobProfile(session)
    if (profile === undefined) return null
    if (!profile || !this.canUseJobBrain(session) || !profile.tools.includes(name)) {
      return { content: [{ type: 'text' as const, text: '{"ok":false,"error":"tool_not_in_profile"}' }], isError: true }
    }
    if (name === 'a2a_skill_save' || name === 'a2a_remember') {
      const counts = session.jobSaveCounts ??= { skill: 0, note: 0 }
      const [kind, limit] = name === 'a2a_skill_save' ? ['skill', profile.maxSkillSaves] as const : ['note', profile.maxNoteSaves] as const
      if (counts[kind] >= limit) {
        return { content: [{ type: 'text' as const, text: '{"ok":false,"error":"session_save_limit"}' }], isError: true }
      }
      // Reserve before dispatch. A failed response can follow a committed write.
      counts[kind]++
    }
    return dispatchBrainTool(this.brain, session.a2a, {
      agentId: session.agentId, host: this.runtimeHost, jobNotePolicy: profile.notePolicy, jobSkillPolicy: profile.skillPolicy,
    }, name, args, 'a2a-core')
  }

  // List the tool schemas for this session and its current policy.
  async listTools(agentId: string): Promise<any[]> {
    if (this.researchCoreReader) {
      try { await this.researchCoreReader.read() } catch { return [] }
    }
    const s = this.getSession(agentId)
    if (!s) return []
    const restricted = await this.restrictedTunnelTools(s)
    const profiled = await this.listJobTools(s)
    if (profiled) return restricted !== null ? [] : profiled
    if (isResearchReviewerPeer(agentId) && restricted === null) return [...s.a2a.listTools().filter(tool => RESEARCH_CONVERSATION_TOOLS.has(tool.name)),
      ...(await s.research?.listToolsLive() ?? []), ...(await s.researchActions?.listToolsLive() ?? [])]
    if (isResultsQueryPeer(agentId)) return restricted === null ? this.resultsPeerTools(s) : []
    const tools = restricted ?? [...this.makeToolList(s.a2a, s.launcher!, s.access!, s.taskboard!, s.forgejo!, s.vaultRead),
      ...(await s.research?.listToolsLive() ?? []), ...(await s.researchActions?.listToolsLive() ?? []), ...(await s.results?.listToolsLive() ?? [])]
    return isResearchReviewerPeer(s.agentId) ? tools.filter(tool => RESEARCH_CONVERSATION_TOOLS.has(tool.name)) : tools
  }

  async listToolsLive(agentId: string): Promise<any[]> {
    if (this.researchCoreReader) {
      try { await this.researchCoreReader.read() } catch { return [] }
    }
    const session = this.getSession(agentId)
    if (!session) return []
    const restricted = await this.restrictedTunnelTools(session)
    const profiled = await this.listJobTools(session)
    if (profiled) return restricted !== null ? [] : profiled
    if (restricted !== null) return isResearchReviewerPeer(session.agentId) || isResultsQueryPeer(session.agentId) ? [] : restricted
    if (isResearchReviewerPeer(agentId)) return [...session.a2a.listTools().filter(tool => RESEARCH_CONVERSATION_TOOLS.has(tool.name)),
      ...(await session.research?.listToolsLive() ?? []), ...(await session.researchActions?.listToolsLive() ?? [])]
    if (isResultsQueryPeer(agentId)) return this.resultsPeerTools(session)
    const [brain, kai, taskboard, forgejo, research, actions, results] = await Promise.all([
      this.brain.listToolsLive(), this.kai.listToolsLive(),
      session.taskboard!.listToolsLive(), session.forgejo!.listToolsLive(), session.research?.listToolsLive() ?? [], session.researchActions?.listToolsLive() ?? [],
      session.results?.listToolsLive() ?? [],
    ])
    const current = await this.restrictedTunnelTools(session)
    if (current !== null) return isResearchReviewerPeer(session.agentId) ? [] : current
    const tools = [...session.a2a.listTools(), ...brain, ...kai, ...this.vault.listTools(),
      ...session.access!.listTools(), ...(session.vaultRead?.listTools() ?? []), ...taskboard, ...forgejo, ...research, ...actions, ...results, ...session.launcher!.listTools()]
    return isResearchReviewerPeer(session.agentId) ? tools.filter(tool => RESEARCH_CONVERSATION_TOOLS.has(tool.name)) : tools
  }

  private async restrictedTunnelTools(session: Session): Promise<any[] | null> {
    try {
      if (session.tunnel) return (await session.tunnel.catalog()).tools as any[]
      // Enrollment requires an existing legacy session to reconnect through the tunnel path.
      return await readTunnelEnrollment(this.redis!, session.agentId) ? [] : null
    } catch { return [] }
  }

  private researchToolsFor(agentId: string): QuantResearchTools {
    return new QuantResearchTools({ readConfiguration: async () => {
      if (this.researchCoreReader) await this.researchCoreReader.read()
      return readQuantResearchConfiguration(this.researchCoreReader?.resolver ?? this.liveConfigConsumer?.resolver ?? runtimeConfigResolverFromRedis(this.redis!), agentId)
    } })
  }

  private researchActionsFor(agentId: string, research: QuantResearchTools): QuantResearchActionTools | undefined {
    if (!isResearchReviewerPeer(agentId)) return undefined
    return new QuantResearchActionTools({ readConfig: async () => {
      if (this.researchCoreReader) await this.researchCoreReader.read()
      return readResearchActionConfig(this.researchCoreReader?.resolver ?? this.liveConfigConsumer?.resolver ?? runtimeConfigResolverFromRedis(this.redis!), agentId)
    },
      snapshot: () => research.snapshot() })
  }

  /** Results tools serve any peer the signed entry names as a reader; a results peer also gets the reply guard. */
  private resultsFor(agentId: string): { results: ResearchResultsTools; resultsGuard?: ResultsReplyGuard } {
    const readConfiguration = () => readToolsConfiguration(this.researchCoreReader?.resolver ?? this.liveConfigConsumer?.resolver
      ?? runtimeConfigResolverFromRedis(this.redis!), agentId)
    return { results: new ResearchResultsTools({ readConfiguration }),
      ...(isResultsQueryPeer(agentId) ? { resultsGuard: new ResultsReplyGuard(readConfiguration) } : {}) }
  }

  private async resultsPeerTools(session: Session): Promise<any[]> {
    return [...session.a2a.listTools().filter(tool => RESULTS_CONVERSATION_TOOLS.has(tool.name)), ...(await session.results?.listToolsLive() ?? [])]
  }

  /**
   * The verdict owner binding sink for one session, or null when the lane is not
   * configured. The authenticated session identifies the binder; the server task record
   * identifies the implementation owner. An ambiguous or conflicting assignment is a durable visible
   * blocker — never a silent last-writer-wins. Configured by `A2A_VERDICT_BINDING_ENVIRONMENT`
   * (the verdict environment label) and `A2A_VERDICT_BINDING_REDIS_URL` (the queue Redis whose
   * durable keys the production verdict consumer reads). When unset, bind proceeds without a
   * verdict registration and delivery stays disabled until the gated canary enables it.
   */
  private verdictBindingSinkFor(agentId: string | undefined): VerdictBindingSink | null {
    if (!agentId) return null
    const environment = (process.env.A2A_VERDICT_BINDING_ENVIRONMENT ?? '').trim()
    const redisUrl = (process.env.A2A_VERDICT_BINDING_REDIS_URL ?? '').trim()
    if (environment === '' || redisUrl === '') return null
    if (!validVerdictEnvironment(environment)) {
      if (!this.verdictBindingConfigLogged) {
        this.verdictBindingConfigLogged = true
        log('warn', 'a2a_core_verdict_binding_environment_invalid')
      }
      return null
    }
    if (this.verdictBindingStore === undefined) {
      try {
        const client = createResilientRedis(redisUrl, { label: 'a2a-core-verdict-bindings' })
        this.verdictBindingStore = { client, call: (command, args) => client.send(command, args) }
      } catch (error) {
        this.verdictBindingStore = null
        log('warn', 'a2a_core_verdict_binding_store_unavailable', { reason: error instanceof Error ? error.message : 'unknown' })
      }
    }
    if (!this.verdictBindingStore) return null
    const producer = createDirectBindingProducer(this.verdictBindingStore.call, environment)
    return async (reg) => producer.registerDirect({
      repo: reg.repo,
      pr: reg.pr,
      ticket: reg.ticket,
      binderAgentId: reg.originAgentId,
      assignmentAgentId: reg.assignmentAgentId,
    })
  }

  private makeToolList(a2a: A2AChannel, launcher: AgentLauncherTools, access: AccessTokenIssuerTools, taskboard: TaskboardTools, forgejo: ForgejoTools, vaultRead?: VaultReadTools): any[] {
    return [...a2a.listTools(), ...this.brain.listTools(), ...this.kai.listTools(), ...this.vault.listTools(), ...access.listTools(), ...(vaultRead?.listTools() ?? []), ...taskboard.listTools(), ...forgejo.listTools(), ...launcher.listTools()]
  }

  // Dispatch a tool call for a session. Routing mirrors webhook.ts exactly: kai tools
  // own their names, then brain tools, everything else is an a2a tool on THIS session's
  // channel (so a2a_send signs under this agent's identity, a2a_peers reads presence,
  // etc). brain/kai/vault are shared, stateless fronts; launcher is per-session
  // because its authorization depends on the authenticated A2A identity.
  async callTool(agentId: string, name: string, args: Record<string, any> = {}): Promise<any> {
    if (this.researchCoreReader) {
      try { await this.researchCoreReader.read() }
      catch { return { content: [{ type: 'text', text: '{"ok":false,"error":"research_core_configuration_required"}' }], isError: true } }
    }
    const s = this.getSession(agentId)
    if (!s) return { content: [{ type: 'text', text: JSON.stringify({ ok: false, error: 'unknown_session', detail: agentId }) }], isError: true }
    if (s.tunnel) return await this.callJobTool(s, name, args) ?? (isResearchReviewerPeer(agentId) || isResultsQueryPeer(agentId)
      ? { content: [{ type: 'text', text: '{"ok":false,"error":"research_tunnel_not_enrolled"}' }], isError: true }
      : s.tunnel.call(name, args))
    try {
      if (await readTunnelEnrollment(this.redis!, agentId)) return { content: [{ type: 'text', text: '{"ok":false,"error":"tunnel_reconnect_required"}' }], isError: true }
    } catch { return { content: [{ type: 'text', text: '{"ok":false,"error":"tunnel_enrollment_unavailable"}' }], isError: true } }
    const profiled = await this.callJobTool(s, name, args)
    if (profiled) return profiled
    if (isResearchReviewerPeer(agentId) && (!RESEARCH_CONVERSATION_TOOLS.has(name)
      || name === 'a2a_send' && !await s.researchActions?.authorizeTool(name, args).catch(() => false)))
      return { content: [{ type: 'text', text: '{"ok":false,"error":"research_tool_denied"}' }], isError: true }
    if (isResultsQueryPeer(agentId) && (!RESULTS_CONVERSATION_TOOLS.has(name)
      || name === 'a2a_send' && !await s.resultsGuard?.authorizeSend(args).catch(() => false)))
      return { content: [{ type: 'text', text: '{"ok":false,"error":"results_tool_denied"}' }], isError: true }
    if (s.researchActions?.handles(name)) return s.researchActions.callTool(name, args)
    if (s.research?.handles(name)) return s.research.callTool(name, args)
    if (s.results?.handles(name)) return s.results.callTool(name, args)
    if (this.kai.handles(name)) return this.kai.callTool(name, args)
    // The session id is the authenticated caller of the brain tools (skill owner category).
    if (this.brain.handles(name)) return dispatchBrainTool(this.brain, s.a2a, { agentId: s.agentId, host: this.runtimeHost }, name, args, 'a2a-core')
    if (this.vault.handles(name)) return this.vault.callTool(name, args)
    if (s.vaultRead?.handles(name)) return s.vaultRead.callTool(name, args)
    if (s.access!.handles(name)) return s.access!.callTool(name, args)
    if (s.taskboard!.handles(name)) return s.taskboard!.callTool(name, args)
    if (s.forgejo!.handles(name)) return s.forgejo!.callTool(name, args)
    if (s.launcher!.handles(name)) return s.launcher!.callTool(name, args)
    const result = await s.a2a.callTool(name, args)
    await s.researchActions?.recordReply(name, args, result).catch(() => {})
    return result
  }

  // The combined MCP server instructions a session advertises.
  instructions(): string {
    return BASE_INSTRUCTIONS + A2AChannel.INSTRUCTIONS + BrainTools.INSTRUCTIONS + KaiTools.INSTRUCTIONS + VaultTools.INSTRUCTIONS + VaultReadTools.INSTRUCTIONS + AccessTokenIssuerTools.INSTRUCTIONS + TaskboardTools.INSTRUCTIONS + ForgejoTools.INSTRUCTIONS
  }

  // Graceful shutdown: stop every session first (each releases presence + its consumer
  // without touching the shared conns), THEN close the shared NATS+Redis exactly once.
  // NOT `async` (see start()): returns the memoized stop promise BY IDENTITY so double-stop /
  // double-signal share ONE teardown rather than each draining.
  stop(): Promise<void> {
    if (this.stopPromise) return this.stopPromise // idempotent: double-stop / double-signal → ONE stop
    this.stopping = true                          // latched: addSession() refuses from here on
    this.stopPromise = this._doStop()
    return this.stopPromise
  }

  private async _doStop(): Promise<void> {
    // Wait out an in-flight start() so we never drain a half-open conn set. This relies on
    // startPromise ALWAYS settling: nats `connect()` rejects on initial-connect failure (we do
    // not set `waitOnFirstConnect`), and _doStart's catch rethrows — so this await can't hang.
    // (If a future connectShared sets waitOnFirstConnect:true, add a timeout here — Opus P2.)
    if (this.startPromise) { try { await this.startPromise } catch {} }
    // …and in-flight addSession()s so each rolls itself back (its post-await re-check sees
    // `stopping`) over the still-live shared conns, BEFORE we drain them — no stranded
    // presence / durable consumer / orphan {ok:true}.
    if (this.inflightAdds.size) await Promise.allSettled([...this.inflightAdds])
    this.stopCoreOperationsRefresh()
    this.stopPublicTransportRefresh()
    await this.publicTransportRefreshChain
    let listenerStopError: unknown
    try { await this.companionReceiver?.stop() } catch (error) { listenerStopError = error }
    this.companionReceiver = undefined
    try { await this.udsAcceptor?.close() } catch (error) { listenerStopError = error }
    this.udsAcceptor = undefined
    this.stopPeerProtocolRefresh()
    await this.releasePeerProtocolDescriptor().catch(() => {})
    try { this.statusPlane?.stop() } catch {} // SLICE 3: clear the core-beat timer before draining ncControl
    this.statusPlane = undefined
    try { await this.presence?.stop() } catch {}
    this.presence = undefined
    for (const [, s] of this.sessions) {
      try { await s.mcpServer?.close() } catch {}
      try { await s.transport?.close() } catch {}
      try { await s.a2a.stop() } catch (e) { log('warn', 'a2a_core_session_stop_failed', errFields(e)) }
    }
    this.sessions.clear()
    // Drain every DISTINCT pool conn exactly once (Set dedups when natsPoolSize<3 aliases them),
    // AFTER every session released over them; then close Redis.
    for (const c of new Set([this.nc, this.ncPublish, this.ncControl])) { try { await c?.drain() } catch {} }
    try { this.researchCoreReader?.close() } catch {}
    this.researchCoreReader = undefined
    try { this.liveConfigConsumer?.close() } catch {}
    try { this.companionCoreReader?.close() } catch {}
    this.liveConfigConsumer = undefined
    try { (this.redis as any)?.close?.() } catch {}
    try { this.verdictBindingStore?.client.close() } catch {}
    this.verdictBindingStore = undefined
    this.nc = undefined; this.js = undefined; this.ncPublish = undefined; this.jsPublish = undefined; this.ncControl = undefined; this.redis = undefined
    if (this.started) log('info', 'a2a_core_stopped')
    this.started = false
    if (listenerStopError) throw listenerStopError
    // `stopping` stays latched — a stopped core is terminal (construct a fresh one to reuse).
  }
}

// ── run as a standing service (skeleton) ────────────────────────────────────────
// Phase 1: boot the core (own the shared connections) and idle. There is no UDS
// listener / shim acceptor yet — that is phase 2. Running this proves the core boots,
// owns exactly one shared NATS + one shared Redis, and is supervised cleanly.
export async function runA2ACore(expectedSocketPath?: string, options: A2ACoreOpts = {}): Promise<{ stop(): Promise<void> }> {
  const core = new A2ACore(options)
  let redis: RedisClient | undefined
  let acceptor: import('./src/transport/uds_acceptor.ts').UdsAcceptorHandle | undefined
  try {
    await core.start()
    // Keep the listener module outside the graph for library-only core users.
    const { startUdsAcceptor } = await import('./src/transport/uds_acceptor.ts')
    redis = createResilientRedis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379', { label: 'a2a-core-uds-acceptor' })
    const socketPath = await core.udsSocketPath()
    if (expectedSocketPath !== undefined && socketPath !== expectedSocketPath) {
      throw new Error('companion_core_socket_binding')
    }
    const deploymentContract = resolveDeploymentContract(process.env)
    // Validate the optional peer UID before listener admission.
    let expectedUid: number | undefined
    const expectedUidRaw = process.env.A2A_UDS_EXPECTED_UID
    if (expectedUidRaw !== undefined && expectedUidRaw !== '') {
      expectedUid = Number(expectedUidRaw)
      if (!Number.isInteger(expectedUid) || expectedUid < 0) {
        throw new Error(`A2A_UDS_EXPECTED_UID must be a non-negative integer uid, got: ${JSON.stringify(expectedUidRaw)}`)
      }
    }
    acceptor = await startUdsAcceptor({ core, redis, socketPath, socketMountPath: await core.udsSocketMountPath(), expectedUid, deploymentContract: deploymentContract ?? undefined })
    await core.attachUdsAcceptor(acceptor)
    log('info', 'a2a_core_ready', { socket: socketPath, note: 'UDS acceptor listening — shims may attach' })
    return { async stop() {
      try { await core.stop() } finally { try { redis?.close() } catch {} }
    } }
  } catch (error) {
    // Attachment can fail before or after ownership transfer. Acceptor.close is idempotent.
    // Cleanup errors must not replace the original startup denial.
    try { await acceptor?.close() } catch {}
    try { await core.stop() } catch {}
    try { redis?.close() } catch {}
    throw error
  }
}

if (import.meta.main) {
  const service = await runA2ACore()
  for (const sig of ['SIGTERM', 'SIGINT'] as const) process.on(sig, async () => {
    await service.stop().catch(() => {})
    process.exit(0)
  })
}
