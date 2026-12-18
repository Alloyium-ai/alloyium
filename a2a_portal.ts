#!/usr/bin/env bun
import { runtimePaths } from './runtime_paths.ts'
// a2a-portal — a live Slack/Discord-style web view of the A2A bus.
//
// Captures every message on alloyium.a2a.> (topics + agent inboxes), tracks presence
// from Redis, and serves a single-page UI: channels in the sidebar, click one to
// read the agents' messages, live-updated over SSE. LAN-bound so a laptop can hit it.
//
//   bun a2a_portal.ts            # serves on 0.0.0.0:8900 (override A2A_PORTAL_PORT)
//
// Monitor + operator send surface. Reads the full A2A namespace directly, and can
// publish through a normal signed A2AChannel when an a2a-portal identity is configured.
import { startPortalListener } from './src/portal/public_portal_listener.ts'
import { connect, type NatsConnection } from 'nats'
import type { RedisClient } from 'bun'
import { createResilientRedis } from './src/transport/redis_client.ts'
import { readCurrentPublicLauncherGrant } from './src/runtime/public_local_stack.ts'
import { openPublicPeerRuntime, publicTransportAuthenticator } from './src/runtime/public_peer_runtime.ts'
import { randomUUID } from 'node:crypto'
import { appendFile } from 'node:fs/promises'
import { mkdirSync, readFileSync } from 'node:fs'
import { dirname } from 'node:path'
import { A2AChannel, inboxSubject, normalizeA2ASubjectPrefix, topicSubject } from './src/transport/a2a-channel.ts'
import {
  ENCRYPTED_DIRECT_PLACEHOLDER, portalMessageFromDirectInjection, readPortalHistoryLines,
  canRestoreDirectBody, verifiedDirectHistoryLine, upsertPortalMessage, type PortalMessage as Msg,
} from './src/portal/a2a_portal_messages.ts'
import { bindPortalTargetCwdRef, buildPortalDefaultCwd, buildPortalRealtimeStreamTopic, buildPortalSendArgs, buildPortalThreadKey, formatPortalRenderedBody, isCodexJobRecipient, isCodexSessionRecipient, isDirectPortalRequest, isSelfPortalRecipient, portalSendBodyBytes, routePortalCodexTarget, wrapPlainCodexRealtimeInput, wrapPlainCodexRequest, type PortalSendBuildResult } from './src/portal/a2a_portal_send.ts'
import { findTerminalPortalReply, isTerminalPortalReplyBody, portalReplyOutcome, watchForReply } from './src/portal/a2a_portal_reply_watch.ts'
import { computeFleet, disabledTaskboardTotals, launcherParentAgent, type Fleet, type FleetActivityMessage, type FleetPresence, type FleetTaskboardTotals, type RawPresence } from './src/portal/a2a_portal_hosts.ts'
import { PortalLangChainAgent, PORTAL_LANGCHAIN_CHANNEL } from './src/portal/portal_langchain_agent.ts'
import { resolveRef } from './src/transport/output_transport.ts'
import { readFleetHostIdentity, readFleetQueueCapacity } from './src/launch/fleet_host_identity.ts'
import { runtimeConfigResolverFromRedis } from './src/runtime/runtime_config_consumer.ts'
import { readBoundedBody } from './src/forgejo/forgejo_event_webhook.ts'
import { OneShotA2ARelay, oneShotRelaySettings, type OneShotRelaySendArgs } from './src/portal/a2a_portal_oneshot_relay.ts'
import {
  FORGEJO_HOOK_ENV,
  FORGEJO_HOOK_EVENTS,
  FORGEJO_HOOK_PATH,
  ForgejoHookReceiver,
  JobRequesterIndex,
  forgejoHookSecretProvider,
  forgejoHookSettings,
  type ForgejoHookResult,
} from './src/portal/a2a_portal_forgejo_hook.ts'
import { buildOneShotQueueView, type OneShotRedis } from './src/portal/a2a_portal_queue.ts'
import { AciArchiveStore, type AciQueryFilters } from './src/agents/aci_archive.ts'
import { DEFAULT_A2A_PEER_PROTOCOL_KEY_PREFIX, parsePeerProtocolDescriptor } from './src/transport/peer_protocol.ts'
import {
  isPortalEventType,
  portalReplayCursor,
  redactPortalPayload,
  portalEventFromMessage,
  portalEventFromSendLifecycle,
  portalEventMatchesScope,
  portalHeartbeatEvent,
  portalResyncRequiredEvent,
  portalSnapshotEvent,
  serializePortalSseComment,
  serializePortalSseEvent,
  type PortalEventEnvelope,
  type PortalEventFilters,
  type PortalEventInput,
} from './src/portal/portal_events.ts'
import { PublicPortalStorage } from './src/portal/public_portal_storage.ts'
import { PortalEventStore } from './src/portal/portal_event_store.ts'
import { PortalProjections } from './src/portal/portal_projections.ts'
import { auditPortalAction, authorizePortalSend, portalSessionFromRequest, type PortalAuditRecord, type PortalSession } from './src/portal/portal_sessions.ts'
import { PortalSendOutboxStore, commitTerminalReplyAfterEvent, drainPendingTerminalReplies, type PortalSendOutboxPayload, type PortalSendOutboxRow } from './src/portal/portal_send_outbox.ts'
import { acceptPortalLaunchResult, isPortalLaunchRequest, portalLaunchParents, portalLaunchWorkspace, queuePortalChildLaunch, readPortalChildLaunch, readPortalLaunchInput } from './src/portal/portal_agent_launch.ts'
import { secureRecoveryDatabasePath } from './src/transport/recovery_storage.ts'
import { PortalDeliveryRecoveryStore } from './src/portal/portal_delivery_recovery.ts'
import { RECOVERY_SCHEMA, parseRecoveryEnvelope, recoveryReferences } from './src/transport/delivery_recovery.ts'
import { PortalInboxAuth, readInboxLoginToken, sameOrigin } from './src/portal/portal_inbox_auth.ts'

const NATS_URL = process.env.NATS_URL ?? 'nats://127.0.0.1:4222'
const REDIS_URL = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379'
const A2A_SUBJECT_PREFIX = normalizeA2ASubjectPrefix(process.env.A2A_SUBJECT_PREFIX)
const A2A_PRESENCE_KEY_PREFIX = process.env.A2A_PRESENCE_KEY_PREFIX ?? 'alloyium:a2a:presence:'
const A2A_PEER_PROTOCOL_KEY_PREFIX = process.env.A2A_PEER_PROTOCOL_KEY_PREFIX ?? DEFAULT_A2A_PEER_PROTOCOL_KEY_PREFIX
const A2A_LAUNCHER_KEY_PREFIX = process.env.A2A_LAUNCHER_KEY_PREFIX
  ?? (A2A_PRESENCE_KEY_PREFIX.endsWith('presence:') ? A2A_PRESENCE_KEY_PREFIX.replace(/presence:$/, 'launcher:') : undefined)
const PORT = Number(process.env.A2A_PORTAL_PORT ?? 8900)
const publicPeer = await openPublicPeerRuntime('portal', process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE)
let STORE = publicPeer?.portalData?.store ?? process.env.A2A_PORTAL_STORE ?? runtimePaths().portal
let ACI_DB = publicPeer?.portalData?.archive ?? process.env.A2A_ACI_DB ?? STORE + '.aci.sqlite3'
let EVENT_DB = publicPeer?.portalData?.events ?? (process.env.A2A_PORTAL_EVENT_DB ?? STORE.replace(/\.jsonl$/i, '') + '.events.sqlite3')
let OUTBOX_DB = publicPeer?.portalData?.outbox ?? (process.env.A2A_PORTAL_OUTBOX_DB ?? STORE.replace(/\.jsonl$/i, '') + '.outbox.sqlite3')
const PORTAL_AGENT_ID = publicPeer?.principalId ?? process.env.A2A_PORTAL_AGENT_ID ?? process.env.A2A_AGENT_ID ?? 'a2a-portal'
const PORTAL_LAUNCH_PARENTS = portalLaunchParents(process.env.A2A_PORTAL_LAUNCH_PARENTS)
// The public portal's send surface is part of the full-node contract.
const SEND_ENABLED = !!publicPeer || (process.env.A2A_PORTAL_SEND_ENABLED ?? '0') === '1' || process.env.A2A_PORTAL_SEND_ENABLED?.toLowerCase() === 'true'
const HOST_OPS_CHAT_CWD = process.env.A2A_PORTAL_HOST_OPS_CHAT_CWD ?? runtimePaths().workspace
const REMOTE_HOST_OPS_CHAT_CWD = process.env.A2A_PORTAL_REMOTE_HOST_OPS_CHAT_CWD ?? runtimePaths().workspace
const CODEX_CHAT_CWD = process.env.A2A_PORTAL_CODEX_CHAT_CWD ?? '/app'
const ONE_OFF_CWD = process.env.A2A_PORTAL_ONE_OFF_CWD ?? '/tmp'
const AGENT_SESSION_CWD = process.env.A2A_PORTAL_AGENT_SESSION_CWD ?? runtimePaths().workspace
const CODEX_SANDBOX = process.env.A2A_PORTAL_CODEX_SANDBOX ?? 'danger-full-access'
const CODEX_APPROVAL_POLICY = process.env.A2A_PORTAL_CODEX_APPROVAL_POLICY ?? 'never'
const CODEX_JOB_TARGET = publicPeer?.gatewayPrincipals.codex ?? process.env.A2A_PORTAL_CODEX_JOB_TARGET ?? 'codex-gw'
const CODEX_SESSION_TARGET = publicPeer?.gatewayPrincipals.realtime ?? process.env.A2A_PORTAL_CODEX_SESSION_TARGET ?? ''
const DIRECT_CHAT_PEERS = new Set((process.env.A2A_PORTAL_DIRECT_CHAT_PEERS ?? '').split(',').map(id => id.trim()).filter(Boolean))
const INTERACTIVE_ACK_TIMEOUT_MS = envMs('A2A_PORTAL_INTERACTIVE_ACK_TIMEOUT_MS', 120_000)
const INTERACTIVE_ACK_POLL_MS = envMs('A2A_PORTAL_INTERACTIVE_ACK_POLL_MS', 250)
const TASKBOARD_URL = process.env.TASKBOARD_URL ?? 'http://127.0.0.1:18180'
const TASKBOARD_PROJECT_ID = Number(process.env.A2A_PORTAL_TASKBOARD_PROJECT_ID ?? 13)
const TASKBOARD_CACHE_MS = envMs('A2A_PORTAL_TASKBOARD_CACHE_MS', 30_000)
const INBOX_API_URL = (process.env.A2A_PORTAL_INBOX_API_URL ?? 'http://127.0.0.1:8913').replace(/\/+$/, '')
const INBOX_AGENT = process.env.A2A_PORTAL_INBOX_AGENT ?? 'agent-1'
const INBOX_AGENT_OPTIONS = parseInboxAgentOptions(process.env.A2A_PORTAL_INBOX_AGENTS, INBOX_AGENT)
const INBOX_ACTOR = process.env.A2A_PORTAL_INBOX_ACTOR
const INBOX_API_TOKEN = process.env.A2A_PORTAL_INBOX_API_TOKEN ?? process.env.A2A_INBOX_API_TOKEN
  ?? (() => { try { return readFileSync(process.env.A2A_PORTAL_INBOX_API_TOKEN_FILE ?? '/run/secrets/a2a/portal-inbox.token', 'utf8').trim() } catch { return '' } })()
const INBOX_OPERATOR_TOKEN = (() => {
  try { return readFileSync(process.env.A2A_PORTAL_INBOX_OPERATOR_TOKEN_FILE ?? '/run/secrets/a2a/portal-inbox-operator.token', 'utf8').trim() }
  catch { return '' }
})()
const inboxAuth = new PortalInboxAuth(INBOX_OPERATOR_TOKEN, process.env.A2A_PORTAL_OPERATOR_ID ?? 'operator', [INBOX_AGENT])
const CAP = 800 // messages kept per channel in memory
const DEFAULT_VIEW_LIMIT = envMs('A2A_PORTAL_DEFAULT_VIEW_LIMIT', 250)
const FLEET_CACHE_MS = envMs('A2A_PORTAL_FLEET_CACHE_MS', 2_000)
const CHANNELS_CACHE_MS = envMs('A2A_PORTAL_CHANNELS_CACHE_MS', 1_000)
const RENDER_CACHE_MAX = Math.max(500, envMs('A2A_PORTAL_RENDER_CACHE_MAX', 5_000))

// The one-shot queue view is read-only, and reads the portal's OWN Redis URL —
// never the A2A bus REDIS_URL (a view pointed at the bus without the queue would
// be a false negative). With no PORTAL_ONESHOT_REDIS_URL the Queue view shows a
// "not configured" page instead of failing.
const ONESHOT_REDIS_URL = process.env.PORTAL_ONESHOT_REDIS_URL ?? ''
const ONESHOT_PREFIX = process.env.PORTAL_ONESHOT_PREFIX ?? ''
const ONESHOT_CACHE_MS = envMs('PORTAL_ONESHOT_CACHE_MS', 3_000)
const FORGEJO_URL = process.env.PORTAL_FORGEJO_URL ?? process.env.FORGEJO_URL ?? ''
const PORTAL_LAUNCH_WORKSPACE = portalLaunchWorkspace(process.env.A2A_PORTAL_LAUNCH_WORKTREE, FORGEJO_URL)
const oneshotFactory = buildOneShotQueueView({
  redisUrl: ONESHOT_REDIS_URL,
  liveCapacity: () => readFleetQueueCapacity(runtimeConfigResolverFromRedis(redis), PORTAL_AGENT_ID),
  prefix: ONESHOT_PREFIX || undefined,
  cacheMs: ONESHOT_CACHE_MS,
  timeoutMs: 4_000,
  // One resilient connection to the configured queue Redis (Bun's connect() takes no URL, so the
  // former `new RedisClient(); c.connect(u)` silently used REDIS_URL instead of this URL).
  connect: (u) => createResilientRedis(u, { label: 'a2a-portal-oneshot' }) as unknown as OneShotRedis,
})
const oneshotView = oneshotFactory.view
// The push relay consumes `oneshot:results` and hands each terminal job event to the
// requester's A2A inbox, so a requester is told instead of polling. It reads the queue's own Redis,
// writes only its own two keys (its checkpoint and its dedupe set), and publishes through the same
// signed outbound identity the composer sends as. Its tunables come from the portal's env.
const ONESHOT_RELAY_SETTINGS = oneShotRelaySettings(process.env)
const ONESHOT_RELAY_AGENTS_CACHE_MS = Math.max(250, envMs('A2A_PORTAL_ONESHOT_A2A_RELAY_AGENTS_CACHE_MS', 5_000))
let oneshotRelay: OneShotA2ARelay | null = null
let oneshotRelayError = ONESHOT_RELAY_SETTINGS.enabled ? '' : 'relay_disabled'
let relayAgentsCache: { t: number; ids: ReadonlySet<string> } | null = null
// The Forgejo webhook receiver (ticket 13577, spec B) is the push half of the same story: a `custom`
// hook POSTs an event JSON here, its HMAC signature is the only credential, and the event goes to the
// A2A agent the terminal-event relay just told us owns that repo/PR/commit, or to the default agent.
// The index below is what makes that resolution the relay's own rather than a second one: every
// terminal job message the relay publishes carries repo, pr and head, so recording it costs no read.
const FORGEJO_HOOK_SETTINGS = forgejoHookSettings(process.env)
const forgejoHookRequesters = new JobRequesterIndex({ ttlMs: FORGEJO_HOOK_SETTINGS.indexTtlMs, max: FORGEJO_HOOK_SETTINGS.indexMax })
const forgejoHookSecret = forgejoHookSecretProvider(process.env)
let forgejoHook: ForgejoHookReceiver | null = null
let forgejoHookError = FORGEJO_HOOK_SETTINGS.enabled ? '' : 'hook_disabled'
const EVENTS_HEARTBEAT_MS = Math.max(5_000, envMs('A2A_PORTAL_EVENTS_HEARTBEAT_MS', 25_000))
const OUTBOX_POLL_MS = Math.max(250, envMs('A2A_PORTAL_OUTBOX_POLL_MS', 1_000))
const OUTBOX_RETRY_BASE_MS = Math.max(250, envMs('A2A_PORTAL_OUTBOX_RETRY_BASE_MS', 1_000))
const OUTBOX_RETRY_MAX_MS = Math.max(1_000, envMs('A2A_PORTAL_OUTBOX_RETRY_MAX_MS', 30_000))
const OUTBOX_STALE_MS = Math.max(5_000, envMs('A2A_PORTAL_OUTBOX_STALE_MS', 120_000))
const OUTBOX_MAX_ATTEMPTS = Math.max(1, envMs('A2A_PORTAL_OUTBOX_MAX_ATTEMPTS', 20))
const OUTBOX_BATCH_SIZE = Math.max(1, envMs('A2A_PORTAL_OUTBOX_BATCH_SIZE', 5))

type ChannelKind = 'topic' | 'dm' | 'local'
type MsgView = Msg & { rendered_body?: string }
const channels = new Map<string, { name: string; kind: ChannelKind; msgs: Msg[]; lastT: number; lastFrom: string }>()
const verifiedPortalDirectMessages = new Map<string, Msg>()
type SseClient = { controller: ReadableStreamDefaultController; dropped: number }
type EventSseClient = { controller: ReadableStreamDefaultController; filters: PortalEventFilters; dropped: number }
const sse = new Set<SseClient>()
const eventSse = new Set<EventSseClient>()
const dec = new TextDecoder()
const enc = new TextEncoder()
const portalProjections = new PortalProjections(CAP)
let taskboardTotalsCache: { t: number; totals: FleetTaskboardTotals } | null = null
let fleetCache: { t: number; fleet: Fleet; hostConfigKey: string } | null = null
let channelsCache: { t: number; channels: ReturnType<typeof buildChannelList> } | null = null
const renderCache = new Map<string, string | null>()
let portalEventStore: PortalEventStore | null = null
let portalEventStatus: { enabled: boolean; db_path: string; error: string; single_instance_mode: boolean } = {
  enabled: false,
  db_path: EVENT_DB,
  error: 'not_started',
  single_instance_mode: true,
}
let portalRecovery: PortalDeliveryRecoveryStore | null = null
let portalOutbox: PortalSendOutboxStore | null = null
let portalOutboxStatus: { enabled: boolean; db_path: string; error: string; draining: boolean } = {
  enabled: false,
  db_path: OUTBOX_DB,
  error: 'not_started',
  draining: false,
}
let outboxDrainTimer: ReturnType<typeof setTimeout> | null = null
let outboxDrainRunning = false
let pendingReplyRetryAfter = 0
let interactiveReplyWatchers = 0

function envMs(name: string, fallback: number): number {
  const n = Number(process.env[name])
  return Number.isFinite(n) && n >= 0 ? Math.trunc(n) : fallback
}

function isInboxAgentToken(v: string): boolean {
  return /^[a-z0-9-]{1,64}$/.test(v)
}

function parseInboxAgentOptions(raw: string | undefined, fallback: string): string[] {
  const defaults = ['inbox-eval-node-1', 'inbox-eval-node-2', 'agent-1']
  const seen = new Set<string>()
  const out: string[] = []
  for (const value of [...(raw ? raw.split(',') : defaults), fallback]) {
    const id = value.trim().toLowerCase()
    if (isInboxAgentToken(id) && !seen.has(id)) {
      seen.add(id)
      out.push(id)
    }
  }
  return out.length ? out : ['agent-1']
}

function inboxAgentFromUrl(url: URL): string | null {
  const raw = (url.searchParams.get('agent') ?? INBOX_AGENT).trim().toLowerCase()
  return isInboxAgentToken(raw) && INBOX_AGENT_OPTIONS.includes(raw) ? raw : null
}

function channelOf(subject: string): { name: string; kind: 'topic' | 'dm' } | null {
  // <prefix>topic.<name>  |  <prefix>agent.<id>.inbox
  const p = A2A_SUBJECT_PREFIX.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  const m1 = subject.match(new RegExp(`^${p}topic\\.([a-z0-9-]+)$`))
  if (m1) return { name: m1[1], kind: 'topic' }
  const m2 = subject.match(new RegExp(`^${p}agent\\.([a-z0-9-]+)\\.inbox$`))
  if (m2) return { name: '@' + m2[1], kind: 'dm' }
  return null
}

function record(m: Msg, meta: { subject?: string; verified?: boolean } = {}): 'inserted' | 'updated' | 'duplicate' {
  let ch = channels.get(m.channel)
  if (!ch) { ch = { name: m.channel, kind: m.kind, msgs: [], lastT: 0, lastFrom: '' }; channels.set(m.channel, ch) }
  // Only the verified callback may replace a wildcard tap observation.
  const result = upsertPortalMessage(ch.msgs, m, meta.verified === true)
  if (result === 'duplicate') return result
  if (ch.msgs.length > CAP) ch.msgs.shift()
  const latest = ch.msgs.reduce((best, message) => message.t >= best.t ? message : best, ch.msgs[0] ?? m)
  ch.lastT = latest.t; ch.lastFrom = latest.from
  channelsCache = null
  fleetCache = null
  broadcastSse({ kind: 'msg', channel: m.channel, message: m })
  const event = portalEventFromMessage(m, PORTAL_AGENT_ID, { subject: meta.subject })
  if (result === 'updated') {
    event.dedup_key = `${event.dedup_key}:verified`
    event.payload = { ...(event.payload as Record<string, unknown>), update: true }
  }
  appendPortalEvent(event)
  return result
}

function broadcastSse(payload: unknown) {
  if (!sse.size) return
  const frame = enc.encode(`data: ${JSON.stringify(payload)}\n\n`)
  for (const client of [...sse]) {
    try {
      const desiredSize = client.controller.desiredSize
      if (desiredSize !== null && desiredSize <= 0) {
        client.dropped += 1
        continue
      }
      client.controller.enqueue(frame)
    } catch {
      sse.delete(client)
    }
  }
}

function startPortalEventStore(): void {
  try {
    portalEventStore = new PortalEventStore(EVENT_DB)
    portalEventStatus = { enabled: true, db_path: EVENT_DB, error: '', single_instance_mode: true }
  } catch (e) {
    portalEventStore = null
    portalEventStatus = { enabled: false, db_path: EVENT_DB, error: e instanceof Error ? e.message : String(e), single_instance_mode: true }
    console.error('[portal] event store disabled', portalEventStatus.error)
  }
}

function appendPortalEvent(input: PortalEventInput): PortalEventEnvelope | null {
  if (!portalEventStore) return null
  try {
    const result = portalEventStore.append(input)
    portalProjections.apply(result.event)
    if (result.inserted) broadcastEventSse(result.event)
    return result.event
  } catch (e) {
    portalEventStatus = { ...portalEventStatus, error: e instanceof Error ? e.message : String(e) }
    console.error('[portal] event append failed', portalEventStatus.error)
    return null
  }
}

function startPortalOutbox(): void {
  if (!SEND_ENABLED) {
    portalOutboxStatus = { enabled: false, db_path: OUTBOX_DB, error: 'send_disabled', draining: false }
    return
  }
  try {
    secureRecoveryDatabasePath(OUTBOX_DB)
    portalOutbox = new PortalSendOutboxStore(OUTBOX_DB)
    portalRecovery = new PortalDeliveryRecoveryStore(OUTBOX_DB)
    portalOutboxStatus = { enabled: true, db_path: OUTBOX_DB, error: '', draining: false }
  } catch (e) {
    portalOutbox = null
    portalOutboxStatus = { enabled: false, db_path: OUTBOX_DB, error: e instanceof Error ? e.message : String(e), draining: false }
    console.error('[portal] send outbox disabled', portalOutboxStatus.error)
  }
}

function latestPortalEventSeq(): number {
  try { return portalEventStore?.latestSeq() ?? 0 } catch { return 0 }
}

function broadcastEventSse(event: PortalEventEnvelope): void {
  if (!eventSse.size) return
  const frame = enc.encode(serializePortalSseEvent(event))
  for (const client of [...eventSse]) {
    if (!portalEventMatchesScope(event, client.filters)) continue
    try {
      const desiredSize = client.controller.desiredSize
      if (desiredSize !== null && desiredSize <= 0) {
        client.dropped += 1
        continue
      }
      if (client.dropped > 0) {
        const dropped = client.dropped
        client.dropped = 0
        client.controller.enqueue(enc.encode(serializePortalSseEvent(portalResyncRequiredEvent(
          latestPortalEventSeq(),
          { reason: 'slow_client', dropped, latest_seq: latestPortalEventSeq() },
          { channels: client.filters.channels, recipients: client.filters.recipients },
        ))))
      }
      client.controller.enqueue(frame)
    } catch {
      eventSse.delete(client)
    }
  }
}

function emitPortalAuditEvent(session: PortalSession, audit: PortalAuditRecord): void {
  appendPortalEvent({
    source: 'portal',
    event_type: audit.outcome === 'denied' ? 'portal.error.v1' : 'portal.send.progress.v1',
    resource: { kind: 'send', id: audit.corr || audit.target || audit.action },
    actor: { operator_id: session.operator_id, agent_id: PORTAL_AGENT_ID },
    scope: { tenant: session.scope.tenant, channels: [], recipients: [audit.target, PORTAL_AGENT_ID] },
    payload: audit,
    dedup_key: `portal:audit:${audit.session_id}:${audit.action}:${audit.ts}:${audit.target}`,
  })
}

function dmMessages(peer: string): Msg[] {
  const name = peer.startsWith('@') ? peer : `@${peer}`
  const peerId = name.slice(1)
  const byId = new Map<string, Msg>()
  for (const m of channels.get(name)?.msgs ?? []) byId.set(m.id, m)
  for (const m of channels.get(`@${PORTAL_AGENT_ID}`)?.msgs ?? []) {
    if ((m.from === peerId && m.to === PORTAL_AGENT_ID) || (m.from === PORTAL_AGENT_ID && m.to === peerId)) byId.set(m.id, m)
  }
  return [...byId.values()].sort((a, b) => a.t - b.t)
}

function listChannels(): Array<{ name: string; kind: ChannelKind; count: number; lastT: number; lastFrom: string }> {
  const now = Date.now()
  if (channelsCache && now - channelsCache.t < CHANNELS_CACHE_MS) return channelsCache.channels
  const channelList = buildChannelList()
  channelsCache = { t: now, channels: channelList }
  return channelList
}

function buildChannelList(): Array<{ name: string; kind: ChannelKind; count: number; lastT: number; lastFrom: string }> {
  const out: Array<{ name: string; kind: ChannelKind; count: number; lastT: number; lastFrom: string }> = []
  const peers = new Set<string>()

  const localMessages = langchainAgent?.messages() ?? []
  const localLast = localMessages.at(-1)
  out.push({
    name: PORTAL_LANGCHAIN_CHANNEL,
    kind: 'local',
    count: localMessages.length,
    lastT: localLast?.t ?? 0,
    lastFrom: localLast?.from ?? '',
  })

  for (const c of channels.values()) {
    if (c.kind === 'topic' || c.kind === 'local') {
      out.push({ name: c.name, kind: c.kind, count: c.msgs.length, lastT: c.lastT, lastFrom: c.lastFrom })
      continue
    }

    const rawPeer = c.name.startsWith('@') ? c.name.slice(1) : c.name
    if (rawPeer && rawPeer !== PORTAL_AGENT_ID) peers.add(rawPeer)
    for (const m of c.msgs) {
      if (m.from && m.from !== PORTAL_AGENT_ID && m.to === PORTAL_AGENT_ID) peers.add(m.from)
      if (m.to && m.to !== PORTAL_AGENT_ID && !m.to.startsWith('topic:') && m.from === PORTAL_AGENT_ID) peers.add(m.to)
    }
  }

  for (const peer of peers) {
    const msgs = dmMessages(peer)
    const last = msgs.at(-1)
    out.push({ name: `@${peer}`, kind: 'dm', count: msgs.length, lastT: last?.t ?? 0, lastFrom: last?.from ?? '' })
  }

  return out.sort((a, b) => b.lastT - a.lastT)
}

async function langchainChannelMessages(limit = DEFAULT_VIEW_LIMIT): Promise<MsgView[]> {
  return viewMessages(((langchainAgent?.messages() ?? []) as Msg[]).slice(-boundedLimit(limit)))
}

async function readPortalChannel(name: string, limit: number): Promise<Array<{ from: string; to: string; type: string; ts: string; body: string }>> {
  const raw = String(name || '').trim()
  const normalized = raw.startsWith('#') ? raw.slice(1) : raw
  const count = Math.min(50, Math.max(1, Math.floor(limit || 20)))
  let msgs: Msg[] = []
  if (normalized === PORTAL_LANGCHAIN_CHANNEL) msgs = (langchainAgent?.messages() ?? []) as Msg[]
  else if (normalized.startsWith('@')) msgs = dmMessages(normalized)
  else if (channels.has(normalized)) msgs = channels.get(normalized)?.msgs ?? []
  else if (channels.has(`@${normalized}`)) msgs = dmMessages(normalized)
  return msgs.slice(-count).map((m) => ({
    from: m.from,
    to: m.to,
    type: m.type,
    ts: m.ts,
    body: m.body.length > 4000 ? m.body.slice(0, 3984) + '\n[truncated]' : m.body,
  }))
}

async function renderBody(body: string): Promise<string | null> {
  let parsed: any
  try { parsed = JSON.parse(body) } catch { return formatPortalRenderedBody(body) }
  if (parsed?.schema === RECOVERY_SCHEMA) {
    const full = portalRecovery?.output(parsed.recovery_id)
    return full == null ? null : `Recovered saved result\n\n${full}`
  }
  if (parsed?.schema === 'codex.job.completed.v1' && typeof parsed.result_ref === 'string' && parsed.result_ref) {
    let miss = ''
    const output = await resolveRef(redis, parsed, (reason) => { miss = reason })
    parsed = { ...parsed, output }
    if (miss) parsed.blob_error = miss
    else parsed.output_preview = false
    return formatPortalRenderedBody(JSON.stringify(parsed))
  }
  return formatPortalRenderedBody(body)
}

async function viewMessages(msgs: Msg[]): Promise<MsgView[]> {
  return Promise.all(msgs.map(async (m) => {
    const rendered = await renderMessageBody(m)
    return rendered == null ? m : { ...m, rendered_body: rendered }
  }))
}

async function renderMessageBody(m: Msg): Promise<string | null> {
  const cacheKey = `${m.id}:${m.body.length}`
  if (renderCache.has(cacheKey)) return renderCache.get(cacheKey) ?? null
  const rendered = await renderBody(m.body)
  renderCache.set(cacheKey, rendered)
  if (renderCache.size > RENDER_CACHE_MAX) {
    const drop = Math.max(1, Math.floor(RENDER_CACHE_MAX * 0.15))
    let i = 0
    for (const key of renderCache.keys()) {
      renderCache.delete(key)
      if (++i >= drop) break
    }
  }
  return rendered
}

function boundedLimit(raw: number): number {
  return Math.min(CAP, Math.max(1, Math.trunc(raw || DEFAULT_VIEW_LIMIT)))
}

function requestLimit(url: URL): number {
  return boundedLimit(Number(url.searchParams.get('limit') ?? DEFAULT_VIEW_LIMIT))
}

// append-only persistence (best effort)
let storeFd: any = null
async function persistInit() {
  try { await Bun.write(STORE, (await Bun.file(STORE).exists()) ? await Bun.file(STORE).text() : '') } catch {}
}
let appendQueue: Promise<void> = Promise.resolve()
function append(line: string) {
  appendQueue = appendQueue
    .then(() => appendFile(STORE, line + '\n'))
    .catch(() => {})
}

function startAciArchive(): void {
  try {
    if (ACI_DB !== ':memory:') mkdirSync(dirname(ACI_DB), { recursive: true })
    aciArchive = new AciArchiveStore(ACI_DB)
    aciStatus = { enabled: true, db_path: ACI_DB, error: '' }
  } catch (e) {
    aciArchive = null
    aciStatus = { enabled: false, db_path: ACI_DB, error: e instanceof Error ? e.message : String(e) }
    console.error('[portal] ACI archive disabled', aciStatus.error)
  }
}

function aciSubjectFor(m: Msg): string {
  if (m.kind === 'topic') return topicSubject(A2A_SUBJECT_PREFIX, m.channel)
  const target = m.channel.startsWith('@') ? m.channel.slice(1) : (m.to || PORTAL_AGENT_ID)
  return inboxSubject(A2A_SUBJECT_PREFIX, target)
}

function ingestAciMessage(m: Msg, rawEnvelope?: string): void {
  if (!aciArchive || m.kind === 'local') return
  try {
    const routeKind = m.kind === 'topic' ? 'topic' : 'direct'
    aciArchive.ingestEnvelope({
      env: {
        id: m.id,
        from: m.from,
        to: routeKind === 'topic' ? `topic:${m.channel}` : m.to,
        type: m.type,
        thread: m.thread,
        corr: m.corr,
        ts: m.ts,
        body: m.body,
      },
      rawEnvelope,
      subject: aciSubjectFor(m),
      sourceKind: routeKind,
      routeKind,
      observedAt: new Date(m.t || Date.now()).toISOString(),
      recipient: routeKind === 'direct' ? m.to : null,
      trustStatus: rawEnvelope ? 'observed' : 'portal_history',
      routeStatus: 'observed',
    })
  } catch (e) {
    aciStatus = { ...aciStatus, error: e instanceof Error ? e.message : String(e) }
    console.error('[portal] ACI ingest failed', aciStatus.error)
  }
}

async function loadHistory() {
  try {
    const file = Bun.file(STORE)
    if (!(await file.exists())) return
    const lines = await readPortalHistoryLines(file)
    for (const l of lines) {
      try {
        const { verifiedDirect, ...m } = JSON.parse(l) as Msg & { verifiedDirect?: unknown }
        const previous = m.kind === 'dm' && channels.get(m.channel)?.msgs.find(item => item.id === m.id)
        if (previous && canRestoreDirectBody(
          previous,
          m, verifiedDirect, PORTAL_AGENT_ID, inboxSubject(A2A_SUBJECT_PREFIX, PORTAL_AGENT_ID),
          key => portalEventStore?.readByDedupKey(key) ?? null,
        )) {
          // Never send notifications or settle a pending request during restore.
          previous.body = m.body
          // The event snapshot holds its own redacted copy. Preserve its sequence.
          const projected = portalProjections.messages.get(m.channel)?.find(item => item.id === m.id)
          if (projected?.body === ENCRYPTED_DIRECT_PLACEHOLDER && projected.from === m.from && projected.to === m.to)
            projected.body = redactPortalPayload(m.body)
        } else record(m)
        ingestAciMessage(m)
      } catch {}
    }
    let n = 0; for (const c of channels.values()) n += c.msgs.length
    console.error(`[portal] loaded ${n} messages from history across ${channels.size} channels`)
  } catch {}
}

async function onMessage(subject: string, data: Uint8Array) {
  const ch = channelOf(subject); if (!ch) return
  const rawEnvelope = dec.decode(data)
  let env: any; try { env = JSON.parse(rawEnvelope) } catch { return }
  if (!env || typeof env !== 'object' || !env.id) return
  const encryptedDirect = ch.kind === 'dm' && env.enc && typeof env.enc === 'object'
  const m: Msg = {
    id: env.id, channel: ch.name, kind: ch.kind, from: env.from ?? '?', to: env.to ?? '',
    type: env.type ?? 'msg', thread: env.thread, corr: env.corr,
    ts: env.ts ?? new Date().toISOString(), body: encryptedDirect ? ENCRYPTED_DIRECT_PLACEHOLDER : (typeof env.body === 'string' ? env.body : JSON.stringify(env.body ?? '')),
    t: Date.parse(env.ts ?? '') || Date.now(),
  }
  // de-dup before persisting
  const existing = channels.get(m.channel)
  if (existing && existing.msgs.some((x) => x.id === m.id)) return
  record(m, { subject })
  append(JSON.stringify(m))
  ingestAciMessage(m, rawEnvelope)
}

async function onVerifiedPortalDirect(content: string, attrs: Record<string, string>): Promise<void> {
  const message = portalMessageFromDirectInjection(content, attrs, PORTAL_AGENT_ID, A2A_SUBJECT_PREFIX)
  if (!message) return
  const result = record(message, { subject: attrs.subject, verified: true })
  if (result !== 'duplicate') append(verifiedDirectHistoryLine(message))
  verifiedPortalDirectMessages.set(message.id, message)
  while (verifiedPortalDirectMessages.size > CAP * 4) verifiedPortalDirectMessages.delete(verifiedPortalDirectMessages.keys().next().value!)
  let parsed: any
  try { parsed = JSON.parse(message.body) } catch {}
  if (parsed?.schema === RECOVERY_SCHEMA) {
    if (!portalRecovery || !process.env.A2A_SIGNING_KEY) throw new Error('recovery_receipt_store_unavailable')
    const recovery = parseRecoveryEnvelope(parsed)
    const pub = await redis.get((process.env.A2A_PUBKEY_KEY_PREFIX ?? 'alloyium:a2a:pubkey:') + recovery.agent_id)
    if (!pub) throw new Error('recovery_sender_key_missing')
    await portalRecovery.acceptVerified(message, PORTAL_AGENT_ID, redis, readFileSync(process.env.A2A_SIGNING_KEY), Buffer.from(pub, 'base64'), appendRecoveryCompletion)
    renderCache.delete(`${message.id}:${message.body.length}`)
  } else {
    if (portalOutbox && acceptPortalLaunchResult(portalOutbox, message, PORTAL_AGENT_ID)) scheduleOutboxDrain(0)
    reconcilePortalTerminalReply(message)
  }
  if (result === 'duplicate') return
  ingestAciMessage(message)
}

let redis: RedisClient
let sendChannel: A2AChannel | null = null
let sendStatus: { enabled: boolean; agent_id: string; error: string } = { enabled: false, agent_id: PORTAL_AGENT_ID, error: SEND_ENABLED ? 'not_started' : 'disabled' }
let langchainAgent: PortalLangChainAgent | null = null
let aciArchive: AciArchiveStore | null = null
let aciStatus: { enabled: boolean; db_path: string; error: string } = { enabled: false, db_path: ACI_DB, error: 'not_started' }

async function rawPresence(): Promise<RawPresence[]> {
  const out: RawPresence[] = []
  try {
    const keys = new Set<string>()
    // bun RedisClient has no scan helper; use SCAN via send
    let cursor = '0'
    do {
      const res: any = await redis.send('SCAN', [cursor, 'MATCH', `${A2A_PRESENCE_KEY_PREFIX}*`, 'COUNT', '200'])
      cursor = res[0]; for (const k of res[1]) keys.add(k)
    } while (cursor !== '0')
    const publicTransport = await publicPeer?.channelOptions.readPublicTransport().catch(() => null)
    const launcherPrefix = publicPeer ? publicTransport?.launcherKeyPrefix : A2A_LAUNCHER_KEY_PREFIX
    for (const k of keys) {
      const id = k.slice(A2A_PRESENCE_KEY_PREFIX.length)
      const ttl = Number(await redis.send('TTL', [k]))
      let rec: any = {}; try { rec = JSON.parse((await redis.get(k)) ?? '{}') } catch {}
      const [rawProtocol, launchGrant] = await Promise.all([
        redis.get(A2A_PEER_PROTOCOL_KEY_PREFIX + id).catch(() => null),
        ttl > 0 && launcherPrefix
          ? (publicPeer ? readCurrentPublicLauncherGrant(redis, publicPeer.deploymentId, launcherPrefix, id)
            : redis.get(`${launcherPrefix}agent:${id}`)).catch(() => null) : null,
      ])
      const parsedProtocol = rawProtocol ? parsePeerProtocolDescriptor(rawProtocol) : null
      const protocol = parsedProtocol?.agent_id === id ? parsedProtocol : null
      const deployment = protocol?.deployment
      const launcherParent = launcherParentAgent(launchGrant, id, rec)
      out.push({
        id,
        ...(launcherParent ? { launcher_parent_id: launcherParent } : {}),
        host: rec.host ?? '',
        ttl,
        logical_host: deployment?.host_id ?? rec.host_id ?? rec.logical_host,
        deployment_id: deployment?.deployment_id ?? rec.deployment_id,
        bus_id: deployment?.bus_id ?? rec.bus_id,
        host_id: deployment?.host_id ?? rec.host_id,
        contract_fingerprint: deployment?.contract_fingerprint ?? rec.contract_fingerprint,
        product: protocol?.product ?? rec.product,
        product_version: protocol?.product_version ?? rec.product_version,
        app: protocol?.app ?? rec.app,
        protocol_version: protocol?.protocol_version ?? rec.protocol_version ?? 'baseline',
        features: protocol?.features ?? rec.features ?? [],
        profile_features: rec.features,
        profile: rec.profile,
        runtime: protocol?.runtime ?? rec.runtime,
        execution_policy: rec.execution_policy,
        lifecycle: rec.lifecycle,
        ...(rawProtocol ? (protocol ? {} : { metadata_invalid: true }) : (rec.protocol_version ? {} : { metadata_missing: true })),
      })
    }
  } catch {}
  return out.sort((a, b) => a.id.localeCompare(b.id))
}

async function fleet(): Promise<Fleet> {
  const now = Date.now()
  const hostOptions = await readFleetHostIdentity(runtimeConfigResolverFromRedis(redis), PORTAL_AGENT_ID)
  const hostConfigKey = JSON.stringify(hostOptions)
  if (fleetCache && fleetCache.hostConfigKey === hostConfigKey && now - fleetCache.t < FLEET_CACHE_MS) return fleetCache.fleet
  const next = computeFleet(await rawPresence(), hostOptions, {
    messages: capturedActivityMessages(),
    taskboard: await taskboardTotals(),
  })
  fleetCache = { t: now, fleet: next, hostConfigKey }
  return next
}

async function presence(): Promise<FleetPresence[]> {
  return (await fleet()).presence
}

function onlinePortalLaunchParents(peers: FleetPresence[]): Set<string> {
  return new Set(peers.filter(peer => peer.online && PORTAL_LAUNCH_PARENTS.has(peer.id) && peer.id !== PORTAL_AGENT_ID).map(peer => peer.id))
}

function capturedActivityMessages(): FleetActivityMessage[] {
  const byId = new Map<string, Msg>()
  for (const c of channels.values()) {
    for (const m of c.msgs) byId.set(m.id, m)
  }
  for (const m of langchainAgent?.messages() ?? []) byId.set(m.id, m as Msg)
  return [...byId.values()].map(m => ({ from: m.from, to: m.to, t: m.t }))
}

async function taskboardTotals(): Promise<FleetTaskboardTotals> {
  const projectId = Number.isFinite(TASKBOARD_PROJECT_ID) && TASKBOARD_PROJECT_ID > 0 ? Math.trunc(TASKBOARD_PROJECT_ID) : 13
  const token = (process.env.TASKBOARD_BEARER_TOKEN || process.env.TASKBOARD_API_TOKEN || '').trim()
  if (!token) return disabledTaskboardTotals(projectId, 'missing_token')
  const now = Date.now()
  if (taskboardTotalsCache && now - taskboardTotalsCache.t < TASKBOARD_CACHE_MS) return taskboardTotalsCache.totals
  try {
    const url = new URL('/api/tasks', TASKBOARD_URL)
    url.searchParams.set('project_id', String(projectId))
    const res = await fetch(url, {
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(5000),
    })
    if (!res.ok) return cacheTaskboardTotals(disabledTaskboardTotals(projectId, `http_${res.status}`))
    const parsed = await res.json()
    const tasks = extractTaskboardTasks(parsed)
    const by_status: Record<string, number> = {}
    for (const task of tasks) {
      const status = String(task?.status || 'Unknown')
      by_status[status] = (by_status[status] ?? 0) + 1
    }
    const done = by_status.Done ?? 0
    const cancelled = by_status.Cancelled ?? 0
    return cacheTaskboardTotals({
      enabled: true,
      project_id: projectId,
      total: tasks.length,
      open: Math.max(0, tasks.length - done - cancelled),
      done,
      by_status,
    })
  } catch (e) {
    const msg = e instanceof Error && e.name === 'TimeoutError' ? 'timeout' : 'fetch_failed'
    return cacheTaskboardTotals(disabledTaskboardTotals(projectId, msg))
  }
}

function cacheTaskboardTotals(totals: FleetTaskboardTotals): FleetTaskboardTotals {
  taskboardTotalsCache = { t: Date.now(), totals }
  return totals
}

function extractTaskboardTasks(value: any): any[] {
  if (Array.isArray(value)) return value
  if (Array.isArray(value?.tasks)) return value.tasks
  if (Array.isArray(value?.data)) return value.data
  if (Array.isArray(value?.items)) return value.items
  return []
}

async function startSendChannel() {
  if (!SEND_ENABLED) return
  try {
    sendChannel = new A2AChannel(onVerifiedPortalDirect, {
      enabled: true,
      agentId: PORTAL_AGENT_ID,
      sigAlg: 'ed25519',
      transportAuth: 'none',
      natsUrl: NATS_URL,
      redisUrl: REDIS_URL,
      signingKeyPath: process.env.A2A_SIGNING_KEY,
      ...publicPeer?.channelOptions,
      publicTransportIdle: () => !outboxDrainRunning && interactiveReplyWatchers === 0,
    })
    await sendChannel.start()
    if (!sendChannel.isStarted()) {
      sendStatus = { enabled: false, agent_id: PORTAL_AGENT_ID, error: 'a2a_channel_not_started' }
      sendChannel = null
      return
    }
    sendStatus = { enabled: true, agent_id: PORTAL_AGENT_ID, error: '' }
    console.error(`[portal] outbound send enabled as '${PORTAL_AGENT_ID}'`)
  } catch (e) {
    sendStatus = { enabled: false, agent_id: PORTAL_AGENT_ID, error: e instanceof Error ? e.message : String(e) }
    sendChannel = null
    console.error('[portal] outbound send disabled', sendStatus.error)
  }
}

/* ── oneshot → A2A terminal-event relay ── */

/**
 * The relay's own connection to the queue's Redis, opened on its first command.
 *
 * Returns:
 *   A Redis seam. A connect that fails is forgotten, so the next command tries again instead of
 *   replaying one rejected promise forever.
 */
function oneshotRelayRedis(): OneShotRedis {
  let connectP: Promise<OneShotRedis> | null = null
  return {
    send: async (command: string, args: readonly unknown[]) => {
      if (!connectP) connectP = Promise.resolve(createResilientRedis(ONESHOT_REDIS_URL, { label: 'a2a-portal-oneshot-relay' }) as unknown as OneShotRedis)
      let client: OneShotRedis
      try {
        client = await connectP
      } catch (e) {
        connectP = null // only a failed connect is forgotten, so the next command dials again
        throw e
      }
      return client.send(command, args)
    },
  }
}

/**
 * The A2A agent ids the relay may notify: the live presence records, every agent the portal has
 * seen on the bus, and the inbox agents it is configured for.
 *
 * Returns:
 *   The known agent ids, answered from a short cache so a burst of terminal events cannot multiply
 *   SCANs on the bus. A presence read that returns nothing keeps the last known set, so a transient
 *   bus failure cannot turn every requester into an unknown one.
 */
async function knownRelayAgentIds(): Promise<ReadonlySet<string>> {
  const now = Date.now()
  if (relayAgentsCache && now - relayAgentsCache.t < ONESHOT_RELAY_AGENTS_CACHE_MS) return relayAgentsCache.ids
  const ids = new Set<string>(INBOX_AGENT_OPTIONS)
  for (const item of await rawPresence()) ids.add(item.id)
  for (const channel of channels.values()) {
    if (channel.kind === 'dm') ids.add(channel.name.slice(1))
  }
  const next = ids.size > 0 ? ids : (relayAgentsCache?.ids ?? ids)
  relayAgentsCache = { t: now, ids: next }
  return next
}

/** Publish one relayed terminal event as a direct A2A `msg`. Rejects when the bus refuses it. */
async function relayA2AMessage(args: OneShotRelaySendArgs): Promise<void> {
  if (!sendChannel || !sendStatus.enabled) await startSendChannel()
  if (!sendChannel || !sendStatus.enabled) throw new Error(sendStatus.error || 'a2a_channel_not_started')
  const res = await sendChannel.callTool('a2a_send', { to: args.to, type: args.type, body: args.body })
  let parsed: { ok?: boolean; error?: string; detail?: string } | null = null
  try { parsed = JSON.parse(res?.content?.[0]?.text ?? '') } catch {}
  if (!parsed?.ok) throw new Error(`a2a_send refused: ${parsed?.error ?? 'send_failed'}${parsed?.detail ? ` (${parsed.detail})` : ''}`)
  rememberForgejoHookRequester(args)
}

/**
 * Record who asked for work on the repo, PR and head of a terminal job event the relay just delivered.
 *
 * A Forgejo webhook about that repo/PR/commit is then delivered to the same agent instead of to a
 * generic default (ticket 13577 spec B8). A body the receiver cannot parse costs the routing hint and
 * nothing else: this is an index write beside a delivery that has already succeeded, never a gate on it,
 * and it is logged rather than swallowed so a silently degrading index is visible in the journal.
 */
function rememberForgejoHookRequester(args: OneShotRelaySendArgs): void {
  let message: { repo?: string; pr?: string; head?: string } | null = null
  try {
    message = JSON.parse(args.body) as { repo?: string; pr?: string; head?: string }
  } catch (e) {
    console.error('[portal] forgejo hook could not read the relayed body for its requester index', e instanceof Error ? e.message : String(e))
    return
  }
  forgejoHookRequesters.remember({ repo: message?.repo ?? '', pr: message?.pr ?? '', head: message?.head ?? '', requester: args.to })
}

/** Start the relay, or say in the log and the status endpoint why it is off. */
function startOneShotA2ARelay(): void {
  if (!ONESHOT_RELAY_SETTINGS.enabled) { oneshotRelayError = 'relay_disabled'; console.error('[portal] oneshot a2a relay disabled by env'); return }
  if (!ONESHOT_REDIS_URL) { oneshotRelayError = 'no_oneshot_redis_url'; console.error('[portal] oneshot a2a relay off: PORTAL_ONESHOT_REDIS_URL is not set'); return }
  if (!SEND_ENABLED) { oneshotRelayError = 'send_disabled'; console.error('[portal] oneshot a2a relay off: portal outbound send is disabled'); return }
  try {
    oneshotRelay = new OneShotA2ARelay({
      redis: oneshotRelayRedis(),
      knownAgents: knownRelayAgentIds,
      send: relayA2AMessage,
      prefix: ONESHOT_PREFIX || undefined,
      batch: ONESHOT_RELAY_SETTINGS.batch,
      pollMs: ONESHOT_RELAY_SETTINGS.pollMs,
      maxAttempts: ONESHOT_RELAY_SETTINGS.maxAttempts,
      retryBaseMs: ONESHOT_RELAY_SETTINGS.retryBaseMs,
      log: (level, message, fields) => console.error(`[portal] oneshot a2a relay ${level}: ${message}`, fields ?? {}),
    })
    oneshotRelay.start()
    oneshotRelayError = ''
    console.error(`[portal] oneshot a2a relay started (terminal job events → requester inboxes as '${PORTAL_AGENT_ID}', batch ${ONESHOT_RELAY_SETTINGS.batch}, poll ${ONESHOT_RELAY_SETTINGS.pollMs}ms)`)
  } catch (e) {
    oneshotRelay = null
    oneshotRelayError = 'initialization_failed'
    console.error('[portal] oneshot a2a relay could not start', oneshotRelayError)
  }
}

/* ── Forgejo webhook receiver (ticket 13577 spec B) ── */

/**
 * Start the webhook receiver, or say in the log and the status endpoint why it is off.
 *
 * A missing secret does NOT stop the receiver: it starts and answers every delivery with 401, because a
 * silent 404 at the hook URL tells an operator nothing about what to configure.
 */
function startForgejoHook(): void {
  if (!FORGEJO_HOOK_SETTINGS.enabled) { forgejoHookError = 'hook_disabled'; console.error('[portal] forgejo webhook hook disabled by env'); return }
  try {
    forgejoHook = new ForgejoHookReceiver({
      secret: forgejoHookSecret,
      // The dedupe set lives beside the terminal-event relay's own, on the queue's Redis. With no queue
      // Redis the hook still delivers and reports dedupe as off: a bus fault costs a duplicate, not a loss.
      redis: ONESHOT_REDIS_URL ? oneshotRelayRedis() : null,
      knownAgents: knownRelayAgentIds,
      send: relayA2AMessage,
      defaultAgent: () => FORGEJO_HOOK_SETTINGS.defaultAgent || PORTAL_AGENT_ID,
      requesters: forgejoHookRequesters,
      prefix: ONESHOT_PREFIX || undefined,
      maxAttempts: FORGEJO_HOOK_SETTINGS.maxAttempts,
      retryBaseMs: FORGEJO_HOOK_SETTINGS.retryBaseMs,
      maxBodyBytes: FORGEJO_HOOK_SETTINGS.maxBodyBytes,
      log: (level, message, fields) => console.error(`[portal] forgejo hook ${level}: ${message}`, fields ?? {}),
    })
    forgejoHookError = ''
    const secretConfigured = forgejoHook.status().secret_configured
    if (!secretConfigured) console.error(`[portal] forgejo webhook hook has NO SECRET: every delivery will be refused with 401 until ${FORGEJO_HOOK_ENV.secretFile} or ${FORGEJO_HOOK_ENV.secret} is set`)
    console.error(`[portal] forgejo webhook hook listening at POST ${FORGEJO_HOOK_PATH} (events ${FORGEJO_HOOK_EVENTS.join(', ')}, default agent '${FORGEJO_HOOK_SETTINGS.defaultAgent || PORTAL_AGENT_ID}', secret ${secretConfigured ? 'configured' : 'MISSING'})`)
  } catch (e) {
    forgejoHook = null
    forgejoHookError = 'initialization_failed'
    console.error('[portal] forgejo webhook hook could not start', forgejoHookError)
  }
}

/**
 * Answer one webhook delivery. The HMAC signature is the only credential here: no session, no cookie.
 *
 * Bound both chunked and fixed-size input. Reject invalid UTF-8 and preserve a
 * byte order mark so signature verification sees exactly the bytes received.
 */
async function handleForgejoHook(req: Request): Promise<Response> {
  if (!forgejoHook) return json({ ok: false, error: 'hook_disabled' }, { status: 503 })
  const body = await readBoundedBody(req, FORGEJO_HOOK_SETTINGS.maxBodyBytes, 10_000)
  if (!body.ok) return json({ ok: false, error: body.reason }, { status: body.status })
  let rawBody: string
  try {
    rawBody = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(body.body)
  } catch { return json({ ok: false, error: 'body_unreadable' }, { status: 400 }) }
  let result: ForgejoHookResult
  try {
    result = await forgejoHook.handleDelivery({
      method: req.method,
      headerEvent: req.headers.get('x-forgejo-event') ?? req.headers.get('x-gitea-event'),
      headerSignature: req.headers.get('x-forgejo-signature') ?? req.headers.get('x-gitea-signature'),
      rawBody,
    })
  } catch (e) {
    console.error('[portal] forgejo hook could not handle a delivery')
    return json({ ok: false, error: 'hook_handler_failed' }, { status: 500 })
  }
  console.error(`[portal] forgejo hook ${result.reason} (${result.status})`)
  return json(
    { ok: result.ok, delivered: result.reason === 'delivered', reason: result.reason, ...(result.to ? { to: result.to } : {}), ...(result.detail ? { detail: result.detail } : {}) },
    { status: result.status },
  )
}

type SendOk = Record<string, any>

// Interactive = chat|session request to a direct (non-topic), non-codex-job recipient. Now
// decides only whether a reply watcher is spawned — sends are never serialized on this path.
function shouldTrackInteractiveReply(built: Extract<PortalSendBuildResult, { ok: true }>): boolean {
  const args = built.args
  return (built.sendMode === 'chat' || built.sendMode === 'session') && args.type === 'request' && !args.to.startsWith('topic:') && !isCodexJobRecipient(args.to)
}

function findPortalReply(fromPeer: string, corr: string): Msg | null {
  const msgs = [...verifiedPortalDirectMessages.values()].filter(message => message.from === fromPeer && message.corr === corr)
  return findTerminalPortalReply(msgs, fromPeer, PORTAL_AGENT_ID, corr)
}

function appendRecoveryCompletion(receipt: import('./src/transport/delivery_recovery.ts').RecoveryReceipt): boolean {
  return !!appendPortalEvent({ ...portalEventFromSendLifecycle('portal.send.completed.v1', { send_id: receipt.send_id, id: receipt.send_id, bus_id: receipt.references.corr, routed_to: receipt.references.agent_id, status: 'reply', reply_id: receipt.reply_id, recovery_id: receipt.recovery_id }), dedup_key: `delivery-recovery:${receipt.recovery_id}` })
}

function reconcilePortalTerminalReply(message: Msg): void {
  if (!portalOutbox || message.type !== 'reply' || message.to !== PORTAL_AGENT_ID || !message.corr) return
  if (message.body === ENCRYPTED_DIRECT_PLACEHOLDER || !isTerminalPortalReplyBody(message.body)) return
  const send = portalOutbox.findPublishedByBusId(message.corr)
  if (!send?.payload.reply_tracking || send.reply_id || send.payload.routed_to !== message.from) return
  const outcome = portalReplyOutcome(message.body)
  const receivedAtMs = Date.now()
  commitTerminalReplyAfterEvent(portalOutbox, send.id, message.id, outcome, receivedAtMs,
    () => appendTerminalReplyEvent(send, message.id, outcome, receivedAtMs))
}

function appendTerminalReplyEvent(send: PortalSendOutboxRow, replyId: string, outcome: 'reply' | 'failed', atMs: number): boolean {
  return !!appendPortalEvent(
    portalEventFromSendLifecycle(outcome === 'failed' ? 'portal.send.failed.v1' : 'portal.send.completed.v1', {
      send_id: send.id,
      id: send.id,
      bus_id: send.bus_id,
      send_mode: send.payload.send_mode,
      thread_key: send.payload.thread_key,
      routed_to: send.payload.routed_to,
      status: outcome,
      reply_id: replyId,
      settle_ms: Math.max(0, atMs - Date.parse(send.payload.queued_at)),
      ...(outcome === 'failed' ? { error: 'peer_terminal_failed' } : {}),
    }, PORTAL_AGENT_ID),
  )
}

function drainPendingPortalReplies(): void {
  if (!portalOutbox || Date.now() < pendingReplyRetryAfter) return
  try {
    const result = drainPendingTerminalReplies(portalOutbox, appendTerminalReplyEvent)
    if (result.failed) pendingReplyRetryAfter = Date.now() + 5_000
  } catch (e) {
    portalOutboxStatus = { ...portalOutboxStatus, error: e instanceof Error ? e.message : String(e) }
    pendingReplyRetryAfter = Date.now() + 5_000
  }
}

function preparePortalSend(built: Extract<PortalSendBuildResult, { ok: true }>, sendId = `portal-send-${randomUUID()}`): PortalSendOutboxPayload {
  const routedArgs = routePortalCodexTarget(built.args, built.sendMode, { jobTarget: CODEX_JOB_TARGET, sessionTarget: CODEX_SESSION_TARGET })
  const threadKey = buildPortalThreadKey(routedArgs, PORTAL_AGENT_ID, built.sendMode, { chatContext: built.chatContext })
  const cwd = buildPortalDefaultCwd(routedArgs, built.sendMode, { hostOpsCwd: HOST_OPS_CHAT_CWD, remoteHostOpsCwd: REMOTE_HOST_OPS_CHAT_CWD, codexCwd: CODEX_CHAT_CWD, oneOffCwd: ONE_OFF_CWD, agentSessionCwd: AGENT_SESSION_CWD })
  const wantsSession = built.sendMode === 'session' || (built.sendMode === 'chat' && isCodexSessionRecipient(routedArgs.to))
  const args = isDirectPortalRequest(routedArgs, built.sendMode, DIRECT_CHAT_PEERS) ? routedArgs : wantsSession
    ? wrapPlainCodexRealtimeInput(routedArgs, { sessionId: threadKey, threadKey, cwd, streamTopic: buildPortalRealtimeStreamTopic(threadKey), force: built.sendMode === 'session', sandbox: CODEX_SANDBOX, approvalPolicy: CODEX_APPROVAL_POLICY })
    : wrapPlainCodexRequest(routedArgs, `portal-codex-${randomUUID()}`, { threadKey, cwd, force: built.sendMode === 'job', sandbox: CODEX_SANDBOX, approvalPolicy: CODEX_APPROVAL_POLICY, replyTo: PORTAL_AGENT_ID })
  const limit = sendChannel?.getMaxSendBytes() ?? Number(process.env.A2A_MAX_SEND_BYTES ?? 8192)
  if (portalSendBodyBytes(args.body) > limit) throw { status: 413, body: { ok: false, error: 'body_too_large' } }
  return {
    schema: 'portal.send.outbox.v1',
    send_id: sendId,
    args,
    send_mode: built.sendMode,
    chat_context: built.chatContext,
    thread_key: threadKey,
    cwd,
    routed_to: routedArgs.to,
    reply_tracking: shouldTrackInteractiveReply(built) && INTERACTIVE_ACK_TIMEOUT_MS > 0,
    queued_at: new Date().toISOString(),
  }
}

function enqueuePortalSend(built: Extract<PortalSendBuildResult, { ok: true }>): SendOk {
  if (!portalOutbox) throw { status: 503, body: { ok: false, error: 'send_outbox_disabled', detail: portalOutboxStatus.error } }
  const payload = preparePortalSend(built)
  portalOutbox.enqueue(payload)
  appendPortalEvent(portalEventFromSendLifecycle('portal.send.queued.v1', {
    send_id: payload.send_id,
    id: payload.send_id,
    send_mode: payload.send_mode,
    thread_key: payload.thread_key,
    routed_to: payload.routed_to,
    status: 'queued',
  }, PORTAL_AGENT_ID))
  scheduleOutboxDrain(0)
  return {
    ok: true,
    id: payload.send_id,
    send_id: payload.send_id,
    status: 'queued',
    send_mode: payload.send_mode,
    chat_context: payload.chat_context,
    thread_key: payload.thread_key,
    cwd: payload.cwd,
    routed_to: payload.routed_to,
    reply_tracking: payload.reply_tracking,
  }
}

async function publishOutboxRow(row: PortalSendOutboxRow): Promise<void> {
  const payload = row.payload
  if (payload.launch && row.attempts > 1) {
    // The previous process may have published before recording its envelope ID.
    // The operator can inspect the result without sending a second launch.
    portalOutbox?.markFailed(row.id, 'launch_delivery_uncertain')
    return
  }
  if (!sendChannel || !sendStatus.enabled) await startSendChannel()
  if (!sendChannel || !sendStatus.enabled) throw new Error(sendStatus.error || 'a2a_channel_not_started')
  let outboundArgs: Record<string, any> = payload.args
  let parsedBody: any = null
  try { parsedBody = JSON.parse(String(payload.args.body ?? '')) } catch {}
  if (['codex.job.request.v1', 'codex.session.input.v1'].includes(parsedBody?.schema) && ['workspace-write', 'danger-full-access'].includes(parsedBody?.sandbox)) {
    const capsResult = await sendChannel.callTool('a2a_peer_capabilities', { agent_id: payload.routed_to })
    let caps: any = null
    try { caps = JSON.parse(capsResult?.content?.[0]?.text ?? '') } catch {}
    const bound = bindPortalTargetCwdRef(payload.args, caps ?? {})
    if (!bound.ok) throw new Error(bound.error)
    outboundArgs = bound.args
  }
  const res = await sendChannel.callTool('a2a_send', outboundArgs)
  let parsed: any = null
  try { parsed = JSON.parse(res?.content?.[0]?.text ?? '') } catch {}
  if (!parsed?.ok) throw { status: 400, body: { ok: false, error: parsed?.error ?? 'send_failed', detail: parsed?.detail } }
  portalOutbox?.markPublished(payload.send_id, parsed.id, parsed)
  if (payload.launch && portalOutbox) {
    // Fast broker replies can arrive before the publish receipt is written.
    for (const message of verifiedPortalDirectMessages.values()) {
      if (message.corr === parsed.id && acceptPortalLaunchResult(portalOutbox, message, PORTAL_AGENT_ID)) break
    }
  }
  portalOutboxStatus = { ...portalOutboxStatus, error: '' }
  appendPortalEvent(portalEventFromSendLifecycle('portal.send.accepted.v1', {
    send_id: payload.send_id,
    id: payload.send_id,
    bus_id: parsed.id,
    send_mode: payload.send_mode,
    thread_key: payload.thread_key,
    routed_to: payload.routed_to,
    status: 'accepted',
  }, PORTAL_AGENT_ID))
  if (payload.reply_tracking) {
    const earlyReply = findPortalReply(payload.routed_to, parsed.id)
    if (earlyReply) reconcilePortalTerminalReply(earlyReply)
    if (!portalOutbox?.read(payload.send_id)?.reply_id) {
      void trackInteractiveReply(payload, { corr: parsed.id, routedTo: payload.routed_to })
    }
  } else {
    appendPortalEvent(portalEventFromSendLifecycle('portal.send.completed.v1', {
      send_id: payload.send_id,
      id: payload.send_id,
      bus_id: parsed.id,
      send_mode: payload.send_mode,
      thread_key: payload.thread_key,
      routed_to: payload.routed_to,
      status: 'sent',
    }, PORTAL_AGENT_ID))
  }
}

// Detached reply watcher: polls the portal inbox for a reply carrying this send's corr id and
// emits exactly one completed(status:'reply') or timeout(status:'timeout') lifecycle event.
// Never awaited by /api/send, and wrapped so it can never surface an unhandled rejection.
async function trackInteractiveReply(payload: PortalSendOutboxPayload, ctx: { corr: string; routedTo: string }): Promise<void> {
  interactiveReplyWatchers++
  try {
    const wait = await watchForReply({
      findReply: () => findPortalReply(ctx.routedTo, ctx.corr),
      timeoutMs: INTERACTIVE_ACK_TIMEOUT_MS,
      pollMs: INTERACTIVE_ACK_POLL_MS,
    })
    if (wait.status === 'disabled') return // unreachable while spawned (track already gated on timeout > 0)
    if (wait.status === 'reply') return
    if (portalOutbox?.read(payload.send_id)?.reply_id) return
    appendPortalEvent(portalEventFromSendLifecycle('portal.send.timeout.v1', {
      send_id: payload.send_id,
      id: payload.send_id,
      bus_id: ctx.corr,
      send_mode: payload.send_mode,
      thread_key: payload.thread_key,
      routed_to: ctx.routedTo,
      status: 'timeout',
      delivery_wait: wait,
    }, PORTAL_AGENT_ID))
  } catch (e) {
    console.error('[portal] reply watch failed', e instanceof Error ? e.message : String(e))
  } finally { interactiveReplyWatchers-- }
}

function scheduleOutboxDrain(delayMs = OUTBOX_POLL_MS): void {
  if (!portalOutbox || !SEND_ENABLED) return
  if (outboxDrainTimer) clearTimeout(outboxDrainTimer)
  outboxDrainTimer = setTimeout(() => {
    outboxDrainTimer = null
    void drainPortalOutbox()
  }, Math.max(0, delayMs))
  ;(outboxDrainTimer as any).unref?.()
}

async function drainPortalOutbox(): Promise<void> {
  portalRecovery?.drainEvents(appendRecoveryCompletion)
  if (!portalOutbox || outboxDrainRunning) return
  outboxDrainRunning = true
  portalOutboxStatus = { ...portalOutboxStatus, draining: true }
  try {
    for (;;) {
      const rows = portalOutbox.claimDue({ limit: OUTBOX_BATCH_SIZE, staleMs: OUTBOX_STALE_MS })
      if (!rows.length) break
      for (const row of rows) {
        try {
          await publishOutboxRow(row)
        } catch (e) {
          handleOutboxPublishFailure(row, e)
        }
      }
    }
    drainPendingPortalReplies()
  } finally {
    outboxDrainRunning = false
    portalOutboxStatus = { ...portalOutboxStatus, draining: false }
    scheduleOutboxDrain(OUTBOX_POLL_MS)
  }
}

function handleOutboxPublishFailure(row: PortalSendOutboxRow, e: unknown): void {
  if (!portalOutbox) return
  if (row.payload.launch) {
    portalOutbox.markFailed(row.id, 'launch_delivery_uncertain')
    return
  }
  const error = outboxErrorMessage(e)
  portalOutboxStatus = { ...portalOutboxStatus, error }
  if (row.attempts >= OUTBOX_MAX_ATTEMPTS) {
    portalOutbox.markFailed(row.id, error)
    appendPortalEvent(portalEventFromSendLifecycle('portal.send.failed.v1', {
      send_id: row.id,
      id: row.id,
      send_mode: row.payload.send_mode,
      thread_key: row.payload.thread_key,
      routed_to: row.payload.routed_to,
      status: 'failed',
      attempts: row.attempts,
      error,
    }, PORTAL_AGENT_ID))
    return
  }

  const delayMs = Math.min(OUTBOX_RETRY_MAX_MS, OUTBOX_RETRY_BASE_MS * Math.max(1, 2 ** Math.min(row.attempts - 1, 8)))
  const nextAttemptAt = new Date(Date.now() + delayMs).toISOString()
  portalOutbox.markRetry(row.id, error, nextAttemptAt)
  appendPortalEvent(portalEventFromSendLifecycle('portal.send.progress.v1', {
    send_id: row.id,
    id: row.id,
    send_mode: row.payload.send_mode,
    thread_key: row.payload.thread_key,
    routed_to: row.payload.routed_to,
    status: 'retrying',
    attempts: row.attempts,
    retry_in_ms: delayMs,
    error,
  }, PORTAL_AGENT_ID))
}

function outboxErrorMessage(e: unknown): string {
  const body = (e as { body?: unknown })?.body
  if (body && typeof body === 'object') {
    const o = body as Record<string, unknown>
    return String(o.detail || o.error || 'publish_failed')
  }
  return e instanceof Error ? e.message : String(e)
}

// ── HTTP ──────────────────────────────────────────────────────────────────────
const json = (o: any, init: ResponseInit = {}) => new Response(JSON.stringify(o), { ...init, headers: { 'content-type': 'application/json', ...(init.headers ?? {}) } })

function inboxProxyHeaders(agent: string, extra: HeadersInit = {}): Headers {
  const h = new Headers(extra)
  h.set('accept', 'application/json')
  h.set('x-a2a-actor', INBOX_ACTOR ?? agent)
  if (INBOX_API_TOKEN) h.set('authorization', `Bearer ${INBOX_API_TOKEN}`)
  return h
}

async function inboxFetch(agent: string, path: string, init: RequestInit = {}): Promise<Response> {
  const headers = inboxProxyHeaders(agent, init.headers)
  if (init.body != null && !headers.has('content-type')) headers.set('content-type', 'application/json')
  try {
    const upstream = await fetch(`${INBOX_API_URL}${path}`, { ...init, headers, signal: AbortSignal.timeout(3000) })
    return new Response(upstream.body, {
      status: upstream.status,
      headers: { 'content-type': upstream.headers.get('content-type') ?? 'application/json', 'cache-control': 'no-store' },
    })
  } catch (e) {
    return json({ ok: false, error: 'inbox_upstream_unavailable', detail: e instanceof Error ? e.message : String(e) }, { status: 503, headers: { 'cache-control': 'no-store' } })
  }
}

function inboxQuery(url: URL): string {
  const out = new URLSearchParams()
  for (const key of ['limit', 'cursor', 'unread', 'archived', 'attention', 'thread', 'q', 'search']) {
    const value = url.searchParams.get(key)
    if (value != null) out.set(key, value)
  }
  const s = out.toString()
  return s ? `?${s}` : ''
}

function csvParam(url: URL, name: string): string[] {
  return (url.searchParams.get(name) ?? '').split(',').map(s => s.trim()).filter(Boolean).slice(0, 40)
}

function intParam(url: URL, name: string): number | undefined {
  const n = Number(url.searchParams.get(name))
  return Number.isFinite(n) ? Math.trunc(n) : undefined
}

function eventFiltersFromUrl(url: URL): PortalEventFilters {
  const rawTypes = csvParam(url, 'event_types').concat(csvParam(url, 'types'))
  const eventTypes = rawTypes.filter(isPortalEventType)
  return {
    tenant: url.searchParams.get('tenant'),
    channels: csvParam(url, 'channels'),
    recipients: csvParam(url, 'recipients'),
    resources: csvParam(url, 'resources'),
    eventTypes,
    includeSnapshots: url.searchParams.get('include_snapshots') !== '0',
    limit: intParam(url, 'limit'),
  }
}

function scopedSnapshotPayload(filters: PortalEventFilters): Record<string, unknown> {
  const projection = portalProjections.snapshot(filters)
  return {
    last_seq: latestPortalEventSeq(),
    event_store: portalEventStatus,
    send_outbox: { ...portalOutboxStatus, counts: portalOutbox?.counts() ?? null },
    channels: projection.channels,
    messages: projection.messages,
    stream: { endpoint: '/api/events', legacy_endpoint: '/api/stream' },
  }
}

function aciFilters(url: URL): AciQueryFilters {
  return {
    from: url.searchParams.get('from'),
    to: url.searchParams.get('to'),
    agents: csvParam(url, 'agents'),
    topics: csvParam(url, 'topics'),
    types: csvParam(url, 'types'),
    schemas: csvParam(url, 'schemas'),
    thread: url.searchParams.get('thread'),
    jobId: url.searchParams.get('job_id'),
    sessionId: url.searchParams.get('session_id'),
    limit: intParam(url, 'limit'),
    cursor: url.searchParams.get('cursor'),
    order: url.searchParams.get('order') === 'asc' ? 'asc' : 'desc',
  }
}

function aciUnavailable(): Response | null {
  if (aciArchive) return null
  return json({ ok: false, aci: aciStatus }, { status: 503 })
}

function handleAciApi(url: URL, p: string): Response {
  const unavailable = aciUnavailable()
  if (unavailable) return unavailable
  const archive = aciArchive!
  if (p === '/api/aci/status') return json({ ok: true, aci: aciStatus, stats: archive.stats() })
  if (p === '/api/aci/agents') return json(archive.listAgents({ ...aciFilters(url), q: url.searchParams.get('q') }))
  if (p === '/api/aci/graph') return json(archive.graph(aciFilters(url)))
  if (p === '/api/aci/matrix') {
    return json(archive.matrix({
      ...aciFilters(url),
      metric: url.searchParams.get('metric') ?? 'count',
      includeTopics: url.searchParams.get('include_topics') !== '0',
    }))
  }
  if (p === '/api/aci/timeline') return json(archive.timeline(aciFilters(url)))
  const ego = p.match(/^\/api\/aci\/agent\/([^/]+)\/ego$/)
  if (ego) return json(archive.ego(decodeURIComponent(ego[1]), aciFilters(url)))
  const thread = p.match(/^\/api\/aci\/thread\/([^/]+)$/)
  if (thread) return json(archive.thread(decodeURIComponent(thread[1]), aciFilters(url)))
  const job = p.match(/^\/api\/aci\/job\/([^/]+)$/)
  if (job) return json(archive.job(decodeURIComponent(job[1]), aciFilters(url)))
  return new Response('not found', { status: 404 })
}

const portalHttpHandler = {
  async fetch(req: Request) {
    const url = new URL(req.url)
    const p = url.pathname
    // The integrated stack has one workspace. Keep the trusted operator
    // diagnostics and the standalone provider stack reachable independently.
    if (p === '/' && process.env.ALLOYIUM_WORKSPACE_CHAT === '1')
      return Response.redirect('http://alloyium.localhost:8088/#rooms', 302)
    if (p === '/' || p === '/operator') return new Response(HTML, { headers: { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' } })
    if (p === '/api/send-status') {
      // Workspace polling needs the outcome, never the queued payload or exception.
      const id = url.searchParams.get('send_id')
      const row = id && /^portal-send-[a-f0-9-]{36}$/.test(id) ? portalOutbox?.read(id) : null
      return json({
        send: { ...sendStatus, queue_enabled: !!portalOutbox, outbox: portalOutboxStatus, counts: portalOutbox?.counts() ?? null },
        ...(row ? { delivery: row.status } : {}),
      })
    }
    if (p === '/api/session') return json({ session: portalSessionFromRequest(req) })
    if (p === '/api/portal-inbox/session') {
      const identity = inboxAuth.session(req)
      return json({ ok: true, authorized: !!identity, ...(identity ? { operator_id: identity.operator_id, recovery_receipts_supported: true, recovery_receipts_version: 2 } : {}) }, { headers: { 'cache-control': 'no-store' } })
    }
    if (p === '/api/portal-inbox/login' && req.method === 'POST') {
      if (!inboxAuth.enabled) return json({ ok: false, error: 'inbox_login_disabled' }, { status: 503 })
      if (!sameOrigin(req)) return json({ ok: false, error: 'origin_forbidden' }, { status: 403 })
      const token = await readInboxLoginToken(req)
      const cookie = token ? inboxAuth.login(token, url.protocol === 'https:') : null
      return cookie ? json({ ok: true }, { headers: { 'set-cookie': cookie, 'cache-control': 'no-store' } })
        : json({ ok: false, error: 'inbox_login_failed' }, { status: 401 })
    }
    const inboxAgent = p === '/api/portal-inbox/config' ? INBOX_AGENT : p.startsWith('/api/portal-inbox/') ? inboxAgentFromUrl(url) : null
    if (p.startsWith('/api/portal-inbox/') && !inboxAgent) return json({ ok: false, error: 'bad_inbox_agent' }, { status: 400 })
    if (p.startsWith('/api/portal-inbox/')) {
      const decision = inboxAuth.authorize(req, inboxAgent!, req.method !== 'GET')
      if (!decision.ok) return json({ ok: false, error: decision.error }, { status: decision.status })
      if (req.method !== 'GET' && !sameOrigin(req)) return json({ ok: false, error: 'origin_forbidden' }, { status: 403 })
    }
    const launchStatus = p.match(/^\/api\/portal-inbox\/launches\/(portal-launch-[a-f0-9]{32})$/)
    if ((p === '/api/portal-inbox/launches' && req.method === 'POST') || (launchStatus && req.method === 'GET')) {
      const identity = inboxAuth.session(req)
      const headers = { 'cache-control': 'no-store' }
      if (identity?.role !== 'admin') return json({ ok: false, error: 'launch_forbidden' }, { status: 403, headers })
      if (!portalOutbox) return json({ ok: false, error: 'launch_unavailable' }, { status: 503, headers })
      if (launchStatus) {
        const operation = readPortalChildLaunch(portalOutbox, identity.operator_id, launchStatus[1])
        return operation ? json({ ok: true, operation }, { headers }) : json({ ok: false, error: 'launch_not_found' }, { status: 404, headers })
      }
      if (!PORTAL_LAUNCH_PARENTS.size || !PORTAL_LAUNCH_WORKSPACE || !sendStatus.enabled) return json({ ok: false, error: 'launch_unavailable' }, { status: 503, headers })
      const input = await readPortalLaunchInput(req)
      const result = queuePortalChildLaunch(portalOutbox, identity.operator_id, onlinePortalLaunchParents(await presence()), input, PORTAL_LAUNCH_WORKSPACE.spec)
      if (!result.ok) return json(result, { status: result.error === 'launch_request_conflict' ? 409 : 400, headers })
      scheduleOutboxDrain(0)
      return json(result, { status: 202, headers })
    }
    if(req.method==='POST'&&p==='/api/portal-inbox/recovery/verify-start'){
      if(!portalRecovery||!process.env.A2A_SIGNING_KEY)return json({ok:false,error:'recovery_receipt_store_unavailable'},{status:503})
      try{
        const reader=req.body?.getReader();let length=0;const chunks:Uint8Array[]=[]
        if(!reader)throw new Error('recovery_start_request_invalid')
        while(true){const part=await reader.read();if(part.done)break;length+=part.value.length;if(length>16384){await reader.cancel();throw new Error('recovery_start_request_limit')}chunks.push(part.value)}
        const body=JSON.parse(Buffer.concat(chunks).toString()),refs=recoveryReferences(body.references)
        if(refs.agent_id!==inboxAgent||refs.requester!==PORTAL_AGENT_ID||refs.operator_id!==inboxAuth.session(req)?.operator_id)throw new Error('recovery_operator_identity_mismatch')
        const pub=await redis.get((process.env.A2A_PUBKEY_KEY_PREFIX??'alloyium:a2a:pubkey:')+refs.agent_id)
        if(!pub)throw new Error('recovery_sender_key_missing')
        const attestation=await portalRecovery.attestStart(body.proof,refs,readFileSync(process.env.A2A_SIGNING_KEY),Buffer.from(pub,'base64'))
        return json({ok:true,attestation})
      }catch{return json({ok:false,error:'recovery_start_verification_refused'},{status:400})}
    }
    const recoveryReceipt = p.match(/^\/api\/portal-inbox\/recovery\/([a-f0-9]{64})$/)
    if (req.method === 'GET' && recoveryReceipt) {
      const receipt = portalRecovery?.read(recoveryReceipt[1])
      return receipt && receipt.references.agent_id === inboxAgent ? json({ ok: true, receipt }) : json({ ok: false, error: 'recovery_receipt_not_found' }, { status: 404 })
    }
    if (p === '/api/portal-inbox/config') return json({ inbox: { agent: INBOX_AGENT, agents: INBOX_AGENT_OPTIONS, actor: INBOX_ACTOR ?? INBOX_AGENT, api_url: INBOX_API_URL } })
    if (p === '/api/portal-inbox/counts') return inboxFetch(inboxAgent!, `/api/inbox/${encodeURIComponent(inboxAgent!)}/counts`)
    if (p === '/api/portal-inbox/attention/open') return inboxFetch(inboxAgent!, `/api/inbox/${encodeURIComponent(inboxAgent!)}/attention/open`)
    if (p === '/api/portal-inbox/messages') return inboxFetch(inboxAgent!, `/api/inbox/${encodeURIComponent(inboxAgent!)}${inboxQuery(url)}`)
    const inboxThread = p.match(/^\/api\/portal-inbox\/thread\/(.+)$/)
    if (inboxThread) return inboxFetch(inboxAgent!, `/api/inbox/${encodeURIComponent(inboxAgent!)}/thread/${encodeURIComponent(decodeURIComponent(inboxThread[1]))}${inboxQuery(url)}`)
    const inboxMsgAction = p.match(/^\/api\/portal-inbox\/message\/([^/]+)\/(read|archive)$/)
    if (req.method === 'POST' && inboxMsgAction) {
      return inboxFetch(inboxAgent!, `/api/inbox/${encodeURIComponent(inboxAgent!)}/message/${encodeURIComponent(decodeURIComponent(inboxMsgAction[1]))}/${inboxMsgAction[2]}`, { method: 'POST' })
    }
    const inboxAttentionAction = p.match(/^\/api\/portal-inbox\/attention\/(.+)\/(ack|resolve|escalation)$/)
    if (req.method === 'POST' && inboxAttentionAction) {
      const body = await req.text().catch(() => '')
      return inboxFetch(inboxAgent!, `/api/inbox/${encodeURIComponent(inboxAgent!)}/attention/${encodeURIComponent(decodeURIComponent(inboxAttentionAction[1]))}/${inboxAttentionAction[2]}`, { method: 'POST', body: body || '{}' })
    }
    if (p === '/api/send' && req.method === 'POST') {
      if (req.headers.has('origin') && !sameOrigin(req)) return json({ ok:false, error:'origin_forbidden' },{ status:403 })
      if (!SEND_ENABLED) return json({ ok: false, error: 'send_disabled', detail: 'disabled' }, { status: 503 })
      if (!portalOutbox || !portalOutboxStatus.enabled) return json({ ok: false, error: 'send_outbox_disabled', detail: portalOutboxStatus.error }, { status: 503 })
      const session = portalSessionFromRequest(req)
      let body: unknown
      try { body = await req.json() } catch { return json({ ok: false, error: 'bad_json' }, { status: 400 }) }
      const built = buildPortalSendArgs(body)
      if (!built.ok) return json({ ok: false, error: built.error }, { status: 400 })
      if (isPortalLaunchRequest(built.args.body)) return json({ ok: false, error: 'use_protected_portal_launch' }, { status: 403 })
      if (isSelfPortalRecipient(built.args.to, PORTAL_AGENT_ID)) return json({ ok: false, error: 'self_send', detail: `choose another agent; this portal sends as ${PORTAL_AGENT_ID}` }, { status: 400 })
      const authz = authorizePortalSend(session, built.args.to)
      if (!authz.ok) {
        emitPortalAuditEvent(session, auditPortalAction({
          session,
          action: 'send',
          target: built.args.to,
          outcome: 'denied',
          reason: authz.reason,
          body: built.args.body,
          corr: built.args.corr ?? null,
          thread: built.args.thread ?? null,
        }))
        return json({ ok: false, error: 'send_forbidden', detail: authz.reason }, { status: 403 })
      }
      try {
        const out = enqueuePortalSend(built)
        emitPortalAuditEvent(session, auditPortalAction({
          session,
          action: 'send',
          target: built.args.to,
          outcome: 'allowed',
          reason: authz.reason,
          body: built.args.body,
          corr: out.id ?? built.args.corr ?? null,
          thread: out.thread_key ?? built.args.thread ?? null,
        }))
        return json(out)
      } catch (e) {
        const err = e as { status?: number; body?: any }
        if (err?.body) return json(err.body, { status: err.status ?? 500 })
        return json({ ok: false, error: e instanceof Error ? e.message : String(e) }, { status: 500 })
      }
    }
    if (p === '/api/langchain/status') {
      return json({ langchain: langchainAgent?.status() ?? { enabled: false, ready: false, channel: PORTAL_LANGCHAIN_CHANNEL, model: '', error: 'not_started', send_ready: false, send_error: 'not_started' } })
    }
    if (p === '/api/langchain/messages') {
      return json({ name: PORTAL_LANGCHAIN_CHANNEL, messages: await langchainChannelMessages(requestLimit(url)) })
    }
    if (p === '/api/langchain/chat' && req.method === 'POST') {
      if (!langchainAgent) return json({ ok: false, error: 'langchain_not_started' }, { status: 503 })
      let body: any
      try { body = await req.json() } catch { return json({ ok: false, error: 'bad_json' }, { status: 400 }) }
      const result = await langchainAgent.chat(body?.body)
      return json(result, { status: result.ok ? 200 : 503 })
    }
    if (p === '/api/channels') {
      return json({ channels: listChannels() })
    }
    if (p === '/api/fleet') {
      const view = await fleet()
      const launch_parents = PORTAL_LAUNCH_WORKSPACE && sendStatus.enabled && portalOutbox ? [...onlinePortalLaunchParents(view.presence)] : []
      return json({ ...view, launch_parents, launch_workspace: launch_parents.length ? PORTAL_LAUNCH_WORKSPACE?.label : null })
    }
    if (p === '/api/presence') return json({ presence: (await presence()).map(fp => ({ ...fp, host: fp.logical_host })) })
    if (p === '/api/oneshot/jobs') {
      if (!oneshotView) return json({ error: oneshotFactory.error ?? 'queue_view_not_configured', message: 'the oneshot queue view is not configured (PORTAL_ONESHOT_REDIS_URL)' }, { status: 503 })
      try {
        const rawState = url.searchParams.get('state') ?? ''
        const rawLimit = url.searchParams.get('limit') ?? undefined
        const res = await oneshotView.listJobs({ state: rawState === '' ? 'all' : (rawState as 'queued' | 'running' | 'done' | 'failed' | 'cancelled'), limit: rawLimit })
        return json({ ...res })
      } catch (e) {
        const err = e as { code?: string; message?: string }
        const status = err.code === 'bad_request' ? 400 : 503
        return json({ error: err.code ?? 'oneshot_unreachable', message: err.message ?? 'the oneshot queue view could not reach Redis' }, { status })
      }
    }
    if (p === '/api/oneshot/summary') {
      if (!oneshotView) return json({ error: oneshotFactory.error ?? 'queue_view_not_configured', message: 'the oneshot queue view is not configured (PORTAL_ONESHOT_REDIS_URL)' }, { status: 503 })
      try {
        const res = await oneshotView.summary()
        return json({ ...res, forgejo_url: FORGEJO_URL })
      } catch (e) {
        const err = e as { code?: string; message?: string }
        const status = err.code === 'bad_request' ? 400 : 503
        return json({ error: err.code ?? 'oneshot_unreachable', message: err.message ?? 'the oneshot queue view could not reach Redis' }, { status })
      }
    }
    if (p === '/api/oneshot/relay') {
      const state = oneshotRelay?.status()
      return json({ enabled: ONESHOT_RELAY_SETTINGS.enabled, error: oneshotRelayError, settings: ONESHOT_RELAY_SETTINGS,
        relay: state ? { ...state, last_error: state.last_error ? 'relay_error' : '' } : null })
    }
    // The Forgejo hook endpoint (ticket 13577 spec B). Its signature is its authentication, so it sits
    // outside the inbox session gate on purpose, exactly as the ticket scoped it.
    if (p === FORGEJO_HOOK_PATH) {
      if (req.method !== 'POST') return json({ ok: false, error: 'method_not_allowed' }, { status: 405 })
      return await handleForgejoHook(req)
    }
    if (p === `${FORGEJO_HOOK_PATH}/status`) {
      return json({
        enabled: FORGEJO_HOOK_SETTINGS.enabled,
        error: forgejoHookError,
        settings: FORGEJO_HOOK_SETTINGS,
        receiver: forgejoHook ? { ...forgejoHook.status(), last_error: undefined, last_to: undefined, last_event: undefined } : null,
        requester_index_size: forgejoHookRequesters.size,
      })
    }
    if (p === '/api/aci/status' || p.startsWith('/api/aci/')) return handleAciApi(url, p)
    const mc = p.match(/^\/api\/channels\/(.+)$/)
    if (mc) {
      const name = decodeURIComponent(mc[1])
      const limit = requestLimit(url)
      if (name === PORTAL_LANGCHAIN_CHANNEL) return json({ name, messages: await langchainChannelMessages(limit) })
      const c = channels.get(name)
      return json({ name, messages: c ? await viewMessages(c.msgs.slice(-limit)) : [], total: c?.msgs.length ?? 0, limit })
    }
    const mdm = p.match(/^\/api\/dm\/([a-z0-9-]+)$/)
    if (mdm) {
      const peer = decodeURIComponent(mdm[1])
      const limit = requestLimit(url)
      const msgs = dmMessages(peer)
      return json({ name: `@${peer}`, peer, self: PORTAL_AGENT_ID, messages: await viewMessages(msgs.slice(-limit)), total: msgs.length, limit })
    }
    if (p === '/api/events') {
      const filters = eventFiltersFromUrl(url)
      const afterSeq = portalReplayCursor(req.headers.get('last-event-id'), url.searchParams.get('after_seq'))
      let clientRef: EventSseClient | null = null
      let keepalive: ReturnType<typeof setInterval> | null = null
      const stream = new ReadableStream({
        start(controller) {
          clientRef = { controller, filters, dropped: 0 }
          controller.enqueue(enc.encode(serializePortalSseComment('connected')))
          if (!portalEventStore) {
            controller.enqueue(enc.encode(serializePortalSseEvent(portalResyncRequiredEvent(0, {
              reason: 'event_store_unavailable',
              event_store: portalEventStatus,
            }, { channels: filters.channels, recipients: filters.recipients }))))
          } else {
            if (filters.includeSnapshots !== false && afterSeq === 0) {
              controller.enqueue(enc.encode(serializePortalSseEvent(portalSnapshotEvent(scopedSnapshotPayload(filters), latestPortalEventSeq(), {
                channels: filters.channels,
                recipients: filters.recipients,
              }))))
            }
            const replay = portalEventStore.getAfter(afterSeq, filters)
            if (replay.compacted) {
              controller.enqueue(enc.encode(serializePortalSseEvent(portalResyncRequiredEvent(replay.lastSeq, {
                reason: 'cursor_compacted',
                after_seq: afterSeq,
                latest_seq: replay.lastSeq,
              }, { channels: filters.channels, recipients: filters.recipients }))))
            }
            for (const event of replay.events) controller.enqueue(enc.encode(serializePortalSseEvent(event)))
          }
          eventSse.add(clientRef)
          keepalive = setInterval(() => {
            try {
              controller.enqueue(enc.encode(serializePortalSseEvent(portalHeartbeatEvent(latestPortalEventSeq(), { clients: eventSse.size }))))
            } catch {}
          }, EVENTS_HEARTBEAT_MS)
        },
        cancel() {
          if (keepalive) clearInterval(keepalive)
          if (clientRef) eventSse.delete(clientRef)
        },
      })
      return new Response(stream, { headers: { 'content-type': 'text/event-stream', 'cache-control': 'no-cache, no-transform', 'x-accel-buffering': 'no', connection: 'keep-alive' } })
    }
    if (p === '/api/stream') {
      let clientRef: SseClient | null = null
      let keepalive: ReturnType<typeof setInterval> | null = null
      const stream = new ReadableStream({
        start(controller) {
          clientRef = { controller, dropped: 0 }
          sse.add(clientRef)
          controller.enqueue(enc.encode(`: connected\n\n`))
          keepalive = setInterval(() => {
            try {
              const dropped = clientRef?.dropped ?? 0
              if (clientRef) clientRef.dropped = 0
              controller.enqueue(enc.encode(dropped > 0 ? `data: ${JSON.stringify({ kind: 'resync', dropped })}\n\n` : `: keepalive\n\n`))
            } catch {}
          }, 25_000)
        },
        cancel() {
          if (keepalive) clearInterval(keepalive)
          if (clientRef) sse.delete(clientRef)
        },
      })
      return new Response(stream, { headers: { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' } })
    }
    return new Response('not found', { status: 404 })
  },
}

const HTML = `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover,interactive-widget=resizes-content">
<title>A2A Portal</title><style>
*{box-sizing:border-box;margin:0;padding:0}
:root{--bg:#0b0d12;--bg2:#12151c;--bg3:#1a1e27;--line:#222733;--tx:#d7dce5;--mut:#7b8494;--acc:#5b8cff;--ok:#36d399;--bad:#ff6b8a;--side-w:310px}
html,body{height:100%;-webkit-text-size-adjust:100%}body{font:14px/1.5 ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--tx);display:flex;height:100vh;overflow:hidden}
.side{width:var(--side-w);flex:0 0 var(--side-w);min-width:240px;max-width:min(520px,45vw);min-height:0;background:var(--bg2);display:flex;flex-direction:column;overflow:hidden}
.resizer{width:7px;flex:0 0 7px;background:var(--bg2);border-left:1px solid var(--line);border-right:1px solid var(--line);cursor:col-resize;touch-action:none}
.resizer:hover,.resizer.dragging{background:var(--bg3);border-left-color:var(--acc)}
.resizer:focus-visible{outline:2px solid var(--acc);outline-offset:-2px;background:var(--bg3)}
body.resizing{cursor:col-resize;user-select:none}
.scrim{display:none}
.brand{padding:6px 10px 6px 16px;font-weight:700;border-bottom:1px solid var(--line);display:flex;align-items:center;gap:8px}
.brand .dot{width:9px;height:9px;border-radius:50%;background:#36d399;box-shadow:0 0 8px #36d399}
.navlinks{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:4px;padding:8px;border-bottom:1px solid var(--line)}
.navlink{display:flex;align-items:center;flex-direction:column;justify-content:center;position:relative;min-width:0;gap:4px;border:0;border-radius:10px;padding:9px 2px;background:transparent;color:#a5b2c7;font:500 12px system-ui;cursor:pointer}
.navlink:hover{background:var(--bg3);color:#eef2f8}
.navlink.active{background:#1b2b48;color:#b4cfff}
.inboxcount{position:absolute;right:2px;top:1px;font-size:10px;height:17px;min-width:17px;padding:0 4px;border-radius:11px;background:#331722;color:#ff8aa3;display:inline-flex;align-items:center;justify-content:center;font-weight:700}
.ibactions button,.ibtoolbar button{border:1px solid var(--line);background:var(--bg);color:var(--tx);border-radius:7px;padding:6px 9px;font:12px ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif;cursor:pointer}
.ibactions button:hover,.ibtoolbar button:hover{border-color:var(--acc);color:#eef2f8}
.ibempty,.iberr{color:var(--mut);font-size:12px;padding:8px}.iberr{color:var(--bad)}
.sidebar-section{display:flex;flex-direction:column;min-height:0}.agent-browser{flex:1 1 auto;border-bottom:1px solid var(--line)}.channel-browser{flex:0 1 34%;min-height:96px}
.section-head{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:12px 12px 5px}
.sec{color:var(--mut);font-size:11px;text-transform:uppercase;letter-spacing:.08em}
.section-count{color:var(--mut);font-size:11px;font-variant-numeric:tabular-nums}
.agentsearch{display:block;padding:3px 10px 8px}.agentsearch input{width:100%;height:34px;border:1px solid var(--line);border-radius:7px;background:var(--bg);color:var(--tx);padding:7px 10px;font:13px ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif}.agentsearch input:focus{border-color:var(--acc);outline:1px solid var(--acc)}
.sr-only{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip:rect(0,0,0,0);white-space:nowrap;border:0}
.list,#presence{overflow:auto;min-height:0}
.list{flex:1 1 0}.agent-empty{color:var(--mut);font-size:12px;padding:16px 14px}
.ch{padding:7px 14px;cursor:pointer;display:flex;align-items:center;gap:7px;color:var(--tx);border-left:2px solid transparent}
.ch:hover{background:var(--bg3)}.ch.active{background:var(--bg3);border-left-color:var(--acc)}
.ch .h{color:var(--mut)}.ch .n{flex:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.ch .c{background:var(--bg);color:var(--mut);border-radius:9px;padding:0 7px;font-size:11px}
.pr{width:100%;padding:6px 14px;border:0;background:transparent;color:var(--tx);text-align:left;font:inherit;display:flex;align-items:center;gap:8px;font-size:13px;cursor:pointer}
  .pr:hover{background:var(--bg3)}.pr.active{background:var(--bg3)}.pr.self{cursor:default;color:var(--mut)}.pr.self:hover{background:transparent}
button.pr:focus-visible{outline:2px solid var(--acc);outline-offset:-2px;background:var(--bg3)}
.pr .d{width:8px;height:8px;border-radius:50%;background:var(--ok)}.pr .d.off{background:#555}
.pr .agent-name{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.pr .host{color:var(--mut);font-size:11px;margin-left:auto}
.hostgrp{padding-bottom:4px}
.hosthead{display:flex;align-items:center;gap:3px;padding:6px 10px 3px 4px;color:#a8b1c1;font-size:12px;font-weight:700;min-width:0}
.hosthead .hostname{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.hosttoggle,.buckettoggle{flex:0 0 auto;width:26px;height:22px;display:inline-flex;align-items:center;justify-content:center;padding:0;border:0;border-radius:6px;background:transparent;color:#8f9aab;cursor:pointer}
.hosttoggle:hover,.buckettoggle:hover{background:var(--bg3);color:#eef2f8}
.hosttoggle:focus-visible,.buckettoggle:focus-visible{outline:2px solid var(--acc);outline-offset:-2px;background:var(--bg3)}
.hosttoggle .chev,.buckettoggle .chev{display:inline-block;font-size:10px;line-height:1;transition:transform .12s ease}
.hostgrp.collapsed .hosttoggle .chev,.buckettoggle[aria-expanded="false"] .chev{transform:rotate(-90deg)}
.hostgrp.collapsed .hostrows{display:none}
.primary-placeholder{padding:5px 14px 3px 30px;color:var(--mut);font-size:12px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.pr.placeholder{cursor:default;color:var(--mut)}
.pr.placeholder:hover{background:transparent}
.pr.sub{padding-left:34px;font-size:12px}
.pr.sub .d{width:7px;height:7px}
.subrows .subrows{padding-inline-start:14px}
.pr.bucketed{padding-left:26px;font-size:12px}
.pr.bucketed .d{width:7px;height:7px}
.hosthead .hostcount,.buckethead .bucketcount{margin-left:auto;padding-left:8px;color:#7b8494;font-weight:400;font-variant-numeric:tabular-nums}
.primary-row{display:flex;align-items:center;gap:2px;min-width:0}
.primary-row>[role="listitem"]{flex:1 1 auto;min-width:0}
.subtoggle{flex:0 0 auto;display:inline-flex;align-items:center;gap:3px;height:22px;padding:0 8px 0 4px;border:0;border-radius:6px;background:transparent;color:#8f9aab;font:11px ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif;font-variant-numeric:tabular-nums;cursor:pointer}
.subtoggle:hover{background:var(--bg3);color:#eef2f8}
.subtoggle:focus-visible{outline:2px solid var(--acc);outline-offset:-2px;background:var(--bg3)}
.subtoggle .chev{display:inline-block;font-size:9px;line-height:1;transition:transform .12s ease}
.subtoggle[aria-expanded="false"] .chev{transform:rotate(-90deg)}
.subgrp.collapsed .subrows{display:none}
.buckethead{display:flex;align-items:center;gap:3px;padding:3px 10px 3px 4px;color:#8f9aab;font-size:11px;min-width:0}
.buckethead .bucketname{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;text-transform:uppercase;letter-spacing:.06em}
.bucket.collapsed .bucketrows{display:none}
.main{flex:1;display:flex;flex-direction:column;min-width:0;container-type:inline-size}
.top{padding:12px 18px;border-bottom:1px solid var(--line);background:var(--bg2);display:flex;align-items:center;gap:10px}
.navbtn{display:none}
.top h2{font-size:15px;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.top .meta{color:var(--mut);font-size:12px;white-space:nowrap}
.rt{border:1px solid #263244;background:#101720;color:#91ffce;border-radius:999px;padding:2px 8px;font-size:11px;line-height:1;white-space:nowrap}.rt.warn{color:#f6c453;border-color:#4a3a18;background:#18150d}.rt.bad{color:#ff8aa3;border-color:#4b2230;background:#1a1015}
.viewtoggle{margin-left:auto;display:flex;align-items:center;gap:6px;color:var(--mut);font-size:12px;white-space:nowrap;user-select:none}
.msgs{flex:1;overflow:auto;padding:14px 18px;overscroll-behavior:contain}
.m{display:flex;gap:10px;padding:7px 0;border-top:1px solid #161a22}
.av{width:34px;height:34px;border-radius:8px;flex:0 0 34px;display:flex;align-items:center;justify-content:center;font-weight:700;color:#0b0d12;font-size:13px}
.mb{flex:1;min-width:0}
.mh{display:flex;align-items:baseline;gap:8px}
.mh .who{font-weight:600}.mh .ts{color:var(--mut);font-size:11px}
.badge{font-size:10px;padding:1px 6px;border-radius:6px;text-transform:uppercase;letter-spacing:.04em}
.badge.request{background:#3a2f12;color:#f6c453}.badge.reply{background:#10301f;color:#48d597}.badge.msg{background:#1b2233;color:#7d9bff}
.arrow{color:var(--mut);font-size:11px}
.body{white-space:pre-wrap;word-break:break-word;margin-top:2px;color:#cdd3dd}
.body.code{background:var(--bg2);border:1px solid var(--line);border-radius:7px;padding:8px 10px;font:12px ui-monospace,Menlo,Consolas,monospace;color:#a8b6cc;overflow:auto}
	.body.rendered{font:13px/1.55 ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif;color:var(--tx);max-width:980px;white-space:normal;overflow-wrap:anywhere}
	.body.rendered p{margin:0 0 8px}.body.rendered p:last-child{margin-bottom:0}
	.body.rendered h1,.body.rendered h2,.body.rendered h3,.body.rendered h4{margin:10px 0 6px;line-height:1.25;color:#eef2f8}
	.body.rendered h1{font-size:19px}.body.rendered h2{font-size:17px}.body.rendered h3{font-size:15px}.body.rendered h4{font-size:14px}
	.body.rendered ul,.body.rendered ol{margin:4px 0 10px 22px;padding:0}.body.rendered li{margin:2px 0}
	.body.rendered blockquote{margin:6px 0 10px;padding:4px 0 4px 12px;border-left:3px solid var(--line);color:#aeb8c7}
	.body.rendered pre{margin:8px 0 10px;padding:10px 12px;border:1px solid var(--line);border-radius:7px;background:var(--bg2);overflow:auto;white-space:pre;color:#a8b6cc}
	.body.rendered code{font:12px ui-monospace,Menlo,Consolas,monospace;background:var(--bg2);border:1px solid var(--line);border-radius:4px;padding:1px 4px;color:#a8b6cc}.body.rendered pre code{background:transparent;border:0;padding:0}
	.body.rendered a{color:#8fb0ff;text-decoration:none}.body.rendered a:hover{text-decoration:underline}
.body.rendered table{border-collapse:collapse;margin:8px 0 10px;display:block;max-width:100%;overflow:auto}.body.rendered th,.body.rendered td{border:1px solid var(--line);padding:5px 8px;text-align:left}.body.rendered th{background:var(--bg2)}
.empty{color:var(--mut);text-align:center;margin-top:80px}
.dash{max-width:1280px;margin:0 auto;padding-bottom:28px}
.dash-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;margin:4px 0 16px}
.dash-title{font-size:20px;font-weight:800;color:#eef2f8;line-height:1.2}.dash-sub{color:var(--mut);font-size:12px;margin-top:4px}
.dash-grid{display:grid;grid-template-columns:repeat(9,minmax(88px,1fr));gap:8px;margin-bottom:16px}
.dash-card{min-width:0;background:var(--bg2);border:1px solid var(--line);border-radius:8px;padding:11px 12px}
.dash-card.warn{border-color:#5b2634;background:#171118}.dash-card .num{display:block;color:#eef2f8;font-size:22px;font-weight:800;line-height:1.05;font-variant-numeric:tabular-nums}.dash-card.warn .num{color:var(--bad)}
.dash-card .lab{display:block;margin-top:7px;color:var(--mut);font-size:10px;line-height:1;text-transform:uppercase;letter-spacing:.06em;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.dash-panels{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin-bottom:12px}
.panel{min-width:0;background:var(--bg2);border:1px solid var(--line);border-radius:8px;padding:13px}
.panel h3{font-size:13px;color:#eef2f8;margin-bottom:10px;line-height:1.2}
.chart{width:100%;height:150px;display:block}.chart text{fill:var(--mut);font:10px ui-sans-serif,system-ui}.chart .grid{stroke:#252b38;stroke-width:1}.chart .line{fill:none;stroke:var(--acc);stroke-width:3;stroke-linecap:round;stroke-linejoin:round}.chart .fill{fill:rgba(91,140,255,.12)}.chart .bar{fill:#48d597}.chart .offbar{fill:#ff6b8a}.chart .mutbar{fill:#5b8cff}
.rows{display:grid;gap:8px}.row{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:12px;align-items:center;padding:9px 0;border-top:1px solid #171b24}.row:first-child{border-top:0;padding-top:0}.row-main{min-width:0}.row-name{font-weight:700;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.row-meta{color:var(--mut);font-size:12px;margin-top:2px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.row-num{font-weight:800;color:#eef2f8;font-variant-numeric:tabular-nums}.mini{height:6px;border-radius:3px;background:var(--bg);overflow:hidden;margin-top:7px}.mini span{display:block;height:100%;background:var(--acc)}
.dash-empty{color:var(--mut);padding:18px 0;text-align:center}
.thr{color:var(--mut);font-size:11px}
.ibview{display:flex;flex-direction:column;gap:12px}.ibtoolbar{display:grid;grid-template-columns:150px 120px 120px 120px minmax(180px,1fr) 86px;gap:8px;position:sticky;top:0;background:var(--bg);padding:2px 0 10px;z-index:2}
.ibtoolbar select,.ibtoolbar input{background:var(--bg2);border:1px solid var(--line);color:var(--tx);border-radius:7px;padding:8px 9px;font:13px ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif;min-width:0}
.ibstat{color:var(--mut);font-size:12px}.iblist{display:flex;flex-direction:column;gap:8px}
.ibmsg{border:1px solid var(--line);border-left:3px solid transparent;border-radius:7px;background:var(--bg2);padding:10px 11px}.ibmsg.unread{border-left-color:var(--acc)}.ibmsg.anchor{border-left-color:var(--bad)}
.ibmsgtop{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.ibsender{font-weight:700}.ibpill{font-size:10px;border:1px solid var(--line);border-radius:5px;padding:1px 5px;color:var(--mut);text-transform:uppercase}.ibpill.unread{color:#9db7ff;border-color:#33466f}.ibpill.anchor{color:#ff8aa3;border-color:#553040}
.attnmeta{color:var(--mut);font-size:11px;display:flex;gap:8px;flex-wrap:wrap}
.ibbody{white-space:pre-wrap;overflow-wrap:anywhere;color:#cbd3df;margin-top:7px;max-height:220px;overflow:auto}.ibactions{display:flex;gap:7px;align-items:center;flex-wrap:wrap;margin-top:9px}.ibactions button:disabled{opacity:.45;cursor:not-allowed}.ibthread{color:#9db7ff;cursor:pointer}.ibthread:hover{text-decoration:underline}
.composer{--c-edge:color-mix(in srgb,var(--mut) 40%,var(--line));--c-hover:color-mix(in srgb,var(--tx) 9%,transparent);--c-press:color-mix(in srgb,var(--tx) 16%,transparent);position:relative;display:flex;flex-direction:column;flex:none;min-width:0;width:calc(100% - 32px);max-width:1040px;margin:8px auto 10px;color-scheme:dark}
:root[data-theme="light"] .composer{color-scheme:light}
.composer-pill{display:flex;align-items:flex-end;gap:4px;min-width:0;padding:5px;background:var(--bg2);border:1px solid var(--c-edge);border-radius:28px;box-shadow:0 6px 24px #0003}
.composer-pill:has(textarea:focus-visible){border-color:var(--acc);box-shadow:0 0 0 2px color-mix(in srgb,var(--acc) 18%,transparent)}
.composer button{display:inline-flex;align-items:center;justify-content:center;gap:6px;min-width:0;min-height:44px;border:0;background:transparent;color:var(--tx);font:600 13px system-ui;cursor:pointer}
.composer button:disabled,.composer [aria-disabled=true]{opacity:.55;cursor:not-allowed}
.composer textarea{flex:1 1 0;width:0;min-width:0;resize:none;height:44px;min-height:44px;max-height:26dvh;background:transparent;color:var(--tx);border:0;outline:0;padding:10px 8px;font:16px/24px system-ui;scroll-padding:8px}
.composer textarea::placeholder{color:var(--mut);opacity:1;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.composer .cplus{position:relative;flex:none;width:44px;height:44px;border-radius:50%;background:var(--c-hover)}
.composer .cplus:hover:enabled,.composer .cplus[aria-expanded=true]{background:var(--c-press)}
.composer .cplus svg{width:20px;height:20px;stroke-width:2}
.copts-flag{position:absolute;top:5px;right:5px;width:9px;height:9px;border-radius:50%;background:var(--acc);box-shadow:0 0 0 2px var(--bg2)}
.composer .cchip{flex:0 1 auto;max-width:min(300px,36cqw);height:44px;padding:0 8px 0 6px;border-radius:22px}
.composer .cchip:hover:enabled,.composer .cchip[aria-expanded=true]{background:var(--c-hover)}
.cchip-av{flex:none;display:inline-flex;align-items:center;justify-content:center;width:28px;height:28px;border-radius:50%;background:var(--bg3);color:var(--mut);font:700 14px system-ui}
.cchip-av[data-set="1"]{color:#0b0d12;font-size:10px}
.copts-target{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.composer .cchev{width:14px;height:14px;color:var(--mut)}
.composer .csend{flex:none;width:44px;height:44px;border-radius:50%;background:var(--acc);color:var(--on-acc,#08152d)}
.composer .csend:hover:enabled{background:color-mix(in srgb,var(--acc) 82%,var(--tx))}
.composer .csend svg{width:22px;height:22px;stroke-width:2.2}
.composer[data-empty="1"] .csend:enabled{opacity:.55}
.composer-pop{position:absolute;z-index:6;bottom:calc(100% + 8px);max-height:min(560px,var(--popover-h));overflow:auto;overscroll-behavior:contain;padding:6px;background:var(--bg2);border:1px solid var(--c-edge);border-radius:18px;box-shadow:0 12px 32px #0006}
.composer-menu{left:0;width:min(300px,100%)}
.composer-picker{right:0;width:min(360px,100%);display:flex;flex-direction:column}
.cm-head,.rcpt-head{padding:8px 10px 2px;color:var(--mut);font:600 11px/14px system-ui;letter-spacing:.06em;text-transform:uppercase}
.composer .cm-item{justify-content:flex-start;gap:10px;width:100%;min-height:36px;padding:0 10px;border-radius:10px;font:500 14px system-ui;text-align:left}
.composer .cm-item:hover:not([aria-disabled=true]),.composer .cm-item:focus-visible{background:var(--c-hover)}
.composer .cm-ic{visibility:hidden;color:var(--acc)}
.cm-item[aria-checked=true]{font-weight:700}
.cm-item[aria-checked=true] .cm-ic{visibility:visible}
.composer .cm-ic.on{visibility:visible;color:inherit}
.cm-sep{height:1px;margin:5px 8px;background:var(--line)}
.cm-hint{padding:6px 10px 4px;color:var(--mut);font-size:12px;line-height:16px}
.composer-picker input{flex:none;width:100%;height:44px;padding:0 12px;background:var(--bg);color:var(--tx);border:1px solid var(--line);border-radius:12px;font:16px system-ui}
.composer-picker input::placeholder{color:var(--mut);opacity:1}
.rcpt-list{margin-top:4px;overflow:auto;overscroll-behavior:contain;overflow-wrap:anywhere}
.rcpt-opt{display:flex;align-items:center;gap:9px;min-height:36px;padding:0 10px;border-radius:10px;color:var(--tx);font-size:14px;cursor:pointer}
.rcpt-opt:hover,.rcpt-opt.active{background:var(--c-hover)}
.rcpt-opt[aria-selected=true]{font-weight:700}
.rcpt-opt .d{flex:none;width:8px;height:8px;border-radius:50%;background:var(--ok)}
.rcpt-opt .d.off{background:var(--mut)}
.rcpt-opt .d.topic{width:auto;height:auto;background:transparent;color:var(--mut);font-weight:700}
.rcpt-name{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.rcpt-meta{max-width:45%;margin-left:auto;padding-left:8px;color:var(--mut);font-size:12px;font-weight:400;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.rcpt-opt:hover .rcpt-meta,.rcpt-opt.active .rcpt-meta{color:var(--tx)}
.rcpt-empty{padding:10px;color:var(--mut);font-size:13px}
.delivery{display:flex;align-items:center;justify-content:center;gap:2px 10px;flex-wrap:wrap;min-width:0;min-height:16px;margin-top:6px;padding:0 14px;color:var(--mut);font-size:12px;line-height:16px;overflow-wrap:anywhere}
.csummary{font-weight:500}
.sendstate{max-height:12dvh;overflow:auto}
.sendstate.ok{color:var(--ok)}.sendstate.err{color:var(--bad)}.sendstate.warn{color:var(--tx)}.sendstate.idle{color:var(--mut)}
.composer .sendstate:empty{display:none}
.composer [hidden]{display:none}
@container (max-width:520px){
.composer .cchip{flex:none;width:44px;max-width:none;padding:0}
.composer .cchip .copts-target,.composer .cchip .cchev{display:none}
.cchip-av{width:32px;height:32px}
.cchip-av[data-set="1"]{font-size:11px}
.composer-pop{max-height:var(--popover-h)}
.composer-menu,.composer-picker{left:0;right:0;width:auto}
.composer .cm-item,.rcpt-opt{min-height:44px}
.csummary,.sendstate.idle{display:none}
.delivery{min-height:0;margin-top:4px}
.delivery:not(:has(.sendstate:not(:empty):not(.idle))){display:none}
}
.side-action{display:inline-flex;align-items:center;justify-content:center;gap:7px;min-height:44px;min-width:0;border:0;border-radius:14px;background:transparent;color:#c4cede;font:600 13px system-ui;cursor:pointer}
.side-action:hover{background:#253146;color:#e2ebff}
.composer :focus-visible:not(textarea),.side-action:focus-visible,.navlink:focus-visible{outline:2px solid var(--acc);outline-offset:-2px}
.agentsearch{position:relative}
.agentsearch kbd{position:absolute;right:18px;top:10px;color:#9da9ba;border:1px solid #30394a;border-radius:5px;padding:0 5px;font:11px/18px system-ui;pointer-events:none}
.agentsearch:focus-within kbd,.agentsearch input:not(:placeholder-shown)+kbd{display:none}
.composer svg,.side svg,.navbtn svg{width:19px;height:19px;flex:none;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.side-action{width:44px;flex:none}
#railToggle{margin-left:auto}
#railSearch{display:none}
@media(min-width:761px){
body.nav-rail .side{min-width:60px;width:60px;flex:0 0 60px}
body.nav-rail :is(.sidebar-section,.resizer,.brand span,.navlink .nav-label){display:none}
body.nav-rail .brand{padding:6px 8px}
body.nav-rail .navlinks{grid-template-columns:1fr}
body.nav-rail .navlink{min-height:44px}
body.nav-rail #railSearch{display:flex;align-self:center}
}
@media(prefers-reduced-motion:reduce){body .side,body .scrim{transition:none}}
.viewtoggle{cursor:pointer;position:relative;min-width:44px;justify-content:center}
.viewtoggle input{position:absolute;inset:0;width:100%;height:100%;opacity:0;cursor:pointer}
.viewtoggle svg{width:20px;height:20px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.viewtoggle:has(:checked){color:#98baff}
.viewtoggle:focus-within{outline:2px solid var(--acc);border-radius:6px}
@container (max-width:980px){.dash-grid{grid-template-columns:repeat(3,minmax(0,1fr))}.dash-panels{grid-template-columns:1fr}}
@media(max-width:760px){
html,body{height:100dvh}body{font-size:15px;height:100dvh}
.side{position:fixed;inset:0 auto 0 0;width:min(86vw,320px);min-width:0;max-width:320px;z-index:20;transform:translateX(-100%);transition:transform .18s ease;box-shadow:18px 0 34px rgba(0,0,0,.3)}
.resizer{display:none}
body.nav-open .side{transform:translateX(0)}
.scrim{display:block;position:fixed;inset:0;background:rgba(0,0,0,.48);opacity:0;pointer-events:none;transition:opacity .18s ease;z-index:15}
body.nav-open .scrim{opacity:1;pointer-events:auto}
.section-head{padding:13px 16px 5px}.agentsearch{padding:4px 12px 8px}.agentsearch input{height:44px;font-size:16px}.agentsearch kbd{display:none}
.agent-browser{flex:1 1 auto}.channel-browser{flex:0 1 30dvh;min-height:88px;max-height:30dvh}
.ibtoolbar{grid-template-columns:minmax(0,1fr) minmax(0,1fr);position:static}.ibtoolbar input,.ibtoolbar button{grid-column:1/-1}
.ch,.pr{min-height:44px;padding:10px 16px;font-size:16px}
.pr .host,.pr.sub,.pr.bucketed,.ch .c,.hosthead,.buckethead,.section-count,.sec{font-size:14px}
.ch .c{padding:1px 8px}
.hosthead{padding:2px 8px 2px 4px}.hosttoggle,.buckettoggle{width:44px;height:44px}.hosttoggle .chev,.subtoggle .chev{font-size:12px}
.buckethead{padding:2px 8px 2px 4px}.subtoggle{min-width:44px;height:44px;padding:0 8px;font-size:12px}
.main{width:100%;flex:1 1 auto}
.top{min-height:54px;padding:10px 12px;gap:8px;flex-wrap:wrap;align-content:center}
.navbtn{display:flex;align-items:center;justify-content:center;width:44px;height:44px;flex:0 0 44px;padding:0;border:1px solid var(--line);border-radius:7px;background:var(--bg);color:var(--tx);font:20px/1 ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif;cursor:pointer}
.top h2{font-size:18px;flex:1 1 0;max-width:100%}.rt{order:2;font-size:14px}
.msgs{padding:8px 12px 12px}.m{gap:8px;padding:10px 0}
.av{width:30px;height:30px;flex-basis:30px;border-radius:7px;font-size:14px}
.mh{gap:6px;line-height:1.35;flex-wrap:wrap}
.mh .who,.ibsender{font-size:16px}
.mh>*,.ibmsgtop>*,.attnmeta>*{max-width:100%;overflow-wrap:anywhere}
.mh .ts,.arrow,.thr,.badge,.ibpill,.attnmeta,.ibstat,.ibactions button{font-size:14px}
.ibtoolbar :is(input,select,button){font-size:16px;min-height:44px}
.ibactions button{min-height:44px}
.body,.body.rendered,.ibbody{font-size:18px;line-height:1.5;overflow-wrap:anywhere}
.body,.body.rendered{margin-top:6px;max-width:none}
.body.rendered h1{font-size:24px}.body.rendered h2{font-size:22px}
.body.rendered h3{font-size:20px}.body.rendered h4{font-size:18px}
.msgs .body.code,.body.rendered code{font-size:16px;line-height:1.5;color:var(--tx)}
.body.code{max-height:45dvh}
.body.rendered pre{white-space:pre-wrap;overflow-wrap:anywhere}
.body.rendered pre code{white-space:inherit}
.msgs .ibbody{color:var(--tx)}
body:not(.nav-open) .side{box-shadow:none}
.dash{padding-bottom:18px}.dash-head{align-items:flex-start;flex-direction:column;margin-top:2px}.dash-grid{grid-template-columns:repeat(3,minmax(0,1fr));gap:7px}.dash-card{padding:10px 9px}.dash-card .num{font-size:20px}.dash-card .lab{font-size:9px}.panel{padding:12px}.chart{height:132px}.row{gap:8px}
.brand{padding:calc(6px + env(safe-area-inset-top)) 10px 6px max(16px,env(safe-area-inset-left))}
.navlinks{padding:4px 8px}
.navlink{min-height:48px;padding:4px;font-size:14px}
.top{padding:calc(6px + env(safe-area-inset-top)) max(10px,env(safe-area-inset-right)) 6px max(10px,env(safe-area-inset-left))}
.top .viewtoggle{order:1;width:auto;margin-left:auto;min-height:44px}
.top .meta{display:none}
.side{padding-bottom:env(safe-area-inset-bottom)}
.composer{margin:6px auto calc(6px + env(safe-area-inset-bottom));width:calc(100% - 16px - env(safe-area-inset-left) - env(safe-area-inset-right))}
.composer textarea{font-size:18px;line-height:26px;padding:9px 4px;overflow-wrap:anywhere}
.composer .cm-item,.rcpt-opt{font-size:16px}.composer .cchip{font-size:14px}.cm-hint,.rcpt-empty,.delivery{font-size:14px;line-height:18px}
.top .appearance button,.top .launch-tool,.launch-dialog .launch-tool{font-size:14px}
.launch-dialog #childLaunchTask{font-size:18px}
:root[data-theme="light"] :is(.viewtoggle,.navlink,.side-action){color:var(--tx)}
:root[data-theme="light"] .viewtoggle:has(:checked){color:var(--acc)}
:root[data-theme="light"] .navlink.active{background:var(--bg3)}
@media(max-height:500px){.side{overflow-y:auto}.agent-browser{min-height:175px}.channel-browser{flex:none}}
}
@media(max-width:420px){.rt{padding:2px 6px}.msgs{padding-left:10px;padding-right:10px}.top .viewtoggle span{display:none}}
/* ── oneshot queue view (read-only) ── */
.qwrap{max-width:1200px;margin:0 auto;padding:16px 20px 40px}
.qstrip{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:14px}
.qchip{border:1px solid var(--line);background:var(--bg2);border-radius:999px;padding:3px 10px;font-size:12px;color:var(--tx)}
.qchip .n{font-weight:600;margin-left:4px}
.qchip.warn{color:#f6c453;border-color:#4a3a18;background:#18150d}
.qchip.ok{color:#48d597;border-color:#143226;background:#0f1a15}
.qboxes{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px;margin-bottom:6px}
.qbox{border:1px solid var(--line);background:var(--bg2);border-radius:10px;padding:10px 12px}
.qbox .bh{display:flex;align-items:baseline;gap:8px}
.qbox .bh .bn{font-weight:600;font-size:13px}
.qbox .bh .bc{margin-left:auto;font-size:12px;color:var(--mut);font-variant-numeric:tabular-nums}
.qbox .bc.hot{color:#f6c453}
.qbox .holders{font:11px ui-monospace,Menlo,Consolas,monospace;color:var(--mut);margin-top:6px;word-break:break-all}
.qsec{margin:18px 0 6px;display:flex;align-items:baseline;gap:10px}
.qsec h3{font-size:13px;text-transform:uppercase;letter-spacing:.08em;color:var(--tx);margin:0}
.qsec .cnt{color:var(--mut);font-size:12px;font-variant-numeric:tabular-nums}
.qtbl{width:100%;border-collapse:collapse;font-size:13px}
.qtbl th{color:var(--mut);font-weight:500;text-align:left;font-size:11px;text-transform:uppercase;letter-spacing:.06em;padding:6px 8px;border-bottom:1px solid var(--line)}
.qtbl td{padding:7px 8px;border-bottom:1px solid #161a22;vertical-align:top}
.qtbl .mono{font:12px ui-monospace,Menlo,Consolas,monospace}
.qtbl tr.qgrp td{padding-top:12px}
.qboxname{font-weight:600;font-size:12px;color:var(--tx);text-transform:uppercase;letter-spacing:.06em}
.qstate{display:inline-block;font-size:10px;padding:1px 7px;border-radius:6px;text-transform:uppercase;letter-spacing:.05em;vertical-align:middle}
.qstate.running{background:#1b2233;color:#7d9bff}
.qstate.queued{background:#3a2f12;color:#f6c453}
.qstate.done{background:#10301f;color:#48d597}
.qstate.failed{background:#3a1218;color:#ff8aa3}
.qstate.cancelled{background:#263244;color:#91ffce}
.qtrunc{color:var(--mut);font-size:12px;margin:4px 2px}
.qerr{max-width:640px;margin:70px auto;text-align:center;border:1px solid #4b2230;background:#1a1015;color:#ff8aa3;border-radius:10px;padding:20px 24px;font-size:13px}
.qerr .qe-title{font-weight:600;margin-bottom:8px}
.qerr .qe-sub{color:var(--mut);margin-top:10px;font-size:12px}
a.qpr{color:#8fb0ff;text-decoration:none}
a.qpr:hover{text-decoration:underline}
:root{color-scheme:dark;--strong:#eef2f8;--on-acc:#08152d}
:root[data-theme="light"]{color-scheme:light;--bg:#f5f7fb;--bg2:#fff;--bg3:#eaf1f9;--line:#d6dfed;--tx:#18263a;--strong:#102037;--mut:#51637b;--acc:#244fd1;--on-acc:#fff;--ok:#14654d;--bad:#9f2542}
.appearance{position:relative;flex:none;margin-left:auto;order:1}
.appearance button{border:1px solid var(--line);background:var(--bg2);color:var(--tx);min-height:44px;padding:0 10px;font:inherit;border-radius:8px;cursor:pointer}
.appearance button:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
.appearance-menu{position:absolute;z-index:10;right:0;top:calc(100% + 6px);display:grid;min-width:136px;padding:4px;gap:2px;background:var(--bg2);border:1px solid var(--line);border-radius:10px;box-shadow:0 12px 28px rgba(0,0,0,.18)}
.appearance-menu[hidden]{display:none}.appearance-menu button{border-color:transparent;text-align:left}.appearance-menu button[aria-pressed="true"]{background:var(--bg3);font-weight:700}
.top{padding-block-start:calc(8px + env(safe-area-inset-top));padding-block-end:8px}
.top h2,.dash-title,.dash-card .num,.panel h3,.body.rendered h1,.body.rendered h2,.body.rendered h3,.body.rendered h4{color:var(--strong)}
.navlink:hover,.navlink.active,.hosttoggle:hover,.buckettoggle:hover,.subtoggle:hover,.ibactions button:hover,.ibtoolbar button:hover{color:var(--strong)}
.m,.row,.qtbl td{border-top-color:var(--line)}.hosthead,.hosttoggle,.buckettoggle,.subtoggle,.buckethead,.hosthead .hostcount,.buckethead .bucketcount{color:var(--mut)}
.body{color:var(--tx)}.body.code,.body.rendered pre,.body.rendered blockquote,.ibbody{color:var(--mut)}
:root[data-theme="light"] .mh .who,:root[data-theme="light"] .ibsender{color:var(--strong)!important}
:root[data-theme="light"] .body.rendered a,:root[data-theme="light"] a.qpr{color:var(--acc)}
:root[data-theme="light"] .rt,:root[data-theme="light"] .qchip.ok,:root[data-theme="light"] .badge.reply,:root[data-theme="light"] .qstate.done{color:#145840;background:#e2f4eb;border-color:#b8decf}
:root[data-theme="light"] .rt.warn,:root[data-theme="light"] .qchip.warn,:root[data-theme="light"] .badge.request,:root[data-theme="light"] .qstate.queued{color:#704e0e;background:#fff1d6;border-color:#e9d3a8}
:root[data-theme="light"] .rt.bad,:root[data-theme="light"] .qerr,:root[data-theme="light"] .inboxcount,:root[data-theme="light"] .qstate.failed{color:#8e2441;background:#fae5eb;border-color:#ecc4cf}
:root[data-theme="light"] .badge.msg,:root[data-theme="light"] .qstate.running,:root[data-theme="light"] .qstate.cancelled{color:#275081;background:#e4edfb}
@media(max-width:760px){.top{gap:6px}.appearance button{font-size:12px}.appearance #themeButton{padding:0 8px}.top .viewtoggle{width:auto;margin-left:0;order:3}.top h2{flex:1 1 90px}.rt{margin-right:auto}}
.launch-tool{min-height:44px;background:var(--bg3);border:1px solid var(--line);border-radius:8px;color:var(--tx);padding:4px 10px;cursor:pointer}
.launch-tool[hidden]{display:none}
.launch-dialog{margin:auto;width:min(440px,calc(100% - 24px));max-height:calc(100% - 24px);padding:17px;border:1px solid var(--line);border-radius:14px;color:var(--tx);background:var(--bg2)}
.launch-dialog::backdrop{background:#0008}.launch-dialog h2{font-size:19px;margin-bottom:4px}.launch-parent,.launch-state{color:var(--mut);margin:4px 0}
.launch-dialog form{display:grid;gap:8px;margin-top:12px}.launch-dialog input,.launch-dialog textarea{width:100%;min-height:44px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--tx);padding:8px;font:16px ui-sans-serif,system-ui,sans-serif}
.launch-dialog .actions{display:flex;gap:8px;justify-content:flex-end;flex-wrap:wrap}.launch-dialog .primary{background:var(--acc);color:#08152d;font-weight:700}.launch-dialog button:disabled{opacity:.65}
@media(max-width:760px){.top .launch-tool{order:2}.launch-dialog{margin:auto auto max(6px,env(safe-area-inset-bottom));width:min(100%,500px)}}
</style></head><body>
<div class="side">
  <div class="brand"><span class="dot"></span><span>A2A Portal</span>
    <button class="side-action" id="railToggle" type="button" aria-label="Collapse sidebar" title="Collapse sidebar"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="3" y="4" width="18" height="16" rx="3"/><path d="M9 4v16"/></svg></button>
  </div>
  <nav class="navlinks" aria-label="Portal views">
    <button class="navlink active" id="homeBtn" type="button" aria-label="Fleet" title="Fleet" aria-current="page"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z"/></svg><span class="nav-label">Fleet</span></button>
    <button class="navlink" id="openInboxBtn" type="button" aria-label="Inbox" title="Inbox"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M2 13 6 4h12l4 9v7H2zM2 13h6l2 3h4l2-3h6"/></svg><span class="nav-label">Inbox</span><span class="inboxcount" id="inboxOpenCount">0</span></button>
    <button class="navlink" id="openQueueBtn" type="button" aria-label="Queue" title="Queue"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M8 5h13M8 12h13M8 19h13M3 5h.5M3 12h.5M3 19h.5"/></svg><span class="nav-label">Queue</span></button>
  </nav>
  <button class="side-action" id="railSearch" type="button" aria-label="Find agent" title="Find agent (Ctrl or ⌘ + K)"><svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="10" cy="10" r="7"/><path d="m15 15 6 6"/></svg></button>
  <div class="sidebar-section agent-browser">
    <div class="section-head"><div class="sec">Agents</div><span class="section-count" id="agentCount"></span></div>
    <label class="agentsearch"><span class="sr-only">Find agent</span><input id="agentSearch" type="search" autocomplete="off" spellcheck="false" placeholder="Find agent" aria-label="Find agent" aria-keyshortcuts="Control+k Meta+k" title="Find agent (Ctrl or ⌘ + K)"><kbd aria-hidden="true" id="findShortcut">Ctrl K</kbd></label>
    <div id="presence" role="list" aria-label="Agents"></div>
  </div>
  <div class="sidebar-section channel-browser"><div class="section-head"><div class="sec">Channels</div></div><div class="list" id="channels"></div></div>
</div>
<div class="resizer" id="sideResizer" role="separator" aria-label="Resize sidebar" aria-orientation="vertical" aria-valuemin="240" aria-valuemax="520" aria-valuenow="310" tabindex="0"></div>
<div class="scrim" id="scrim"></div>
<div class="main">
  <div class="top">
    <button class="navbtn" id="navBtn" type="button" aria-label="Open navigation" aria-expanded="false"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 6h18M3 12h14M3 18h18"/></svg></button>
    <h2 id="title">Fleet Dashboard</h2>
    <button id="openChildLaunch" class="launch-tool" type="button" hidden>Launch sub-agent</button>
    <label class="viewtoggle" title="Render formatted output"><input id="renderOutput" type="checkbox" aria-label="Render output"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="m7 7-5 5 5 5m10-10 5 5-5 5M14 4l-4 16"/></svg><span>Render output</span></label>
    <span class="rt warn" id="rtStatus">connecting</span><span class="meta" id="meta"></span>
    <div class="appearance"><button id="themeButton" type="button" aria-label="Appearance (System)" aria-expanded="false" aria-controls="themeMenu">Appearance</button><div id="themeMenu" class="appearance-menu" role="group" aria-label="Appearance" hidden><button type="button" data-theme-choice="light" aria-pressed="false">Light</button><button type="button" data-theme-choice="dark" aria-pressed="false">Dark</button><button type="button" data-theme-choice="system" aria-pressed="true">System</button></div></div>
  </div>
  <div class="msgs" id="msgs"><div class="empty">Loading fleet dashboard</div></div>
  <div class="composer" role="group" aria-label="Compose message" data-empty="1">
    <div class="composer-pill">
      <button id="composerOpts" class="cplus" type="button" aria-haspopup="menu" aria-expanded="false" aria-controls="composerMenu" aria-label="Message settings" title="Message settings">
        <svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 5v14M5 12h14"/></svg>
        <span class="copts-flag" id="coptsFlag" aria-hidden="true" hidden></span>
      </button>
      <textarea id="sendBody" rows="1" spellcheck="true" aria-label="Message body" placeholder="Message"></textarea>
      <button id="recipientChip" class="cchip" type="button" aria-haspopup="dialog" aria-expanded="false" aria-controls="recipientPicker" aria-label="Recipient none" title="Recipient">
        <span class="cchip-av" id="coptsAvatar" aria-hidden="true">@</span>
        <span class="copts-target" id="coptsTarget">Recipient</span>
        <svg class="cchev" viewBox="0 0 24 24" aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg>
      </button>
      <button id="sendBtn" class="csend" type="button" aria-label="Send message" title="Send message (Ctrl or ⌘ + Enter)"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 20V4m-7 7 7-7 7 7"/></svg></button>
    </div>
    <div class="composer-pop composer-menu" id="composeSettings" hidden>
      <div id="composerMenu" role="menu" aria-label="Message settings" aria-describedby="deliveryHint">
        <div role="group" aria-labelledby="cmHeadType">
          <div class="cm-head" id="cmHeadType">Type</div>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="true" tabindex="-1" data-setting="sendType" data-value="request"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Request</button>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="false" tabindex="-1" data-setting="sendType" data-value="msg"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Message</button>
        </div>
        <div class="cm-sep" role="separator"></div>
        <div role="group" aria-labelledby="cmHeadMode">
          <div class="cm-head" id="cmHeadMode">Mode</div>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="true" tabindex="-1" data-setting="sendMode" data-value="chat"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Auto</button>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="false" tabindex="-1" data-setting="sendMode" data-value="session"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Session</button>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="false" tabindex="-1" data-setting="sendMode" data-value="job"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Job</button>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="false" tabindex="-1" data-setting="sendMode" data-value="one-off"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>One-off</button>
        </div>
        <div class="cm-sep" role="separator"></div>
        <div role="group" aria-labelledby="cmHeadEncryption">
          <div class="cm-head" id="cmHeadEncryption">Encryption</div>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="true" tabindex="-1" data-setting="sendEncryption" data-value="off"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Off</button>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="false" tabindex="-1" data-setting="sendEncryption" data-value="opportunistic"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>If available</button>
          <button class="cm-item" type="button" role="menuitemradio" aria-checked="false" tabindex="-1" data-setting="sendEncryption" data-value="required"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Required</button>
        </div>
        <div class="cm-sep" role="separator"></div>
        <button class="cm-item" id="enterSendItem" type="button" role="menuitemcheckbox" aria-checked="false" tabindex="-1"><svg class="cm-ic" viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>Enter to send</button>
        <button class="cm-item" id="resetContextBtn" type="button" role="menuitem" tabindex="-1" title="Start a fresh chat context for this agent"><svg class="cm-ic on" viewBox="0 0 24 24" aria-hidden="true"><path d="M3 4v6h6M3 10a9 9 0 1 1 2 8"/></svg>Reset chat</button>
      </div>
      <p class="cm-hint" id="deliveryHint"></p>
    </div>
    <div class="composer-pop composer-picker" id="recipientPicker" role="dialog" aria-label="Choose recipient" tabindex="-1" hidden>
      <input type="text" id="recipientSearch" role="combobox" aria-expanded="true" aria-controls="recipientList" aria-autocomplete="list" aria-activedescendant="" aria-label="Find recipient" autocomplete="off" spellcheck="false" autocapitalize="none" placeholder="@agent or #topic">
      <div class="rcpt-list" id="recipientList" role="listbox" aria-label="Recipients"></div>
    </div>
    <div class="composer-model" hidden>
      <input type="text" id="sendTo" aria-label="Recipient">
      <select id="sendType" aria-label="Message type"><option value="request">Request</option><option value="msg">Message</option></select>
      <select id="sendMode" aria-label="Conversation mode"><option value="chat">Auto</option><option value="session">Session</option><option value="job">Job</option><option value="one-off">One-off</option></select>
      <select id="sendEncryption" aria-label="Direct encryption"><option value="off">Off</option><option value="opportunistic">If available</option><option value="required">Required</option></select>
      <input type="checkbox" id="enterSend">
    </div>
    <div class="delivery"><span id="deliverySummary" class="csummary"></span><span id="sendState" class="sendstate" role="status"></span></div>
  </div>
</div>
<dialog id="childLaunchDialog" class="launch-dialog" aria-labelledby="childLaunchTitle">
  <h2 id="childLaunchTitle">Launch sub-agent</h2><p id="childLaunchParent" class="launch-parent"></p>
  <form id="childLaunchForm">
    <label for="childLaunchTask">First task</label><textarea id="childLaunchTask" rows="4" maxlength="4096" required></textarea>
    <label for="childLaunchName">Thread title · Optional</label><input id="childLaunchName" maxlength="60">
    <p id="childLaunchStatus" class="launch-state" role="status" aria-live="polite"></p>
    <div class="actions"><button id="closeChildLaunch" class="launch-tool" type="button">Close</button><button id="submitChildLaunch" class="launch-tool primary" type="submit">Launch sub-agent</button></div>
  </form>
</dialog>
  <script>
  const $=s=>document.querySelector(s)
  const LANGCHAIN_CHANNEL='${PORTAL_LANGCHAIN_CHANNEL}'
  const HOME='__fleet_dashboard__'
  let active=HOME, chans=[], presenceList=[], fleetStats=null, fleetData=null, sendReady=false, portalAgent='', currentMsgs=[]
  let currentMsgIds=new Set(), pendingActiveMsgs=[], flushActiveTimer=0, channelRefreshTimer=0, sidebarFrame=0
  let inboxAgent=localStorage.getItem('a2a.portal.inboxAgent')||'agent-1', inboxAgents=['agent-1'], inboxOpen=[], inboxCounts=null, inboxMessages=[], inboxFilters={unread:'all',archived:'open',attention:'all',q:'',thread:''}, inboxBackoffUntil=0, inboxAuthorized=false
  let openAttentionIds=new Set()
  let langchainReady=false, langchainError='', langchainModel=''
  let renderOutput=localStorage.getItem('a2a.portal.renderOutput')==='1'
  let sendType=localStorage.getItem('a2a.portal.sendType')||'request'
  let sendMode=localStorage.getItem('a2a.portal.sendMode')||'chat'
  let sendEncryption=localStorage.getItem('a2a.portal.sendEncryption')||'off'
  let chatContexts=loadChatContexts()
  let portalEventSeq=Number(localStorage.getItem('a2a.portal.eventSeq')||'0')||0
  let portalStream=null,portalRecoveryTimer=0,portalRestartQueued=false,portalActivityAt=0
  let portalViewRead=0,portalViewGeneration=0,inboxRead=0,currentMsgsView=''
  let sendStatuses=new Map()
  let sendStatusAck=false, recipientRows=[], recipientActive=-1
const CHANNEL_VIEW_LIMIT=250
const MAX_DOM_MESSAGES=300
const colors=['#5b8cff','#f6c453','#48d597','#ff6b8a','#b48cff','#3fd0d4','#ffa657','#9ece6a']
const color=s=>{let h=0;for(const c of s)h=(h*31+c.charCodeAt(0))>>>0;return colors[h%colors.length]}
const initials=s=>s.replace('@','').split('-').map(x=>x[0]).join('').slice(0,3).toUpperCase()
const ago=t=>{if(!t)return '';const d=(Date.now()-t)/1000;if(d<60)return Math.floor(d)+'s';if(d<3600)return Math.floor(d/60)+'m';return Math.floor(d/3600)+'h'}
const epochMs=v=>{if(v==null)return 0;const n=Number(v);if(Number.isFinite(n))return n<1e12?n*1000:n;const d=Date.parse(v);return Number.isFinite(d)?d:0}
function inboxUrl(path,params={}){const u=new URL('/api/portal-inbox/'+path.replace(/^[/]+/,'') ,location.origin);u.searchParams.set('agent',inboxAgent);for(const [k,v] of Object.entries(params)){if(v!==undefined&&v!==null&&v!=='')u.searchParams.set(k,v)}return u.pathname+u.search}
async function inboxJson(path,params={}){if(Date.now()<inboxBackoffUntil)throw new Error('inbox upstream backoff');const r=await fetch(inboxUrl(path,params));let j={};try{j=await r.json()}catch{};if(!r.ok||j.ok===false){if(r.status===401)inboxAuthorized=false;if(r.status>=500||j.error==='inbox_upstream_unavailable')inboxBackoffUntil=Date.now()+60000;throw new Error(j.error||('inbox '+r.status))}inboxBackoffUntil=0;return j}
async function inboxPost(path,body={}){if(Date.now()<inboxBackoffUntil)throw new Error('inbox upstream backoff');const r=await fetch(inboxUrl(path),{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});let j={};try{j=await r.json()}catch{};if(!r.ok||j.ok===false){if(r.status===401)inboxAuthorized=false;if(r.status>=500||j.error==='inbox_upstream_unavailable')inboxBackoffUntil=Date.now()+60000;throw new Error(j.error||('inbox '+r.status))}inboxBackoffUntil=0;return j}
async function loadInboxSession(){try{const r=await(await fetch('/api/portal-inbox/session')).json();inboxAuthorized=!!r.authorized}catch{inboxAuthorized=false}}
async function ensureInboxLogin(){if(inboxAuthorized)return true;const token=window.prompt('Enter the portal inbox access token');if(!token)return false;try{const response=await fetch('/api/portal-inbox/login',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({token})});const result=await response.json();if(!response.ok||!result.ok)throw new Error(result.error||'inbox login failed');inboxAuthorized=true;await loadInboxConfig();return true}catch(e){window.alert(e.message||String(e));return false}}
async function loadInboxConfig(){try{const r=await inboxJson('config');inboxAgents=(r.inbox?.agents&&r.inbox.agents.length?r.inbox.agents:inboxAgents);if(!inboxAgents.includes(inboxAgent))inboxAgent=r.inbox?.agent||inboxAgents[0]||inboxAgent}catch{}}
async function loadAttentionPanel(refreshMessages=true){if(!inboxAuthorized){$('#inboxOpenCount').textContent='lock';return}try{const [open,counts]=await Promise.all([inboxJson('attention/open'),inboxJson('counts')]);inboxOpen=open.attention||[];inboxCounts=counts.counts||null;openAttentionIds=new Set(inboxOpen.map(a=>a.id));$('#inboxOpenCount').textContent=String(inboxOpen.length);if(refreshMessages&&active==='inbox')await loadInboxMessages(true)}catch{$('#inboxOpenCount').textContent='!'}}
function setupInboxClicks(){const btn=$('#openInboxBtn');if(btn)btn.onclick=()=>openInbox();const msgs=$('#msgs');if(msgs)msgs.addEventListener('click',async e=>{const t=e.target&&e.target.closest?e.target.closest('[data-ib-action]'):null;if(!t)return;const act=t.dataset.ibAction, id=t.dataset.env, key=t.dataset.key, thread=t.dataset.thread;try{if(act==='read')await inboxPost('message/'+encodeURIComponent(id)+'/read');else if(act==='archive')await inboxPost('message/'+encodeURIComponent(id)+'/archive');else if(act==='ack')await inboxPost('attention/'+encodeURIComponent(key)+'/ack');else if(act==='resolve')await inboxPost('attention/'+encodeURIComponent(key)+'/resolve');else if(act==='thread'){openInbox({thread});return}await loadAttentionPanel();await loadInboxMessages(false)}catch(err){const s=$('#ibStatus');if(s)s.textContent=err.message||String(err)}})}
async function openInbox(overrides={}){const view=enterPortalView('inbox');closeNavOnMobile();stopQueueAuto();renderSidebar();inboxFilters={...inboxFilters,...overrides};$('#title').textContent='Inbox '+inboxAgent;setRecipientForActive('inbox',[]);updateComposerState();if(!await ensureInboxLogin()){if(view===portalViewGeneration)$('#msgs').innerHTML='<div class="iberr">Inbox access is required.</div>';return}if(view===portalViewGeneration)await Promise.all([loadAttentionPanel(false),loadInboxMessages(true)])}
async function loadInboxMessages(draw=true,preserve=false){
  const read=++inboxRead,view=portalViewGeneration,agent=inboxAgent;
  const params={limit:'100'};if(inboxFilters.unread==='unread')params.unread='1';if(inboxFilters.archived==='open')params.archived='0';if(inboxFilters.archived==='archived')params.archived='1';if(inboxFilters.attention==='1')params.attention='1';if(inboxFilters.q)params.q=inboxFilters.q;if(inboxFilters.thread)params.thread=inboxFilters.thread;
  const current=()=>read===inboxRead&&view===portalViewGeneration&&agent===inboxAgent&&active==='inbox';
  try{const r=await inboxJson('messages',params);if(!current())return;inboxMessages=r.messages||[];if(draw)renderInboxView()}
  catch(e){if(!current()||preserve)return;inboxMessages=[];if(draw)$('#msgs').innerHTML='<div class="iberr">'+esc(e.message||e)+'</div>'}
}
function inboxBody(m){let b=m.body||'';try{return JSON.stringify(JSON.parse(b),null,2)}catch{return b}}
function renderInboxView(){const el=$('#msgs');$('#meta').textContent=(inboxCounts?inboxCounts.total+' total · '+inboxCounts.unread+' unread · ':'')+inboxMessages.length+' shown';const opts=(v,labels)=>labels.map(([k,l])=>'<option value="'+k+'"'+(v===k?' selected':'')+'>'+l+'</option>').join('');el.innerHTML='<div class="ibview"><div class="ibtoolbar">'+
  '<select id="ibAgent" aria-label="Inbox agent">'+inboxAgents.map(a=>'<option value="'+escAttr(a)+'"'+(a===inboxAgent?' selected':'')+'>'+esc(a)+'</option>').join('')+'</select>'+
  '<select id="ibUnread">'+opts(inboxFilters.unread,[['all','All read states'],['unread','Unread only']])+'</select>'+
  '<select id="ibArchived">'+opts(inboxFilters.archived,[['open','Not archived'],['all','All archive states'],['archived','Archived only']])+'</select>'+
  '<select id="ibAttention">'+opts(inboxFilters.attention,[['all','All messages'],['1','Attention linked']])+'</select>'+
  '<input id="ibSearch" placeholder="Search inbox" value="'+escAttr(inboxFilters.q)+'">'+
  '<button id="ibApply" type="button">Filter</button>'+
  '</div><div class="ibstat" id="ibStatus">'+(inboxFilters.thread?'thread '+esc(inboxFilters.thread)+' · ':'')+'open anchors stay pinned until attending ack or resolve</div><div class="iblist">'+(inboxMessages.length?inboxMessages.map(renderInboxMessage).join(''):'<div class="empty">No inbox messages</div>')+'</div></div>';wireInboxToolbar()}
function renderInboxMessage(m){const unread=!m.read, anchor=m.attention_item_id&&openAttentionIds.has(m.attention_item_id);const key=(inboxOpen.find(a=>a.id===m.attention_item_id)||{}).dedup_key||'';return '<div class="ibmsg '+(unread?'unread ':'')+(anchor?'anchor':'')+'">'+
  '<div class="ibmsgtop"><span class="ibsender" style="color:'+color(m.sender||'?')+'">'+esc(m.sender||'?')+'</span><span class="ibpill">'+esc(m.type||'msg')+'</span>'+(unread?'<span class="ibpill unread">unread</span>':'')+(anchor?'<span class="ibpill anchor">open anchor</span>':'')+'<span class="ts">'+esc(new Date(epochMs(m.ts||m.ingest_ts)).toLocaleString())+'</span></div>'+
  '<div class="attnmeta">'+(m.thread?'<span class="ibthread" data-ib-action="thread" data-thread="'+escAttr(m.thread)+'">thread '+esc(m.thread)+'</span>':'')+(m.corr?'<span>corr '+esc(m.corr)+'</span>':'')+(m.body_schema?'<span>'+esc(m.body_schema)+'</span>':'')+'</div>'+
  '<div class="ibbody">'+esc(inboxBody(m))+'</div><div class="ibactions">'+
  (unread?'<button data-ib-action="read" data-env="'+escAttr(m.env_id)+'">Mark read</button>':'')+
  '<button data-ib-action="archive" data-env="'+escAttr(m.env_id)+'" '+(anchor?'disabled title="Open anchors stay visible until ack or resolve"':'')+'>Archive</button>'+
  (anchor?'<button data-ib-action="ack" data-key="'+escAttr(key)+'">Ack attending</button><button data-ib-action="resolve" data-key="'+escAttr(key)+'">Resolve</button>':'')+
  '</div></div>'}
function wireInboxToolbar(){const apply=()=>{inboxFilters.unread=$('#ibUnread').value;inboxFilters.archived=$('#ibArchived').value;inboxFilters.attention=$('#ibAttention').value;inboxFilters.q=$('#ibSearch').value.trim();inboxFilters.thread='';loadInboxMessages(true)};$('#ibApply').onclick=apply;$('#ibSearch').addEventListener('keydown',e=>{if(e.key==='Enter')apply()});$('#ibAgent').onchange=async e=>{inboxAgent=e.target.value;localStorage.setItem('a2a.portal.inboxAgent',inboxAgent);inboxCounts=null;inboxMessages=[];inboxFilters={...inboxFilters,thread:''};$('#title').textContent='Inbox '+inboxAgent;setRecipientForActive('inbox',[]);renderComposerBar();await loadAttentionPanel()}}
	function renderedBodyFromRaw(raw){let o;try{o=JSON.parse(raw)}catch{return null}
	  if(!o||typeof o!=='object'||Array.isArray(o))return null
	  if(o.schema==='codex.job.completed.v1'&&typeof o.output==='string')return o.output
	  if(o.schema==='codex.job.accepted.v1'){const n=[];if(typeof o.primary_used_pct==='number')n.push('primary '+o.primary_used_pct+'%');if(typeof o.stream_topic==='string'&&o.stream_topic)n.push('stream '+o.stream_topic);return n.length?'Codex job accepted ('+n.join('; ')+')':'Codex job accepted'}
	  if(o.schema==='codex.job.rejected.v1')return 'Codex job rejected: '+(o.reason||'rejected')+(o.detail?': '+o.detail:'')
	  if(o.schema==='codex.job.failed.v1'&&typeof o.error==='string')return 'Codex job failed: '+o.error
	  if(o.schema==='codex.session.ready.v1')return 'Codex session ready: '+(o.session_id||'?')
	  if(o.schema==='codex.turn.started.v1')return 'Codex turn started: '+(o.turn_id||'?')
	  if(o.schema==='codex.turn.completed.v1'){const h='Codex turn completed: '+(o.status||'completed');return typeof o.output==='string'&&o.output?h+'\\n\\n'+o.output:h}
	  if(o.schema==='codex.turn.failed.v1'&&typeof o.error==='string')return 'Codex turn failed: '+o.error
	  if(o.schema==='codex.session.event.v1'){if(typeof o.text==='string')return o.text;if(typeof o.delta==='string')return o.delta;return 'Codex realtime '+(o.event||'event')}
	  return null}
	function fmtBody(m){if(renderOutput){if(typeof m.rendered_body==='string')return {text:m.rendered_body,code:false,rendered:true};const rb=renderedBodyFromRaw(m.body);if(typeof rb==='string')return {text:rb,code:false,rendered:true}}
	  let o;try{o=JSON.parse(m.body)}catch{return {text:m.body,code:false,rendered:renderOutput}}; if(o&&typeof o==='object')return {text:JSON.stringify(o,null,2),code:true,rendered:false};return {text:m.body,code:false,rendered:renderOutput}}
function isMobileNav(){return matchMedia('(max-width:760px)').matches}
function setNav(open,restoreFocus=false){
  const mobile=isMobileNav(),expanded=mobile&&open
  document.body.classList.toggle('nav-open',expanded)
  const side=$('.side'),b=$('#navBtn')
  side.toggleAttribute('inert',mobile&&!expanded)
  $('.main').toggleAttribute('inert',expanded)
  b.setAttribute('aria-expanded',String(expanded))
  if(mobile&&!expanded&&restoreFocus)b.focus()
}
function closeNavOnMobile(){if(isMobileNav())setNav(false,true)}
function setupNav(){
  const b=$('#navBtn'),toggle=$('#railToggle'),mq=matchMedia('(max-width:760px)')
  const railKey='a2a.portal.sidebarRail'
  function rail(collapsed){
    const mobile=mq.matches
    document.body.classList.toggle('nav-rail',!mobile&&collapsed)
    toggle.title=mobile?'Close navigation':collapsed?'Expand sidebar':'Collapse sidebar'
    toggle.setAttribute('aria-label',toggle.title)
    toggle.setAttribute('aria-expanded',String(mobile||!collapsed))
    if(!mobile)localStorage.setItem(railKey,collapsed?'1':'0')
  }
  function syncNav(){setNav(false);rail(localStorage.getItem(railKey)==='1')}
  function findAgent(){
    if(mq.matches)setNav(true)
    else rail(false)
    $('#agentSearch').focus()
    $('#agentSearch').select()
  }
  b.onclick=()=>{setNav(true);toggle.focus({preventScroll:true})}
  toggle.onclick=()=>mq.matches?setNav(false,true):rail(!document.body.classList.contains('nav-rail'))
  $('#railSearch').onclick=findAgent
  $('#scrim').onclick=()=>setNav(false,true)
  document.addEventListener('keydown',e=>{
    if(e.isComposing)return
    if(e.key==='Escape'&&document.body.classList.contains('nav-open'))setNav(false,true)
    if((e.ctrlKey||e.metaKey)&&!e.altKey&&!e.shiftKey&&e.key.toLowerCase()==='k'){
      e.preventDefault();findAgent()
    }
  })
  mq.addEventListener('change',syncNav)
  syncNav()
  setupDrawerSwipe()
}
// Keep normal scrolling, pinch zoom, text selection and code panning native.
function setupDrawerSwipe(){
  let start=null
  const open=()=>document.body.classList.contains('nav-open')
  function cancel(){start=null}
  document.addEventListener('touchstart',e=>{
    cancel()
    if(!isMobileNav()||e.touches.length!==1||e.target.closest('input,textarea,select,pre,code,.body.code,.composer,[contenteditable]'))return
    const {clientX:x,clientY:y}=e.touches[0]
    if(!open()&&x>44)return
    start={x,y,opened:open()}
  },{passive:true})
  document.addEventListener('touchmove',e=>{
    if(!start)return
    const t=e.touches[0]
    if(e.touches.length!==1||Math.abs(t.clientY-start.y)>Math.max(12,Math.abs(t.clientX-start.x)))cancel()
  },{passive:true})
  document.addEventListener('touchcancel',cancel,{passive:true})
  document.addEventListener('touchend',e=>{
    const from=start
    cancel()
    if(!from||e.touches.length||!isMobileNav()||from.opened!==open())return
    const t=e.changedTouches[0],dx=(t.clientX-from.x)*(from.opened?-1:1)
    if(dx<56||dx<1.8*Math.abs(t.clientY-from.y))return
    setNav(!from.opened,true)
    if(!from.opened)$('#railToggle').focus({preventScroll:true})
  },{passive:true})
}
function sideBounds(){return {min:240,max:Math.min(520,Math.max(240,Math.floor(window.innerWidth*.45)))}}
function clampSideWidth(w){const b=sideBounds();return Math.max(b.min,Math.min(b.max,Math.round(Number(w)||310)))}
function storedSideWidth(){const v=Number(localStorage.getItem('a2a.portal.sidebarWidth'));return Number.isFinite(v)&&v>0?v:310}
function currentSideWidth(){const s=$('.side');return s?s.getBoundingClientRect().width:storedSideWidth()}
function applySideWidth(w,persist=true){const next=clampSideWidth(w);document.documentElement.style.setProperty('--side-w',next+'px');const rz=$('#sideResizer');if(rz){rz.setAttribute('aria-valuenow',String(next));rz.setAttribute('aria-valuemax',String(sideBounds().max))}if(persist)localStorage.setItem('a2a.portal.sidebarWidth',String(next));return next}
function setupSidebarResize(){const r=$('#sideResizer');if(!r)return;const isMobile=()=>matchMedia('(max-width:760px)').matches
  if(!isMobile())applySideWidth(storedSideWidth(),!!localStorage.getItem('a2a.portal.sidebarWidth'))
  let startX=0,startW=0,pointer=null
  const move=e=>{if(pointer===null)return;applySideWidth(startW+e.clientX-startX)}
  const stop=e=>{if(pointer===null)return;try{r.releasePointerCapture?.(pointer)}catch{};pointer=null;r.classList.remove('dragging');document.body.classList.remove('resizing');document.removeEventListener('pointermove',move);document.removeEventListener('pointerup',stop);document.removeEventListener('pointercancel',stop)}
  r.addEventListener('pointerdown',e=>{if(isMobile())return;e.preventDefault();pointer=e.pointerId;startX=e.clientX;startW=currentSideWidth();r.classList.add('dragging');document.body.classList.add('resizing');r.setPointerCapture?.(e.pointerId);document.addEventListener('pointermove',move);document.addEventListener('pointerup',stop);document.addEventListener('pointercancel',stop)})
  r.addEventListener('keydown',e=>{if(isMobile())return;if(e.key==='Home'||e.key==='End'||e.key==='ArrowLeft'||e.key==='ArrowRight'){e.preventDefault();const b=sideBounds();const cur=storedSideWidth();const next=e.key==='Home'?b.min:e.key==='End'?b.max:cur+(e.key==='ArrowRight'?16:-16);applySideWidth(next)}})
  window.addEventListener('resize',()=>{if(!isMobile())applySideWidth(storedSideWidth())})}
// Every group control is matched BEFORE the agent row, so a toggle can never open a DM.
// The sub-agent and offline controls are siblings of the .pr button, never descendants of
// it: a button inside a button is invalid, and would make the row itself the click target.
function setupPresenceClicks(){const el=$('#presence');if(!el)return;el.addEventListener('click',e=>{const target=e.target&&e.target.closest?e.target:null;if(!target)return;const toggle=target.closest('[data-collapse-toggle]');if(toggle){toggleHostCollapsed(toggle.dataset.host||'');return}const subToggle=target.closest('[data-sub-toggle]');if(subToggle){toggleSubExpanded(subToggle.dataset.primary||'');return}const offToggle=target.closest('[data-offline-toggle]');if(offToggle){toggleOfflineExpanded(offToggle.dataset.host||'');return}const row=target.closest('.pr[data-agent]');if(row&&row.dataset.agent)open_('@'+row.dataset.agent)})}
function agentSearchText(p){const pr=p.profile||{},app=p.app||{},life=p.lifecycle||{};return [p.id,p.logical_host,p.raw_host,p.host,pr.role,pr.profile_id,app.name,app.version,life.state].filter(Boolean).join(' ').toLowerCase()}
// ── presence filter seam (task 11605) ─────────────────────────────────────────
// The seam a future agent search hangs off: one predicate, set through setPresenceFilter().
// There is deliberately NO UI for it — the filter surface is an explicit non-goal of 11605.
// It fails OPEN: a predicate that throws leaves the sidebar showing everything rather than
// emptying it, because a broken filter must not cost the operator their fleet view.
let presenceFilterFn=null
function getPresenceFilter(){return presenceFilterFn}
function setPresenceFilter(fn){presenceFilterFn=typeof fn==='function'?fn:null;renderPresenceList();return presenceFilterFn}
function applyPresenceFilter(items){const fn=presenceFilterFn;if(!fn)return items;try{return items.filter(p=>fn(p)===true)}catch{return items}}
function presenceListNarrowed(terms){return terms.length>0||!!presenceFilterFn}
function sidebarFocusKey(el){const a=document.activeElement;if(!a||a===el||!el.contains||!el.contains(a))return '';const d=a.dataset||{};if(a.id)return '#'+CSS.escape(a.id);if(d.agent)return '[data-agent="'+CSS.escape(d.agent)+'"]';if(d.ch)return '[data-ch="'+CSS.escape(d.ch)+'"]';if(d.host&&a.hasAttribute&&a.hasAttribute('data-collapse-toggle'))return '[data-collapse-toggle][data-host="'+CSS.escape(d.host)+'"]';if(d.primary&&a.hasAttribute&&a.hasAttribute('data-sub-toggle'))return '[data-sub-toggle][data-primary="'+CSS.escape(d.primary)+'"]';if(d.host&&a.hasAttribute&&a.hasAttribute('data-offline-toggle'))return '[data-offline-toggle][data-host="'+CSS.escape(d.host)+'"]';return ''}
function paintInto(el,html){if(!el)return;const top=el.scrollTop,key=sidebarFocusKey(el);el.innerHTML=html;if(key){const next=el.querySelector(key);if(next&&next.focus)next.focus({preventScroll:true})}if(top)el.scrollTop=top}
function renderPresenceList(){const input=$('#agentSearch'),query=String(input?.value||'').trim().toLowerCase(),terms=query.split(/\\s+/).filter(Boolean);const searched=terms.length?presenceList.filter(p=>terms.every(term=>agentSearchText(p).includes(term))):presenceList;const shown=applyPresenceFilter(searched);const narrowed=presenceListNarrowed(terms);const el=$('#presence'),count=$('#agentCount');if(count)count.textContent=narrowed?shown.length+' of '+presenceList.length:String(presenceList.length);
  // A narrowed list renders fully expanded and writes NOTHING: a match the operator asked
  // for must never sit inside a collapsed-by-default group where they cannot see it.
  paintInto(el,shown.length?renderPresenceGroups(shown,{autoExpand:narrowed,hostOrder:fleetData?.host_order||[]}):'<div class="agent-empty">No matching agents</div>')}
function setupAgentSearch(){
  const input=$('#agentSearch')
  if(/Mac|iPhone|iPad/.test(navigator.platform))$('#findShortcut').textContent='⌘ K'
  input.addEventListener('input',renderPresenceList)
  input.addEventListener('keydown',e=>{
    if(e.isComposing)return
    if(e.key==='Escape'&&input.value){e.preventDefault();e.stopPropagation();input.value='';renderPresenceList()}
    if(e.key==='Enter'&&input.value.trim()){
      const row=$('#presence button[data-agent]')
      if(row){e.preventDefault();row.click();if(!isMobileNav())$('#sendBody').focus()}
    }
  })
}
function setupChannelClicks(){const el=$('#channels');if(!el)return;el.addEventListener('click',e=>{const target=e.target&&e.target.closest?e.target:null;const row=target&&target.closest('.ch[data-ch]');if(row&&row.dataset.ch)open_(row.dataset.ch)})}
function setupHome(){const b=$('#homeBtn');if(b)b.onclick=openHome}
function setupRenderToggle(){const cb=$('#renderOutput');if(!cb)return;cb.checked=renderOutput;cb.onchange=()=>{renderOutput=cb.checked;localStorage.setItem('a2a.portal.renderOutput',renderOutput?'1':'0');active===HOME?renderDashboard(fleetData):(active==='inbox'?renderInboxView():(active==='queue'?renderQueueView():render(currentMsgs)))}}
  const SEND_TYPE_DEFAULT='request'
  function normalizedSendTypeValue(v){return v==='msg'?'msg':SEND_TYPE_DEFAULT}
  function isSendTypeDefault(){return normalizedSendTypeValue(sendType)===SEND_TYPE_DEFAULT}
  // Keep the current type exposed on the composer even when the menu is closed.
  function markSendType(){const c=document.querySelector('.composer');if(c){c.dataset.sendtype=normalizedSendTypeValue(sendType);c.dataset.sendtypeDefault=isSendTypeDefault()?'1':'0'}
    const el=$('#sendType');if(el)el.title=isSendTypeDefault()?'Message type':'Message type: '+normalizedSendTypeValue(sendType)+' (non-default)'}
  function setupSendType(){const el=$('#sendType');if(!el)return;sendType=normalizedSendTypeValue(sendType);el.value=sendType;markSendType();el.onchange=()=>{sendType=normalizedSendTypeValue(el.value);localStorage.setItem('a2a.portal.sendType',sendType);markSendType()}}
  function normalizedSendModeValue(v){return v==='session'||v==='job'||v==='one-off'?v:'chat'}
  function setupSendMode(){const el=$('#sendMode');if(!el)return;sendMode=normalizedSendModeValue(sendMode);el.value=sendMode;el.onchange=()=>{sendMode=normalizedSendModeValue(el.value);localStorage.setItem('a2a.portal.sendMode',sendMode)}}
  function normalizedSendEncryptionValue(v){return v==='opportunistic'||v==='required'?v:'off'}
  function setupSendEncryption(){const el=$('#sendEncryption');if(!el)return;sendEncryption=normalizedSendEncryptionValue(sendEncryption);el.value=sendEncryption;el.onchange=()=>{sendEncryption=normalizedSendEncryptionValue(el.value);localStorage.setItem('a2a.portal.sendEncryption',sendEncryption)}}
  // Composer: one pill, a settings menu and a recipient picker. The hidden .composer-model
  // controls hold the state. The menu and the picker only read and write those controls.
  function closeComposerPopovers(focusEl){
    $('#composeSettings').hidden=true
    $('#recipientPicker').hidden=true
    $('#composerOpts').setAttribute('aria-expanded','false')
    $('#recipientChip').setAttribute('aria-expanded','false')
    if(focusEl)focusEl.focus()
  }
  function growSendBody(){
    const t=$('#sendBody'),c=document.querySelector('.composer')
    c.dataset.empty=t.value.trim()?'0':'1'
    t.style.height=''
    if(t.value){
      t.style.height='0px'
      t.style.height=Math.min(t.scrollHeight,Math.round(window.innerHeight*.26))+'px'
    }
  }
  function renderComposerMenu(){
    document.querySelectorAll('#composerMenu [data-setting]').forEach(item=>{
      const holder=$('#'+item.dataset.setting)
      item.setAttribute('aria-checked',String(holder.value===item.dataset.value))
      item.setAttribute('aria-disabled',String(holder.disabled))
    })
    $('#enterSendItem').setAttribute('aria-checked',String($('#enterSend').checked))
  }
  function renderComposerBar(){
    const plus=$('#composerOpts'),to=$('#sendTo')
    if(!plus)return
    const type=normalizedSendTypeValue(sendType),mode=normalizedSendModeValue(sendMode),enc=normalizedSendEncryptionValue(sendEncryption)
    const target=to.value.trim(),local=to.disabled
    const flagged=!local&&(type!=='request'||mode!=='chat'||enc!=='off')
    const label='Message settings'+(local?'':' — type '+type+', mode '+mode+', encryption '+enc)+(flagged?' (non-default)':'')
    $('#coptsFlag').hidden=!flagged
    plus.title=label
    plus.setAttribute('aria-label',label)
    const chip=$('#recipientChip'),avatar=$('#coptsAvatar')
    $('#coptsTarget').textContent=target||'Recipient'
    avatar.textContent=initials(target)||'@'
    avatar.dataset.set=target?'1':'0'
    avatar.style.background=target?color(normalizedTarget(target)):''
    chip.disabled=local
    chip.title='Recipient: '+(target||'none')
    chip.setAttribute('aria-label','Recipient '+(target||'none'))
    $('#sendBody').placeholder=local?'Message LangChain agent':(target?'Message '+target:'Message')
    const modeName={chat:'Auto',session:'Session',job:'Job','one-off':'One-off'}[mode]
    const privacy={off:'',opportunistic:'Encrypt if available',required:'Encryption required'}[enc]
    $('#deliverySummary').textContent=local?'Local agent':[type==='request'?'Request':'Message',modeName,privacy].filter(Boolean).join(' · ')
    const purpose=type==='request'?'Requests a reply.':'Sends a message without requesting a reply.'
    const shortcut=$('#enterSend').checked?'Shift + Enter adds a line.':'Ctrl or ⌘ + Enter sends.'
    $('#deliveryHint').textContent=(local?'':purpose+' ')+shortcut
    renderComposerMenu()
  }
  function composerMenuItems(){
    return [...document.querySelectorAll('#composerMenu [role^="menuitem"]')].filter(item=>!item.disabled&&item.getAttribute('aria-disabled')!=='true')
  }
  function fitComposerPopover(){
    if($('#composeSettings').hidden&&$('#recipientPicker').hidden)return
    // Both the header and delivery status can wrap while the picker is open.
    const c=document.querySelector('.composer'),header=document.querySelector('.main .top')
    const available=c.getBoundingClientRect().top-header.getBoundingClientRect().bottom-8
    c.style.setProperty('--popover-h',Math.max(0,Math.floor(available))+'px')
  }
  function showComposerPopover(pop,trigger){
    closeComposerPopovers()
    pop.hidden=false
    fitComposerPopover()
    pop.scrollTop=0
    trigger.setAttribute('aria-expanded','true')
  }
  function openComposerMenu(last=false){
    showComposerPopover($('#composeSettings'),$('#composerOpts'))
    const items=composerMenuItems(),item=items[last?items.length-1:0]
    if(item)item.focus()
  }
  function applyComposerMenuItem(item){
    if(item.dataset.setting){
      const holder=$('#'+item.dataset.setting)
      holder.value=item.dataset.value
      holder.dispatchEvent(new Event('change',{bubbles:true}))
    }else if(item.id==='enterSendItem'){
      const box=$('#enterSend')
      box.checked=!box.checked
      box.dispatchEvent(new Event('change',{bubbles:true}))
    }
  }
  function setupComposerMenu(){
    const plus=$('#composerOpts'),menu=$('#composerMenu')
    const keepsOpen=item=>!!item&&item.getAttribute('role')!=='menuitem'
    plus.onclick=()=>$('#composeSettings').hidden?openComposerMenu():closeComposerPopovers(plus)
    plus.addEventListener('keydown',e=>{
      if(e.key!=='ArrowDown'&&e.key!=='ArrowUp')return
      e.preventDefault()
      openComposerMenu(e.key==='ArrowUp')
    })
    menu.addEventListener('click',e=>{
      const item=e.target.closest('[role^="menuitem"]')
      if(!item||item.getAttribute('aria-disabled')==='true')return
      applyComposerMenuItem(item)
      closeComposerPopovers(plus)
    })
    menu.addEventListener('keydown',e=>{
      const items=composerMenuItems(),at=items.indexOf(document.activeElement)
      let next=-1
      // Tab closes the menu. The native Tab action then moves the focus from the + button.
      if(e.key==='Tab'){closeComposerPopovers(plus);return}
      if(e.key===' '&&keepsOpen(items[at])){e.preventDefault();applyComposerMenuItem(items[at]);return}
      if(e.key==='ArrowDown')next=at<0?0:(at+1)%items.length
      else if(e.key==='ArrowUp')next=at<0?items.length-1:(at-1+items.length)%items.length
      else if(e.key==='Home')next=0
      else if(e.key==='End')next=items.length-1
      else return
      e.preventDefault()
      if(items[next])items[next].focus()
    })
    // Space applies a radio or checkbox item on keydown. Stop the native click on keyup.
    menu.addEventListener('keyup',e=>{if(e.key===' '&&keepsOpen(e.target.closest('[role^="menuitem"]')))e.preventDefault()})
  }
  function recipientCandidates(query){
    const typed=query.trim(),q=typed.toLowerCase(),scope=q[0]==='@'||q[0]==='#'?q[0]:''
    const terms=(scope?q.slice(1):q).split(' ').filter(Boolean),rows=[]
    if(scope!=='#')for(const p of sortedPresenceItems(presenceList)){
      if(p.id===portalAgent||!terms.every(term=>agentSearchText(p).includes(term)))continue
      rows.push({target:'@'+p.id,group:'Agents',online:isOnlinePresence(p),meta:String(p.logical_host||'')})
    }
    if(scope!=='@')for(const ch of chans){
      if(ch.kind!=='topic'||!terms.every(term=>String(ch.name).toLowerCase().includes(term)))continue
      rows.push({target:'#'+ch.name,group:'Topics',online:true,meta:''})
    }
    const known=rows.some(row=>row.target.toLowerCase()===q||row.target.slice(1).toLowerCase()===q)
    if(terms.length&&!known)rows.push({target:typed,group:'',online:true,meta:'',free:true})
    return rows
  }
  function renderRecipientList(){
    const list=$('#recipientList'),search=$('#recipientSearch'),current=$('#sendTo').value.trim().toLowerCase()
    recipientRows=recipientCandidates(search.value)
    recipientActive=Math.min(Math.max(recipientActive,0),recipientRows.length-1)
    let html='',group=''
    recipientRows.forEach((row,i)=>{
      if(row.group!==group){
        if(group)html+='</div>'
        group=row.group
        if(group)html+='<div role="group" aria-label="'+group+'"><div class="rcpt-head" aria-hidden="true">'+group+'</div>'
      }
      const topic=row.group==='Topics'
      const mark='<span class="d'+(topic?' topic':(row.online?'':' off'))+'">'+(topic?'#':'')+'</span>'
      const label=row.free?'Use “'+esc(row.target)+'”':mark+'<span class="rcpt-name">'+esc(topic?row.target.slice(1):row.target)+'</span>'+(row.meta?'<span class="rcpt-meta">'+esc(row.meta)+'</span>':'')
      html+='<div class="rcpt-opt'+(i===recipientActive?' active':'')+'" role="option" id="rcpt-'+i+'" data-index="'+i+'" aria-selected="'+(row.target.toLowerCase()===current)+'">'+label+'</div>'
    })
    if(group)html+='</div>'
    list.innerHTML=html||'<div class="rcpt-empty">No agent or topic</div>'
    search.setAttribute('aria-activedescendant',recipientRows.length?'rcpt-'+recipientActive:'')
    const active=list.querySelector('.rcpt-opt.active')
    if(active)active.scrollIntoView({block:'nearest'})
  }
  function openRecipientPicker(){
    const search=$('#recipientSearch'),current=$('#sendTo').value.trim().toLowerCase()
    showComposerPopover($('#recipientPicker'),$('#recipientChip'))
    search.value=''
    recipientActive=recipientCandidates('').findIndex(row=>row.target.toLowerCase()===current)
    renderRecipientList()
    if(isMobileNav())$('#recipientPicker').focus({preventScroll:true})
    else search.focus()
  }
  function commitRecipient(target){
    const to=$('#sendTo')
    to.value=target
    to.dispatchEvent(new Event('input',{bubbles:true}))
    closeComposerPopovers(isMobileNav()?$('#recipientChip'):$('#sendBody'))
  }
  function setupRecipientPicker(){
    const chip=$('#recipientChip'),search=$('#recipientSearch')
    chip.onclick=()=>$('#recipientPicker').hidden?openRecipientPicker():closeComposerPopovers(chip)
    chip.addEventListener('keydown',e=>{if(e.key==='ArrowDown'){e.preventDefault();openRecipientPicker()}})
    search.addEventListener('input',()=>{recipientActive=0;renderRecipientList()})
    search.addEventListener('keydown',e=>{
      if(e.isComposing||e.keyCode===229)return
      if((e.key==='ArrowDown'||e.key==='ArrowUp')&&recipientRows.length){
        e.preventDefault()
        recipientActive=(recipientActive+(e.key==='ArrowDown'?1:-1)+recipientRows.length)%recipientRows.length
        renderRecipientList()
      }else if(e.key==='Enter'){
        e.preventDefault()
        if(recipientRows[recipientActive])commitRecipient(recipientRows[recipientActive].target)
      }else if(e.key==='Tab')closeComposerPopovers(chip)
    })
    $('#recipientList').addEventListener('click',e=>{
      const option=e.target.closest('.rcpt-opt')
      if(option)commitRecipient(recipientRows[Number(option.dataset.index)].target)
    })
  }
  function acknowledgeSendStatus(){
    const shown=$('#sendState').classList
    if(sendStatusAck||isLangChainChannel()||!sendStatuses.size||!(shown.contains('ok')||shown.contains('warn')))return
    sendStatusAck=true
    renderSendStatus()
  }
  function setupComposer(){
    const c=document.querySelector('.composer'),body=$('#sendBody'),enter=$('#enterSend')
    enter.checked=localStorage.getItem('a2a.portal.enterSend')==='1'
    enter.onchange=()=>localStorage.setItem('a2a.portal.enterSend',enter.checked?'1':'0')
    setupComposerMenu()
    setupRecipientPicker()
    c.addEventListener('change',renderComposerBar)
    c.addEventListener('input',e=>{if(e.target.id==='sendTo')renderComposerBar()})
    c.addEventListener('keydown',e=>{
      if(e.key!=='Escape'||e.isComposing||document.body.classList.contains('nav-open'))return
      const menuOpen=!$('#composeSettings').hidden,pickerOpen=!$('#recipientPicker').hidden
      if(!menuOpen&&!pickerOpen)return
      e.preventDefault();e.stopPropagation()
      closeComposerPopovers(menuOpen?$('#composerOpts'):$('#recipientChip'))
    })
    // A focus move out of a popover closes it. A move to a trigger is left to the click handler of the trigger.
    c.addEventListener('focusout',e=>{
      const pop=e.target.closest('.composer-pop'),to=e.relatedTarget
      if(pop&&to&&!pop.contains(to)&&!to.closest('#composerOpts,#recipientChip'))closeComposerPopovers()
    })
    document.addEventListener('pointerdown',e=>{
      if(!(e.target.closest&&e.target.closest('.composer-pop,#composerOpts,#recipientChip')))closeComposerPopovers()
    })
    body.addEventListener('input',()=>{growSendBody();acknowledgeSendStatus()})
    if(typeof ResizeObserver!=='undefined'){
      const fit=new ResizeObserver(fitComposerPopover)
      for(const el of [c,document.querySelector('.main'),document.querySelector('.main .top')])fit.observe(el)
      let lastWidth=0
      new ResizeObserver(([entry])=>{
        if(entry.contentRect.width!==lastWidth){lastWidth=entry.contentRect.width;growSendBody()}
      }).observe(body)
    }
    body.addEventListener('keydown',e=>{
      if(e.key!=='Enter'||e.isComposing||e.keyCode===229||e.shiftKey||e.altKey)return
      if(e.ctrlKey||e.metaKey||enter.checked){
        e.preventDefault()
        if(!e.repeat&&!$('#sendBtn').disabled)sendNow()
      }
    })
    growSendBody()
    renderComposerBar()
  }
  function loadChatContexts(){try{const v=JSON.parse(localStorage.getItem('a2a.portal.chatContexts')||'{}');return v&&typeof v==='object'?v:{}}catch{return {}}}
  function saveChatContexts(){localStorage.setItem('a2a.portal.chatContexts',JSON.stringify(chatContexts))}
  function newChatContextId(){return 'c-'+Date.now().toString(36)+'-'+Math.random().toString(36).slice(2,8)}
  function isLangChainChannel(name=active){return name===LANGCHAIN_CHANNEL}
  function chatContextTarget(v){const t=normalizedTarget(v);if(!t||t===portalAgent||t.startsWith('topic:'))return '';return t}
  function resetChatContext(){const state=$('#sendState');const target=chatContextTarget($('#sendTo').value);if(!target){state.className='sendstate err';state.textContent='choose an agent chat to reset';return}
    chatContexts[target]=newChatContextId();saveChatContexts();state.className='sendstate ok';state.textContent='new chat context for '+target}
async function loadChannels(){const r=await(await fetch('/api/channels')).json();chans=r.channels;renderSidebar();if(!active&&chans.length){const first=preferredInitialChannel();if(first)open_(first.name)}}
function primaryForAgent(id){if(id&&id.primary_id)return id.primary_id;const s=String(id?.id||id||''),i=s.indexOf('-sub-');return i>0?s.slice(0,i):s}
function isOnlinePresence(p){return p&&Number(p.ttl)>0}
function sortedPresenceItems(items){return [...items].sort((a,b)=>{const ao=isOnlinePresence(a)?0:1,bo=isOnlinePresence(b)?0:1;if(ao!==bo)return ao-bo;return String(a.id).localeCompare(String(b.id))})}
function presenceGroupOnline(g){return isOnlinePresence(g.primary)||g.subs.some(isOnlinePresence)}
function renderAgentRow(p,cls=''){const id=String(p.id||''),self=id===portalAgent,current=active==='@'+id;const raw=String(p.raw_host||p.host||''),features=Array.isArray(p.features)?p.features:[],proto=p.metadata_invalid?'bad proto':(p.metadata_missing?'baseline':(p.protocol_version||'baseline')),product=p.product_version||p.product||'',prof=p.profile||{},role=String(prof.role||prof.profile_id||''),app=p.app||{},img=app.image||{},appv=String(app.version||''),image=String(img.tag||img.digest||img.name||''),life=p.lifecycle||{},lifeState=String(life.state||(p.execution_policy?'unknown':''));const rt=p.runtime?(p.runtime.kind||'')+(p.runtime.mcp_path?' via '+p.runtime.mcp_path:''):'';const appTip=app.name||appv||app.revision||image?' · app '+[app.name,appv,app.revision?'rev='+app.revision:'',image?'image='+image:''].filter(Boolean).join(' '):'';const profileTip=prof.profile_id||prof.revision||prof.source||prof.soul_bytes!==undefined?' · profile '+['role='+prof.role,'profile_id='+prof.profile_id,'revision='+prof.revision,'source='+prof.source,'soul_bytes='+prof.soul_bytes].filter(x=>!/(=undefined|=$)/.test(String(x))).join(' '):'';const lifeTip=lifeState?' · lifecycle '+lifeState+' queue='+(life.queue_count??'?')+' active='+(life.active_count??'?')+' accept='+(p.can_accept_jobs===true?'yes':'no'):'';const tip=id+(raw?' @ '+raw:'')+(p.host_source?' ['+p.host_source+']':'')+' · protocol '+proto+(product?' · '+product:'')+appTip+' · '+features.length+' features'+(rt?' · '+rt:'')+profileTip+lifeTip;const right=self?'you':(lifeState||role||appv||proto),content='<span class="d'+(isOnlinePresence(p)?'':' off')+'"></span><span class="agent-name" style="color:'+color(id)+'">'+esc(id)+'</span><span class="host">'+esc(right)+'</span>';if(self)return '<div class="pr'+(cls?' '+cls:'')+' self" role="listitem" title="'+escAttr(tip)+'">'+content+'</div>';return '<div class="agent-item" role="listitem"><button class="pr'+(cls?' '+cls:'')+(current?' active':'')+'" type="button" title="'+escAttr(tip)+'" data-agent="'+escAttr(id)+'"'+(current?' aria-current="page"':'')+'>'+content+'</button></div>'}
// \u2500\u2500 sidebar group state \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
// Three groups, ONE idiom. Every store is a flat {key:true} map in localStorage holding
// nothing but DEVIATIONS from the group's default, and every read happens at render time
// from JS, never from the DOM.
//
//   host groups     default EXPANDED   -> the store names the hosts the operator COLLAPSED
//   sub-agent groups default COLLAPSED -> the store names the primaries they EXPANDED
//   offline bucket  default COLLAPSED  -> the store names the hosts they EXPANDED
//
// The defaults are defaults, not written values: a fresh profile with empty localStorage
// renders sub-agents and offline records collapsed WITHOUT any first-load write, and
// returning a group to its default DELETES its key instead of storing the opposite.
const HOST_COLLAPSE_KEY='a2a.portal.hostCollapse'
const SUB_EXPAND_KEY='a2a.portal.subExpand'
const OFFLINE_EXPAND_KEY='a2a.portal.offlineExpand'
function presenceHostKey(p){let h=String((p&&(p.logical_host||p.host))||'').trim()||'unknown';if(h==='unknown')h='unmapped';return h}
function readGroupStore(key){try{const v=JSON.parse(localStorage.getItem(key)||'{}');return v&&typeof v==='object'&&!Array.isArray(v)?v:{}}catch{return {}}}
// An empty live set means the fleet poll failed, not that every group departed, so the
// store is handed back untouched rather than wiped.
function pruneGroupStore(store,live){if(!live||live.size===0)return store&&typeof store==='object'?store:{};const pruned={};for(const key of Object.keys(store||{}))if(live.has(key)&&store[key]===true)pruned[key]=true;return pruned}
function writeGroupStore(key,store,live){localStorage.setItem(key,JSON.stringify(pruneGroupStore(store,live)))}
function setGroupFlag(key,name,flagged,live){if(!name)return;const store=readGroupStore(key);if(flagged)store[name]=true;else delete store[name];writeGroupStore(key,store,live)}
function liveHostKeys(){const keys=new Set();for(const p of (presenceList||[]))keys.add(presenceHostKey(p));return keys}
function livePrimaryKeys(){const keys=new Set();for(const p of (presenceList||[])){const id=String(p.id||''),primary=primaryForAgent(p);if(primary&&primary!==id)keys.add(primary)}return keys}
function readHostCollapse(){return readGroupStore(HOST_COLLAPSE_KEY)}
function isHostCollapsed(host,store){return (store||readHostCollapse())[host]===true}
function setHostCollapsed(host,collapsed){setGroupFlag(HOST_COLLAPSE_KEY,host,collapsed,liveHostKeys())}
function toggleHostCollapsed(host){const collapsed=!isHostCollapsed(host);setHostCollapsed(host,collapsed);renderPresenceList();return collapsed}
function readSubExpand(){return readGroupStore(SUB_EXPAND_KEY)}
function isSubExpanded(primary,store){return (store||readSubExpand())[primary]===true}
function setSubExpanded(primary,expanded){setGroupFlag(SUB_EXPAND_KEY,primary,expanded,livePrimaryKeys())}
function toggleSubExpanded(primary){const expanded=!isSubExpanded(primary);setSubExpanded(primary,expanded);renderPresenceList();return expanded}
function readOfflineExpand(){return readGroupStore(OFFLINE_EXPAND_KEY)}
function isOfflineExpanded(host,store){return (store||readOfflineExpand())[host]===true}
function setOfflineExpanded(host,expanded){setGroupFlag(OFFLINE_EXPAND_KEY,host,expanded,liveHostKeys())}
function toggleOfflineExpanded(host){const expanded=!isOfflineExpanded(host);setOfflineExpanded(host,expanded);renderPresenceList();return expanded}
function groupElementId(prefix,name,used){const safe=String(name||'').replace(/[^a-zA-Z0-9_-]+/g,'-').replace(/^-+|-+$/g,'')||'unknown';let id=prefix+'-'+safe,n=2;while(used.has(id)){id=prefix+'-'+safe+'-'+n;n+=1}used.add(id);return id}
function hostGroupId(host,used){return groupElementId('hostgrp',host,used)}
// Every collapsed header states how many records it is holding back \u2014 a chevron alone tells
// the operator nothing about what collapsing cost them.
function renderGroupCount(cls,count){return '<span class="'+cls+'" data-count="'+count+'">'+esc(String(count))+'</span>'}
function renderHostHead(host,expanded,rowsId,count){return '<div class="hosthead"><button class="hosttoggle" type="button" data-collapse-toggle data-host="'+escAttr(host)+'" aria-expanded="'+(expanded?'true':'false')+'" aria-controls="'+escAttr(rowsId)+'" aria-label="Toggle '+escAttr(host)+' agents"><span class="chev" aria-hidden="true">\u25be</span></button><span class="hostname">'+esc(host)+'</span>'+renderGroupCount('hostcount',count)+'</div>'}
function renderSubToggle(primary,count,expanded,rowsId){return '<button class="subtoggle" type="button" data-sub-toggle data-primary="'+escAttr(primary)+'" aria-expanded="'+(expanded?'true':'false')+'" aria-controls="'+escAttr(rowsId)+'" aria-label="Toggle '+count+' '+escAttr(primary)+' sub-agents"><span class="chev" aria-hidden="true">\u25be</span>'+renderGroupCount('subcount',count)+'</button>'}
function renderPrimaryPlaceholder(primary){return '<div class="pr placeholder" role="listitem"><span class="d off"></span><span class="agent-name">'+esc(primary)+'</span><span class="host">primary</span></div>'}
function renderChildRows(primary,subs){
  const ids=new Set(subs.map(p=>p.id)),byParent=new Map()
  for(const peer of sortedPresenceItems(subs)){
    const parent=ids.has(peer.parent_agent_id)?peer.parent_agent_id:primary
    if(!byParent.has(parent))byParent.set(parent,[])
    byParent.get(parent).push(peer)
  }
  const render=parent=>(byParent.get(parent)||[]).map(peer=>{
    const descendants=render(peer.id)
    return renderAgentRow(peer,'sub')+(descendants?'<div class="subrows">'+descendants+'</div>':'')
  }).join('')
  return render(primary)
}
// The primary row IS the sub-agent group header: the toggle is appended beside it rather
// than on a header line of its own, so collapsing sub-agents costs zero extra rows.
function renderPrimaryBlock(primary,group,expanded,usedIds){
  const head=group.primary?renderAgentRow(group.primary):renderPrimaryPlaceholder(primary)
  if(!group.subs.length)return head
  const rowsId=groupElementId('subgrp',primary,usedIds)
  const rows=expanded?renderChildRows(primary,group.subs):''
  return '<div class="subgrp'+(expanded?'':' collapsed')+'" data-primary="'+escAttr(primary)+'">'
    +'<div class="primary-row">'+head+renderSubToggle(primary,group.subs.length,expanded,rowsId)+'</div>'
    +'<div class="subrows" id="'+escAttr(rowsId)+'">'+rows+'</div></div>'
}
// Offline and stale records are the other unbounded axis, so they land in one collapsed
// bucket per host instead of being scattered through the live rows.
function renderOfflineBucket(host,offline,expanded,usedIds){
  if(!offline.length)return ''
  const rowsId=groupElementId('offgrp',host,usedIds)
  const rows=expanded?sortedPresenceItems(offline).map(p=>renderAgentRow(p,'bucketed')).join(''):''
  return '<div class="bucket'+(expanded?'':' collapsed')+'" data-offline-host="'+escAttr(host)+'">'
    +'<div class="buckethead"><button class="buckettoggle" type="button" data-offline-toggle data-host="'+escAttr(host)+'" aria-expanded="'+(expanded?'true':'false')+'" aria-controls="'+escAttr(rowsId)+'" aria-label="Toggle '+offline.length+' offline '+escAttr(host)+' records"><span class="chev" aria-hidden="true">\u25be</span></button><span class="bucketname">offline</span>'+renderGroupCount('bucketcount',offline.length)+'</div>'
    +'<div class="bucketrows" id="'+escAttr(rowsId)+'">'+rows+'</div></div>'
}
// Each record lands in exactly one group: offline first (bucket), then live records nested
// under their primary. That partition is what makes every header count exact.
function renderHostRows(agents,opts){
  const host=(opts&&opts.host)||'',usedIds=(opts&&opts.usedIds)||new Set(),autoExpand=!!(opts&&opts.autoExpand)
  const subStore=readSubExpand(),offlineStore=readOfflineExpand()
  const online=[],offline=[];for(const p of agents)(isOnlinePresence(p)?online:offline).push(p)
  const byPrimary=new Map();for(const p of sortedPresenceItems(online)){const primary=primaryForAgent(p);if(!byPrimary.has(primary))byPrimary.set(primary,{primary:null,subs:[]});const g=byPrimary.get(primary);if(primary===p.id)g.primary=p;else g.subs.push(p)}
  const blocks=[...byPrimary.entries()].sort((a,b)=>{const ao=presenceGroupOnline(a[1])?0:1,bo=presenceGroupOnline(b[1])?0:1;if(ao!==bo)return ao-bo;return a[0].localeCompare(b[0])})
    .map(([primary,g])=>renderPrimaryBlock(primary,g,autoExpand||isSubExpanded(primary,subStore),usedIds))
  blocks.push(renderOfflineBucket(host,offline,autoExpand||isOfflineExpanded(host,offlineStore),usedIds))
  return blocks.join('')
}
function renderPresenceGroups(items,opts){if(!items.length)return '<div class="pr" style="color:#7b8494">none</div>'
  const autoExpand=!!(opts&&opts.autoExpand)
  const collapseStore=readHostCollapse(),usedIds=new Set()
  const hosts=new Map();for(const p of items){const h=presenceHostKey(p);if(!hosts.has(h))hosts.set(h,[]);hosts.get(h).push(p)}
  const hostOrder=(opts&&opts.hostOrder)||[],horder=h=>{const i=hostOrder.indexOf(h);return i<0?hostOrder.length:i};
  return [...hosts.entries()].sort((a,b)=>{const d=horder(a[0])-horder(b[0]);return d!==0?d:a[0].localeCompare(b[0])}).map(([host,agents])=>{
    const expanded=autoExpand||!isHostCollapsed(host,collapseStore),rowsId=hostGroupId(host,usedIds)
    // A collapsed group emits NO rows: the build is skipped, not hidden, so a collapsed
    // sidebar is genuinely cheaper to repaint (every 12s, and on every search keystroke).
    // The .hostgrp.collapsed .hostrows{display:none} rule stays as belt-and-braces.
    // The empty rows container is kept so the header's aria-controls target still resolves.
    const rows=expanded?renderHostRows(agents,{host,usedIds,autoExpand}):''
    return '<div class="hostgrp'+(expanded?'':' collapsed')+'" role="group" aria-label="'+escAttr(host)+' agents" data-host="'+escAttr(host)+'">'+renderHostHead(host,expanded,rowsId,agents.length)+'<div class="hostrows" id="'+escAttr(rowsId)+'">'+rows+'</div></div>'
  }).join('')}
function metricValue(v){return v===null||v===undefined?'—':v}
function dashboardCells(stats,taskboard){const s=stats||{servers:0,online_agents:0,offline_agents:0,pms:0,teams:0,unmapped:0,messages:0,active_agents:0,tasks:null,open_tasks:null,done_tasks:null};
  const taskTitle=taskboard&&taskboard.enabled?'open '+metricValue(s.open_tasks)+' · done '+metricValue(s.done_tasks):(taskboard?.error||'disabled')
  return [
    ['SERVERS',s.servers,'Physical servers with online agents'],
    ['ONLINE',s.online_agents??s.agents??0,'Online agents'],
    ['OFFLINE',s.offline_agents??0,'Offline presence records'],
    ['AVAILABLE',s.available_workers??0,'Workers with truthful live admission capacity'],
    ['BUSY',s.busy_workers??0,'Workers with queued or active jobs'],
    ['ACTIVE JOBS',s.active_jobs??0,'Live active job count from worker lifecycle, not presence'],
    ['CAP UNKNOWN',s.unknown_capacity_workers??0,'Online legacy workers with no valid dynamic lifecycle'],
    ['PMs',s.pms,'Present PM agents'],
    ['TEAMS',s.teams,'Primary agents with sub-agents'],
    ['UNMAPPED',s.unmapped,'Online agents without a mapped server'],
    ['MSGS',s.messages,'Captured portal messages'],
    ['ACTIVE',s.active_agents,'Agents seen in captured messages'],
    ['TASKS',metricValue(s.open_tasks),'Taskboard '+taskTitle],
  ]}
async function loadFleet(){let r;try{r=await(await fetch('/api/fleet')).json()}catch{r={presence:[],stats:null}}
  childLaunchParents=new Set(Array.isArray(r.launch_parents)?r.launch_parents:[]);childLaunchWorkspace=r.launch_workspace||'';syncChildLaunchButton();
  fleetData=r;presenceList=r.presence||[];fleetStats=r.stats||null;renderPresenceList();if(active===HOME)renderDashboard(r)}
async function loadPresence(){return loadFleet()}
function openHome(){enterPortalView(HOME);closeNavOnMobile();stopQueueAuto();renderSidebar();renderDashboard(fleetData);setRecipientForActive(HOME);updateComposerState()}
let queueState=null,queueTimer=null,queueBusy=false
function stopQueueAuto(){if(queueTimer){clearInterval(queueTimer);queueTimer=null}}
function startQueueAuto(){stopQueueAuto();queueTimer=setInterval(()=>{if(active==='queue')loadQueueView()},10_000)}
async function fetchJson(path){const r=await fetch(path);const body=await r.json().catch(()=>null);if(!r.ok)throw new Error((body&&(body.error||body.message))||('http '+r.status));return body}
async function loadQueueView(){
  if(queueBusy)return;queueBusy=true
  try{
    // Each portal section gets its own bounded request: the terminal states
    // (done, failed, cancelled) must not starve behind running+queued >= 100
    // in a single all-states list.
    const [s,run,que,done,fail,canc]=await Promise.all([fetchJson('/api/oneshot/summary'),fetchJson('/api/oneshot/jobs?state=running&limit=100'),fetchJson('/api/oneshot/jobs?state=queued&limit=100'),fetchJson('/api/oneshot/jobs?state=done&limit=100'),fetchJson('/api/oneshot/jobs?state=failed&limit=100'),fetchJson('/api/oneshot/jobs?state=cancelled&limit=100')])
    const g={running:run.jobs||[],queued:que.jobs||[],recent:[].concat(done.jobs||[],fail.jobs||[],canc.jobs||[]).filter(x=>x.finished_at&&Date.now()-x.finished_at<=86400000).sort((a,b)=>(b.finished_at||0)-(a.finished_at||0)||(a.id<b.id?-1:1))}
    const shown=g.running.length+g.queued.length+g.recent.length
    const total=(run.total||0)+(que.total||0)+(done.total||0)+(fail.total||0)+(canc.total||0)
    queueState={s,g,trunc:run.truncated||que.truncated||done.truncated||fail.truncated||canc.truncated?'showing '+shown+' of '+total+' jobs (per-state limit 100)':null}
  }catch(e){
    queueState={error:(e&&e.message)||'queue view unreachable'}
  }finally{queueBusy=false}
  if(active==='queue')renderQueueView()
}
function qAgo(ms){ms=Math.max(0,Number(ms)||0);const s=Math.floor(ms/1000);if(s<60)return s+'s';const m=Math.floor(s/60);if(m<60)return m+'m';const h=Math.floor(m/60);if(h<48)return h+'h '+(m%60)+'m';return Math.floor(h/24)+'d '+(h%24)+'h'}
function qT(t){const d=new Date(Number(t)||0);return String(d.getHours()).padStart(2,'0')+':'+String(d.getMinutes()).padStart(2,'0')+':'+String(d.getSeconds()).padStart(2,'0')}
function qTarget(j){return j.pr&&j.repo?j.repo+'#'+j.pr:(j.prompt_file||j.repo||'—')}
function qPrLink(j,fu){const u=j.pr_url||((fu&&j.repo&&j.pr)?fu.replace(/\\/$/,'')+'/'+j.repo+'/pulls/'+j.pr:'');if(!u)return '';const h=safeHref(u);return h?' <a class="qpr" href="'+h+'" target="_blank" rel="noopener">PR</a>':''}
function openQueue(){enterPortalView('queue');closeNavOnMobile();stopQueueAuto();renderSidebar();$('#title').textContent='Oneshot Queue';$('#meta').textContent='read-only · auto-refresh 10s';setRecipientForActive('queue',[]);updateComposerState();loadQueueView();startQueueAuto()}
function setupQueueClicks(){const b=$('#openQueueBtn');if(b)b.onclick=()=>openQueue()}
function renderQueueView(){
  const el=$('#msgs');if(!el)return
  const q=queueState
  if(!q){el.innerHTML='<div class="empty">Loading oneshot queue…</div>';return}
  if(q.error){el.innerHTML='<div class="qerr"><div class="qe-title">Oneshot queue view unavailable</div><div>'+esc(q.error)+'</div><div class="qe-sub">read-only view · the portal needs PORTAL_ONESHOT_REDIS_URL (its own Redis, never the A2A bus)</div></div>';return}
  const s=q.s||{}
  const chips=Object.entries(s.states||{}).map(([k,v])=>'<span class="qchip'+(k==='failed'&&Number(v)?' warn':(k==='running'&&Number(v)?' ok':''))+'">'+k+'<span class="n">'+Number(v)+'</span></span>').join('')
  const strip='<div class="qstrip">'+chips+'<span class="qchip'+(s.lock&&s.lock.active?' ok':'')+'">'+(s.lock&&s.lock.active?'🔒 dispatcher':'lock open')+'</span><span class="qchip">results<span class="n">'+(s.results_stream_len??0)+'</span></span><span class="qchip">updated '+new Date(s.generated_at||Date.now()).toLocaleTimeString()+'</span></div>'
  const boxes=(s.aliases||[]).map(a=>{const hot=Number(a.running)>0;const holders=Object.entries(a.slots&&a.slots.holders||{}).map(([n,who])=>n+':'+who).join('  ');return '<div class="qbox"><div class="bh"><span class="bn">'+esc(a.alias)+'</span>'+(hot?'<span class="qstate running">running</span>':'')+'<span class="bc'+(hot?' hot':'')+'">'+Number(a.running)+'/'+Number(a.capacity)+'</span></div>'+(holders?'<div class="holders">'+esc(holders)+'</div>':'')+'</div>'}).join('')
  const g=q.g||{running:[],queued:[],recent:[]}
  const fu=s.forgejo_url||''
  const byBox=trs=>{const m={};for(const [x,t] of trs){(m[x.alias||'—']??=[]).push(t)}return Object.keys(m).sort().map(alias=>'<tr class="qgrp"><td colspan="7"><span class="qboxname">'+esc(alias)+'</span></td></tr>'+m[alias].join('')).join('')}
  const runHead='<tr><th>job</th><th>kind</th><th>target</th><th>head</th><th>started</th><th>running for</th><th>prio</th></tr>'
  const runRows=list=>list.map(x=>[x,'<tr><td class="mono">'+esc(x.id.slice(0,19))+'</td><td>'+esc(x.kind)+'</td><td>'+esc(qTarget(x))+'</td><td class="mono">'+esc(x.head||'')+'</td><td>'+qT(x.started_at)+'</td><td>'+qAgo(x.age_ms)+'</td><td>'+Number(x.priority)+'</td></tr>'])
  const queHead='<tr><th>#</th><th>kind</th><th>target</th><th>head</th><th>queued at</th><th>waiting</th><th>prio</th></tr>'
  const queRows=list=>list.map((x,i)=>[x,'<tr><td>'+(i+1)+'</td><td>'+esc(x.kind)+'</td><td>'+esc(qTarget(x))+'</td><td class="mono">'+esc(x.head||'')+'</td><td>'+qT(x.created_at)+'</td><td>'+qAgo(x.age_ms)+'</td><td>'+Number(x.priority)+'</td></tr>'])
  const recHead='<tr><th>state</th><th>target</th><th>head</th><th>verdict</th><th>finished</th><th>duration</th><th>exit</th></tr>'
  const recRows=list=>list.map(x=>[x,'<tr><td><span class="qstate '+x.state+'">'+x.state+'</span>'+qPrLink(x,fu)+'</td><td>'+esc(qTarget(x))+'</td><td class="mono">'+esc(x.head||'')+'</td><td>'+esc(x.verdict||x.status||'')+'</td><td>'+qT(x.finished_at)+'</td><td>'+qAgo(x.duration_ms)+'</td><td class="mono">'+(x.exit==null?'':x.exit)+'</td></tr>'])
  const section=(title,list,head,rows)=>list.length?'<div class="qsec"><h3>'+title+'</h3><span class="cnt">'+list.length+'</span></div><table class="qtbl"><thead>'+head+'</thead><tbody>'+byBox(rows(list))+'</tbody></table>':'<div class="qsec"><h3>'+title+'</h3><span class="cnt">0</span></div><div class="qtrunc">none</div>'
  const trunc=q.trunc?'<div class="qtrunc">'+q.trunc+'</div>':''
  el.innerHTML='<div class="qwrap">'+strip+'<div class="qboxes">'+boxes+'</div>'+section('Running',g.running,runHead,runRows)+section('Queued',g.queued,queHead,queRows)+section('Recent 24h',g.recent,recHead,recRows)+trunc+'</div>'
}
function renderDashboard(data){const el=$('#msgs');if(!el)return;const d=data||{stats:fleetStats,presence:presenceList,servers:[],teams:[],activity:{agents:[],trend:[]},taskboard:null};const s=d.stats||{};
  $('#title').textContent='Fleet Dashboard';$('#meta').textContent=(s.online_agents??s.agents??0)+' online · '+metricValue(s.messages)+' messages'
  const taskNote=d.taskboard&&d.taskboard.enabled?'Taskboard project '+d.taskboard.project_id:'Tasks disabled: '+(d.taskboard?.error||'missing token')
  el.innerHTML='<div class="dash"><div class="dash-head"><div><div class="dash-title">Fleet Dashboard</div><div class="dash-sub">'+esc(taskNote)+'</div></div></div>'+
    '<div class="dash-grid">'+dashboardCells(s,d.taskboard).map(([k,v,title])=>'<div class="dash-card'+(k==='UNMAPPED'&&Number(v)>0?' warn':'')+'" title="'+escAttr(title)+'"><span class="num">'+esc(metricValue(v))+'</span><span class="lab">'+esc(k)+'</span></div>').join('')+'</div>'+
    '<div class="dash-panels">'+
      '<div class="panel"><h3>Message volume</h3>'+messageVolumeSvg(d.activity?.trend||[])+'</div>'+
      '<div class="panel"><h3>Agent activity</h3>'+agentActivitySvg(d.activity?.agents||[])+'</div>'+
      '<div class="panel"><h3>Online / offline</h3>'+onlineOfflineSvg(s.online_agents??s.agents??0,s.offline_agents??0)+'</div>'+
    '</div>'+
    '<div class="dash-panels">'+
      '<div class="panel"><h3>Per-server breakdown</h3>'+serverRows(d.servers||[],d.presence||[])+'</div>'+
      '<div class="panel"><h3>Per-team breakdown</h3>'+teamRows(d.teams||[])+'</div>'+
      '<div class="panel"><h3>Most active agents</h3>'+activityRows(d.activity?.agents||[])+'</div>'+
      '<div class="panel"><h3>Profile metadata</h3>'+profileRows(d.presence||[])+'</div>'+
      '<div class="panel"><h3>App versions</h3>'+appRows(d.presence||[])+'</div>'+
    '</div></div>'}
function messageVolumeSvg(trend){const rows=trend&&trend.length?trend:[];const vals=rows.map(x=>Number(x.messages)||0),max=Math.max(1,...vals),w=360,h=150,p=18,base=h-24,innerW=w-p*2,innerH=94;
  const pts=vals.map((v,i)=>[p+(rows.length<2?innerW/2:i*(innerW/(rows.length-1))),base-(v/max)*innerH]);const path=pts.map((p,i)=>(i?'L':'M')+p[0].toFixed(1)+' '+p[1].toFixed(1)).join(' ');const area=pts.length?'M '+p+' '+base+' '+path.slice(1)+' L '+(w-p)+' '+base+' Z':'';
  const labels=rows.map((r,i)=>i%3===0?'<text x="'+(p+i*(innerW/Math.max(1,rows.length-1))).toFixed(1)+'" y="144" text-anchor="middle">'+esc(r.label||'')+'</text>':'').join('')
  return '<svg class="chart" viewBox="0 0 '+w+' '+h+'" role="img" aria-label="Message volume trend"><path class="grid" d="M'+p+' '+base+'H'+(w-p)+'M'+p+' '+(base-innerH/2)+'H'+(w-p)+'M'+p+' '+(base-innerH)+'H'+(w-p)+'"></path><path class="fill" d="'+area+'"></path><path class="line" d="'+path+'"></path>'+labels+'<text x="'+(w-p)+'" y="14" text-anchor="end">'+max+' max</text></svg>'}
function agentActivitySvg(agents){const rows=(agents||[]).slice(0,8),max=Math.max(1,...rows.map(a=>Number(a.messages)||0)),w=360,h=150,p=18,barH=10,gap=7;
  const bars=rows.map((a,i)=>{const y=18+i*(barH+gap),bw=Math.max(2,(Number(a.messages)||0)/max*(w-142));return '<text x="'+p+'" y="'+(y+9)+'">'+esc(shortName(a.id,18))+'</text><rect class="mutbar" x="128" y="'+y+'" width="'+bw.toFixed(1)+'" height="'+barH+'" rx="3"></rect><text x="'+(w-p)+'" y="'+(y+9)+'" text-anchor="end">'+esc(a.messages)+'</text>'}).join('')
  return '<svg class="chart" viewBox="0 0 '+w+' '+h+'" role="img" aria-label="Agent activity">'+(rows.length?bars:'<text x="'+(w/2)+'" y="'+(h/2)+'" text-anchor="middle">No captured activity yet</text>')+'</svg>'}
function onlineOfflineSvg(online,offline){online=Number(online)||0;offline=Number(offline)||0;const total=Math.max(1,online+offline),ow=260*online/total,fw=260*offline/total;
  return '<svg class="chart" viewBox="0 0 360 150" role="img" aria-label="Online offline split"><text x="18" y="30">Online</text><text x="342" y="30" text-anchor="end">'+online+'</text><rect x="18" y="44" width="260" height="18" rx="5" fill="#11151d"></rect><rect class="bar" x="18" y="44" width="'+ow.toFixed(1)+'" height="18" rx="5"></rect><text x="18" y="94">Offline</text><text x="342" y="94" text-anchor="end">'+offline+'</text><rect x="18" y="108" width="260" height="18" rx="5" fill="#11151d"></rect><rect class="offbar" x="18" y="108" width="'+fw.toFixed(1)+'" height="18" rx="5"></rect></svg>'}
function serverRows(servers,presence){if(!servers.length)return '<div class="dash-empty">No online servers</div>';const max=Math.max(1,...servers.map(s=>Number(s.agents)||0));return '<div class="rows">'+servers.map(s=>{const agents=(presence||[]).filter(p=>p.online&&p.logical_host===s.logical_host).map(p=>p.id).sort().join(', ');return '<div class="row" title="'+escAttr(agents)+'"><div class="row-main"><div class="row-name">'+esc(s.label||s.logical_host)+'</div><div class="row-meta">'+esc((s.pms||0)+' PMs · '+(s.teams||0)+' teams')+'</div><div class="mini"><span style="width:'+((Number(s.agents)||0)/max*100).toFixed(1)+'%"></span></div></div><div class="row-num">'+esc(s.agents)+'</div></div>'}).join('')+'</div>'}
function teamRows(teams){if(!teams.length)return '<div class="dash-empty">No sub-agent teams online</div>';const max=Math.max(1,...teams.map(t=>Number(t.agents)||0));return '<div class="rows">'+teams.map(t=>'<div class="row"><div class="row-main"><div class="row-name">'+esc(t.primary_id)+'</div><div class="row-meta">'+esc(t.logical_host+' · '+(t.primary_present?'primary online':'primary missing')+' · '+t.sub_agents+' sub-agents')+'</div><div class="mini"><span style="width:'+((Number(t.agents)||0)/max*100).toFixed(1)+'%"></span></div></div><div class="row-num">'+esc(t.agents)+'</div></div>').join('')+'</div>'}
function activityRows(agents){const rows=(agents||[]).slice(0,7);if(!rows.length)return '<div class="dash-empty">No captured activity yet</div>';const max=Math.max(1,...rows.map(a=>Number(a.messages)||0));return '<div class="rows">'+rows.map(a=>'<div class="row"><div class="row-main"><div class="row-name">'+esc(a.id)+'</div><div class="row-meta">last seen '+esc(ago(a.last_t))+' ago</div><div class="mini"><span style="width:'+((Number(a.messages)||0)/max*100).toFixed(1)+'%"></span></div></div><div class="row-num">'+esc(a.messages)+'</div></div>').join('')+'</div>'}
function profileRows(presence){const rows=(presence||[]).filter(p=>p.profile).sort((a,b)=>String(a.id).localeCompare(String(b.id))).slice(0,8);if(!rows.length)return '<div class="dash-empty">No loaded profiles</div>';return '<div class="rows">'+rows.map(p=>{const pr=p.profile||{},main=pr.role||pr.profile_id||'profile',meta=['id '+(pr.profile_id||'—'),pr.revision?'rev '+pr.revision:'rev —',pr.source?'src '+pr.source:'src —',pr.soul_bytes!==undefined?pr.soul_bytes+' bytes':'bytes —'].join(' · ');return '<div class="row"><div class="row-main"><div class="row-name">'+esc(p.id)+' · '+esc(main)+'</div><div class="row-meta">'+esc(meta)+'</div></div><div class="row-num">'+esc(pr.role||'')+'</div></div>'}).join('')+'</div>'}
function appRows(presence){const rows=(presence||[]).filter(p=>p.app||p.product_version||p.protocol_version).sort((a,b)=>String(a.id).localeCompare(String(b.id))).slice(0,8);if(!rows.length)return '<div class="dash-empty">No app metadata yet</div>';return '<div class="rows">'+rows.map(p=>{const a=p.app||{},img=a.image||{},image=img.tag||img.digest||img.name||'',meta=[a.name||p.product||'alloyium',a.revision?'rev '+a.revision:'',image?'image '+image:'','proto '+(p.protocol_version||'baseline')].filter(Boolean).join(' · ');return '<div class="row"><div class="row-main"><div class="row-name">'+esc(p.id)+'</div><div class="row-meta">'+esc(meta)+'</div></div><div class="row-num">'+esc(a.version||p.product_version||'')+'</div></div>'}).join('')+'</div>'}
function shortName(s,n){s=String(s||'');return s.length>n?s.slice(0,n-3)+'...':s}
  async function loadSendStatus(){let r;try{r=await(await fetch('/api/send-status')).json()}catch{r={send:{enabled:false,error:'offline'}}}
    sendReady=!!(r.send?.queue_enabled||r.send?.enabled);portalAgent=r.send?.agent_id||'';updateComposerState(r.send?.error||'send disabled')}
  async function loadLangChainStatus(){let r;try{r=await(await fetch('/api/langchain/status')).json()}catch{r={langchain:{ready:false,error:'offline',model:''}}}
    langchainReady=!!r.langchain?.ready;langchainError=r.langchain?.error||'';langchainModel=r.langchain?.model||'';updateComposerState()}
  function updateComposerState(sendError='send disabled'){renderComposerBar();const b=$('#sendBtn'),s=$('#sendState');if(!b||!s)return;
    if(isLangChainChannel()){b.disabled=!langchainReady;s.className='sendstate'+(langchainReady?' ok idle':' err');s.textContent=langchainReady?'langchain '+langchainModel:(langchainError||'langchain disabled');return}
    b.disabled=!sendReady
    if(sendReady&&sendStatuses.size){renderSendStatus();return}
    s.className=sendReady?'sendstate ok idle':'sendstate err'
    s.textContent=sendReady?'via '+portalAgent:sendError
  }
  function preferredInitialChannel(){return chans.find(c=>c.kind==='dm'&&c.name!=='@'+portalAgent)||chans.find(c=>c.kind==='topic')||chans.find(c=>c.name!=='@'+portalAgent)||chans[0]}
  function renderSidebar(){const home=$('#homeBtn');if(home){const current=active===HOME;home.classList.toggle('active',current);if(current)home.setAttribute('aria-current','page');else home.removeAttribute('aria-current')}const inbox=$('#openInboxBtn');if(inbox){const current=active==='inbox';inbox.classList.toggle('active',current);if(current)inbox.setAttribute('aria-current','page');else inbox.removeAttribute('aria-current')}const q=$('#openQueueBtn');if(q){const current=active==='queue';q.classList.toggle('active',current);if(current)q.setAttribute('aria-current','page');else q.removeAttribute('aria-current')}document.querySelectorAll('#presence button[data-agent]').forEach(b=>{const current=active==='@'+b.dataset.agent;b.classList.toggle('active',current);if(current)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current')});paintInto($('#channels'),chans.map(c=>{
    const marker=c.kind==='topic'?'#':(c.kind==='local'?'ai':'');return '<div class="ch'+(c.name===active?' active':'')+'" data-ch="'+escAttr(c.name)+'">'+
    '<span class="h">'+marker+'</span><span class="n">'+esc(c.name)+'</span><span class="c">'+c.count+'</span></div>'}).join(''))}
  function scheduleSidebarRender(){if(!sidebarFrame)sidebarFrame=requestAnimationFrame(flushSidebarRender)}
  function flushSidebarRender(){sidebarFrame=0;renderSidebar()}
  function withViewLimit(path){return path+(path.includes('?')?'&':'?')+'limit='+CHANNEL_VIEW_LIMIT}
  function clearActiveMessageBatch(){if(flushActiveTimer)cancelAnimationFrame(flushActiveTimer);flushActiveTimer=0;pendingActiveMsgs=[]}
  function enterPortalView(name){closeComposerPopovers();active=name;syncChildLaunchButton();portalViewGeneration++;clearActiveMessageBatch();currentMsgIds=new Set();currentMsgsView='';return portalViewGeneration}
  async function open_(name){const view=enterPortalView(name);closeNavOnMobile();stopQueueAuto();renderSidebar();
    $('#title').textContent=isLangChainChannel(name)?'LangChain Agent':((name[0]==='@'?'':'# ')+name);setRecipientForActive(name,[]);updateComposerState();render([]);
    const baseline=portalHistoryBaseline();
    try{
      const r=await readPortalHistory(activePath())
      if(view!==portalViewGeneration)return
      // Only our own inbox needs history to infer a peer. Keep any explicit choice.
      if(name==='@'+portalAgent&&!$('#sendTo').value){setRecipientForActive(name,r);updateComposerState()}
      mergePortalHistory(r,baseline)
      void loadPresence().catch(()=>{})
    }catch{if(view===portalViewGeneration)setRealtime('warn','Waiting for history')}
  }
  function setRecipientForActive(name=active,msgs=[]){if(!name)return;let target=name[0]==='@'?name:'#'+name;
    const sendTo=$('#sendTo'),sendType=$('#sendType'),mode=$('#sendMode'),enc=$('#sendEncryption'),reset=$('#resetContextBtn')
    if(name===HOME||name==='queue'){
      if(!sendTo.disabled)return
      target=''
    }
    const local=isLangChainChannel(name);sendTo.disabled=local;sendType.disabled=local;mode.disabled=local;if(enc)enc.disabled=local;reset.disabled=local
    if(local){sendTo.value='langchain-agent';return}
    if(name==='inbox'){sendTo.value='@'+inboxAgent;return}
    if(name==='@'+portalAgent){const m=[...msgs].reverse().find(x=>(x.from&&x.from!==portalAgent)||(x.to&&x.to!==portalAgent));const peer=m?(m.from!==portalAgent?m.from:m.to):'';target=peer?'@'+peer:''}
    sendTo.value=target}
function renderMsgHtml(m){const fb=fmtBody(m);const type=String(m.type||'msg');const cls=type.replace(/[^a-z0-9_-]/gi,'')||'msg';return '<div class="m" data-mid="'+escAttr(m.id||'')+'">'+
   '<div class="av" style="background:'+color(m.from)+'">'+esc(initials(m.from))+'</div>'+
   '<div class="mb"><div class="mh"><span class="who" style="color:'+color(m.from)+'">'+esc(m.from)+'</span>'+
   '<span class="badge '+cls+'">'+esc(type)+'</span>'+(m.to&&m.to[0]!=='t'&&m.kind==='dm'?'<span class="arrow">→ '+esc(m.to)+'</span>':'')+
   (m.thread?'<span class="thr">#'+esc(m.thread)+'</span>':'')+'<span class="ts">'+new Date(m.t).toLocaleTimeString()+'</span></div>'+
	   '<div class="body'+(fb.code?' code':'')+(fb.rendered?' rendered':'')+'">'+(fb.rendered?markdown(fb.text):esc(fb.text))+'</div></div></div>'}
function render(msgs){currentMsgsView=active;currentMsgs=(msgs||[]).slice(-MAX_DOM_MESSAGES);currentMsgIds=new Set(currentMsgs.map(m=>m.id).filter(Boolean));const el=$('#msgs');if(!currentMsgs.length){$('#meta').textContent='0 messages';el.innerHTML='<div class="empty">No messages yet</div>';return}
  $('#meta').textContent=currentMsgs.length+' messages'
  el.innerHTML=currentMsgs.map(renderMsgHtml).join('')
	  el.scrollTop=el.scrollHeight}
function queueActiveMessage(m){if(!m||!m.id)return;if(currentMsgIds.has(m.id)){const i=currentMsgs.findIndex(x=>x.id===m.id);if(i>=0){currentMsgs[i]=m;const node=document.querySelector('[data-mid="'+CSS.escape(String(m.id))+'"]');if(node)node.outerHTML=renderMsgHtml(m)}return}pendingActiveMsgs.push(m);currentMsgIds.add(m.id);if(!flushActiveTimer)flushActiveTimer=requestAnimationFrame(flushActiveMessages)}
function flushActiveMessages(){flushActiveTimer=0;const el=$('#msgs');if(!el)return;const batch=pendingActiveMsgs.splice(0,pendingActiveMsgs.length);if(!batch.length)return;const stick=el.scrollTop+el.clientHeight>el.scrollHeight-64;currentMsgs=currentMsgs.concat(batch).slice(-MAX_DOM_MESSAGES);if(el.querySelector('.empty'))el.innerHTML='';el.insertAdjacentHTML('beforeend',batch.map(renderMsgHtml).join(''));while(el.children.length>MAX_DOM_MESSAGES&&el.firstElementChild)el.removeChild(el.firstElementChild);$('#meta').textContent=currentMsgs.length+' messages';if(stick)el.scrollTop=el.scrollHeight}
	function esc(s){return String(s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))}
	function escAttr(s){return esc(s).replace(/"/g,'&quot;')}
	function safeHref(raw){try{const u=new URL(String(raw||'').trim().replace(/[\\u0000-\\u001f\\s]/g,''),location.origin);return /^(https?:|mailto:)$/i.test(u.protocol)?u.href:''}catch{return ''}}
	function inlineMd(s){const slots=[];let text=String(s)
	  const put=h=>'\\u0000'+(slots.push(h)-1)+'\\u0000'
	  text=text.replace(/\`([^\`]+)\`/g,(_,c)=>put('<code>'+esc(c)+'</code>'))
	  text=text.replace(/\\[([^\\]\\n]+)\\]\\(([^)\\s]+)(?:\\s+["'][^"']*["'])?\\)/g,(_,label,href)=>{const safe=safeHref(href);return safe?put('<a href="'+escAttr(safe)+'" target="_blank" rel="noopener noreferrer">'+inlineMd(label)+'</a>'):label})
	  text=esc(text)
	    .replace(/\\*\\*([^*]+)\\*\\*/g,'<strong>$1</strong>')
	    .replace(/__([^_]+)__/g,'<strong>$1</strong>')
	    .replace(/(^|[^*])\\*([^*\\n]+)\\*/g,'$1<em>$2</em>')
	    .replace(/(^|[^_])_([^_\\n]+)_/g,'$1<em>$2</em>')
	  return text.replace(/\\u0000(\\d+)\\u0000/g,(_,i)=>slots[Number(i)]||'')}
	function markdown(src){const lines=String(src||'').replace(/\\r\\n?/g,'\\n').split('\\n');let out=[],para=[],list='',code=null,quote=[]
	  const closeList=()=>{if(list){out.push('</'+list+'>');list=''}}
	  const flushPara=()=>{if(!para.length)return;closeList();out.push('<p>'+inlineMd(para.join('\\n')).replace(/\\n/g,'<br>')+'</p>');para=[]}
	  const flushQuote=()=>{if(!quote.length)return;flushPara();closeList();out.push('<blockquote>'+inlineMd(quote.join('\\n')).replace(/\\n/g,'<br>')+'</blockquote>');quote=[]}
	  const openList=t=>{flushPara();flushQuote();if(list&&list!==t)closeList();if(!list){list=t;out.push('<'+t+'>')}}
	  const tableAt=i=>i+1<lines.length&&/\\|/.test(lines[i]||'')&&/^\\s*\\|?\\s*:?-{3,}:?\\s*(\\|\\s*:?-{3,}:?\\s*)+\\|?\\s*$/.test(lines[i+1]||'')
	  const cells=line=>line.trim().replace(/^\\||\\|$/g,'').split('|').map(x=>x.trim())
	  for(let i=0;i<lines.length;i++){const line=lines[i]
	    let m=line.match(/^\\s*(\\x60\\x60\\x60|~~~)\\s*([\\w.-]+)?\\s*$/);if(m){if(code){out.push('<pre><code>'+esc(code.lines.join('\\n'))+'</code></pre>');code=null}else{flushPara();flushQuote();closeList();code={lines:[]}};continue}
	    if(code){code.lines.push(line);continue}
	    if(!line.trim()){flushPara();flushQuote();closeList();continue}
	    if(tableAt(i)){flushPara();flushQuote();closeList();const head=cells(lines[i]),rows=[];i+=2;while(i<lines.length&&/\\|/.test(lines[i])&&lines[i].trim()){rows.push(cells(lines[i]));i++}i--;out.push('<table><thead><tr>'+head.map(c=>'<th>'+inlineMd(c)+'</th>').join('')+'</tr></thead><tbody>'+rows.map(r=>'<tr>'+r.map(c=>'<td>'+inlineMd(c)+'</td>').join('')+'</tr>').join('')+'</tbody></table>');continue}
	    m=line.match(/^(#{1,4})\\s+(.+)$/);if(m){flushPara();flushQuote();closeList();out.push('<h'+m[1].length+'>'+inlineMd(m[2].trim())+'</h'+m[1].length+'>');continue}
	    m=line.match(/^>\\s?(.*)$/);if(m){flushPara();closeList();quote.push(m[1]);continue}
	    m=line.match(/^\\s*[-*+]\\s+(.+)$/);if(m){openList('ul');out.push('<li>'+inlineMd(m[1])+'</li>');continue}
	    m=line.match(/^\\s*\\d+[.)]\\s+(.+)$/);if(m){openList('ol');out.push('<li>'+inlineMd(m[1])+'</li>');continue}
	    if(quote.length)flushQuote();para.push(line)}
	  if(code)out.push('<pre><code>'+esc(code.lines.join('\\n'))+'</code></pre>');flushPara();flushQuote();closeList();return out.join('')}
	function normalizedTarget(v){const raw=(v||'').trim().toLowerCase();if(!raw)return '';if(raw[0]==='@')return raw.slice(1);if(raw[0]==='#')return 'topic:'+raw.slice(1);return raw}
function channelForTarget(v){const t=normalizedTarget(v);if(!t||t===portalAgent)return '';return t.startsWith('topic:')?t.slice(6):'@'+t}
function shortSendId(id){id=String(id||'');return id.length>18?id.slice(0,9)+'...'+id.slice(-6):id}
function sendStatusText(x){if(!x)return '';if(x.status==='reply')return 'replied';if(x.status==='timeout')return 'no reply yet';if(x.status==='accepted')return 'published';if(x.status==='retrying')return 'retrying';if(x.status==='failed')return 'failed';if(x.status==='sent')return 'sent';return 'queued'}
function rememberSendStatus(p,eventType){if(!p||!p.send_id)return;if(!sendStatuses.has(p.send_id))sendStatusAck=false;sendStatuses.set(p.send_id,{id:p.send_id,bus_id:p.bus_id||'',status:p.status||'queued',event_type:eventType||'',error:p.error||'',ts:Date.now()});while(sendStatuses.size>20){const k=sendStatuses.keys().next().value;sendStatuses.delete(k)}renderSendStatus()}
function renderSendStatus(){
  const state=$('#sendState')
  if(!state)return
  const rows=[...sendStatuses.values()].slice(-3)
  const failed=rows.some(x=>x.status==='failed')
  const warning=rows.some(x=>x.status==='retrying'||x.status==='timeout')
  state.className='sendstate '+(failed?'err':warning?'warn':'ok')+(!failed&&sendStatusAck?' idle':'')
  state.textContent=rows.map(x=>shortSendId(x.id)+' '+sendStatusText(x)).join(' | ')
}
  async function sendNow(){if(isLangChainChannel())return sendLangChainNow();if(!sendReady)return;const body=$('#sendBody').value;if(!body.trim())return;
    const target=chatContextTarget($('#sendTo').value),originView=active
    const payload={to:$('#sendTo').value,type:$('#sendType').value,send_mode:$('#sendMode').value,direct_encryption:$('#sendEncryption').value,chat_context:target?chatContexts[target]:undefined,body}
  const btn=$('#sendBtn'),state=$('#sendState');state.className='sendstate';state.textContent='queueing';
  const next=channelForTarget(payload.to);if(!next){state.className='sendstate err';state.textContent='choose another agent; this portal sends as '+portalAgent;btn.disabled=!sendReady;return}
  $('#sendBody').value='';growSendBody();
  let out;try{const r=await fetch('/api/send',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload)});out=await r.json()}catch(e){out={ok:false,error:String(e)}}
  if(out.ok){
    rememberSendStatus({send_id:out.send_id||out.id,status:out.status||'queued'},'portal.send.queued.v1')
    if($('#sendTo').value===payload.to)closeComposerPopovers()
    setTimeout(()=>{if(active===originView&&$('#sendTo').value===payload.to)open_(next)},300)
    setTimeout(loadChannels,700)
  }
    else{if(!$('#sendBody').value)$('#sendBody').value=body;growSendBody();state.className='sendstate err';state.textContent=out.error+(out.detail?': '+out.detail:'')}
    btn.disabled=!sendReady}
  async function sendLangChainNow(){const body=$('#sendBody').value;if(!body.trim())return;const btn=$('#sendBtn'),state=$('#sendState');btn.disabled=true;state.className='sendstate';state.textContent='thinking';
    let out;try{const r=await fetch('/api/langchain/chat',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({body})});out=await r.json()}catch(e){out={ok:false,error:String(e)}}
    if(out.messages)render(out.messages);if(out.ok){$('#sendBody').value='';growSendBody();closeComposerPopovers();state.className='sendstate ok';state.textContent='answered';setTimeout(loadChannels,300)}
    else{state.className='sendstate err';state.textContent=out.error||out.reply||'langchain failed';if(out.status){langchainReady=!!out.status.ready;langchainError=out.status.error||langchainError}}
    btn.disabled=!langchainReady}
$('#sendBtn').onclick=sendNow
$('#resetContextBtn').onclick=resetChatContext
  function activePath(){return withViewLimit(isLangChainChannel()?'/api/langchain/messages':(active&&active[0]==='@'?'/api/dm/'+encodeURIComponent(active.slice(1)):'/api/channels/'+encodeURIComponent(active)))}
  function messageTouchesActive(d){if(!active||active==='inbox'||active==='queue')return false;if(d.channel===active)return true;if(active[0]!=='@')return false;const peer=active.slice(1);const m=d.message||{};return d.channel==='@'+portalAgent&&m.from===peer}
function scheduleChannelRefresh(delay=1200){if(channelRefreshTimer)return;channelRefreshTimer=setTimeout(()=>{channelRefreshTimer=0;loadChannels()},delay)}
function setRealtime(state,label){const el=$('#rtStatus');if(!el)return;el.className='rt'+(state==='ok'?'':state==='warn'?' warn':' bad');el.textContent=label}
function setupAppearance(){
  const key='a2a.portal.appearance',media=matchMedia('(prefers-color-scheme: dark)');
  const menu=$('#themeMenu'),button=$('#themeButton'),choices=Array.from(menu.querySelectorAll('[data-theme-choice]'));
  const labels={system:'System',light:'Light',dark:'Dark'};
  let choice=localStorage.getItem(key)||'system';
  if(!Object.hasOwn(labels,choice))choice='system';
  const apply=()=>{
    document.documentElement.dataset.theme=choice==='system'?(media.matches?'dark':'light'):choice;
    button.setAttribute('aria-label','Appearance ('+labels[choice]+')');
    for(const item of choices)item.setAttribute('aria-pressed',String(item.dataset.themeChoice===choice));
  };
  const close=(focus=false)=>{menu.hidden=true;button.setAttribute('aria-expanded','false');if(focus)button.focus()};
  apply();media.addEventListener('change',apply);
  button.onclick=()=>{if(!menu.hidden){close();return}menu.hidden=false;button.setAttribute('aria-expanded','true');menu.querySelector('[aria-pressed="true"]').focus()};
  for(const item of choices)item.onclick=()=>{choice=item.dataset.themeChoice;localStorage.setItem(key,choice);apply();close(true)};
  document.addEventListener('click',e=>{if(!menu.hidden&&!menu.contains(e.target)&&!button.contains(e.target))close()});
  document.addEventListener('keydown',e=>{if(e.key==='Escape'&&!menu.hidden)close(true)});
}
async function readPortalHistory(path){const response=await fetch(path,{cache:'no-store'});if(!response.ok)throw new Error('History unavailable');const data=await response.json();return Array.isArray(data.messages)?data.messages:[]}
function portalHistoryBaseline(){return new Map(currentMsgsView===active?currentMsgs.map(m=>[m.id,m]):[])}
function mergePortalHistory(history,baseline){
  const el=$('#msgs'),before=el.getBoundingClientRect().top;
  const following=el.scrollHeight-el.scrollTop-el.clientHeight<=64;
  const anchor=following?null:Array.from(el.children).find(node=>node.dataset.mid&&node.getBoundingClientRect().bottom>before);
  const anchorOffset=anchor?anchor.getBoundingClientRect().top-before:0;
  const scrollTop=el.scrollTop;
  const merged=new Map();
  if(currentMsgsView===active)for(const m of currentMsgs)if(m.id)merged.set(m.id,m);
  for(const m of history)if(m.id&&(!merged.has(m.id)||baseline.get(m.id)===merged.get(m.id)))merged.set(m.id,m);
  for(const m of pendingActiveMsgs)if(m.id)merged.set(m.id,m);
  clearActiveMessageBatch();
  render(Array.from(merged.values()).sort((a,b)=>epochMs(a.t||a.ts)-epochMs(b.t||b.ts)));
  if(!following){const node=anchor?el.querySelector('[data-mid="'+CSS.escape(anchor.dataset.mid)+'"]'):null;el.scrollTop=node?el.scrollTop+node.getBoundingClientRect().top-before-anchorOffset:scrollTop}
}
async function refreshPortalView(){
  if(active==='inbox'){if(inboxAuthorized)await loadInboxMessages(true,true);return}
  if(!active||active===HOME||active==='queue')return;
  const read=++portalViewRead,view=portalViewGeneration,baseline=portalHistoryBaseline();
  try{const messages=await readPortalHistory(activePath());if(read===portalViewRead&&view===portalViewGeneration)mergePortalHistory(messages,baseline)}catch{}
}
function schedulePortalRecovery(restart=false){
  if(document.visibilityState==='hidden')return;
  portalRestartQueued=portalRestartQueued||restart;
  if(portalRecoveryTimer)return;
  portalRecoveryTimer=setTimeout(()=>{
    portalRecoveryTimer=0;
    const reconnect=portalRestartQueued;portalRestartQueued=false;
    if(document.visibilityState==='hidden')return;
    if(reconnect)connectPortalEvents();
    void refreshPortalView();
  },120);
}
function rememberPortalSeq(seq){const n=Number(seq);if(Number.isFinite(n)&&n>portalEventSeq){portalEventSeq=Math.trunc(n);localStorage.setItem('a2a.portal.eventSeq',String(portalEventSeq))}}
function portalEventMessage(e){const p=e.payload||{},channel=p.channel||e.resource?.id||'',kind=p.kind||(String(channel).startsWith('@')?'dm':'topic');return {id:p.id||String(e.seq),channel,kind,from:p.from||'',to:p.to||'',type:p.type||'msg',thread:p.thread||undefined,corr:p.corr||undefined,ts:p.ts||e.ts,body:p.body||'',rendered_body:p.rendered_body,t:epochMs(p.t||p.ts||e.ts)}}
function applyPortalSnapshot(e){const p=e.payload||{};if(Array.isArray(p.channels)){chans=p.channels.map(c=>({name:c.name,kind:String(c.name||'').startsWith('@')?'dm':'topic',count:c.count||0,lastT:epochMs(c.last_ts),lastFrom:c.last_from||''}));scheduleSidebarRender()}scheduleChannelRefresh(0);loadPresence()}
function applySendLifecycleEvent(e){const p=e&&e.payload;if(!p||!p.send_id)return;rememberSendStatus(p,e.event_type)}
function isSendLifecycleEvent(t){return t==='portal.send.queued.v1'||t==='portal.send.accepted.v1'||t==='portal.send.progress.v1'||t==='portal.send.completed.v1'||t==='portal.send.timeout.v1'||t==='portal.send.failed.v1'}
function applyPortalEvent(e){
  const type=e.event_type;
  if(type!=='portal.heartbeat.v1'&&type!=='portal.resync.required.v1')rememberPortalSeq(e.seq);
  setRealtime('ok','Live');
  if(type==='portal.snapshot.v1'){applyPortalSnapshot(e);return}
  if(type==='portal.resync.required.v1'){
    schedulePortalRecovery();
    scheduleChannelRefresh(0);loadPresence();return;
  }
  if(isSendLifecycleEvent(type)){applySendLifecycleEvent(e);return}
  if(type!=='a2a.message.v1'&&type!=='a2a.stream.delta.v1')return;
  const m=portalEventMessage(e),update=e.payload&&e.payload.update===true;
  const d={kind:'msg',channel:m.channel,message:m},c=chans.find(x=>x.name===m.channel);
  if(c){if(!update)c.count++;c.lastT=m.t;c.lastFrom=m.from}else scheduleChannelRefresh();
  scheduleSidebarRender();
  if(messageTouchesActive(d))queueActiveMessage(m);
  if(type==='a2a.message.v1'&&active==='inbox'&&inboxAuthorized&&m.to===inboxAgent)schedulePortalRecovery();
}
function connectPortalEvents(){
  if(portalStream)portalStream.close();
  const url='/api/events?after_seq='+encodeURIComponent(String(portalEventSeq))+'&include_snapshots='+(portalEventSeq?'0':'1');
  const es=new EventSource(url);portalStream=es;portalActivityAt=Date.now();
  const types=['portal.snapshot.v1','a2a.message.v1','a2a.stream.delta.v1','portal.channel.updated.v1','portal.fleet.updated.v1','portal.presence.updated.v1','portal.inbox.attention.updated.v1','portal.inbox.counts.updated.v1','portal.send.queued.v1','portal.send.accepted.v1','portal.send.progress.v1','portal.send.completed.v1','portal.send.timeout.v1','portal.send.failed.v1','portal.langchain.status.v1','portal.health.updated.v1','portal.heartbeat.v1','portal.resync.required.v1','portal.error.v1'];
  let interrupted=false;
  es.onopen=()=>{if(es!==portalStream)return;portalActivityAt=Date.now();setRealtime('ok','Live');if(interrupted){interrupted=false;schedulePortalRecovery()}};
  es.onerror=()=>{if(es!==portalStream)return;interrupted=true;setRealtime('warn','Reconnecting');schedulePortalRecovery()};
  for(const t of types)es.addEventListener(t,e=>{if(es!==portalStream)return;portalActivityAt=Date.now();try{applyPortalEvent(JSON.parse(e.data))}catch{}});
}
function setupPortalRecovery(){
  document.addEventListener('visibilitychange',()=>schedulePortalRecovery(true));
  window.addEventListener('pageshow',e=>{if(e.persisted)schedulePortalRecovery(true)});
  window.addEventListener('online',()=>schedulePortalRecovery(true));
  setInterval(()=>{if(document.visibilityState==='hidden'||!portalStream)return;const stale=Date.now()-portalActivityAt>45000;if(stale||portalStream.readyState===0){setRealtime('warn','Reconnecting');schedulePortalRecovery(stale)}},5000);
}
let childLaunchParents=new Set(),childLaunchParent='',childLaunchTimer=0,childLaunchWorkspace='';
const launchKey=(parent,field)=>'a2a.portal.child-launch.'+parent+'.'+field;
function clearChildLaunch(parent){localStorage.removeItem(launchKey(parent,'operation'));localStorage.removeItem(launchKey(parent,'request'))}
function syncChildLaunchButton(){
  const button=$('#openChildLaunch'),parent=active?.startsWith('@')?active.slice(1):'';
  const previous=parent&&localStorage.getItem(launchKey(parent,'operation'));
  button.hidden=!parent||(!childLaunchParents.has(parent)&&!previous);
  button.textContent=previous?'Launch status':'Launch sub-agent';
}
function showChildLaunchOperation(operation,parent,started){
  const dialog=$('#childLaunchDialog');
  if(childLaunchParent!==parent||!dialog.open)return;
  const state=$('#childLaunchStatus'),submit=$('#submitChildLaunch');
  const labels={launch_queued:'Launch queued',waiting_for_child:'Waiting for the broker’s receipt',assigning_task:'Child ready · assigning first task',launch_rejected:'The broker declined the launch',check_launch_status:'Launch status is uncertain. Check the agent directory before launching again.',task_delivery_failed:'Child ready · first task could not be sent'};
  submit.disabled=true;
  if(operation.state==='task_sent'){
    clearChildLaunch(parent);
    dialog.close();
    void open_('@'+operation.child);
    return;
  }
  state.textContent=labels[operation.state]||'Checking launch status';
  if(['launch_rejected','check_launch_status','task_delivery_failed'].includes(operation.state)){
    if(operation.child||operation.state==='check_launch_status'){
      submit.textContent=operation.child?'Open child conversation':'Dismiss status';submit.disabled=false;
      submit.onclick=e=>{e.preventDefault();clearChildLaunch(parent);dialog.close();if(operation.child)void open_('@'+operation.child)};
    }else{clearChildLaunch(parent);syncChildLaunchButton()}
    return;
  }
  if(Date.now()-started>=120000){state.textContent='Still waiting. Open Launch status to check again.';return;}
  childLaunchTimer=setTimeout(()=>void pollChildLaunch(operation.id,parent,started),1000);
}
async function childLaunchJson(path,body){
  // Launch operations are local to Portal. The remote inbox outage backoff must
  // never suspend an already accepted launch or prevent an operator from reopening it.
  const response=await fetch(inboxUrl(path),body?{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)}:undefined);
  if(response.status===401)inboxAuthorized=false;
  const data=await response.json();
  if(!response.ok||data.ok===false){const error=new Error(data.error||'launch_unavailable');error.status=response.status;throw error}
  return data;
}
async function pollChildLaunch(id,parent,started=Date.now()){
  try{const data=await childLaunchJson('launches/'+encodeURIComponent(id));showChildLaunchOperation(data.operation,parent,started)}
  catch(error){
    if(childLaunchParent!==parent||!$('#childLaunchDialog').open)return;
    if((!error.status||error.status>=500)&&Date.now()-started<120000){
      childLaunchTimer=setTimeout(()=>void pollChildLaunch(id,parent,started),1000);
    }else $('#childLaunchStatus').textContent='Status unavailable. Close and reopen Launch status to retry.';
  }
}
function setupChildLaunch(){
  const dialog=$('#childLaunchDialog'),submit=$('#submitChildLaunch'),status=$('#childLaunchStatus');
  $('#openChildLaunch').onclick=async()=>{
    const parent=active?.startsWith('@')?active.slice(1):'';
    if(!parent||!await ensureInboxLogin()||active!=='@'+parent)return;
    if(childLaunchParent!==parent){$('#childLaunchName').value='';$('#childLaunchTask').value=''}
    childLaunchParent=parent;
    const saved=localStorage.getItem(launchKey(parent,'operation'));
    $('#childLaunchParent').textContent='Under '+parent+(childLaunchWorkspace?' · '+childLaunchWorkspace:'');submit.textContent='Launch sub-agent';submit.onclick=null;
    submit.disabled=!!saved;status.textContent=saved?'Checking launch status':'';
    dialog.showModal();
    if(saved)void pollChildLaunch(saved,parent);
  };
  $('#closeChildLaunch').onclick=()=>dialog.close();
  dialog.addEventListener('close',()=>{clearTimeout(childLaunchTimer);syncChildLaunchButton();$('#openChildLaunch').focus()});
  $('#childLaunchForm').onsubmit=async e=>{
    e.preventDefault();if(submit.disabled)return;
    const parent=childLaunchParent,key=launchKey(parent,'request');
    let requestId=localStorage.getItem(key);
    if(!requestId){requestId=Array.from(crypto.getRandomValues(new Uint8Array(16)),n=>n.toString(16).padStart(2,'0')).join('');localStorage.setItem(key,requestId)}
    submit.disabled=true;status.textContent='Submitting launch';
    try{
      const data=await childLaunchJson('launches',{parent,request_id:requestId,task:$('#childLaunchTask').value,title:$('#childLaunchName').value});
      localStorage.setItem(launchKey(parent,'operation'),data.operation.id);
      syncChildLaunchButton();showChildLaunchOperation(data.operation,parent,Date.now());
    }catch(err){
      if(childLaunchParent!==parent||!dialog.open)return;
      submit.disabled=false;
      status.textContent=err.message==='parent_unavailable'?'This parent is unavailable.':err.message==='invalid_launch'?'Enter a first task within the length limit.':'Launch request unavailable. Retry with the same task to check its status.';
    }
  };
}
  async function init(){setupAppearance();setupChildLaunch();setupNav();setupSidebarResize();setupPresenceClicks();setupAgentSearch();setupChannelClicks();setupInboxClicks();setupQueueClicks();setupHome();setupRenderToggle();setupSendType();setupSendMode();setupSendEncryption();setupComposer();setupPortalRecovery();connectPortalEvents();await loadInboxSession();if(inboxAuthorized)await loadInboxConfig();await loadSendStatus();await loadLangChainStatus();void loadAttentionPanel();await loadChannels();await loadPresence();setInterval(loadPresence,12000);setInterval(loadChannels,15000);setInterval(loadAttentionPanel,12000);setInterval(loadSendStatus,15000);setInterval(loadLangChainStatus,15000)}
init()
</script></body></html>`

// ── boot ──────────────────────────────────────────────────────────────────────
let nc: NatsConnection | undefined
let shutdownPromise: Promise<void> | null = null
let publicStorage: PublicPortalStorage | undefined
let publicStorageTimer: ReturnType<typeof setTimeout> | undefined

function adoptPublicStorage(): void {
  const storage = publicStorage!
  STORE = storage.paths.store; ACI_DB = storage.paths.archive
  EVENT_DB = storage.paths.events; OUTBOX_DB = storage.paths.outbox
  aciArchive = storage.archive; portalEventStore = storage.events; portalOutbox = storage.outbox
  aciStatus = { enabled: true, db_path: ACI_DB, error: '' }
  portalEventStatus = { enabled: true, db_path: EVENT_DB, error: '', single_instance_mode: true }
  portalOutboxStatus = { enabled: true, db_path: OUTBOX_DB, error: '', draining: false }
}

function schedulePublicStorageRefresh(): void {
  if (!publicPeer || !publicStorage || shutdownPromise) return
  publicStorageTimer = setTimeout(async () => {
    try {
      const next = await publicPeer.readPortalData()
      const pendingAppend = appendQueue
      await pendingAppend
      if (!shutdownPromise && publicStorage!.refresh(next, pendingAppend === appendQueue
        && !outboxDrainRunning && interactiveReplyWatchers === 0)) adoptPublicStorage()
    } catch (error) { console.error('[portal] storage refresh failed', error) }
    schedulePublicStorageRefresh()
  }, publicStorage.paths.refreshMs)
  publicStorageTimer.unref?.()
}

let observerTransportTimer: ReturnType<typeof setTimeout> | undefined
let portalListener: Awaited<ReturnType<typeof startPortalListener>> | undefined

async function shutdown(code = 0) {
  if (!shutdownPromise) {
    shutdownPromise = (async () => {
      await appendQueue.catch(() => {})
      if (outboxDrainTimer) clearTimeout(outboxDrainTimer)
      oneshotRelay?.stop()
      await sendChannel?.stop().catch(() => {})
      if (publicStorageTimer) clearTimeout(publicStorageTimer)
      if (publicStorage) publicStorage.close()
      else { aciArchive?.close(); portalEventStore?.close(); portalRecovery?.close(); portalOutbox?.close() }
      await nc?.drain().catch(() => {})
      await appendQueue
      if (observerTransportTimer) clearTimeout(observerTransportTimer)
      await portalListener?.close()
      publicPeer?.close()
    })()
  }
  await shutdownPromise
  process.exit(code)
}

for (const sig of ['SIGTERM', 'SIGINT'] as const) {
  process.on(sig, () => { void shutdown(0) })
}

// Keep the HTTP listener referenced while NATS connects; transport sockets/timers may
// be unreferenced, and promises alone do not keep Bun's event loop alive.
portalListener = await startPortalListener(
    publicPeer ? publicPeer.readPortalListener : async () => ({ hostname: '0.0.0.0', port: PORT, idleTimeoutSeconds: 255 }),
    portalHttpHandler.fetch,
    error => console.error('[portal] listener refresh failed', error),
    settings => console.error(`[portal] listener bound http://${settings.hostname}:${settings.port}`),
  )

;(async () => {
	  redis = createResilientRedis(REDIS_URL, { label: 'a2a-portal' })
	  if (publicPeer) {
      publicStorage = new PublicPortalStorage(await publicPeer.readPortalData())
      adoptPublicStorage()
      schedulePublicStorageRefresh()
    } else { startAciArchive(); startPortalEventStore(); startPortalOutbox() }
	  await persistInit(); await loadHistory()
	  await startSendChannel()
	  scheduleOutboxDrain(0)
	  startOneShotA2ARelay()
	  startForgejoHook()
  langchainAgent = new PortalLangChainAgent({
    portalAgentId: PORTAL_AGENT_ID,
    getSendChannel: () => sendChannel,
    getSendStatus: () => sendStatus,
    listPeers: presence,
    listChannels,
    readChannel: readPortalChannel,
  })
  let observerTransport = await publicPeer?.channelOptions.readPublicTransport()
  nc = await connect({ servers: NATS_URL, name: 'a2a-portal',
    ...(observerTransport ? { authenticator: publicTransportAuthenticator(() => observerTransport!) } : {}),
  })
  const refreshObserver = () => {
    if (!observerTransport || !publicPeer || shutdownPromise) return
    observerTransportTimer = setTimeout(async () => {
      try {
        const next = await publicPeer.channelOptions.readPublicTransport()
        const changed = next.transportAuth !== observerTransport!.transportAuth
          || next.credsPath !== observerTransport!.credsPath || next.nkeyPath !== observerTransport!.nkeyPath
        if (!changed || !outboxDrainRunning && interactiveReplyWatchers === 0) {
          observerTransport = next
          if (changed) await nc?.reconnect()
        } else observerTransport!.refreshMs = next.refreshMs
      } catch (error) { console.error('[portal] observer transport refresh failed', error) }
      refreshObserver()
    }, observerTransport.refreshMs)
    observerTransportTimer.unref?.()
  }
  refreshObserver()
  const sub = nc.subscribe(`${A2A_SUBJECT_PREFIX}>`)
  console.error(`[portal] serving http://${portalListener.settings.hostname}:${portalListener.settings.port}  (NATS ${NATS_URL}, prefix ${A2A_SUBJECT_PREFIX})`)
  ;(async () => { for await (const m of sub) onMessage(m.subject, m.data) })()
})().catch((e) => { console.error('[portal] boot failed', e); process.exit(1) })
