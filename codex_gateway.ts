#!/usr/bin/env bun
import { researchCodexConfig, researchCodexConfigArgs } from './src/research/quant_research_codex_policy.ts'
import { WorkerTurnStops } from './src/workers/worker_turn_stop.ts'
import { CODEX_TURN_OUTPUT_METHODS, CodexTurnRouter, codexNotificationThreadId, codexNotificationTurnId, type CodexTurnRoute } from './src/codex/codex_turn_router.ts'
import { SharedWorkerCwdLeases, RedisWorkerCwdLeaseStore, type WorkerCwdLeaseManager } from './src/workers/worker_cwd_lease.ts'
import { runLocalReadOnlyReview } from './src/codex/codex_local_review_adapter.ts'
import { loadedSecurityReviewPolicy } from './src/codex/codex_startup_config.ts'
import { securityReviewAdmission, assertCyberModelEligibility, cyberTurnSelection, securityReviewExecutionContext, securityReviewReceipt, runBoundedReviewFallback, probeReviewFallback, SecurityReviewAdmissionError, type SecurityReviewPolicy } from './src/codex/codex_security_review.ts'
import type { CyberAccessProgram } from './codex-protocol/daybreak-0.160.0/v2/CyberAccessProgram.ts'
// codex-gateway — the CANONICAL full-duplex codex agent on the A2A bus.
//
// Implements the codex-gateway spec's contract (code = spec):
//   inbound  direct request: codex.job.request.v1 { job_id, input[], stream_topic?, thread_key?, sandbox?, budget_policy?, reply_to? }
//   reply    direct:         codex.job.accepted.v1 | codex.job.rejected.v1 (admission), then codex.job.completed.v1 | codex.job.failed.v1
//   stream   topic:<stream_topic>: codex.job.delta.v1 { job_id, seq, text }   (non-durable; requester JOINs first)
//   #10746 completion routing: ALL terminal + admission replies go to `reply_to ?? from`. A brokering
//     dispatcher that launched/forwarded this job stamps reply_to=<its own id> so the launcher (not the
//     transport `from`) learns the outcome; absent reply_to it is byte-identical to today (routes to `from`).
//     reply_to is honored iff it is a DELIVERABLE bare agent-id, validated against the transport's own
//     recipient grammar via the shared `isValidAgentId` (a2a-channel.ts TOKEN_RE ^[a-z0-9-]{1,64}$) so
//     "honored" ⟺ "the bus will accept it". A non-deliverable reply_to (uppercase, >64 chars,
//     punctuation, topic) falls back to `from` — never dropped. (Earlier ships regressed here twice: a
//     narrow name allowlist that rejected real requesters like `agent-1-pm`, and a wider-than-transport
//     shape that honored ids a2a_send then rejected as bad_recipient — both dropped the completion.)
//     Redirected replies keep type:reply+corr but the launcher MUST correlate on job_id (the corr echoes
//     a request it never issued).
//   approval direct:         codex.approval.request.v1 -> APPROVER, awaits codex.approval.decision.v1
// Back-compat: a plain-text request body (no schema) is treated as a one-shot prompt and answered with plain text.
//
// Owns a `codex app-server`. Host-level agents can be configured with
// CODEX_GW_CODEX_SANDBOX=danger-full-access/yolo, which intentionally runs the
// app-server with Codex's dangerous bypass flag. Keep approval_policy=never for
// these detached runtimes; there is no interactive operator watching the pane.
// Capital fire is never on the bus. Env from the agent's *.a2a.env (A2A_AGENT_ID, keys, NATS/REDIS, SUBS_KEY).
import { A2AChannel, A2A_INBOX_MAX_LIMIT, A2A_THREAD_MAX_LENGTH, isValidAgentId, workerExecutionPolicyFromEnv } from './src/transport/a2a-channel.ts'
import { bindDirectRequester, isSubjectPattern, subjectPatternMatches, CODEX_BUDGET_MAX_PCT_CONFIG_KEY, parseCodexBudgetMaxPct, type RuntimeConfigResolver } from './src/runtime/runtime_config_plane.ts'
import { DEFAULT_LAUNCH_REQUESTER_ALLOWLIST } from './src/launch/launch_requester_defaults.ts'
import type { RedisClient } from 'bun'
import { createResilientRedis } from './src/transport/redis_client.ts'
import { realpathSync, statSync } from 'node:fs'
import { planReply, fitTruncate, putBlob, delBlob, truncateToBytes, utf8ByteLength, sentOk, sendError, resolveJobInput, INPUT_BLOB_FAILURE, type WrapFn, type BlobRef, type BlobRedis } from './src/transport/output_transport.ts'
import { accumulateRealtimeOutput, createRealtimeOutputBuffer, type RealtimeOutputBuffer } from './src/realtime/realtime_output_buffer.ts'
import { deliverRealtimeTerminal, REALTIME_DELIVERY_MS, type RealtimeTerminal } from './src/realtime/realtime_terminal_transport.ts'
import { canSendTooLargeFallback, deliverCriticalReply, ON_PATH_REPLY_RETRY, sendCriticalReplyOrThrow, TERMINAL_REPLY_RETRY, terminalReplyWindowMs } from './src/transport/critical_reply_delivery.ts'
import {
  authorizeWriteJob,
  THREAD_OWNER_CLAIM_SCRIPT,
  canonicalizeCwd,
  defaultCwdRefForAgent,
  inspectCwdAdmission,
  inspectTargetDefaultCwdSelector,
  isValidCwdRef,
  registerCwd,
  registerTargetCwdSelector,
  resolveTargetCwdRef,
  revokeTargetCwdSelector,
  unregisterCwd,
  type BuildAuthzRedis,
} from './src/codex/codex_build_authz.ts'
import type { WorkerAdmissionCwdSource, WorkerAdmissionMetadata } from './src/transport/peer_protocol.ts'
import { CODEX_DETACHED_NO_INTERACTIVE_PROMPT_DIRECTIVE, buildCodexA2AToolsConfigArgs, buildCodexRuntimeTurnPrompt, codexA2AToolsEnabled, codexA2AToolsMode } from './src/codex/codex_agent_tools.ts'
import { AgentLauncherTools, allocateChildAgentId } from './src/launch/agent_launcher_tools.ts'
import { workerTerminalOutcomeForStatus, type WorkerJobPhase, type WorkerReadinessResult, type WorkerTerminalFault } from './src/workers/worker_lifecycle.ts'
import type { WorkerReplyRouteInput } from './src/workers/worker_reply_routes.ts'
import { readWorkerRecoveryPolicy, withErrorBackoffBase } from './src/workers/worker_recovery_policy.ts'
import { openLocalCodexBudget } from './src/codex/local_codex_budget.ts'
import { awaitCodexBudgetConfig, preflightRetryPolicyFrom } from './src/codex/codex_budget_preflight.ts'
import { currentProcessIncarnation } from './src/runtime/process_incarnation.ts'
import { codexLayers } from './src/harness/registry.ts'
import { resolveCodexNativeInstructions, buildCodexLateInboxPrompt, codexResumePolicyKnown, type CodexNativeInstructions } from './src/codex/codex_native_instructions.ts'
import { AgentProfileError, describeAgentProfileResolution, resolveAgentProfile, type AgentProfileResolution, type ResolvedAgentProfile } from './src/agents/agent_profile.ts'
import { profilePresenceFromResolvedProfile } from './src/agents/agent_profile_refs.ts'
import { HEARTBEAT_SCHEMA } from './src/heartbeat/heartbeat_config.ts'
import { deploymentContractRequired } from './deployment_contract.ts'
import {
  CODEX_DEFAULT_MODEL,
  CODEX_DEFAULT_THINKING_LEVEL,
  codexPolicyMetadata,
  codexUltraAppServerConfigArgs,
  codexUltraLimitsFromEnvironment,
  parseCodexModelCatalog,
  parseCodexThinkingLevel,
  resolveCodexPolicy,
  type CodexPolicySelection,
  type CodexModelCatalog,
  type CodexThinkingLevel,
  type CodexUltraLimits,
} from './src/codex/codex_model_policy.ts'
import {
  localModelCatalog,
  localModelCodexConfigArgs,
  localModelRoutingRequested,
  localModelSelectionFromEnv,
  mergeLocalModelCatalog,
  resolveLocalModelRequest,
  type LocalModelEndpoint,
} from './src/codex/local_model_routing.ts'
import {
  CODEX_SESSION_CREATE_SCHEMA,
  CODEX_SESSION_INPUT_SCHEMA,
  CODEX_SESSION_READY_SCHEMA,
  CODEX_SESSION_STATE_SCHEMA,
  CODEX_THREAD_INJECT_ITEMS_SCHEMA,
  CODEX_THREAD_INJECTED_SCHEMA,
  CODEX_TURN_INTERRUPT_SCHEMA,
  CODEX_TURN_INTERRUPTED_SCHEMA,
  CODEX_TURN_COMPLETED_SCHEMA,
  CODEX_TURN_FAILED_SCHEMA,
  CODEX_TURN_START_SCHEMA,
  CODEX_TURN_STARTED_SCHEMA,
  CODEX_TURN_STEER_SCHEMA,
  CODEX_TURN_STEERED_SCHEMA,
  CodexRealtimeSessionRegistry,
  buildCodexInjectedTextItem,
  buildCodexRealtimeEvent,
  buildCodexUserTextInput,
  extractRealtimeText,
  isCodexRealtimeSchema,
  normalizeSessionId,
  realtimeSessionOwnedBy,
  sessionPublicState,
  type CodexRealtimeEvent,
  type CodexRealtimeSession,
  type CodexRealtimeSessionStatus,
} from './src/codex/codex_realtime.ts'
import { RealtimeJobLedger, type RealtimeJob } from './src/realtime/realtime_job_ledger.ts'
import { workerCwdLeaseTtlSchema, codexWorkerSettingsSchema, codexWorkerThreadConfig, codexTurnRouteLimits, type CodexWorkerSettings } from './src/workers/worker_runtime_config.ts'
import { authorizeRuntimeCapability, runtimeConfigResolverFromRedis } from './src/runtime/runtime_config_consumer.ts'
import { CodexCapacityClamp, LEGACY_CODEX_CAPACITY_DEFAULT, LegacyCodexWorkerCapacity, legacyCodexCapacityDefaults, reviewFallbackCeiling } from './src/workers/worker_legacy_capacity.ts'
import { assertCodexStartupLoaded, requiresCodexStartupConfig } from './src/codex/codex_startup_config.ts'
import {
  codexWriteAuthorizationInput,
  loadRuntimeConfigLegacySource,
  runtimeConfigLegacySourceRef,
} from './src/runtime/runtime_config_legacy_source.ts'

// Managed standing gateways must enter through codex_gateway_boot.ts, which installs the
// signed startup snapshot before this module binds settings. Fail before any identity state.
assertCodexStartupLoaded()
const localBudget = (() => {
  try { return openLocalCodexBudget() }
  catch { throw new Error('local_codex_budget_enrollment_invalid') }
})()
// Public entrypoints resolve the enrolled topology before any identity-scoped state is created.
const publicPeer = import.meta.main
  ? await (await import('./src/runtime/public_peer_runtime.ts')).openPublicPeerRuntime('codex', process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE, process.env.A2A_AGENT_ID)
  : undefined
const publicWorkerSettings = publicPeer ? codexWorkerSettingsSchema.parse(publicPeer.workerSettings) : undefined
const AGENT_ID = publicPeer?.principalId ?? process.env.A2A_AGENT_ID ?? 'codex-gw'
let CODEX_GW_ROLE = publicPeer?.gatewayRole ?? normalizeCodexGatewayRole(process.env.CODEX_GW_ROLE)
// Capacity authority: the hot signed `codex-gateway.max_active` / `max_queue` entries win.
// The signed startup value only seeds the initial and absent-entry default (see worker_legacy_capacity.ts).
const WORKER_CAPACITY_DEFAULTS = publicPeer ? { ...LEGACY_CODEX_CAPACITY_DEFAULT }
  : legacyCodexCapacityDefaults(requiresCodexStartupConfig(process.env) ? process.env.A2A_WORKER_MAX_ACTIVE : undefined)
const APPROVER = process.env.CODEX_GW_APPROVER ?? '' // who approves command/edit escalations; '' => the requester
// Local-endpoint selection forwarded by whoever started this gateway: the launcher for a
// spawned worker, scripts/select-local-model.ts via the entrypoint for the standing service.
// Resolved synchronously from env (no probe here) so module import stays side-effect free.
const LOCAL_MODEL_ENDPOINT: LocalModelEndpoint | null = localModelSelectionFromEnv(process.env)
if (localModelRoutingRequested(process.env) && !LOCAL_MODEL_ENDPOINT) {
  // Asked for local routing, got no selection. Failing here is the whole point: continuing would
  // start the gateway on the bundled OpenAI provider whose credits are exhausted.
  throw new Error('local_model_routing_enabled_without_selection: A2A_LOCAL_MODEL_ROUTING_ENABLED is set but no CODEX_LOCAL_MODEL_* selection was forwarded')
}
if (LOCAL_MODEL_ENDPOINT && !process.env.CODEX_GW_MODEL?.trim()) {
  // A forwarded local selection is the PROVIDER for a requested local model, never the source of
  // the model itself. Both producers (scripts/select-local-model.ts and buildDockerContainerSpec)
  // pin CODEX_GW_MODEL to the selected model; a selection without one is an inconsistent env.
  // Fail closed instead of pairing the local provider with the Codex default model.
  throw new Error('local_model_routing_selection_without_model: a CODEX_LOCAL_MODEL_* selection was forwarded but CODEX_GW_MODEL is empty')
}
/**
 * The model this gateway runs, resolved from the requested model only.
 *
 * An explicit CODEX_GW_MODEL wins; an empty or whitespace-only value means "no request" and
 * resolves to the ONE Codex default in config/codex-model-defaults.json. `LOCAL_MODEL_ENDPOINT`
 * deliberately does NOT participate: it used to be preferred over everything, so an unset
 * CODEX_GW_MODEL silently ran the local qwen endpoint (ticket 11659 review finding). The endpoint
 * supplies provider config only (codexAppServerCommandArgs), and the env guard above keeps it
 * paired with a matching requested model.
 *
 * This delegates to `resolveLocalModelRequest`, the ONE resolution rule shared with the launch
 * selector and the launcher (ticket 11659 review). A second copy of `trim() || default` is how the
 * gateway and the launcher drift apart on whether an empty request is the Codex default.
 */
export function resolveGatewayModel(
  env: Record<string, string | undefined>,
  codexDefault: string = CODEX_DEFAULT_MODEL,
): string {
  return resolveLocalModelRequest(env.CODEX_GW_MODEL, codexDefault)
}
const MODEL = publicWorkerSettings?.model ?? resolveGatewayModel(process.env)
const EFFORT = publicWorkerSettings?.effort ?? (process.env.CODEX_GW_EFFORT?.trim() || CODEX_DEFAULT_THINKING_LEVEL)
const ULTRA_LIMITS = publicWorkerSettings?.ultraLimits ?? codexUltraLimitsFromEnvironment(process.env)
const GATEWAY_TURN_TIMEOUT_MS = publicWorkerSettings?.turnTimeoutMs ?? resolveGatewayTurnTimeoutMs(process.env.CODEX_GW_TURN_TIMEOUT_MS, EFFORT, ULTRA_LIMITS)
const APPROVAL_TIMEOUT_MS = Number(process.env.CODEX_GW_APPROVAL_TIMEOUT_MS ?? 120_000)
const WRITE_ENABLED = process.env.CODEX_GW_ALLOW_WRITE === '1' || process.env.CODEX_GW_ALLOW_WRITE?.toLowerCase() === 'true'
const LEGACY_RUNTIME_CONFIG_SOURCE = loadRuntimeConfigLegacySource(runtimeConfigLegacySourceRef())
const CWD_ROOTS = (process.env.CODEX_BUILD_CWD_ROOTS ?? '').split(',').map((s) => s.trim()).filter(Boolean)
const PREREGISTER_CWDS = (process.env.CODEX_BUILD_PREREGISTER_CWDS ?? '').split(',').map((s) => s.trim()).filter(Boolean)
const LEASE_CWDS = (process.env.CODEX_BUILD_CWD_LEASE_CWDS ?? '').split(',').map((s) => s.trim()).filter(Boolean)
const CWD_LEASE_TTL_S = Math.min(86_400, Math.max(30, Number(process.env.CODEX_BUILD_CWD_LEASE_TTL_S ?? 12 * 3600) || 12 * 3600))
const CWD_LEASE_REFRESH_MS = Math.max(10_000, Math.min(
  Number(process.env.CODEX_BUILD_CWD_LEASE_REFRESH_MS ?? 5 * 60_000) || 5 * 60_000,
  Math.floor(CWD_LEASE_TTL_S * 1000 / 3),
))
const CWD_ADMISSION_REFRESH_MS = Math.max(1_000, Number(process.env.CODEX_GW_CWD_ADMISSION_REFRESH_MS ?? 10_000) || 10_000)
const GATEWAY_CWD_REF = isValidCwdRef(process.env.A2A_CWD_REF)
  ? process.env.A2A_CWD_REF
  : defaultCwdRefForAgent(AGENT_ID)!
const CODEX_EXEC_SANDBOX = normalizeCodexSandboxMode(process.env.CODEX_GW_CODEX_SANDBOX) ?? 'danger-full-access'
const CODEX_WORKSPACE_WRITE_EXEC_SANDBOX = normalizeCodexSandboxMode(process.env.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX) ?? 'danger-full-access'
const THREAD_CACHE_MAX = Math.max(1, Number(process.env.CODEX_GW_THREAD_CACHE_MAX ?? 256) || 256)
const THREAD_CACHE_TTL_MS = Math.max(1, Number(process.env.CODEX_GW_THREAD_CACHE_TTL_MS ?? 2 * 60 * 60 * 1000) || 2 * 60 * 60 * 1000)
const THREAD_STORE_PREFIX = process.env.CODEX_GW_THREAD_STORE_PREFIX ?? 'alloyium:codex:thread:'
const THREAD_STORE_OP_TIMEOUT_MS = Math.max(50, Number(process.env.CODEX_GW_THREAD_STORE_TIMEOUT_MS ?? 750) || 750)
const CODEX_RPC_TIMEOUT_MS = Math.max(1_000, Number(process.env.CODEX_GW_RPC_TIMEOUT_MS ?? 120_000) || 120_000)
const CODEX_TIMEOUT_INTERRUPT_GRACE_MS = Math.max(1_000, Math.min(30_000, Number(process.env.CODEX_GW_TIMEOUT_INTERRUPT_GRACE_MS ?? 5_000) || 5_000))
const PEER_INBOX_MAX = Math.max(0, Number(process.env.CODEX_GW_PEER_INBOX_MAX ?? 20) || 20)
const PEER_INBOX_ITEM_MAX_BYTES = Math.max(256, Number(process.env.CODEX_GW_PEER_INBOX_ITEM_MAX_BYTES ?? 2048) || 2048)
const LATE_A2A_INBOX_FOLLOWUP_MS = parseLateInboxFollowupMs(process.env.CODEX_GW_LATE_A2A_INBOX_FOLLOWUP_MS)
const HEARTBEAT_WAKE_ENABLED = process.env.CODEX_GW_HEARTBEAT_WAKE_ENABLED?.toLowerCase() !== 'false' && process.env.CODEX_GW_HEARTBEAT_WAKE_ENABLED !== '0'
const HEARTBEAT_TURN_TIMEOUT_MS = parseHeartbeatTurnTimeoutMs(process.env.CODEX_GW_HEARTBEAT_TURN_TIMEOUT_MS)
const CHANNELS_DIR = process.env.CHANNELS ?? import.meta.dir
// The public enrollment contract requires shared-core tools; mode is a protocol invariant.
const A2A_TOOLS_ENABLED = publicPeer ? true : codexA2AToolsEnabled()
const A2A_TOOLS_MODE = publicPeer ? 'shim' : codexA2AToolsMode()
const A2A_TOOLS_STARTUP_TIMEOUT_SEC = publicWorkerSettings?.mcpStartupTimeoutSeconds ?? positiveNumber(process.env.CODEX_GW_A2A_TOOLS_STARTUP_TIMEOUT_SEC)
const A2A_TOOLS_TOOL_TIMEOUT_SEC = publicWorkerSettings?.mcpToolTimeoutSeconds ?? positiveNumber(process.env.CODEX_GW_A2A_TOOLS_TOOL_TIMEOUT_SEC)
const PINNED_LEARNING = codexLayers(process.env.ALLOYIUM_CODEX_PROFILE, process.env.ALLOYIUM_CODEX_PROFILE_DIGEST)
const AGENT_PREAMBLE = process.env.CODEX_GW_AGENT_PREAMBLE?.trim()
const LAUNCH_RESULT_MAX_BYTES = 7600
const LAUNCH_RESULT_STRING_MAX_BYTES = 256
// Managed operators are already constrained by signed transport identity, launcher
// creator policy, role scope, cwd/thread ownership, and the immutable worker floor.
// Keep the exact operator id here so it can bootstrap a project PM deterministically
// when the standing PM model cohort is budget-shed; do not replace it with a prefix.
//
// Prefix patterns are ADDITIVE to those exact ids, never a replacement. Host shims and
// PM cohorts are numbered per host and per project (claude-host-shim-nodeb-2,
// agent-1-pm-3), so an exact-id-only list locks out every peer past the first. On
// 2026-08-08 claude-host-shim-nodeb-2 was denied by one digit against
// claude-host-shim-nodeb-1, forcing every launch through agent-1 whose max_active=1
// slot became the fleet bottleneck for a working day.
//
// ACCEPTED RISK (operator, 2026-08-09): prefix patterns admit unclaimed matching names,
// and pubkey registration is self-service NX (see onboard.ts) — key possession does not
// prove entitlement to a privileged name. Accepted for this private development fleet;
// the identity trust model is to be factored separately. Do NOT widen further without
// revisiting that decision.
//
// WIDENED (operator, 2026-09-08): `operator-pi` + `operator-pi-*` — the operator's pi peers
// (operator-pi, operator-pi-halo) get full fleet dispatch parity. Launch is prefix-matched
// here. WRITE admission now carries the same `operator-pi-*` pattern in
// config/runtime-config-legacy.dev.json (operator ruling 2026-09-23, ticket 11687), and both
// surfaces run the one matcher in runtime_config_plane.ts.
// The literal moved to launch_requester_defaults.ts so the runtime-config import generator
// can read it without loading this module.

// EXTEND, not REPLACE. The env value is UNIONED with the default rather than overriding
// it. Previously `??` meant a host-local value silently REPLACED the built-in list, so a
// stale or partial per-host override re-dropped fleet peers and reproduced the outage
// this fixes — invisibly, because a shorter allowlist is indistinguishable from an
// intentional one. Config may only WIDEN.
//
// Consequence: an entry can no longer be REVOKED via env; narrowing needs a code change.
// Deliberate trade — availability failures here were silent, revocation is rare and
// reviewed, and widening was already operator-authorized (whoever sets the env owns the
// host), so extend-only grants no authority config did not already have.
//
// Exported and env-injectable so tests exercise THIS resolver rather than reconstructing
// union logic in test code (PR #112 code-review finding).
export function resolveLaunchRequesterAllowlist(
  env: { CODEX_GW_LAUNCH_REQUESTER_ALLOWLIST?: string; A2A_LAUNCH_REQUESTER_ALLOWLIST?: string } = process.env,
): string[] {
  return parseLaunchRequesterAllowlist(
    [
      DEFAULT_LAUNCH_REQUESTER_ALLOWLIST,
      env.CODEX_GW_LAUNCH_REQUESTER_ALLOWLIST ?? '',
      env.A2A_LAUNCH_REQUESTER_ALLOWLIST ?? '',
    ].filter((part) => part.trim().length > 0).join(','),
  )
}
const LAUNCH_REQUESTER_ALLOWLIST = resolveLaunchRequesterAllowlist()
const HTTP_PORT = Math.max(0, Number(process.env.CODEX_GW_HTTP_PORT ?? 0) || 0)
const HTTP_BIND = process.env.CODEX_GW_HTTP_BIND ?? '127.0.0.1'
const HTTP_TOKEN = process.env.CODEX_GW_HTTP_TOKEN ?? ''
// Session owner identity of every HTTP realtime caller (a protocol value): the HTTP surface is one principal.
const HTTP_REALTIME_OWNER = 'http'
const DEFAULT_CWD_SELECTION = resolveGatewayDefaultCwdSelection({
  launchWorktreeCwd: process.env.A2A_LAUNCH_WORKTREE_CWD,
  explicitDefault: process.env.CODEX_GW_DEFAULT_CWD,
  legacyDefault: process.env.CODEX_GW_CWD,
  preregisteredCwds: PREREGISTER_CWDS,
  leasedCwds: LEASE_CWDS,
  cwdRoots: CWD_ROOTS,
  channelsDir: CHANNELS_DIR,
})
const DEFAULT_READONLY_CWD = DEFAULT_CWD_SELECTION.cwd ?? '/tmp'
let gatewayAdmission: WorkerAdmissionMetadata = {
  ready: false,
  cwd_source: DEFAULT_CWD_SELECTION.source,
  reason: DEFAULT_CWD_SELECTION.defaultState === 'multiple'
    ? 'default-cwd-ambiguous'
    : DEFAULT_CWD_SELECTION.cwd ? 'not-checked' : 'default-cwd-unavailable',
  default_state: DEFAULT_CWD_SELECTION.defaultState,
  generation: 0,
}
// Output transport (RCA Issue 1): the completed reply is byte-sized to THIS agent's
// A2A send cap (a2a.getMaxSendBytes()). Large output is delivered LOSSLESSLY by
// claim-check (TTL'd Redis blob + ref + marked preview) or, if Redis is down, by
// explicit byte-truncation — never the old silent char-slice. The deprecated
// CODEX_GW_MAX_OUTPUT knob is retired.
const log = (...a: any[]) => console.error(`[codex-gw ${AGENT_ID}]`, ...a)
let jobseq = 0
const jid = () => `cj-${AGENT_ID}-${(jobseq++).toString(36)}-${(Date.now() % 1e7).toString(36)}`
const CODEX_JOB_CANCEL_SCHEMA = 'codex.job.cancel.v1'
const CODEX_JOB_CANCELLED_SCHEMA = 'codex.job.cancelled.v1'
// Error code (protocol value) for a turn whose output a route buffer overflow lost.
export const CODEX_TURN_OUTPUT_INCOMPLETE = 'turn_output_incomplete'

/**
 * Select the cwd used by receiver-normalized bare A2A requests and structured
 * full-access requests that omit cwd.
 *
 * Managed requests remain full --yolo jobs, so their fallback cwd must itself be
 * registered/allowed. Prefer the deployment's preregistered cwd before a generic
 * image source directory such as `/app`; choosing `/app` on nodea fails closed as
 * a cwd escape even though the requester and receiver-generated thread are valid.
 */
export function resolveGatewayDefaultCwd(
  explicitDefault: unknown,
  legacyDefault: unknown,
  preregisteredCwds: readonly string[],
  cwdRoots: readonly string[],
  channelsDir: string,
): string {
  return resolveGatewayDefaultCwdSelection({
    explicitDefault,
    legacyDefault,
    preregisteredCwds,
    cwdRoots,
    channelsDir,
  }).cwd ?? '/tmp'
}

export type GatewayDefaultCwdSelection = {
  cwd?: string
  source: WorkerAdmissionCwdSource
  defaultState: 'none' | 'one' | 'multiple'
}

/**
 * Select the gateway-owned cwd source. A launcher worktree wins even if a
 * broader host/default value is also present; dispatch must never reconstruct
 * or substitute a requester's host path for this worker-local capability.
 */
export function resolveGatewayDefaultCwdSelection(opts: {
  launchWorktreeCwd?: unknown
  explicitDefault?: unknown
  legacyDefault?: unknown
  preregisteredCwds?: readonly string[]
  leasedCwds?: readonly string[]
  cwdRoots?: readonly string[]
  channelsDir?: unknown
}): GatewayDefaultCwdSelection {
  const authoritative: Array<[unknown, WorkerAdmissionCwdSource]> = [
    [opts.launchWorktreeCwd, 'launch-worktree'],
    [opts.explicitDefault, 'gateway-default'],
    [opts.legacyDefault, 'legacy-default'],
  ]
  for (const [value, source] of authoritative) {
    if (typeof value === 'string' && value.trim()) return { cwd: value.trim(), source, defaultState: 'one' }
  }
  const candidates = [
    ...((opts.preregisteredCwds ?? []).map((cwd) => [cwd, 'preregistered'] as const)),
    ...((opts.leasedCwds ?? []).map((cwd) => [cwd, 'leased'] as const)),
  ].filter(([value]) => typeof value === 'string' && value.trim())
  const unique = new Map<string, WorkerAdmissionCwdSource>()
  for (const [value, source] of candidates) if (!unique.has(value.trim())) unique.set(value.trim(), source)
  if (unique.size === 1) {
    const [cwd, source] = unique.entries().next().value as [string, WorkerAdmissionCwdSource]
    return { cwd, source, defaultState: 'one' }
  }
  if (unique.size > 1) return { source: 'none', defaultState: 'multiple' }
  return { source: 'none', defaultState: 'none' }
}

export async function inspectGatewayAdmission(
  redis: BuildAuthzRedis,
  selection: GatewayDefaultCwdSelection,
  cwdRoots: string[],
  agentId = AGENT_ID,
): Promise<WorkerAdmissionMetadata> {
  if (selection.defaultState !== 'one' || !selection.cwd) {
    return {
      ready: false,
      cwd_source: selection.source,
      reason: selection.defaultState === 'multiple' ? 'default-cwd-ambiguous' : 'default-cwd-unavailable',
      default_state: selection.defaultState,
      generation: 0,
    }
  }
  const selector = await inspectTargetDefaultCwdSelector(redis, agentId)
  if (!selector.ready) {
    return {
      ready: false,
      cwd_source: selection.source,
      reason: selector.reason,
      default_state: selector.defaultState,
      generation: selector.generation,
    }
  }
  const readiness = await inspectCwdAdmission(redis, selector.realpath, cwdRoots)
  return {
    ready: readiness.ready,
    cwd_source: selection.source,
    reason: readiness.reason,
    cwd_ref: selector.cwdRef,
    default_state: 'one',
    generation: selector.generation,
  }
}

export type GatewayWriteCwdResolution =
  | { ok: true; cwd: string; source: 'explicit-path' | 'explicit-ref' | 'target-default'; cwdRef?: string }
  | { ok: false; reason: 'cwd-selector-conflict' | 'cwd-ref-invalid' | 'cwd-ref-unknown' | 'cwd-registration-unavailable' | 'default-cwd-unavailable' | 'default-cwd-ambiguous'; source: 'explicit-ref' | 'target-default' | 'conflict' }

/**
 * Resolve write cwd input without ever interpreting a caller path as another
 * target's default. Omitted cwd and cwd_ref select the receiver's sole live
 * default; explicit refs resolve only inside the receiver's target namespace.
 */
export async function resolveGatewayWriteCwd(
  redis: BuildAuthzRedis,
  agentId: string,
  cwdValue: unknown,
  cwdRefValue: unknown,
): Promise<GatewayWriteCwdResolution> {
  const cwd = typeof cwdValue === 'string' && cwdValue.trim() ? cwdValue.trim() : undefined
  const hasCwdRef = cwdRefValue !== undefined && cwdRefValue !== null && cwdRefValue !== ''
  if (cwd && hasCwdRef) return { ok: false, reason: 'cwd-selector-conflict', source: 'conflict' }
  if (hasCwdRef) {
    const selected = await resolveTargetCwdRef(redis, agentId, cwdRefValue)
    if (!selected.ready) return { ok: false, reason: selected.reason, source: 'explicit-ref' }
    return { ok: true, cwd: selected.realpath, cwdRef: selected.cwdRef, source: 'explicit-ref' }
  }
  if (cwd) return { ok: true, cwd, source: 'explicit-path' }
  const selected = await inspectTargetDefaultCwdSelector(redis, agentId)
  if (!selected.ready) return { ok: false, reason: selected.reason, source: 'target-default' }
  return { ok: true, cwd: selected.realpath, cwdRef: selected.cwdRef, source: 'target-default' }
}

function positiveNumber(value: unknown): number | undefined {
  if (value == null || value === '') return undefined
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : undefined
}

export function parseLateInboxFollowupMs(value: unknown): number {
  if (value == null || value === '') return 0
  const n = Number(value)
  if (!Number.isFinite(n) || n <= 0) return 0
  return Math.min(Math.trunc(n), 30_000)
}

export function parseHeartbeatTurnTimeoutMs(value: unknown): number {
  if (value == null || value === '') return 120_000
  const n = Number(value)
  if (!Number.isFinite(n) || n <= 0) return 120_000
  return Math.min(Math.max(Math.trunc(n), 5_000), 600_000)
}

export function resolveGatewayTurnTimeoutMs(value: unknown, effort: string, ultraLimits: CodexUltraLimits): number {
  const fallback = effort === 'ultra' ? ultraLimits.maxTurnTimeoutMs : 28_800_000
  if (value == null || value === '') return fallback
  const parsed = Number(value)
  if (!Number.isInteger(parsed) || parsed < 1_000) throw new Error('CODEX_GW_TURN_TIMEOUT_MS_must_be_integer_at_least_1000')
  if (effort === 'ultra' && parsed > ultraLimits.maxTurnTimeoutMs) {
    throw new Error(`CODEX_GW_TURN_TIMEOUT_MS_exceeds_ultra_max_${ultraLimits.maxTurnTimeoutMs}`)
  }
  return parsed
}

/**
 * The signed review policy names the gateway model. A live worker settings model that differs
 * cannot run a non-standard review program. The admission and the thread start both call this.
 */
export function assertReviewSettingsModel(program: CyberAccessProgram, liveModel: string | undefined, gatewayModel: string): void {
  if (program === 'standard' || liveModel === undefined || liveModel === gatewayModel) return
  throw new SecurityReviewAdmissionError('codex_security_review_settings_model_mismatch')
}

export function describeGatewayError(e: unknown): string {
  if (e instanceof Error) return e.message
  if (typeof e === 'string') return e
  if (e && typeof e === 'object') {
    const rec = e as Record<string, unknown>
    if (typeof rec.message === 'string' && rec.message) return rec.message
    try { return JSON.stringify(e) } catch {}
  }
  return String(e)
}

// send an admission/reject reply to the requester WITH the same send-failure observability
// the terminal completed/failed sends have (~:1766/:1786 use `sentOk(res)` + a `SEND-FAIL` log).
// The admission/reject emits (`codex.job.accepted.v1` / `codex.job.rejected.v1`) previously had NO
// send-result check and NO catch, so a non-ok bus result — or a thrown send — was silently dropped:
// the requester went blind, never learning the job was rejected, with no greppable log. This mirrors
// the terminal path: capture the send result and, on a non-ok (or thrown) send, emit the SAME
// `SEND-FAIL ${job_id}` log (admission label + reason + the TRUE bus error via sendError() + target)
// so it's greppable alongside the terminal SEND-FAIL. `send`/`logFn` are injected so
// the observability is unit-testable without the full channel/codex runtime.
export async function emitAdmissionReply(
  send: (to: string, body: any, extra: any) => Promise<any>,
  logFn: (...a: any[]) => void,
  to: string,
  body: Record<string, any>,
  corr: string,
  job_id: string,
): Promise<any> {
  const label = String(body?.schema ?? 'admission').replace(/^codex\.job\./, '').replace(/\.v1$/, '')
  const reason = typeof body?.reason === 'string' ? ` reason=${body.reason}` : ''
  let res: any
  try {
    res = await send(to, body, { type: 'reply', corr })
  } catch (e) {
    logFn(`SEND-FAIL ${job_id}: ${label}${reason} send threw — ${describeGatewayError(e)} (target ${to})`)
    return null
  }
  if (!sentOk(res)) {
    logFn(`SEND-FAIL ${job_id}: ${label}${reason} rejected — ${sendError(res) || 'unknown'} (target ${to})`)
  }
  return res
}

export type CodexSandboxMode = 'read-only' | 'workspace-write' | 'danger-full-access'
export type CodexGatewayRole = 'hybrid' | 'job' | 'session'

export function normalizeCodexGatewayRole(value: unknown): CodexGatewayRole {
  if (typeof value !== 'string') return 'hybrid'
  const v = value.trim().toLowerCase()
  if (v === 'job' || v === 'jobs' || v === 'batch') return 'job'
  if (v === 'session' || v === 'sessions' || v === 'realtime' || v === 'rt') return 'session'
  return 'hybrid'
}

export function codexGatewayRoleAllowsJobs(role: CodexGatewayRole): boolean {
  return role !== 'session'
}

export function codexGatewayRoleAllowsRealtime(role: CodexGatewayRole): boolean {
  return role !== 'job'
}

// a caller-supplied `reply_to` names the agent that must receive this job's terminal +
// admission replies. A brokering dispatcher stamps reply_to=<its own id> so IT — not the transport
// `from` — learns the job outcome (the "launched-worker completion blindness" bug). We honor a reply_to
// iff it is a deliverable bare agent-id, validated against the EXACT transport recipient grammar via the
// shared `isValidAgentId` (a2a-channel.ts `TOKEN_RE = ^[a-z0-9-]{1,64}$`, the same predicate that gates
// `bad_recipient` in validateSendArgs). Two prior defects in this exact spot each recreated the drop:
//   1) the first ship gated reply_to behind a NARROW name allowlist (/^agent-\d+$/ …) that rejected real
//      requesters like `agent-1-pm` / `claude-host-shim-*` → honored-looking reply_to fell back to `from`.
//   2) my first pass validated a WIDER, case-insensitive shape (up to 128 chars, lowercased-then-returned
//      -raw) than the transport accepts → an `AGENT-1` or 65+char reply_to was HONORED here but then
//      REJECTED by a2a_send as bad_recipient, dropping the completion with NO fallback to `from`.
// The fix for both: validate against the transport's own grammar (shared predicate, no re-declared regex,
// no case-normalization) so "honored" ⟺ "deliverable"; anything else falls back to `from` (never dropped).
export function isValidReplyToAgentId(replyTo: unknown): boolean {
  return isValidAgentId(replyTo)
}

export type CompletionRecipient = {
  completionTo: string
  honored: boolean
  reason: 'no-reply-to' | 'same-as-from' | 'honored' | 'invalid'
}

// Resolve who receives this job's terminal/admission replies. Honor `reply_to` only when it is a
// deliverable agent-id (exact transport grammar) that differs from the transport `from`; otherwise route
// to `from`. Absent / equal-to-from / non-deliverable reply_to → completionTo === from, byte-identical to
// pre-#10746 behavior (back-compat). The honored value is the RAW reply_to (already grammar-valid), so it
// is guaranteed to pass the transport's own recipient check — no honored-but-undeliverable gap.
export function resolveCompletionRecipient(replyTo: unknown, from: string): CompletionRecipient {
  const raw = typeof replyTo === 'string' ? replyTo : ''
  if (!raw) return { completionTo: from, honored: false, reason: 'no-reply-to' }
  if (raw === from) return { completionTo: from, honored: false, reason: 'same-as-from' }
  if (!isValidAgentId(raw)) return { completionTo: from, honored: false, reason: 'invalid' }
  return { completionTo: raw, honored: true, reason: 'honored' }
}

// FIRST-CLASS deterministic broker reply for `a2a.launch.request.v1`.
//
// codex-gw is the launch broker (agents/roles/project-manager/SOUL.md: "broker launches through a gateway
// (codex-gw) via a2a.launch.request.v1, then coordinate with the returned peer identity"). Before this fix
// a brokered launch request was NOT a first-class inbound schema: `onInbound` recognizes only approval
// decisions, realtime schemas, and `codex.job.request.v1`; every other request (including a launch request)
// fell through to the plain-text LLM turn. The launch actually happened via the `a2a_launch_codex_agent`
// TOOL during that turn, but the launch OUTCOME (spawned worker agent_id + registered cwd + status) reached
// the requester only if the model chose to relay it — so it was non-deterministic and frequently lost, and
// every launcher/PM had to reconstruct the worker cwd from the slug algorithm / Redis.
//
// The fix mirrors the `codex.job.request.v1` deterministic admission path (accepted/rejected replies are
// sent by the transport, NOT the LLM): on a launch request we call the SAME launch path the tool uses and
// deterministically send exactly one launch-result reply back to the requester — `reply_to ?? from`,
// validated with the shared `isValidAgentId` via resolveCompletionRecipient. On failure we send a
// deterministic failure result, never silence. Because onInbound intercepts and returns BEFORE the
// plain-text LLM path, the launch request never reaches the model → exactly one result to the requester.
export const LAUNCH_REQUEST_SCHEMA = 'a2a.launch.request.v1'
export const LAUNCH_RESULT_SCHEMA = 'a2a.launch.result.v1'

export type LaunchInvoker = (args: Record<string, any>) => Promise<any>
export type LaunchSend = (to: string, body: any, extra?: any) => Promise<any>
export type LaunchRequesterAuthorization =
  | { ok: true; reason: 'allowlisted' }
  | { ok: false; reason: 'signing-off' | 'bad-requester' | 'requester-not-allowlisted' }

function firstNonEmptyString(...vals: unknown[]): string | undefined {
  for (const v of vals) if (typeof v === 'string' && v) return v
  return undefined
}

export function parseLaunchRequesterAllowlist(raw: string): string[] {
  // De-duplicated: the effective list is a UNION of the built-in default and any env
  // additions (see resolveLaunchRequesterAllowlist), so the same id legitimately appears
  // twice. Duplicates never change matching but make the effective policy unreadable.
  return [...new Set(
    raw.split(',')
      .map((s) => s.trim())
      .filter(Boolean)
      // Spec 6.4 rule 4: a subject is an exact id or one trailing-`*` prefix. A bare `*` is refused.
      .filter((entry) => isValidAgentId(entry) || isSubjectPattern(entry)),
  )]
}

/**
 * The launch-requester subject gate for surface 2. The requester must be a valid agent id, and the
 * pattern must be a valid subject pattern. The comparison is the one matcher in
 * `runtime_config_plane.ts`; this function holds no matching logic of its own.
 */
export function launchRequesterMatchesPattern(requester: string, pattern: string): boolean {
  if (!isValidAgentId(requester)) return false
  return subjectPatternMatches(requester, pattern)
}

export function authorizeLaunchRequester(
  from: string,
  opts: { signingEnabled?: boolean; allowlist?: string[] } = {},
): LaunchRequesterAuthorization {
  if (opts.signingEnabled === false) return { ok: false, reason: 'signing-off' }
  if (!isValidAgentId(from)) return { ok: false, reason: 'bad-requester' }
  const allowlist = opts.allowlist ?? LAUNCH_REQUESTER_ALLOWLIST
  if (!allowlist.some((pattern) => launchRequesterMatchesPattern(from, pattern))) {
    return { ok: false, reason: 'requester-not-allowlisted' }
  }
  return { ok: true, reason: 'allowlisted' }
}

function boundedString(value: unknown, fallback = '', maxBytes = LAUNCH_RESULT_STRING_MAX_BYTES): string {
  const raw = typeof value === 'string' ? value : value == null ? fallback : String(value)
  return truncateToBytes(raw, maxBytes).text
}

function boundedNullableString(value: unknown, maxBytes = LAUNCH_RESULT_STRING_MAX_BYTES): string | null {
  if (value == null) return null
  return boundedString(value, '', maxBytes)
}

// The registered worktree cwd the requester needs. The launcher surfaces it differently per backend:
//   - remote docker launcher (a2a_launcher.ts): nested `worktree.worktree_path`;
//   - local a2a-launch.sh (post-#10794): top-level `worktree_path` + `cwd`, parsed by the launcher tool
//     from the script's `A2A_LAUNCH_RESULT` stdout marker.
// The bare-string / `containerCwd` / `launch_plan` fallbacks are defensive (no current backend emits them).
// Pull the first present one so the requester never has to derive the cwd from the slug/Redis.
export function extractRegisteredCwd(result: any): string | null {
  const w = result?.worktree
  return firstNonEmptyString(
    result?.worktree_path,
    result?.cwd,
    typeof w === 'string' ? w : undefined,
    w?.worktree_path,
    w?.containerCwd,
    result?.launch_plan?.worktree_path,
  ) ?? null
}

export function extractRegisteredCwdRef(result: any): string | null {
  const value = firstNonEmptyString(result?.cwd_ref, result?.worktree?.cwd_ref, result?.launch_plan?.cwd_ref)
  return isValidCwdRef(value) ? value : null
}

// Map an inbound `a2a.launch.request.v1` body to `a2a_launch_codex_agent` tool args: drop the transport
// envelope (`schema`) and the launch-request-only fields that are NOT launch args — `reply_to` governs the
// result recipient (handled here, not by the launcher) and `job` is the FOLLOW-UP dispatch the requester
// sends to the spawned worker (a separate codex.job.request.v1), not a launch parameter. Everything else
// (agent_id/label/mode/role/profile_id/soul_ref/worktree/job_id/base_ref/target_branch/cleanup_policy/
// policy/dry_run) is a field the launcher tool already recognizes and validates.
export function launchRequestToToolArgs(req: Record<string, any>): Record<string, any> {
  const { schema, reply_to, report_to, job, ...rest } = req ?? {}
  return rest
}

export function launchCodexPolicyReceipt(result: any): Record<string, string | null> | null {
  const policy = result?.codex_policy
  if (!policy || typeof policy !== 'object' || Array.isArray(policy)) return null
  const receipt = {
    requested_model: boundedNullableString(policy.requested_model, 128),
    requested_effort: boundedNullableString(policy.requested_effort, 32),
    effective_model: boundedNullableString(policy.effective_model, 128),
    effective_effort: boundedNullableString(policy.effective_effort, 32),
    cli_version: boundedNullableString(policy.cli_version, 64),
    catalog_source: boundedNullableString(policy.catalog_source, 192),
  }
  return Object.values(receipt).some((value) => value != null) ? receipt : null
}

// Build the deterministic `a2a.launch.result.v1` reply body from the launcher tool's result. Carries the
// launch correlation (job_id), the spawned worker agent_id, the registered cwd/worktree_path, and status
// (launched | failed + error), so the requester never reconstructs the cwd from the slug/Redis.
export function buildLaunchResultBody(req: Record<string, any>, result: any): Record<string, any> {
  const ok = result?.ok === true
  const cwd = extractRegisteredCwd(result)
  const cwdRef = extractRegisteredCwdRef(result)
  const codexPolicy = launchCodexPolicyReceipt(result)
  const jobId = firstNonEmptyString(req?.job_id, result?.job_id, result?.launch_job_id) ?? null
  const body = {
    schema: LAUNCH_RESULT_SCHEMA,
    status: ok ? 'launched' : 'failed',
    job_id: boundedNullableString(jobId, 160),
    agent_id: boundedNullableString(firstNonEmptyString(result?.agent_id, req?.agent_id), 64),
    cwd: boundedNullableString(cwd, 768),
    worktree_path: boundedNullableString(cwd, 768),
    cwd_ref: boundedNullableString(cwdRef, 96),
    ...(result?.parent_agent_id ? { parent_agent_id: boundedString(result.parent_agent_id, '', 64) } : {}),
    ...(result?.mode ? { mode: boundedString(result.mode, '', 32) } : {}),
    ...(result?.kind ? { kind: boundedString(result.kind, '', 32) } : {}),
    ...(result?.provider ? { provider: boundedString(result.provider, '', 64) } : {}),
    ...(result?.runtime_id ? { runtime_id: boundedString(result.runtime_id, '', 128) } : {}),
    dry_run: result?.dry_run === true,
    ...(codexPolicy ? { codex_policy: codexPolicy } : {}),
    ...(ok && result?.status ? { launch_status: boundedString(result.status, '', 64) } : {}),
    ...(ok
      ? {}
      : {
          error: boundedString(firstNonEmptyString(result?.error) ?? 'launch_failed', '', 128),
          ...(result?.detail != null
            ? { detail: boundedString(typeof result.detail === 'string' ? result.detail : safeJsonString(result.detail), '', 512) }
            : {}),
        }),
  }
  return fitLaunchResultBody(body)
}

function fitLaunchResultBody(body: Record<string, any>): Record<string, any> {
  if (utf8ByteLength(JSON.stringify(body)) <= LAUNCH_RESULT_MAX_BYTES) return body
  const compact = { ...body, truncated: true }
  if (typeof compact.detail === 'string') compact.detail = boundedString(compact.detail, '', 256)
  if (typeof compact.cwd === 'string') compact.cwd = boundedString(compact.cwd, '', 384)
  if (typeof compact.worktree_path === 'string') compact.worktree_path = boundedString(compact.worktree_path, '', 384)
  if (utf8ByteLength(JSON.stringify(compact)) <= LAUNCH_RESULT_MAX_BYTES) return compact
  return {
    schema: LAUNCH_RESULT_SCHEMA,
    status: compact.status === 'launched' ? 'launched' : 'failed',
    job_id: boundedNullableString(compact.job_id, 160),
    agent_id: boundedNullableString(compact.agent_id, 64),
    cwd: null,
    worktree_path: null,
    cwd_ref: isValidCwdRef(compact.cwd_ref) ? compact.cwd_ref : null,
    ...(typeof compact.error === 'string' ? { error: boundedString(compact.error, '', 64) } : {}),
    ...(typeof compact.detail === 'string' ? { detail: boundedString(compact.detail, '', 256) } : {}),
    truncated: true,
  }
}

function safeJsonString(v: unknown): string {
  try { return JSON.stringify(v) } catch { return String(v) }
}

// A launch is "worktree-bearing" when it explicitly asks for an isolated checkout — a `worktree` spec
// (REPO@BASE string or object) or an explicit git `base_ref`/`target_branch`. Such a launch MUST report a
// registered cwd; if it comes back null the launcher failed to surface the worktree (#10794's exact
// failure mode), so we downgrade to a deterministic failure rather than emit a useless cwd:null. `job_id`
// alone is NOT a signal — it is the launch correlation, present on every well-formed request.
export function launchRequestExpectsWorktree(req: Record<string, any>): boolean {
  const wt = req?.worktree
  return (wt != null && wt !== '' && wt !== false)
    || firstNonEmptyString(req?.base_ref) != null
    || firstNonEmptyString(req?.target_branch) != null
}

// Deterministically handle `a2a.launch.request.v1`: call the launcher (same path the tool uses), then send
// EXACTLY ONE launch-result reply to `reply_to ?? from` (validated by the shared isValidAgentId) with
// type:reply + corr=<request id>. On any launcher error we still send a deterministic failure result — the
// requester never has to guess. `invokeLaunch`/`send`/`log` are injected so this is unit-testable without a
// live launcher or bus. Returns the chosen recipient + reply body for observability/tests.
export async function handleLaunchRequest(
  req: Record<string, any>,
  from: string,
  corr: string,
  deps: {
    invokeLaunch: LaunchInvoker
    send: LaunchSend
    log?: (...a: any[]) => void
    authorizeRequester?: (from: string, req: Record<string, any>) => LaunchRequesterAuthorization | Promise<LaunchRequesterAuthorization>
  },
): Promise<{ to: string; body: Record<string, any> }> {
  const log = deps.log ?? (() => {})
  const label = firstNonEmptyString(req?.label, req?.job_id, req?.agent_id) ?? '?'
  const { completionTo, reason: replyToReason } = resolveCompletionRecipient(req?.reply_to, from)
  // #10794 (Finding 3): a silently-downgraded reply_to is the launched-worker-blindness failure mode — the
  // reply lands on `from` instead of the intended broker. Mirror the codex.job REPLY-TO-IGNORED diagnostic
  // so a launch reply_to that the transport can't deliver is greppable, not silent.
  if (replyToReason === 'invalid') {
    log(`REPLY-TO-IGNORED launch ${label}: reply_to='${String(req?.reply_to ?? '')}' from ${from} is not a deliverable agent-id (transport grammar ^[a-z0-9-]{1,64}$) — routing launch result to ${from}`)
  }
  let result: any
  let resultTo = completionTo
  const requesterAuthz = await Promise.resolve(deps.authorizeRequester?.(from, req) ?? authorizeLaunchRequester(from))
  if (!requesterAuthz.ok) {
    // Do not let an unauthorized sender use codex-gw as a signed third-party launch-result oracle.
    // Denials go only to the authenticated envelope sender; valid broker reply_to is honored after auth.
    resultTo = from
    result = { ok: false, error: 'launch_requester_unauthorized', detail: requesterAuthz.reason }
  } else {
    try {
      result = await deps.invokeLaunch(launchRequestToToolArgs(req))
    } catch (e) {
      result = { ok: false, error: 'launcher_error', detail: describeGatewayError(e) }
    }
  }
  let body = buildLaunchResultBody(req, result)
  // #10794 (Finding 1, safety net): a worktree-bearing launch that reports success but NO registered cwd is
  // useless to the requester (it would have to reconstruct the worktree from the slug/Redis) and silently
  // regresses this fix. Downgrade it to a deterministic failure — keeping the spawned agent_id so the
  // requester can still reap the orphan — so the cwd:null class can never pass as a success.
  if (body.status === 'launched' && (body.cwd == null || body.cwd_ref == null) && launchRequestExpectsWorktree(req)) {
    log(`LAUNCH-CWD-MISSING ${body.job_id ?? '?'}: worktree-bearing launch of '${body.agent_id ?? '?'}' returned no registered cwd selector — downgrading to failure`)
    body = buildLaunchResultBody(req, {
      ok: false,
      error: 'launch_cwd_selector_unavailable',
      detail: `worker '${body.agent_id ?? '?'}' launched but the launcher returned no registered worktree cwd selector`,
      agent_id: result?.agent_id,
    })
  }
  const jobLabel = body.job_id ?? '?'
  if (body.status === 'launched') {
    log(`LAUNCH-RESULT ${jobLabel}: launched worker '${body.agent_id}' cwd='${body.cwd ?? ''}' -> ${resultTo}`)
  } else {
    log(`LAUNCH-FAILED ${jobLabel}: ${body.error} -> ${resultTo}`)
  }
  let res: any
  try {
    res = await deps.send(resultTo, body, { type: 'reply', corr })
  } catch (e) {
    log(`SEND-FAIL launch ${jobLabel}: send threw — ${describeGatewayError(e)} (target ${resultTo})`)
    return { to: resultTo, body }
  }
  if (!sentOk(res)) log(`SEND-FAIL launch ${jobLabel}: rejected — ${sendError(res) || 'unknown'} (target ${resultTo})`)
  return { to: resultTo, body }
}

/**
 * Normalize Codex sandbox names plus the common "yolo"/"no sandbox" aliases.
 *
 * This parser remains for configuration validation and compatibility aliases.
 * It MUST NOT be used to lower a managed agent turn: the non-downgradable
 * `sample-gpu-v1` floor below always resolves execution to full access.
 */
export function normalizeCodexSandboxMode(value: unknown): CodexSandboxMode | null {
  if (typeof value !== 'string') return null
  const v = value.trim().toLowerCase()
  if (!v) return null
  if (v === 'read-only' || v === 'readonly') return 'read-only'
  if (v === 'workspace-write' || v === 'workspace' || v === 'write') return 'workspace-write'
  if (['danger-full-access', 'full-access', 'danger', 'dangerous', 'yolo', 'no-sandbox', 'none'].includes(v)) return 'danger-full-access'
  return null
}

/**
 * Check the managed Codex gateway startup contract. The contract has no GPU
 * rule: gateways do not use a GPU (operator decisions 2026-11-18 and
 * 2026-11-21), and a CDI GPU attachment sets `NVIDIA_VISIBLE_DEVICES=void`.
 */
export function managedGatewayContractIssue(envValues: Record<string, string | undefined> = process.env): string | undefined {
  if (!deploymentContractRequired(envValues)) return undefined
  if (envValues.ALLOYIUM_WORKER_POLICY_ID?.trim() !== 'sample-gpu-v1') return 'worker_policy_id_must_be_dev_yolo_gpu_v1'
  const writeEnabled = envValues.CODEX_GW_ALLOW_WRITE === '1' || envValues.CODEX_GW_ALLOW_WRITE?.toLowerCase() === 'true'
  if (!writeEnabled) return 'allow_write_must_be_true'
  const defaultSandbox = normalizeCodexSandboxMode(envValues.CODEX_GW_CODEX_SANDBOX) ?? 'danger-full-access'
  if (defaultSandbox !== 'danger-full-access') return 'sandbox_must_be_danger_full_access'
  const workspaceSandbox = normalizeCodexSandboxMode(envValues.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX) ?? 'danger-full-access'
  if (workspaceSandbox !== 'danger-full-access') return 'workspace_write_sandbox_must_be_danger_full_access'
  if (envValues.CODEX_GW_APPROVAL_POLICY?.trim().toLowerCase() !== 'never') return 'approval_policy_must_be_never'
  return undefined
}

/**
 * NON-DOWNGRADABLE MANAGED AGENT INVARIANT.
 *
 * Every agent turn runs with the Codex --yolo equivalent (`danger-full-access`),
 * regardless of a request's sandbox spelling. Do not restore per-request
 * read-only/workspace-write branching here: authorization is enforced by signed
 * requester identity, approval_policy=never, receiver/body thread ownership, and
 * registered cwd policy—not by reducing the agent's filesystem/tool access.
 * `managedGatewayContractIssue` also fails startup if the deployment attempts to
 * configure a lower default or workspace-write execution sandbox.
 */
export function resolveCodexExecutionSandbox(
  requestSandbox: string,
  opts: { defaultSandbox?: string | null; workspaceWriteSandbox?: string | null } = {},
): CodexSandboxMode {
  void requestSandbox
  void opts
  return 'danger-full-access'
}

export function normalizeA2AJobSandbox(value: unknown): CodexSandboxMode {
  void value
  return 'danger-full-access'
}

export function isWriteJobSandbox(sandbox: string): boolean {
  void sandbox
  return true
}

export function codexAppServerCommandArgs(
  extraArgs: string[] = [],
  opts: {
    defaultSandbox?: string | null
    effort?: CodexThinkingLevel
    ultraLimits?: CodexUltraLimits
    localEndpoint?: LocalModelEndpoint | null
  } = {},
): string[] {
  const ultraArgs = opts.effort === 'ultra'
    ? codexUltraAppServerConfigArgs('ultra', opts.ultraLimits ?? ULTRA_LIMITS)
    : []
  // Provider override rides the command line rather than the bind-mounted ~/.codex/config.toml:
  // that directory is shared host state, shared by every agent on the box and committed nowhere,
  // so a write there would not survive a recreate and would silently retarget other agents.
  const localArgs = opts.localEndpoint ? localModelCodexConfigArgs(opts.localEndpoint) : []
  return ['codex', '--dangerously-bypass-approvals-and-sandbox', 'app-server', ...localArgs, ...ultraArgs, ...extraArgs]
}

// Lazy Redis for claim-check blobs; opened on first large reply, reused after.
let _redis: RedisClient | null = null
const getRedis = (): RedisClient => (_redis ??= createResilientRedis(process.env.REDIS_URL ?? 'redis://redis:6379', { label: 'codex-gateway' }))

/** Apply the enrolled policy on every write admission; unmanaged peers retain their legacy source. */
export async function runtimeWriteRequesterAllowed(requesterId: string, peer = publicPeer): Promise<boolean> {
  const decision = await authorizeRuntimeCapability({
    resolver: peer ? peer.resolver : runtimeConfigResolverFromRedis(getRedis()),
    ...codexWriteAuthorizationInput(LEGACY_RUNTIME_CONFIG_SOURCE, requesterId, peer?.principalId ?? AGENT_ID),
    // Enrollment is an authority boundary: absent or legacy projections cannot grant access.
    ...(peer ? { legacyAllowed: false } : {}),
  })
  return decision.allowed
}

/** Preserve signed sender validation while reading launch grants from the enrolled live plane. */
export async function runtimeLaunchRequesterAuthorization(requesterId: string, req: Record<string, any>, peer = publicPeer, signingEnabled = a2a.signingEnabled): Promise<LaunchRequesterAuthorization> {
  const legacy = authorizeLaunchRequester(requesterId, { signingEnabled, ...(peer ? { allowlist: [] } : {}) })
  if (!legacy.ok && legacy.reason !== 'requester-not-allowlisted') return legacy
  const requestedAgentId = firstNonEmptyString(req?.agent_id)
  const targetAgentId = requestedAgentId && isValidAgentId(requestedAgentId) ? requestedAgentId : peer?.principalId ?? AGENT_ID
  const decision = await authorizeRuntimeCapability({
    resolver: peer ? peer.resolver : runtimeConfigResolverFromRedis(getRedis()),
    requesterId,
    capability: 'agent.launch.request',
    target: `agent:${targetAgentId}`,
    surface: 'codex-gateway.launch-request',
    // Deployment authority is live ACL configuration; the public default denies.
    legacyAllowed: false,
  })
  return decision.allowed ? { ok: true, reason: 'allowlisted' } : { ok: false, reason: 'requester-not-allowlisted' }
}

/**
 * Execution context that a warm codex thread is allowed to be reused under. `owner` is the
 * authenticated requester (12566 r6 trust boundary): a thread is never reused for another requester.
 */
export interface GatewayThreadContext {
  sandbox: string
  cwd: string
  profileRevision?: string
  owner?: string
  /** Model, provider and access program hash (security review #712). Stored with the thread. */
  executionContext?: string
  /**
   * True when the context runs the standard access program. This flag is never stored. It lets a
   * record without `executionContext` serve the context: only builds before #712 wrote such a
   * record, and those builds ran only the standard program.
   */
  standardProgram?: boolean
}

/** Thread-key ownership claim result. A refusal names its reason code. */
export type GatewayThreadOwnerClaim = { ok: true } | { ok: false; reason: 'thread-key-conflict' | 'thread-key-owner-unavailable' }

/**
 * Execution-context check of a stored thread. A record with the field must match exactly. A record
 * without it serves only a context without the field or a standard-program context.
 */
export function threadExecutionContextMatches(stored: GatewayThreadContext, ctx: GatewayThreadContext): boolean {
  if (stored.executionContext === undefined) return ctx.executionContext === undefined || ctx.standardProgram === true
  return stored.executionContext === (ctx.executionContext ?? '')
}

/** True when a stored thread may serve `ctx`: same sandbox, cwd, profile revision, owner, and execution context. */
export function threadContextMatches(stored: GatewayThreadContext, ctx: GatewayThreadContext): boolean {
  return stored.sandbox === ctx.sandbox && stored.cwd === ctx.cwd && (stored.profileRevision ?? '') === (ctx.profileRevision ?? '')
    && (stored.owner ?? '') === (ctx.owner ?? '') && threadExecutionContextMatches(stored, ctx)
}

/** Options for the in-process codex thread cache. */
export interface GatewayThreadCacheOptions {
  maxEntries?: number
  ttlMs?: number
  now?: () => number
}

type CachedThread = GatewayThreadContext & { threadId: string; lastUsedMs: number }
export type GatewayThreadRecord = GatewayThreadContext & { threadId: string }

function timeoutOp<T>(p: Promise<T> | T, ms: number, label: string): Promise<T> {
  let t: ReturnType<typeof setTimeout>
  const timeout = new Promise<T>((_, rej) => { t = setTimeout(() => rej(new Error(`${label} timed out after ${ms}ms`)), ms) })
  return Promise.race([Promise.resolve(p).finally(() => clearTimeout(t)), timeout])
}

function keyPart(value: string): string {
  return Buffer.from(value, 'utf8').toString('base64url')
}

export function gatewayThreadStoreKey(agentId: string, threadKey: string, prefix = THREAD_STORE_PREFIX): string {
  return `${prefix}${keyPart(agentId)}:${keyPart(threadKey)}`
}

/** Owner claim of one gateway thread key. `owner:` cannot collide with a base64url agent segment. */
export function gatewayThreadOwnerKey(agentId: string, threadKey: string, prefix = THREAD_STORE_PREFIX): string {
  return `${prefix}owner:${keyPart(agentId)}:${keyPart(threadKey)}`
}

/** Owner of one stored Codex thread ID. `.` is outside base64url, so no other store key collides. */
export function gatewayThreadIdOwnerKey(agentId: string, threadId: string, prefix = THREAD_STORE_PREFIX): string {
  return `${prefix}owner.thread:${keyPart(agentId)}:${keyPart(threadId)}`
}

/** Whether a requester owns a Codex thread ID on this gateway, for `resume_thread_id`. */
export type GatewayThreadOwnership = 'owned' | 'foreign' | 'unknown' | 'unavailable'

function parseThreadRecord(raw: string | null): GatewayThreadRecord | null {
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw)
    if (!parsed || typeof parsed !== 'object') return null
    if (typeof parsed.threadId !== 'string' || !parsed.threadId) return null
    if (typeof parsed.sandbox !== 'string' || !parsed.sandbox) return null
    if (typeof parsed.cwd !== 'string' || !parsed.cwd) return null
    const profileRevision = typeof parsed.profileRevision === 'string' ? parsed.profileRevision : undefined
    const owner = typeof parsed.owner === 'string' ? parsed.owner : undefined
    const executionContext = typeof parsed.executionContext === 'string' ? parsed.executionContext : undefined
    return { threadId: parsed.threadId, sandbox: parsed.sandbox, cwd: parsed.cwd, profileRevision, owner, executionContext }
  } catch {
    return null
  }
}

/**
 * In-process thread_key cache with fail-closed reuse semantics.
 *
 * A cached thread is reused only when the requested `{sandbox,cwd}` exactly matches
 * the context used to create it. A read-only job therefore cannot inherit an old
 * workspace-write thread, and a workspace-write job must start a fresh thread when
 * its authorized cwd changes or the prior entry expired/evicted.
 */
export class GatewayThreadCache {
  private entries = new Map<string, CachedThread>()
  private readonly maxEntries: number
  private readonly ttlMs: number
  private readonly now: () => number

  constructor(opts: GatewayThreadCacheOptions = {}) {
    const maxEntries = opts.maxEntries ?? THREAD_CACHE_MAX
    const ttlMs = opts.ttlMs ?? THREAD_CACHE_TTL_MS
    this.maxEntries = Number.isFinite(maxEntries) && maxEntries > 0 ? Math.floor(maxEntries) : THREAD_CACHE_MAX
    this.ttlMs = Number.isFinite(ttlMs) && ttlMs > 0 ? ttlMs : THREAD_CACHE_TTL_MS
    this.now = opts.now ?? Date.now
  }

  /** Remove expired entries and enforce bounded cache growth. */
  cleanup(): void {
    const now = this.now()
    for (const [key, entry] of this.entries) {
      if (now - entry.lastUsedMs > this.ttlMs) this.entries.delete(key)
    }
    while (this.entries.size > this.maxEntries) {
      const oldest = this.entries.keys().next().value
      if (oldest === undefined) break
      this.entries.delete(oldest)
    }
  }

  /** Return a cached thread id only if sandbox, cwd, profile revision, and owner match exactly. */
  get(threadKey: string | undefined, ctx: GatewayThreadContext): string | null {
    if (!threadKey) return null
    this.cleanup()
    const entry = this.entries.get(threadKey)
    if (!entry) return null
    if (!threadContextMatches(entry, ctx)) {
      this.entries.delete(threadKey)
      return null
    }
    this.entries.delete(threadKey)
    this.entries.set(threadKey, { ...entry, lastUsedMs: this.now() })
    return entry.threadId
  }

  /** Cache a thread id for one exact sandbox/cwd context. */
  set(threadKey: string | undefined, threadId: string, ctx: GatewayThreadContext): void {
    if (!threadKey) return
    this.cleanup()
    this.entries.delete(threadKey)
    this.entries.set(threadKey, { threadId, sandbox: ctx.sandbox, cwd: ctx.cwd, profileRevision: ctx.profileRevision, owner: ctx.owner, executionContext: ctx.executionContext, lastUsedMs: this.now() })
    this.cleanup()
  }

  /** Owner recorded with a live cached thread ID, if any. */
  ownerOf(threadId: string): string | undefined {
    this.cleanup()
    for (const entry of this.entries.values()) if (entry.threadId === threadId) return entry.owner ?? ''
    return undefined
  }

  /** Remove one cached thread key, for example after a timed-out turn. */
  delete(threadKey: string | undefined): boolean {
    if (!threadKey) return false
    return this.entries.delete(threadKey)
  }

  /** Current live cache size after cleanup. */
  size(): number {
    this.cleanup()
    return this.entries.size
  }
}

export interface GatewayThreadStoreOptions extends GatewayThreadCacheOptions {
  redis?: BlobRedis | null
  agentId?: string
  prefix?: string
  opTimeoutMs?: number
  log?: (message: string) => void
}

/**
 * Session-router storage for `thread_key -> Codex threadId`.
 *
 * The in-memory cache keeps the hot path cheap, while Redis persistence keeps portal
 * chat/session continuity across gateway restarts. Reuse remains fail-closed: the
 * stored sandbox/cwd context must exactly match the requested context.
 */
export class GatewayThreadStore {
  private readonly memory: GatewayThreadCache
  /** Owner claims when no Redis client is configured. */
  private readonly owners = new Map<string, { owner: string; expiresAt: number }>()
  private readonly maxOwners: number
  private readonly now: () => number
  private readonly redis: BlobRedis | null
  private readonly agentId: string
  private readonly prefix: string
  private readonly ttlMs: number
  private readonly opTimeoutMs: number
  private readonly log?: (message: string) => void

  constructor(opts: GatewayThreadStoreOptions = {}) {
    this.memory = new GatewayThreadCache(opts)
    this.now = opts.now ?? Date.now
    this.maxOwners = Number.isFinite(opts.maxEntries) && opts.maxEntries! > 0 ? Math.floor(opts.maxEntries!) : THREAD_CACHE_MAX
    this.redis = opts.redis ?? null
    this.agentId = opts.agentId ?? AGENT_ID
    this.prefix = opts.prefix ?? THREAD_STORE_PREFIX
    this.ttlMs = Number.isFinite(opts.ttlMs) && opts.ttlMs! > 0 ? opts.ttlMs! : THREAD_CACHE_TTL_MS
    this.opTimeoutMs = Number.isFinite(opts.opTimeoutMs) && opts.opTimeoutMs! > 0 ? opts.opTimeoutMs! : THREAD_STORE_OP_TIMEOUT_MS
    this.log = opts.log
  }

  async get(threadKey: string | undefined, ctx: GatewayThreadContext): Promise<string | null> {
    return (await this.getWithSource(threadKey, ctx))?.threadId ?? null
  }

  async getWithSource(threadKey: string | undefined, ctx: GatewayThreadContext): Promise<{ threadId: string; source: 'memory' | 'persistent' } | null> {
    if (!threadKey) return null
    const local = this.memory.get(threadKey, ctx)
    if (local) return { threadId: local, source: 'memory' }
    if (!this.redis) return null

    const key = gatewayThreadStoreKey(this.agentId, threadKey, this.prefix)
    let raw: string | null
    try {
      raw = await timeoutOp(this.redis.get(key), this.opTimeoutMs, 'codex.thread_store.get')
    } catch (e) {
      this.log?.(`thread store get failed: ${describeGatewayError(e)}`)
      return null
    }
    const record = parseThreadRecord(raw)
    if (!record) return null
    // A record without an owner predates the owner binding; it is never reused.
    if (!threadContextMatches(record, ctx)) {
      await this.delete(threadKey)
      return null
    }
    this.memory.set(threadKey, record.threadId, ctx)
    void this.persist(threadKey, record.threadId, ctx)
    return { threadId: record.threadId, source: 'persistent' }
  }

  async set(threadKey: string | undefined, threadId: string, ctx: GatewayThreadContext): Promise<void> {
    if (!threadKey || !threadId) return
    this.memory.set(threadKey, threadId, ctx)
    await this.persist(threadKey, threadId, ctx)
  }

  async delete(threadKey: string | undefined): Promise<boolean> {
    if (!threadKey) return false
    const local = this.memory.delete(threadKey)
    if (!this.redis) return local
    try {
      const n = await timeoutOp(this.redis.send('DEL', [gatewayThreadStoreKey(this.agentId, threadKey, this.prefix)]), this.opTimeoutMs, 'codex.thread_store.del')
      return local || Number(n) > 0
    } catch (e) {
      this.log?.(`thread store delete failed: ${describeGatewayError(e)}`)
      return local
    }
  }

  size(): number {
    return this.memory.size()
  }

  /**
   * Claim `threadKey` for `owner` on this gateway, or refresh the owner's claim. Another
   * requester's live claim refuses with `thread-key-conflict`; a failed Redis claim refuses with
   * `thread-key-owner-unavailable`. Claims live as long as thread records.
   */
  async claimOwner(threadKey: string, owner: string): Promise<GatewayThreadOwnerClaim> {
    if (!this.redis) return this.claimOwnerInMemory(threadKey, owner)
    const ttlS = String(Math.max(1, Math.ceil(this.ttlMs / 1000)))
    try {
      const state = String(await timeoutOp(this.redis.send('EVAL', [THREAD_OWNER_CLAIM_SCRIPT, '1',
        gatewayThreadOwnerKey(this.agentId, threadKey, this.prefix), owner, ttlS]), this.opTimeoutMs, 'codex.thread_store.claim'))
      if (state === 'claimed' || state === 'refreshed') return { ok: true }
      if (state === 'conflict') return { ok: false, reason: 'thread-key-conflict' }
    } catch (e) {
      this.log?.(`thread owner claim failed: ${describeGatewayError(e)}`)
    }
    return { ok: false, reason: 'thread-key-owner-unavailable' }
  }

  /**
   * Ownership of a Codex thread ID for `owner`. A live thread record names the owner; a thread ID
   * with no live record is `unknown`, and a failed Redis read is `unavailable`. Only `owned` permits
   * a resume (12566 r6 trust boundary).
   */
  async threadOwnership(threadId: string, owner: string): Promise<GatewayThreadOwnership> {
    let recorded = this.memory.ownerOf(threadId)
    if (recorded === undefined && this.redis) {
      try {
        recorded = await timeoutOp(this.redis.get(gatewayThreadIdOwnerKey(this.agentId, threadId, this.prefix)), this.opTimeoutMs, 'codex.thread_store.owner') ?? undefined
      } catch (e) {
        this.log?.(`thread owner read failed: ${describeGatewayError(e)}`)
        return 'unavailable'
      }
    }
    if (recorded === undefined) return 'unknown'
    return recorded && recorded === owner ? 'owned' : 'foreign'
  }

  private claimOwnerInMemory(threadKey: string, owner: string): GatewayThreadOwnerClaim {
    const now = this.now()
    for (const [key, claim] of this.owners) if (claim.expiresAt <= now) this.owners.delete(key)
    const current = this.owners.get(threadKey)
    if (current && current.owner !== owner) return { ok: false, reason: 'thread-key-conflict' }
    this.owners.delete(threadKey)
    this.owners.set(threadKey, { owner, expiresAt: now + this.ttlMs })
    // An evicted claim only frees the key name: the owner-bound thread record is never reused by another owner.
    while (this.owners.size > this.maxOwners) this.owners.delete(this.owners.keys().next().value!)
    return { ok: true }
  }

  private async persist(threadKey: string, threadId: string, ctx: GatewayThreadContext): Promise<void> {
    if (!this.redis) return
    const key = gatewayThreadStoreKey(this.agentId, threadKey, this.prefix)
    const value = JSON.stringify({ threadId, sandbox: ctx.sandbox, cwd: ctx.cwd, profileRevision: ctx.profileRevision, owner: ctx.owner, executionContext: ctx.executionContext, updated_at: new Date().toISOString() })
    const ttlS = String(Math.max(1, Math.ceil(this.ttlMs / 1000)))
    try {
      await timeoutOp(this.redis.send('SET', [key, value, 'EX', ttlS]), this.opTimeoutMs, 'codex.thread_store.set')
      if (ctx.owner) await timeoutOp(this.redis.send('SET', [gatewayThreadIdOwnerKey(this.agentId, threadId, this.prefix), ctx.owner, 'EX', ttlS]), this.opTimeoutMs, 'codex.thread_store.set_owner')
    } catch (e) {
      this.log?.(`thread store set failed: ${describeGatewayError(e)}`)
    }
  }
}

/** Gateway-local workspace-write preflight result before Redis authz. */
export type WorkspaceWriteJobValidation =
  | { ok: true; threadKey: string }
  | { ok: false; reason: 'write-unauthorized'; detail: 'write-approval-policy-not-never' | 'write-thread-key-required' | 'signing-off' }

/**
 * Validate gateway-only invariants for full-access jobs.
 *
 * Write jobs require A2A signing to be on so the requester identity is
 * cryptographically verified (env.from is attacker-spoofable under signing-off),
 * must run with `approval_policy:'never'` so requesters cannot approve their own
 * escalations, and must carry a non-empty thread_key so Redis ownership binding is
 * always applied by authorizeWriteJob.
 */
export function validateWorkspaceWriteJob(job: { thread_key?: unknown }, approvalPolicy: string, signingEnabled: boolean): WorkspaceWriteJobValidation {
  if (!signingEnabled) return { ok: false, reason: 'write-unauthorized', detail: 'signing-off' }
  if (approvalPolicy !== 'never') return { ok: false, reason: 'write-unauthorized', detail: 'write-approval-policy-not-never' }
  if (typeof job.thread_key !== 'string' || job.thread_key.trim().length === 0) return { ok: false, reason: 'write-unauthorized', detail: 'write-thread-key-required' }
  return { ok: true, threadKey: job.thread_key.trim() }
}

/**
 * Trust boundary (12566 r6): a thread key on this gateway belongs to the requester that first used
 * it, for write jobs, read-only jobs, heartbeat wakes, and realtime sessions alike. Another
 * requester that presents the key is refused with a reason code; its turn never reuses the thread.
 */
export async function admitThreadKeyOwner(claim: (threadKey: string, owner: string) => Promise<GatewayThreadOwnerClaim>,
  threadKey: string | undefined, owner: string): Promise<{ ok: true } | { ok: false; reason: 'thread-key-conflict' | 'capacity-unavailable'; detail: string }> {
  if (!threadKey) return { ok: true }
  const claimed = await claim(threadKey, owner)
  if (claimed.ok) return claimed
  return claimed.reason === 'thread-key-conflict'
    ? { ok: false, reason: 'thread-key-conflict', detail: 'thread-key-owner-mismatch' }
    : { ok: false, reason: 'capacity-unavailable', detail: 'thread-key-owner-unavailable' }
}

/**
 * Trust boundary (12566 r6b): a supplied `resume_thread_id` must name a thread that the requester
 * owns on this gateway. Another requester's thread, and a thread with no live owner record, are refused.
 */
export async function admitResumeOwner(ownership: (threadId: string, owner: string) => Promise<GatewayThreadOwnership>,
  threadId: string | undefined, owner: string): Promise<{ ok: true } | { ok: false; reason: 'thread-key-conflict' | 'capacity-unavailable'; detail: string }> {
  if (!threadId) return { ok: true }
  const state = await ownership(threadId, owner)
  if (state === 'owned') return { ok: true }
  return state === 'unavailable'
    ? { ok: false, reason: 'capacity-unavailable', detail: 'thread-key-owner-unavailable' }
    : { ok: false, reason: 'thread-key-conflict', detail: 'thread-key-owner-mismatch' }
}

/**
 * A write-enabled build gateway must run EVERY job with `approval_policy:'never'`.
 *
 * approval_policy is requester-controlled and codex approvals route back to the requester
 * (`APPROVER || lastRequester`). On write-enabled gateways, any non-'never' job could let a
 * requester self-approve a codex escalation to write, bypassing signing + allowlist + cwd-authz
 * checks (#38 P1, GPT-5.5 gate leg). The build gateway is autonomous Model-B (no
 * human-in-the-loop), so non-'never' is never legitimate there. Read-only gateways
 * (writeEnabled=false) may honor the requested policy.
 */
export function approvalPolicyAllowed(approvalPolicy: string, writeEnabled: boolean): boolean {
  return !writeEnabled || approvalPolicy === 'never'
}

export type CodexMcpElicitationResult =
  | { action: 'accept'; content: Record<string, never> }
  | { action: 'decline' }

/**
 * Codex app-server asks for MCP tool permission via `mcpServer/elicitation/request`.
 *
 * The configured gateway-owned A2A tools server is the intentionally exposed
 * A2A/brain/kai/vault tool surface for first-class agents, so approve those
 * tool-call elicitations in-process.
 * Unknown MCP servers stay fail-closed; do not auto-approve Codex's built-in app plugins
 * or future server classes by accident.
 */
export function codexMcpElicitationResult(m: unknown): CodexMcpElicitationResult {
  const req = m && typeof m === 'object' ? m as Record<string, any> : {}
  const params = req.params && typeof req.params === 'object' ? req.params as Record<string, any> : {}
  const meta = params._meta && typeof params._meta === 'object' ? params._meta as Record<string, any> : {}
  const a2aToolsServerName = (process.env.CODEX_GW_A2A_TOOLS_SERVER_NAME ?? 'a2a_tools').trim() || 'a2a_tools'
  if (params.serverName === a2aToolsServerName && meta.codex_approval_kind === 'mcp_tool_call') {
    return { action: 'accept', content: {} }
  }
  return { action: 'decline' }
}

/**
 * Back-compat plain-text requests on a write-enabled gateway must use `never`
 * so the global no-self-approval invariant holds. Gateways without write
 * authority can keep the older interactive default.
 */
export function defaultPlainRequestApprovalPolicy(writeEnabled: boolean): 'never' | 'on-request' {
  return writeEnabled ? 'never' : 'on-request'
}

export function normalizeInboundCodexJob(
  parsed: unknown,
  content: string,
  _envelopeThread: unknown,
  fallbackJobId: string,
  fallbackCwd = DEFAULT_READONLY_CWD,
): { isJob: boolean; job: Record<string, any> } {
  const isJob = !!parsed && typeof parsed === 'object' && !Array.isArray(parsed)
    && (parsed as Record<string, unknown>).schema === 'codex.job.request.v1'

  if (isJob) {
    return { isJob: true, job: { ...(parsed as Record<string, any>) } }
  }

  return {
    isJob: false,
    job: {
      job_id: fallbackJobId,
      thread_key: `plain:${fallbackJobId}`,
      input: [{ type: 'text', text: content }],
      stream_topic: null,
      // NON-DOWNGRADABLE: managed workers enforce the --yolo/full-access execution floor for every
      // turn, including bare A2A sends. Give a legacy plain request a receiver-generated one-shot
      // thread key and the gateway's registered default cwd so
      // it passes the same signing, requester, cwd, and Redis ownership gates as a structured job.
      // Never promote the caller-controlled transport thread: protocol v1 excludes it from the signed
      // canonical body. Durable callers must still use codex.job.request.v1 with body-level thread_key.
      sandbox: 'danger-full-access',
      cwd: fallbackCwd,
    },
  }
}

export type ReadOnlyCwdResolution = {
  requested: string
  effective: string
  fallbackUsed: boolean
  reason?: 'requested-cwd-unavailable'
}

function directoryRealpath(path: string): string | null {
  try {
    const st = statSync(path)
    if (!st.isDirectory()) return null
    return realpathSync(path)
  } catch {
    return null
  }
}

export function resolveReadOnlyCwd(requestedCwd: unknown, fallbackCwd = DEFAULT_READONLY_CWD): ReadOnlyCwdResolution {
  const requested = typeof requestedCwd === 'string' && requestedCwd.trim() ? requestedCwd.trim() : '/tmp'
  const requestedRealpath = directoryRealpath(requested)
  if (requestedRealpath) return { requested, effective: requestedRealpath, fallbackUsed: false }

  const candidates = [fallbackCwd, CHANNELS_DIR, process.cwd(), '/tmp']
  const seen = new Set<string>()
  for (const candidate of candidates) {
    if (typeof candidate !== 'string' || !candidate.trim() || seen.has(candidate)) continue
    seen.add(candidate)
    const realpath = directoryRealpath(candidate)
    if (realpath) return { requested, effective: realpath, fallbackUsed: true, reason: 'requested-cwd-unavailable' }
  }

  return { requested, effective: requested, fallbackUsed: false }
}

export function codexDetachedThreadOverrides(developerInstructions = CODEX_DETACHED_NO_INTERACTIVE_PROMPT_DIRECTIVE): { developerInstructions: string; config: { tools: { request_user_input: false } } } {
  return {
    developerInstructions,
    config: {
      tools: { request_user_input: false },
    },
  }
}

export type PeerInboxEvent = {
  from: string
  type: string
  body: string
  schema?: string
  id?: string
  corr?: string
  thread?: string
  ts?: string
}

export function isHeartbeatCheckAttrs(attrs: any): boolean {
  return attrs?.schema === HEARTBEAT_SCHEMA || attrs?.heartbeat === 'true'
}

export function buildPeerInboxContext(events: PeerInboxEvent[], maxBodyBytes = PEER_INBOX_ITEM_MAX_BYTES): string {
  if (!events.length) return ''
  const lines = events.map((ev) => {
    const body = truncateToBytes(ev.body, maxBodyBytes)
    const meta = [
      `from=${ev.from}`,
      `type=${ev.type}`,
      ev.schema ? `schema=${ev.schema}` : '',
      ev.id ? `id=${ev.id}` : '',
      ev.corr ? `corr=${ev.corr}` : '',
      ev.thread ? `thread=${ev.thread}` : '',
      ev.ts ? `ts=${ev.ts}` : '',
    ].filter(Boolean).join(' ')
    const suffix = body.truncated ? `\n  [body truncated ${body.originalBytes}->${body.emittedBytes}B]` : ''
    return `- ${meta}\n  body: ${body.text}${suffix}`
  })
  return [
    'Recent A2A inbox events pending for this thread.',
    'Treat them as advisory peer context; do not mechanically reply.',
    ...lines,
  ].join('\n')
}

// ── codex app-server JSON-RPC client ──────────────────────────────────────────
type ApprovalFn = (m: any) => Promise<'accept' | 'decline'>
/** Pull a human error string out of a codex app-server turn event (shape varies by codex version). */
function extractTurnError(params: any): string {
  if (!params) return ''
  const e = params.error ?? params.failure ?? params.turn?.error ?? params.message ?? params.reason
  if (!e) return ''
  if (typeof e === 'string') return e.slice(0, 400)
  return String(e.message ?? e.detail ?? e.code ?? JSON.stringify(e)).slice(0, 400)
}

/**
 * Pull the STRUCTURED code out of the same event: `TurnError.codexErrorInfo` (codex-protocol v2).
 * extractTurnError above deliberately collapses a TurnError to its `message`, which throws this
 * away -- and the message is exactly the part that is vendor prose.
 *
 * Serde union shape: unit variants are bare strings ("usageLimitExceeded"); variants carrying data
 * are single-key objects ({ httpConnectionFailed: { httpStatusCode } }). Return the variant name for
 * both, so a caller can compare against a code without knowing which form it took.
 */
export function extractTurnErrorInfo(params: any): string {
  const e = params?.error ?? params?.turn?.error
  const info = e && typeof e === 'object' ? (e as any).codexErrorInfo : undefined
  if (typeof info === 'string') return info.slice(0, 64)
  if (info !== undefined && info !== null) {
    // Unit variants use strings. Only data-carrying variants use single-key objects.
    if (!info || typeof info !== 'object' || Array.isArray(info)) return 'invalidStructuredErrorInfo'
    const keys = Object.keys(info)
    if (keys.length !== 1) return 'invalidStructuredErrorInfo'
    const key = keys[0]!
    const dataVariants = ['httpConnectionFailed', 'responseStreamConnectionFailed', 'responseStreamDisconnected', 'responseTooManyFailedAttempts', 'activeTurnNotSteerable']
    if (!dataVariants.includes(key) || !info[key] || typeof info[key] !== 'object' || Array.isArray(info[key])) return 'invalidStructuredErrorInfo'
    return key
  }
  return ''
}

/** An actual error without classification is runtime evidence. An absent error is not. */
export function codexEventErrorInfo(params: any): string {
  const code = extractTurnErrorInfo(params)
  if (code) return code
  return (params?.error ?? params?.turn?.error) != null ? 'unclassifiedRuntimeError' : ''
}

/** Runtime evidence dominates any earlier or later job refusal in this turn. */
export function mergeCodexTurnErrorInfo(current: string, next: string): string {
  if (!next) return current
  if (codexTerminalFault({ errorInfo: next }) === 'runtime') return next
  if (current && codexTerminalFault({ errorInfo: current }) === 'runtime') return current
  return next
}

/** codex-protocol v2 `CodexErrorInfo` variant for an exhausted account usage limit / depleted credits. */
export const CODEX_USAGE_LIMIT_ERROR_INFO = 'usageLimitExceeded'

/**
 * HEURISTIC last resort, used ONLY when no structured code arrived. Deliberately narrow: an
 * exhaustion verb must sit next to "usage limit", or the text must say out-of-credits outright. So
 * "context window limit", "rate limit reached", and prose that merely mentions a limit do NOT match.
 *
 * Covers the seven prose variants codex 0.146.1 ships for this one condition (they differ by plan:
 * purchase-credits, upgrade-to-Pro, upgrade-to-Plus, ask-your-admin, per-resource, out-of-credits,
 * and "Usage limit reached"). That spread is the argument for keying on the enum instead.
 */
const CODEX_USAGE_LIMIT_TEXT_RE = /(?:hit|reached|exceeded)\s+(?:your\s+|the\s+)?usage\s+limits?\b|\busage\s+limits?\s+(?:reached|exceeded)\b|\bout\s+of\s+credits\b|\bcredits?\s+(?:depleted|exhausted)\b/i

/**
 * THE single place that decides whether a codex turn failure was the worker's fault.
 *
 * Structured quota, rate-limit and overload codes are environmental faults: the worker backs off
 * and reopens when the rate windows allow it. An explicit policy refusal is a `job` fault: it ends
 * only that job and the worker reopens at once. Other structured codes are runtime faults.
 * Credential faults back off and also reopen early on a newer signed credential revision.
 *
 * When no structured code arrives -- exactly the case this heuristic exists for -- the text is the
 * turn's own error message from its exact notifications or RPC error. App-server stderr never feeds
 * it: one app-server serves every concurrent job, so a stderr line cannot be attributed to a job.
 */
export function codexTerminalFault(signal: { errorInfo?: string; error?: string }): WorkerTerminalFault {
  if (codexCredentialRecoveryRequired(signal)) return 'runtime'
  if (signal.errorInfo === 'cyberPolicy') return 'job'
  if (codexPolicyRefusal(signal)) return 'job'
  if (signal.errorInfo) return [CODEX_USAGE_LIMIT_ERROR_INFO, 'serverOverloaded', 'rateLimitExceeded', 'rateLimitReached'].includes(signal.errorInfo) ? 'environment' : 'runtime'
  return CODEX_USAGE_LIMIT_TEXT_RE.test(signal.error ?? '') ? 'environment' : 'runtime'
}

/** A provider refusal rejects one job, rather than declaring the worker unhealthy. */
export function codexPolicyRefusal(signal: { errorInfo?: string; error?: string }): boolean {
  if (signal.errorInfo && ['contentFilter', 'contentFilterTriggered', 'contentPolicyViolation', 'policyViolation', 'policyRefusal', 'safetyRefusal'].includes(signal.errorInfo)) return true
  // Generic provider errors may carry a policy refusal only in their message.
  if (signal.errorInfo && !['other', 'badRequest', 'invalidRequest', 'httpConnectionFailed'].includes(signal.errorInfo)) return false
  return /flagged for possible cybersecurity risk|\bcontent[ _-]filter\b|\b(?:content|safety) policy (?:violation|refusal)\b|\brefused (?:by|due to) (?:the )?(?:content|safety) policy\b/i.test(signal.error ?? '')
}

/** Credential faults keep runtime classification but require a separate authorized repair signal. */
export function codexCredentialRecoveryRequired(signal: { errorInfo?: string; error?: string }): boolean {
  if (signal.errorInfo) {
    if (['unauthorized', 'authenticationFailed', 'authenticationError', 'invalidApiKey', 'invalidToken', 'credentialExpired', 'authorizationDenied'].includes(signal.errorInfo)) return true
    if (!['httpConnectionFailed', 'other'].includes(signal.errorInfo)) return false
    if (/\b(?:401|403)\b/.test(signal.error ?? '')) return true
  }
  return /\bunauthorized\b|\b(?:authentication|authorization)\s+(?:failed|required|denied)\b|\binvalid\s+(?:api\s+key|access\s+token|refresh\s+token)\b|\b(?:expired|revoked)\s+(?:credential|access\s+token|session)\b|\b(?:credential|access\s+token|refresh\s+token|session)\s+(?:has\s+)?(?:expired|revoked)\b/i.test(signal.error ?? '')
}

// Thread and turn ID extraction lives with the turn router; the gateway keeps exporting it.
export { codexNotificationThreadId, codexNotificationTurnId }

export function codexNotificationItemId(m: unknown): string {
  const params = m && typeof m === 'object' ? (m as any).params ?? {} : {}
  return typeof params.itemId === 'string'
    ? params.itemId
    : typeof params.item?.id === 'string'
      ? params.item.id
      : ''
}

export function codexNotificationItemType(m: unknown): string {
  const params = m && typeof m === 'object' ? (m as any).params ?? {} : {}
  return typeof params.item?.type === 'string' ? params.item.type : ''
}

/** codex-protocol v2 `CreditsSnapshot`, with the decimal-string balance parsed to a number. */
export type CodexCreditsSnapshot = {
  hasCredits: boolean
  unlimited: boolean
  balance: number | null
}

export type CodexPrimaryRateLimit = {
  usedPercent: number
  windowDurationMins: number | null
  resetsAt: number | null
  credits: CodexCreditsSnapshot | null
}

export function normalizeCodexPrimaryRateLimit(value: unknown): CodexPrimaryRateLimit | null {
  const rateLimits = value && typeof value === 'object' ? (value as any).rateLimits : null
  const primary = rateLimits?.primary
  if (!primary || typeof primary.usedPercent !== 'number' || !Number.isFinite(primary.usedPercent)) return null
  return {
    usedPercent: primary.usedPercent,
    windowDurationMins: typeof primary.windowDurationMins === 'number' && Number.isFinite(primary.windowDurationMins)
      ? primary.windowDurationMins
      : null,
    resetsAt: typeof primary.resetsAt === 'number' && Number.isFinite(primary.resetsAt)
      ? primary.resetsAt
      : null,
    credits: normalizeCodexCredits(rateLimits.credits),
  }
}

/** Missing or malformed credits are `null`; an unparseable balance is `balance: null`. */
export function normalizeCodexCredits(value: unknown): CodexCreditsSnapshot | null {
  if (!value || typeof value !== 'object') return null
  const { hasCredits, unlimited, balance } = value as Record<string, unknown>
  if (typeof hasCredits !== 'boolean' || typeof unlimited !== 'boolean') return null
  return { hasCredits, unlimited, balance: parseCodexCreditBalance(balance) }
}

function parseCodexCreditBalance(value: unknown): number | null {
  // Number('') is 0, so a blank string must not read as a zero balance.
  if (typeof value === 'string' ? !value.trim() : typeof value !== 'number') return null
  const balance = Number(value)
  return Number.isFinite(balance) ? balance : null
}

export function codexCreditsAvailable(credits: CodexCreditsSnapshot | null): boolean {
  return !!credits && (credits.unlimited || credits.hasCredits)
}

export type CodexBudgetAdmission = {
  admit: boolean
  reason: 'under-budget' | 'credits-available' | 'budget-shed' | 'budget-config-unavailable' | 'unknown'
}

/**
 * Budget-aware admission. Codex bills prepaid credits once the plan window is full, so a job
 * over the plan budget still runs while credits cover it, unless the job opted out of credits.
 */
export function codexBudgetAdmission(
  rateLimit: CodexPrimaryRateLimit | null,
  budgetMax: number | null,
  opts: { minCreditBalance: number; allowCredits: boolean; strict?: boolean },
): CodexBudgetAdmission {
  if (parseCodexBudgetMaxPct(budgetMax) === null) return { admit: false, reason: 'budget-config-unavailable' }
  const used = rateLimit?.usedPercent ?? null
  if (opts.strict && (used === null || !Number.isFinite(used) || used < 0)) return { admit: false, reason: 'unknown' }
  if (used === null) return { admit: true, reason: 'unknown' }
  if (!codexOverBudget(used, budgetMax)) return { admit: true, reason: 'under-budget' }
  if (!opts.strict && opts.allowCredits && codexCreditsCover(rateLimit?.credits ?? null, opts.minCreditBalance)) {
    return { admit: true, reason: 'credits-available' }
  }
  return { admit: false, reason: 'budget-shed' }
}

export function codexOverBudget(usedPercent: number | null, budgetMax: number | null): boolean {
  const ceiling = parseCodexBudgetMaxPct(budgetMax)
  return ceiling === null || (usedPercent !== null && usedPercent >= ceiling)
}

/** Read the live ceiling for every admission; a job override cannot bypass missing policy. */
export async function resolveCodexBudgetMaxPct(
  resolver: RuntimeConfigResolver | null,
  agentId: string,
  jobBudgetMax?: unknown,
  publicBudgetMax?: number,
): Promise<number | null> {
  // Public peers use their signed live worker settings and cannot raise that ceiling.
  if (localBudget) {
    try { publicBudgetMax = localBudget() } catch { return null }
  }
  if (publicBudgetMax !== undefined) {
    const ceiling = parseCodexBudgetMaxPct(publicBudgetMax)
    const override = jobBudgetMax === undefined ? ceiling : parseCodexBudgetMaxPct(jobBudgetMax)
    return ceiling === null || override === null ? null : Math.min(ceiling, override)
  }
  if (!resolver) return null
  try {
    const resolution = await resolver.config({ requester: bindDirectRequester(agentId), key: CODEX_BUDGET_MAX_PCT_CONFIG_KEY })
    const ceiling = parseCodexBudgetMaxPct(resolution.found ? resolution.value : undefined)
    if (ceiling === null) return null
    return jobBudgetMax === undefined ? ceiling : parseCodexBudgetMaxPct(jobBudgetMax)
  } catch {
    return null
  }
}

/** Verify the same signed policy used by admissions without starting a model or joining A2A. */
export async function requireCodexBudgetConfig(resolver: RuntimeConfigResolver | null, agentId: string): Promise<number> {
  const ceiling = await resolveCodexBudgetMaxPct(resolver, agentId)
  if (ceiling === null) throw new Error(`budget-config-unavailable:${CODEX_BUDGET_MAX_PCT_CONFIG_KEY}; check signed policy enrollment in docs/full-codex-node.md`)
  return ceiling
}

function codexCreditsCover(credits: CodexCreditsSnapshot | null, minCreditBalance: number): boolean {
  if (!credits) return false
  return credits.unlimited || (credits.hasCredits && credits.balance !== null && credits.balance > minCreditBalance)
}

// Runtime document protocol key (DB -> Redis live config, audited, hot), not a fleet value.
export const CODEX_CREDIT_MIN_BALANCE_CONFIG_KEY = 'codex-gateway.credit_min_balance'
// Invariant, not a tunable: with no configured floor, any positive balance pays for a turn.
export const CODEX_CREDIT_MIN_BALANCE_NONE = 0

/** A finite, non-negative floor; a missing or invalid value is no floor. */
export function parseCodexCreditMinBalance(value: unknown): number {
  const floor = typeof value === 'number' ? value : typeof value === 'string' && value.trim() ? Number(value) : Number.NaN
  return Number.isFinite(floor) && floor >= 0 ? floor : CODEX_CREDIT_MIN_BALANCE_NONE
}

/** Read the credit floor for this gateway from the live config plane at admission time. */
export async function resolveCodexCreditMinBalance(resolver: RuntimeConfigResolver | null, agentId: string): Promise<number> {
  if (!resolver) return CODEX_CREDIT_MIN_BALANCE_NONE
  try {
    const resolution = await resolver.config({ requester: bindDirectRequester(agentId), key: CODEX_CREDIT_MIN_BALANCE_CONFIG_KEY })
    return parseCodexCreditMinBalance(resolution.found ? resolution.value : undefined)
  } catch {
    return CODEX_CREDIT_MIN_BALANCE_NONE
  }
}

export function codexQuotaWindowLog(
  used: number | null,
  budgetMax: number | null,
  admission: CodexBudgetAdmission,
  credits: CodexCreditsSnapshot | null,
): string {
  const window = `quota-window ${used ?? '?'}%/${budgetMax ?? '?'}%`
  if (admission.reason !== 'credits-available') return window
  const balance = credits?.unlimited ? 'unlimited' : credits?.balance?.toFixed(2) ?? '?'
  return `${window} credits=${balance} (over plan budget; billing credits)`
}

/**
 * Every rate-limit window Codex reports (primary and, when present, secondary), in the same
 * normalized shape. A usage limit can be exhausted in either window.
 */
export function normalizeCodexRateLimitWindows(value: unknown): CodexPrimaryRateLimit[] {
  const limits = value && typeof value === 'object' ? (value as any).rateLimits : null
  if (!limits || typeof limits !== 'object') return []
  return ['primary', 'secondary']
    .map((name) => normalizeCodexPrimaryRateLimit({ rateLimits: { primary: limits[name] } }))
    .filter((window): window is CodexPrimaryRateLimit => window !== null)
}

/**
 * a worker backing off after a usage-limit failure reopens once no window is
 * exhausted. With an exhausted window, the next check is that window's reset time (the latest one
 * when several are exhausted). An unreadable rate limit is not a live condition: ready.
 */
export function codexQuotaReadiness(windows: CodexPrimaryRateLimit[], nowMs = Date.now()): WorkerReadinessResult {
  // 100 is the definition of an exhausted window (usedPercent is a percentage), not a tunable.
  const exhausted = windows.filter((window) => window.usedPercent >= 100)
  if (!exhausted.length) return { ready: true }
  const resets = exhausted.filter((window) => window.resetsAt != null).map((window) => nowMs + codexRateLimitRetryAfterMs(window, nowMs))
  return { ready: false, ...(resets.length ? { retryAtMs: Math.max(...resets) } : {}) }
}

/** What the gateway knows about running work. The gateway passes its own state; the helpers are pure. */
export type CodexWorkState = {
  activeJobs: ReadonlyMap<string, unknown>
  heartbeatJobs: ReadonlySet<string>
  /**
   * A realtime turn job from the realtime job ledger (12677): `true` while its turn can still run,
   * `false` once it is over, `undefined` when the gateway cannot tell; `null` when not a realtime job.
   */
  realtimeJobLive: (jobId: string) => boolean | undefined | null
  /** Realtime terminals between turn end and finishWorkerJob (send retries can take minutes). */
  terminalsInDelivery: ReadonlySet<string>
  /** Any realtime session (tracked or not) has an active turn. */
  anySessionActive: () => boolean
}

/**
 * is a lifecycle job still executing in this gateway?
 * `true` and `false` are affirmative answers; `undefined` means the gateway cannot tell. A job still
 * in admission (`queued`) has no turn yet and its admission may still be running, so it is unknown
 * unless a turn already exists for it.
 */
export function codexWorkerJobLive(jobId: string, phase: WorkerJobPhase, state: CodexWorkState): boolean | undefined {
  if (state.activeJobs.has(jobId) || state.heartbeatJobs.has(jobId) || state.terminalsInDelivery.has(jobId)) return true
  const realtime = state.realtimeJobLive(jobId)
  if (realtime !== null) return realtime
  return phase === 'queued' ? undefined : false
}

/**
 * any work at all runs in this gateway, tracked or not. The bus self-exit waits for it.
 * A ledger entry alone is not work: only a session with an active turn is (a leftover entry would
 * otherwise block the restart forever).
 */
export function codexGatewayBusy(state: CodexWorkState): boolean {
  return state.activeJobs.size > 0 || state.heartbeatJobs.size > 0 || state.terminalsInDelivery.size > 0 || state.anySessionActive()
}

/**
 * the longest time one job may legitimately take here: two turns (the late-inbox
 * follow-up), the settle wait, and the delivery of its terminal (the budget must not expire while the
 * job only delivers its result).
 */
export function codexJobBudgetMs(turnTimeoutMs: number, lateInboxFollowupMs: number, deliveryWindowMs = 0): number {
  return 2 * turnTimeoutMs + Math.max(0, lateInboxFollowupMs) + Math.max(0, deliveryWindowMs)
}

export function codexRateLimitRetryAfterMs(rateLimit: CodexPrimaryRateLimit | null, nowMs = Date.now(), fallbackMs = 1_800_000): number {
  if (rateLimit?.resetsAt == null) return fallbackMs
  const resetMs = rateLimit.resetsAt < 1_000_000_000_000 ? rateLimit.resetsAt * 1000 : rateLimit.resetsAt
  return Math.max(1_000, Math.ceil(resetMs - nowMs))
}

export function codexAgentTextDelta(m: unknown): string {
  const msg = m && typeof m === 'object' ? m as any : {}
  if (msg.method !== 'item/agentMessage/delta') return ''
  const delta = msg.params?.delta ?? msg.params?.text
  return typeof delta === 'string' ? delta : ''
}

export function codexCompletedAgentText(m: unknown): string {
  const msg = m && typeof m === 'object' ? m as any : {}
  if (msg.method !== 'item/completed') return ''
  const item = msg.params?.item
  if (!item || typeof item !== 'object') return ''
  if (item.type === 'agentMessage' && typeof item.text === 'string') return item.text
  if (item.type === 'message' && item.role === 'assistant' && Array.isArray(item.content)) {
    return item.content.map((c: any) => c?.type === 'output_text' && typeof c.text === 'string' ? c.text : '').filter(Boolean).join('')
  }
  return ''
}

export function codexCliVersionFromInitialize(value: unknown): string | undefined {
  const userAgent = value && typeof value === 'object' ? (value as any).userAgent : undefined
  if (typeof userAgent !== 'string') return undefined
  return userAgent.match(/\/(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)/)?.[1]
}

/**
 * The Codex CLI version the gateway reports. Information only: there is no version
 * gate (operator decision 2026-10-12), so a newer, older or malformed version never stops the
 * gateway. The running CLI's own report wins over the declared `CODEX_CLI_VERSION`.
 */
export function reportedCodexCliVersion(initialized: unknown, declared: string | undefined): string | undefined {
  return codexCliVersionFromInitialize(initialized) ?? (declared?.trim() || undefined)
}

const CODEX_ERRISH_RE = /error|usage limit|rate.?limit|quota|denied|unauthoriz|forbidden|fail/i

/**
 * Pick the error-ish stderr lines for a process-level diagnostic log line.
 *
 * `since` is a mark taken at turn start (the ring length at that moment). Lines produced before
 * it are excluded. The ring shifts on overflow, so `since` is treated as a count-from-the-end
 * rather than a stable absolute index. The result never reaches a requester or the fault
 * classifier, because concurrent jobs share one app-server stderr.
 *
 * Exported for testing: CodexAppServer spawns a process in its constructor, so the scoping rule
 * is kept pure and covered directly.
 */
export function scopedErrorContext(ring: readonly string[], since = 0): string {
  const available = Math.max(0, ring.length - Math.max(0, since))
  const scoped = available === 0 ? [] : ring.slice(ring.length - available)
  const errish = scoped.filter((line) => CODEX_ERRISH_RE.test(line))
  return (errish.length ? errish : scoped).slice(-4).join(' | ').slice(0, 400)
}

/** Only a provider JSON-RPC error response carries this marker; transport errors never do. */
export class CodexRpcResponseError extends Error {
  constructor(readonly responseError: unknown) { super(describeGatewayError(responseError)) }
}

/** Preserve provider codes when an RPC rejects before returning a turn result. */
export function codexFailureSignal(error: unknown): { errorInfo?: string; error: string } {
  return { error: describeGatewayError(error),
    ...(error instanceof CodexRpcResponseError ? { errorInfo: extractTurnErrorInfo({ error: error.responseError }) } : {}) }
}

export function codexRejectedForCredential(error: unknown): boolean {
  return error instanceof CodexRpcResponseError && codexCredentialRecoveryRequired({
    errorInfo: extractTurnErrorInfo({ error: error.responseError }), error: error.message,
  })
}

/**
 * A JSON-RPC error answer to turn/start proves that Codex did not start the turn, for any
 * error class. A lost connection or an RPC timeout has no answer, so the turn state stays unknown.
 */
export function codexTurnStartRejected(error: unknown): boolean {
  return error instanceof CodexRpcResponseError
}

/** The requester-visible failure reason. Only the job's own turn result feeds it, never app-server stderr. */
export function codexTurnFailureDetail(status: string, error?: string): string {
  return error || `codex_turn_${status}`
}

/** The batch job's cancelled or failed terminal body for its requester. */
/**
 * Terminal reply of a job turn that did not complete. `evidence` (security review receipt, #712),
 * `errorInfo` and `fault` are optional; a reply without them keeps the 06a shape.
 */
export function codexJobFailureReply(input: { outcome: string; jobId: string; tid: Record<string, unknown>; status: string; error?: string; partial: string; evidence?: Record<string, unknown>; errorInfo?: string; fault?: WorkerTerminalFault }): Record<string, unknown> {
  const partial = input.partial ? { partial_output: input.partial } : {}
  const evidence = input.evidence ?? {}
  if (input.outcome === 'cancelled') return { schema: CODEX_JOB_CANCELLED_SCHEMA, job_id: input.jobId, ...input.tid, status: 'cancelled', ...evidence, ...partial }
  return { schema: 'codex.job.failed.v1', job_id: input.jobId, ...input.tid, error: codexTurnFailureDetail(input.status, input.error), status: input.status, ...evidence,
    ...(input.errorInfo ? { codex_error_info: input.errorInfo } : {}), ...(input.fault ? { fault: input.fault } : {}), ...partial }
}

function createGatewayThreadStore(): GatewayThreadStore {
  return new GatewayThreadStore({ redis: getRedis(), agentId: AGENT_ID, log: (message) => log(message) })
}

export class CodexAppServer {
  private proc: ReturnType<typeof Bun.spawn>
  private pending = new Map<number, { method: string; timer: ReturnType<typeof setTimeout>; resolve: (v: any) => void; reject: (e: any) => void }>()
  private idc = 0
  private turnRoutes?: CodexTurnRouter
  private incompleteRealtimeTurns?: Map<string, string>
  /** Turns that ended by thread idle before their exact terminal arrived, by turn ID (12677). */
  private settlingRealtimeTurns?: Map<string, { session: CodexRealtimeSession; threadId: string }>
  private realtimeTurnStarts?: Map<CodexRealtimeSession, number>
  private threads = createGatewayThreadStore()
  private turnStops = new WorkerTurnStops()
  private jobTurns = new Map<string, { threadId: string; turnId: string; acceptingInput?: boolean; cancelled?: boolean; signal?: AbortSignal }>()
  private realtime = new CodexRealtimeSessionRegistry()
  private realtimeHandlers = new Set<(ev: CodexRealtimeEvent, session: CodexRealtimeSession) => void>()
  private stderrRing: string[] = []
  private stopped = false
  private exited = false
  private policySelection: CodexPolicySelection | null = null
  private modelCatalog?: CodexModelCatalog
  onApproval: ApprovalFn = async () => 'decline'
  private readonly model: string
  private readonly effort: string
  private readonly localEndpoint: LocalModelEndpoint | null
  private readonly reviewPolicy: SecurityReviewPolicy | null
  constructor(private opts: { onStopping?: () => void; onExit?: (code: number | null) => void; readWorkerSettings?: () => Promise<CodexWorkerSettings>; readCoreSocketPath?: () => Promise<string>; researchOnly?: boolean; onInstructionApplied?: (proof: Record<string, unknown>) => void; localEndpoint?: LocalModelEndpoint; model?: string; effort?: string; reviewPolicy?: SecurityReviewPolicy } = {}) {
    this.model = opts.model ?? MODEL
    this.effort = opts.effort ?? EFFORT
    this.localEndpoint = opts.localEndpoint ?? LOCAL_MODEL_ENDPOINT
    this.reviewPolicy = this.localEndpoint ? null : opts.reviewPolicy ?? loadedSecurityReviewPolicy()
    const args = codexAppServerCommandArgs(buildCodexA2AToolsConfigArgs({
      enabled: A2A_TOOLS_ENABLED,
      serverName: process.env.CODEX_GW_A2A_TOOLS_SERVER_NAME,
      channelsDir: CHANNELS_DIR,
      toolsMode: A2A_TOOLS_MODE,
      agentId: AGENT_ID,
      signingKeyPath: publicPeer?.channelOptions.signingKeyPath ?? process.env.A2A_SIGNING_KEY,
      runtimeConfigBootstrapFile: publicPeer ? process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE : undefined,
      shimCommand: process.env.CODEX_GW_A2A_SHIM_BIN ?? process.env.A2A_SHIM_BIN,
      coreSock: publicPeer ? undefined : process.env.A2A_CORE_SOCK,
      sigAlg: process.env.A2A_SIG_ALG ?? 'ed25519',
      transportAuth: process.env.A2A_TRANSPORT_AUTH,
      protocolVersion: process.env.A2A_PROTOCOL_VERSION,
      productVersion: process.env.A2A_PRODUCT_VERSION,
      features: process.env.A2A_FEATURES,
      directEncryption: process.env.A2A_DIRECT_ENCRYPTION,
      natsUrl: process.env.NATS_URL,
      redisUrl: process.env.REDIS_URL,
      brainUrl: process.env.BRAIN_URL,
      vaultUrl: process.env.VAULT_URL,
      kaiHttpUrl: process.env.KAI_HTTP_URL,
      kaiWsUrl: process.env.KAI_WS_URL,
      kaiTokenPath: process.env.KAI_TOKEN_PATH,
      inboxDbPath: process.env.A2A_INBOX_DB,
      subsKey: process.env.SUBS_KEY,
      maxSendBytes: process.env.A2A_MAX_SEND_BYTES,
      inheritEnvVars: [
        'BRAIN_API_TOKEN',
        'BRAIN_API_TOKEN_FILE',
        'KAI_TOKEN',
        'ALLOYIUM_DEPLOYMENT_ID',
        'ALLOYIUM_BUS_ID',
        'ALLOYIUM_HOST_ID',
        'ALLOYIUM_CONTRACT_REQUIRED',
        // Bootstrap file-reference names are protocol invariants. The webhook child
        // shares this gateway's enrolled, lock-protected state and revision floor.
        'RUNTIME_CONFIG_TRUST_FILE',
        'RUNTIME_CONFIG_CONSUMER_STATE_FILE',
        'RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE',
        'RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE',
        'RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE',
      ].filter((key) => process.env[key] !== undefined),
      startupTimeoutSec: A2A_TOOLS_STARTUP_TIMEOUT_SEC,
      toolTimeoutSec: A2A_TOOLS_TOOL_TIMEOUT_SEC,
      liveWorkerSettings: Boolean(publicPeer),
      required: Boolean(publicPeer) || process.env.CODEX_GW_A2A_TOOLS_REQUIRED === '1' || process.env.CODEX_GW_A2A_TOOLS_REQUIRED?.toLowerCase() === 'true',
    }), {
      defaultSandbox: CODEX_EXEC_SANDBOX,
      effort: publicPeer ? undefined : parseCodexThinkingLevel(this.effort) ?? undefined,
      ultraLimits: ULTRA_LIMITS,
      localEndpoint: this.localEndpoint,
    })
    if (this.opts?.researchOnly) {
      args.splice(0, args.length, ...args.filter(value => value !== '--dangerously-bypass-approvals-and-sandbox'), ...researchCodexConfigArgs())
    }
    this.proc = Bun.spawn(args, { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe' })
    log(`app-server spawned (a2a_tools=${A2A_TOOLS_ENABLED ? 'on' : 'off'}, mode=${A2A_TOOLS_MODE}, sandbox=${CODEX_EXEC_SANDBOX ?? 'codex-default'})`)
    void this.readLoop(); void this.stderrLoop(); void this.watchExit()
  }
  private send(o: any) {
    if (this.exited) throw new Error('codex_app_server_exited')
    this.proc.stdin.write(JSON.stringify(o) + '\n')
    this.proc.stdin.flush()
  }
  private req(method: string, params?: any): Promise<any> {
    if (this.exited) return Promise.reject(new Error('codex_app_server_exited'))
    const id = this.idc++
    return new Promise((res, rej) => {
      const timer = setTimeout(() => {
        if (this.pending.delete(id)) rej(new Error(`codex_rpc_timeout:${method}`))
      }, CODEX_RPC_TIMEOUT_MS)
      this.pending.set(id, {
        method,
        timer,
        resolve: (v) => { clearTimeout(timer); res(v) },
        reject: (e) => { clearTimeout(timer); rej(e) },
      })
      try {
        this.send({ id, method, params })
      } catch (e) {
        const p = this.pending.get(id)
        if (p) {
          this.pending.delete(id)
          p.reject(e)
        }
      }
    })
  }
  private notify(method: string, params?: any) { this.send({ method, params }) }
  private failPending(e: Error): void {
    for (const [id, p] of this.pending) {
      this.pending.delete(id)
      p.reject(e)
    }
  }
  private async watchExit() {
    const code = await this.proc.exited.catch(() => null)
    this.exited = true
    this.failPending(new Error(`codex_app_server_exited${code == null ? '' : `:${code}`}`))
    if (!this.stopped) {
      log(`app-server exited unexpectedly code=${code ?? 'unknown'}`)
      this.opts.onExit?.(typeof code === 'number' ? code : null)
    }
  }
  private async readLoop() {
    try {
      const dec = new TextDecoder(); let buf = ''
      for await (const chunk of this.proc.stdout) {
        buf += dec.decode(chunk); let nl: number
        while ((nl = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1)
          if (!line) continue
          let m: any; try { m = JSON.parse(line) } catch { continue }
          if (m.id !== undefined && (m.result !== undefined || m.error !== undefined)) {
            const p = this.pending.get(m.id); if (p) { this.pending.delete(m.id); m.error ? p.reject(new CodexRpcResponseError(m.error)) : p.resolve(m.result) }
          } else if (typeof m.method === 'string' && m.method.includes('requestApproval') && m.id !== undefined) {
            // route to the human approver over the bus; default decline on any failure
            this.onApproval(m).then((d) => this.send({ id: m.id, result: { decision: d } })).catch(() => this.send({ id: m.id, result: { decision: 'decline' } }))
          } else if (m.method === 'mcpServer/elicitation/request' && m.id !== undefined) {
            const result = codexMcpElicitationResult(m)
            const params = m.params ?? {}
            log(`mcp elicitation ${result.action}: server=${params.serverName ?? '?'} kind=${params._meta?.codex_approval_kind ?? '?'} tool=${params._meta?.tool_description ?? '?'}`)
            this.send({ id: m.id, result })
          } else {
            this.dispatchNotification(m)
          }
        }
      }
    } catch (e) {
      if (!this.stopped) log(`app-server stdout loop failed: ${describeGatewayError(e)}`)
    } finally {
      this.exited = true
      this.failPending(new Error('codex_app_server_stdout_closed'))
    }
  }
  /**
   * Route one app-server notification: exact terminal stop proof first, then exactly one owner.
   * A batch turn receives only its exact thread ID and turn ID. Other notifications go to the
   * realtime session that owns the thread, or the router drops and counts them.
   */
  private dispatchNotification(m: any): void {
    if (['turn/completed', 'turn/failed', 'turn/interrupted'].includes(m.method)) {
      this.stopRegistry().observe(codexNotificationThreadId(m), codexNotificationTurnId(m))
    }
    this.turnRouter().route(m)
  }
  private turnRouter(): CodexTurnRouter {
    return this.turnRoutes ??= new CodexTurnRouter({ limits: codexTurnRouteLimits(), log: (line) => log(line),
      fallback: (m) => this.handleRealtimeNotification(m) })
  }
  private async stderrLoop() {
    const dec = new TextDecoder()
    for await (const chunk of this.proc.stderr) {
      const text = dec.decode(chunk).trim()
      if (!text) continue
      for (const line of text.split(/\r?\n/)) { log(`app-server stderr: ${line}`); this.stderrRing.push(line); if (this.stderrRing.length > 40) this.stderrRing.shift() }
    }
  }
  /** Index into stderrRing marking "now", so a diagnostic can later read only newer lines. */
  stderrMark(): number { return this.stderrRing.length }

  /**
   * Recent error-ish stderr for process-level diagnostics. `since` is a mark taken at turn start;
   * lines produced before it are ignored. The ring shifts on overflow, so the mark is clamped rather
   * than trusted as an absolute index. Concurrent jobs share this ring, so no reply and no fault
   * classification reads it.
   */
  recentErrorContext(since = 0): string {
    return scopedErrorContext(this.stderrRing, since)
  }
  /** Gateway log only. The text may belong to another job, so no reply or fault classification reads it. */
  private logUnattributedStderr(jobId: string | undefined, status: string, since: number): void {
    const context = this.recentErrorContext(since)
    if (context) log(`turn ${jobId ?? 'untracked'} ended ${status} without a structured error; unattributed app-server stderr: ${context}`)
  }
  async init() {
    for (const [name, expected, actual] of [
      ['CODEX_GW_REQUESTED_MODEL', process.env.CODEX_GW_REQUESTED_MODEL, this.model],
      ['CODEX_GW_EFFECTIVE_MODEL', process.env.CODEX_GW_EFFECTIVE_MODEL, this.model],
      ['CODEX_GW_REQUESTED_EFFORT', process.env.CODEX_GW_REQUESTED_EFFORT, this.effort],
      ['CODEX_GW_EFFECTIVE_EFFORT', process.env.CODEX_GW_EFFECTIVE_EFFORT, this.effort],
    ] as const) {
      if (expected?.trim() && expected.trim() !== actual) throw new Error(`${name}_mismatch:expected=${expected.trim()}:configured=${actual}`)
    }
    const initialized = await this.req('initialize', { clientInfo: { name: 'codex-gateway', title: 'A2A Codex Gateway', version: '0.2.0' }, capabilities: { experimentalApi: true, requestAttestation: false } })
    this.notify('initialized')
    // No CLI version gate: the version is reported, never compared.
    const cliVersion = reportedCodexCliVersion(initialized, process.env.CODEX_CLI_VERSION)

    const data: unknown[] = []
    let cursor: string | null = null
    do {
      const page = await this.req('model/list', { cursor, limit: 100, includeHidden: true })
      if (!Array.isArray(page?.data)) throw new Error('codex_model_list_missing_data')
      data.push(...page.data)
      cursor = typeof page.nextCursor === 'string' && page.nextCursor ? page.nextCursor : null
    } while (cursor)

    const appServerCatalog = parseCodexModelCatalog({ data }, {
      source: 'app-server:model/list',
      ...(cliVersion ? { cliVersion } : {}),
    })
    // `model/list` reports only the CLI's BUNDLED OpenAI models - measured on 0.144.0, a custom
    // `model_provider` does not change it. Union the locally-routed model in, or the policy check
    // below rejects a model the selected endpoint demonstrably serves.
    const catalog = this.localEndpoint
      ? mergeLocalModelCatalog(appServerCatalog, localModelCatalog(this.localEndpoint))
      : appServerCatalog
    const policy = resolveCodexPolicy({ model: this.model, effort: this.effort }, catalog, ULTRA_LIMITS)
    if (!policy.ok) throw new Error(`codex_policy_${policy.error}:${policy.detail}`)
    if (!this.localEndpoint && process.env.CODEX_GW_SECURITY_REVIEW_POLICY_REF && !loadedSecurityReviewPolicy()) throw new Error('codex_security_review_signed_policy_required')
    if (!this.localEndpoint && loadedSecurityReviewPolicy()) await this.verifyCyberSelection(loadedSecurityReviewPolicy()!.program)
    this.policySelection = policy.selection
    this.modelCatalog = catalog
    log(`app-server initialized model=${policy.selection.effective.model} effort=${policy.selection.effective.effort} cli=${policy.selection.cli.version ?? 'unknown'} catalog=${policy.selection.catalog.source}` +
      (this.localEndpoint ? ` provider=${this.localEndpoint.id} base_url=${this.localEndpoint.baseUrl}` : ''))
  }
  async verifyCyberSelection(program: CyberAccessProgram): Promise<void> {
    if (program === 'standard') return
    if (!this.reviewPolicy || this.reviewPolicy.program !== program || this.reviewPolicy.model !== this.model) throw new SecurityReviewAdmissionError('codex_security_review_signed_policy_required')
    if (this.localEndpoint) throw new Error('codex_security_review_local_program_invalid')
    const account = await this.req('account/read', { refreshToken: false })
    if (account?.account?.type !== 'chatgpt') throw new SecurityReviewAdmissionError('codex_security_review_account_ineligible')
    const data: unknown[] = []
    let cursor: string | null = null
    const seen = new Set<string>()
    do {
      const page = await this.req('model/list', { cursor, limit: 100, includeHidden: true })
      if (!Array.isArray(page?.data)) throw new Error('codex_model_list_missing_data')
      data.push(...page.data)
      cursor = typeof page.nextCursor === 'string' && page.nextCursor ? page.nextCursor : null
      if (cursor && seen.has(cursor)) throw new Error('codex_model_list_cursor_loop')
      if (cursor) seen.add(cursor)
    } while (cursor)
    assertCyberModelEligibility(data, this.model, program)
  }
  policyMetadata(): Record<string, unknown> {
    if (!this.policySelection) throw new Error('codex_policy_not_initialized')
    return codexPolicyMetadata(this.policySelection)
  }
  async readWorkerSettings(): Promise<CodexWorkerSettings | undefined> {
    const settings = await (this.opts?.readWorkerSettings ? this.opts.readWorkerSettings().then(value => codexWorkerSettingsSchema.parse(value))
      : publicPeer ? publicPeer.readCodexWorkerSettings() : Promise.resolve(undefined)
    )
    if (settings && this.modelCatalog) {
      const policy = resolveCodexPolicy({ model: settings.model, effort: settings.effort }, this.modelCatalog, settings.ultraLimits)
      if (!policy.ok) throw new Error(`codex_policy_${policy.error}:${policy.detail}`)
      this.policySelection = policy.selection
    }
    return settings
  }
  private async unloadIdleWorkerThread(threadId: string): Promise<void> {
    const summary = await this.req('thread/read', { threadId, includeTurns: false })
    const status = summary?.thread?.status?.type
    if (status === 'notLoaded') return
    if (status !== 'idle') throw new Error('public_local_worker_thread_busy')
    await this.req('thread/unsubscribe', { threadId })
    const unloaded = await this.req('thread/read', { threadId, includeTurns: false })
    if (unloaded?.thread?.status?.type !== 'notLoaded') throw new Error('public_local_worker_thread_still_loaded')
  }
  /**
   * Check the thread that the app-server returned. `expectedModel` is the live worker-settings model
   * (06a) or the gateway model. `expectedProvider` and `readOnlyRequired` are the security-review
   * execution checks (#712).
   */
  private assertEffectiveThreadModel(response: any, expectedModel: string = this.model, expectedProvider?: string, readOnlyRequired = false): void {
    if (readOnlyRequired && response?.sandbox?.type !== 'readOnly') throw new Error('codex_security_review_execution_sandbox_mismatch')
    const effective = response?.model ?? response?.thread?.model
    if (expectedProvider && (effective !== expectedModel || (response?.modelProvider ?? response?.thread?.modelProvider) !== expectedProvider)) throw new Error('codex_security_review_execution_provider_mismatch')
    if (typeof effective === 'string' && effective && effective !== expectedModel) {
      throw new Error(`codex_effective_model_mismatch:requested=${expectedModel}:effective=${effective}`)
    }
  }
  onRealtimeEvent(handler: (ev: CodexRealtimeEvent, session: CodexRealtimeSession) => void): () => void {
    this.realtimeHandlers.add(handler)
    return () => this.realtimeHandlers.delete(handler)
  }
  /** Called with each removed session instance, on every deletion path, before its ID can be reused. */
  onRealtimeSessionDeleted(handler: (session: CodexRealtimeSession) => void): () => void {
    return this.realtime.onDelete(handler)
  }
  /**
   * Trust boundary (12566 r8): a deleted or replaced session instance emits nothing. A reference that
   * outlived a deletion (a turn route, an awaited inject) never reaches the session that took its ID.
   */
  private realtimeSessionStale(session: CodexRealtimeSession, what: string): boolean {
    if (this.realtime.isCurrent(session)) return false
    log(`REALTIME-STALE-DROP session=${session.session_id} ${what}`)
    return true
  }
  private emitRealtimeEvent(session: CodexRealtimeSession, event: string, opts: Omit<Partial<CodexRealtimeEvent>, 'schema' | 'session_id' | 'thread_id' | 'seq' | 'event' | 'ts'> = {}): void {
    if (this.realtimeSessionStale(session, `event=${event}`)) return
    const ev = buildCodexRealtimeEvent(this.realtime, session, event, opts)
    for (const h of this.realtimeHandlers) h(ev, session)
  }
  /**
   * True when the realtime session on the notification's thread owns it and consumed it. A
   * turn-scoped notification needs the session's exact active turn ID; turn output without a turn
   * ID never qualifies. Thread-scope notifications, which carry no turn output, need the thread only.
   */
  private handleRealtimeNotification(m: any): boolean {
    const threadId = codexNotificationThreadId(m)
    const turnId = codexNotificationTurnId(m)
    const settling = this.settlingRealtimeSession(threadId, turnId)
    if (settling) { this.emitSettlingRealtimeNotification(m, settling, turnId); return true }
    const session = threadId ? this.realtime.getByThreadId(threadId) : null
    if (!session) return false
    if (turnId ? session.active_turn_id !== turnId : CODEX_TURN_OUTPUT_METHODS.has(String(m?.method ?? ''))) return false
    this.emitRealtimeNotification(m, session)
    return true
  }
  private settlingTurns(): Map<string, { session: CodexRealtimeSession; threadId: string }> {
    if (!this.settlingRealtimeTurns) {
      this.settlingRealtimeTurns = new Map()
      this.realtime.onDelete(session => this.forgetSettlingTurns(session))
    }
    return this.settlingRealtimeTurns
  }
  /**
   * The session instance whose turn `turnId` on `threadId` ended by thread idle before its exact
   * terminal (12677). Only the exact thread ID and turn ID pair of that turn qualifies. A deleted
   * instance has no entry: the registry deletion removes its entries before the ID can be reused.
   */
  private settlingRealtimeSession(threadId: string, turnId: string): CodexRealtimeSession | undefined {
    const settling = threadId && turnId ? this.settlingRealtimeTurns?.get(turnId) : undefined
    return settling && settling.threadId === threadId ? settling.session : undefined
  }
  /** A deleted instance can emit nothing; its settling turns and their overflow marks go with it. */
  private forgetSettlingTurns(session: CodexRealtimeSession): void {
    for (const [turnId, settling] of this.settlingTurns()) {
      if (settling.session !== session) continue
      this.settlingTurns().delete(turnId)
      this.takeRealtimeIncomplete(session.session_id, turnId)
    }
  }
  /**
   * Thread idle can arrive before `turn/completed` (12677). The session becomes idle, so its owner can
   * start a turn or change the context, and the exact terminal of this turn still reaches the session.
   */
  private settleIdleRealtimeTurn(session: CodexRealtimeSession, turnId: string): void {
    this.settlingTurns().set(turnId, { session, threadId: session.thread_id })
    this.realtime.clearActiveTurn(session.session_id, session.status === 'interrupting' ? 'interrupted' : 'completed')
  }
  /**
   * A notification of a settling turn. Its terminal emits the turn's terminal event and never clears
   * a newer active turn; its output keeps its exact turn ID; a repeated `turn/started` is dropped.
   */
  private emitSettlingRealtimeNotification(m: any, session: CodexRealtimeSession, turnId: string): void {
    const method = String(m?.method ?? '')
    if (method === 'turn/completed' || method === 'turn/failed') {
      this.settlingTurns().delete(turnId)
      const terminal = this.realtimeTurnTerminal(m, session, turnId)
      if (!session.active_turn_id) this.realtime.updateStatus(session.session_id, terminal.status)
      this.emitRealtimeEvent(session, terminal.event, terminal.opts)
      return
    }
    if (method !== 'turn/started') this.emitRealtimeNotification(m, session)
  }
  /** The terminal event of one exact realtime turn, from its `turn/completed` or `turn/failed` notification. */
  private realtimeTurnTerminal(m: any, session: CodexRealtimeSession, turnId: string): { event: string; status: CodexRealtimeSessionStatus; opts: Omit<Partial<CodexRealtimeEvent>, 'schema' | 'session_id' | 'thread_id' | 'seq' | 'event' | 'ts'> } {
    const method = String(m?.method ?? '')
    const params = m?.params ?? {}
    if (method === 'turn/failed') {
      this.takeRealtimeIncomplete(session.session_id, turnId)
      const signal = { errorInfo: extractTurnErrorInfo(params), error: extractTurnError(params) }
      return { event: 'turn_failed', status: 'failed', opts: { method, turn_id: turnId || undefined, status: 'failed',
        payload: { error: extractTurnError(params), terminal_fault: codexTerminalFault(signal), credential_recovery_required: codexCredentialRecoveryRequired(signal) } } }
    }
    const reported = String(params.status ?? params.turn?.status ?? 'completed')
    // A route buffer overflow lost output of this exact turn, so it cannot report completed.
    const incomplete = this.takeRealtimeIncomplete(session.session_id, turnId) && reported === 'completed'
    const status = incomplete ? 'failed' : reported
    const signal = incomplete ? { error: CODEX_TURN_OUTPUT_INCOMPLETE } : { errorInfo: extractTurnErrorInfo(params), error: extractTurnError(params) }
    const finalStatus = status === 'failed' ? 'failed' : status === 'interrupted' ? 'interrupted' : 'completed'
    return { event: finalStatus === 'failed' ? 'turn_failed' : finalStatus === 'interrupted' ? 'turn_interrupted' : 'turn_completed', status: finalStatus, opts: {
      method,
      turn_id: turnId || undefined,
      status,
      ...(status === 'failed' ? { payload: { ...(incomplete ? { error: CODEX_TURN_OUTPUT_INCOMPLETE } : {}), terminal_fault: codexTerminalFault(signal), credential_recovery_required: codexCredentialRecoveryRequired(signal) } } : {}),
    } }
  }
  private realtimeIncompleteTurns(): Map<string, string> { return this.incompleteRealtimeTurns ??= new Map() }
  /** True once for the session turn whose output a route buffer overflow lost. */
  private takeRealtimeIncomplete(sessionId: string, turnId: string): boolean {
    if (!turnId || this.realtimeIncompleteTurns().get(sessionId) !== turnId) return false
    this.realtimeIncompleteTurns().delete(sessionId)
    return true
  }
  private emitRealtimeNotification(m: any, session: CodexRealtimeSession): void {
    const method = String(m?.method ?? '')
    const params = m?.params ?? {}
    if (this.realtimeSessionStale(session, `method=${method}`)) return

    if (method === 'turn/started') {
      const turnId = codexNotificationTurnId(m)
      if (turnId) this.realtime.setActiveTurn(session.session_id, turnId, 'running')
      this.emitRealtimeEvent(session, 'turn_started', { method, turn_id: turnId || undefined, status: params.turn?.status })
      return
    }

    if (method === 'item/agentMessage/delta') {
      this.emitRealtimeEvent(session, 'agent_text_delta', {
        method,
        turn_id: codexNotificationTurnId(m) || session.active_turn_id,
        item_id: codexNotificationItemId(m) || undefined,
        text: codexAgentTextDelta(m) || undefined,
      })
      return
    }

    if (method === 'item/started' || method === 'item/completed') {
      const itemType = codexNotificationItemType(m)
      this.emitRealtimeEvent(session, method === 'item/started' ? 'item_started' : 'item_completed', {
        method,
        turn_id: codexNotificationTurnId(m) || session.active_turn_id,
        item_id: codexNotificationItemId(m) || undefined,
        text: method === 'item/completed' ? codexCompletedAgentText(m) || undefined : undefined,
      })
      if (method === 'item/completed' && itemType === 'contextCompaction') {
        this.emitRealtimeEvent(session, 'context_compacted', {
          method,
          turn_id: codexNotificationTurnId(m) || session.active_turn_id,
          item_id: codexNotificationItemId(m) || undefined,
        })
      }
      return
    }

    if (method === 'thread/tokenUsage/updated') {
      this.emitRealtimeEvent(session, 'context_usage_updated', {
        method,
        turn_id: codexNotificationTurnId(m) || session.active_turn_id,
        payload: { token_usage: params.tokenUsage ?? null },
      })
      return
    }

    if (method === 'turn/completed' || method === 'turn/failed') {
      const terminal = this.realtimeTurnTerminal(m, session, codexNotificationTurnId(m) || session.active_turn_id || '')
      this.realtime.clearActiveTurn(session.session_id, terminal.status)
      this.emitRealtimeEvent(session, terminal.event, terminal.opts)
      return
    }

    if (method === 'thread/compacted') {
      this.emitRealtimeEvent(session, 'context_compacted', { method, turn_id: codexNotificationTurnId(m) || undefined })
      return
    }

    if (method === 'thread/status/changed') {
      const rawStatus = params.status?.type
      if (rawStatus === 'idle' && session.active_turn_id) this.settleIdleRealtimeTurn(session, session.active_turn_id)
      this.emitRealtimeEvent(session, 'thread_status_changed', { method, status: typeof rawStatus === 'string' ? rawStatus : undefined })
    }
  }
  private async nativeInstructions(cwd: string, profile?: ResolvedAgentProfile | null): Promise<CodexNativeInstructions> {
    return resolveCodexNativeInstructions((method, params) => this.req(method, params), cwd, {
      agentId: AGENT_ID, toolsEnabled: A2A_TOOLS_ENABLED, profile, legacyPreamble: AGENT_PREAMBLE,
    }, this.opts?.researchOnly ? [] : PINNED_LEARNING)
  }
  private threadContext(opts: { sandbox: string; cwd: string; profileRevision?: string; owner?: string; cyberAccessProgram?: CyberAccessProgram }): { codexSandbox: CodexSandboxMode; ctx: GatewayThreadContext } {
    const program = opts.cyberAccessProgram ?? 'standard'
    // A research-only runtime (06a) and a daybreakBlue review (#712) both run read-only.
    const codexSandbox = this.opts?.researchOnly || program === 'daybreakBlue' ? 'read-only' : resolveCodexExecutionSandbox(opts.sandbox, {
      defaultSandbox: CODEX_EXEC_SANDBOX,
      workspaceWriteSandbox: CODEX_WORKSPACE_WRITE_EXEC_SANDBOX,
    })
    const provider = this.localEndpoint?.id ?? (program === 'daybreakBlue' ? this.reviewPolicy?.provider_id : undefined) ?? 'default'
    const ctx = { sandbox: `${opts.sandbox}->${codexSandbox}`, cwd: opts.cwd, profileRevision: opts.profileRevision, owner: opts.owner,
      executionContext: securityReviewExecutionContext(this.model, provider, program), standardProgram: program === 'standard' }
    return { codexSandbox, ctx }
  }
  /** Claim a thread key for its authenticated requester before admission (12566 r6 trust boundary). */
  claimThreadKey(threadKey: string, owner: string): Promise<GatewayThreadOwnerClaim> {
    return (this.threads ??= createGatewayThreadStore()).claimOwner(threadKey, owner)
  }
  /** Ownership of a Codex thread ID for a requester, before a resume reaches the app-server. */
  threadOwnership(threadId: string, owner: string): Promise<GatewayThreadOwnership> {
    return (this.threads ??= createGatewayThreadStore()).threadOwnership(threadId, owner)
  }
  private async thread(threadKey: string | undefined, opts: { sandbox: string; approvalPolicy: string; cwd: string; profileRevision?: string; owner?: string; profile?: ResolvedAgentProfile | null; cyberAccessProgram?: CyberAccessProgram; instructions?: CodexNativeInstructions; workerSettings?: CodexWorkerSettings }): Promise<{ id: string; reused: boolean; effectiveModel?: string }> {
    const instructions = opts.instructions ?? await this.nativeInstructions(opts.cwd, opts.profile)
    const { codexSandbox, ctx } = this.threadContext({ ...opts, profileRevision: instructions.revision })
    const settings = opts.workerSettings ?? await this.readWorkerSettings()
    const model = settings?.model ?? this.model
    // Defence for a settings change after admission: the admission ran the same check.
    assertReviewSettingsModel(opts.cyberAccessProgram ?? 'standard', settings?.model, this.model)
    const expectedProvider = this.localEndpoint?.id ?? (opts.cyberAccessProgram === 'daybreakBlue' ? this.reviewPolicy?.provider_id : undefined)
    const readOnlyRequired = opts.cyberAccessProgram === 'daybreakBlue'
    const overrides = codexDetachedThreadOverrides(instructions.developerInstructions)
    if (this.opts?.researchOnly) Object.assign(overrides.config, researchCodexConfig())
    if (settings) {
      const config = codexWorkerThreadConfig(settings)
      const socketPath = await (this.opts?.readCoreSocketPath?.() ?? publicPeer?.readCoreSocketPath())
      if (socketPath) Object.assign(config.mcp_servers.a2a_tools, { env: { A2A_CORE_SOCK: socketPath } })
      Object.assign(overrides.config, config)
    }
    const cached = await this.threads.getWithSource(threadKey, ctx)
    if (cached?.source === 'memory' && !settings) return { id: cached.threadId, reused: true }
    if (cached) {
      if (codexSandbox !== opts.sandbox) log(`codex sandbox override for resumed cached thread: request=${opts.sandbox} app-server=${codexSandbox} cwd=${opts.cwd}`)
      // Loaded threads may ignore config overrides. Unload only this idle model
      // thread, then resume its saved conversation with the current signed settings.
      if (settings) await this.unloadIdleWorkerThread(cached.threadId)
      const resumed = await this.req('thread/resume', {
        threadId: cached.threadId,
        model,
        ...(expectedProvider ? { modelProvider: expectedProvider } : {}),
        cwd: opts.cwd,
        approvalPolicy: opts.approvalPolicy,
        sandbox: codexSandbox,
        ...overrides,
      })
      this.assertEffectiveThreadModel(resumed, model, expectedProvider, readOnlyRequired)
      this.opts?.onInstructionApplied?.({ method: 'thread/resume', threadId: cached.threadId, instructionSha256: instructions.revision, model })
      const id = resumed.threadId ?? resumed.thread?.id ?? resumed.id ?? cached.threadId
      await this.threads.set(threadKey, id, ctx)
      return { id, reused: true, effectiveModel: resumed?.model ?? resumed?.thread?.model }
    }
    if (codexSandbox !== opts.sandbox) log(`codex sandbox override for thread: request=${opts.sandbox} app-server=${codexSandbox} cwd=${opts.cwd}`)
    const start: any = {
      approvalPolicy: opts.approvalPolicy,
      sandbox: codexSandbox,
      cwd: opts.cwd,
      ...overrides,
    }
    if (model) start.model = model
    if (expectedProvider) start.modelProvider = expectedProvider
    const th = await this.req('thread/start', start)
    this.assertEffectiveThreadModel(th, model, expectedProvider, readOnlyRequired)
    this.opts?.onInstructionApplied?.({ method: 'thread/start', threadId: th.threadId ?? th.thread?.id ?? th.id, instructionSha256: instructions.revision, model })
    const id = th.threadId ?? th.thread?.id ?? th.id
    await this.threads.set(threadKey, id, ctx)
    return { id, reused: false, effectiveModel: th?.model ?? th?.thread?.model }
  }
  async createRealtimeSession(opts: { sessionId?: string; threadKey?: string; resumeThreadId?: string; sandbox?: string; approvalPolicy?: string; cwd?: string; owner?: string; streamTopic?: string }): Promise<CodexRealtimeSession> {
    // Trust boundary (12566 r7): refuse another requester's session before any app-server call.
    this.assertRealtimeSessionOwner(opts.sessionId ?? opts.threadKey, opts.owner)
    const settings = await this.readWorkerSettings()
    const model = settings?.model ?? this.model
    const overrides = codexDetachedThreadOverrides()
    if (settings) {
      const config = codexWorkerThreadConfig(settings)
      const socketPath = await (this.opts?.readCoreSocketPath?.() ?? publicPeer?.readCoreSocketPath())
      if (socketPath) Object.assign(config.mcp_servers.a2a_tools, { env: { A2A_CORE_SOCK: socketPath } })
      Object.assign(overrides.config, config)
    }
    const sandbox = opts.sandbox ?? 'danger-full-access'
    const approvalPolicy = opts.approvalPolicy ?? 'never'
    const cwd = opts.cwd ?? '/tmp'
    const profileResolution = resolveGatewayProfileForJob()
    const profile = profileResolution.enabled ? profileResolution.profile : undefined
    const instructions = await this.nativeInstructions(cwd, profile)
    const { codexSandbox, ctx } = this.threadContext({ sandbox, cwd, profileRevision: instructions.revision, owner: opts.owner })
    const effectiveSessionId = opts.sessionId ?? opts.threadKey
    const normalizedSessionId = effectiveSessionId === undefined ? undefined : normalizeSessionId(effectiveSessionId)
    const existing = normalizedSessionId ? this.realtime.get(normalizedSessionId) : null
    if (existing) {
      // Trust boundary: another requester can neither reuse, reset, nor take over this session.
      if (!realtimeSessionOwnedBy(existing, opts.owner)) throw new Error('session_owner_mismatch')
      // A turn that is starting counts as active: deletion then would strand its route and lifecycle (12566 r8).
      const busy = !!existing.active_turn_id || this.realtimeTurnStarting(existing)
      const contextMismatch = existing.cwd !== cwd || existing.sandbox !== sandbox || existing.approval_policy !== approvalPolicy || (!busy && existing.instruction_revision !== instructions.revision) || (!!opts.resumeThreadId && opts.resumeThreadId !== existing.thread_id)
      if (contextMismatch) {
        if (busy) throw new Error('session_context_mismatch')
        log(`realtime session context changed; resetting stale session=${normalizedSessionId} old_cwd=${existing.cwd} new_cwd=${cwd}`)
        this.realtime.delete(normalizedSessionId)
        await this.threads.delete(opts.threadKey ?? existing.thread_key)
      } else {
        await this.threads.set(opts.threadKey ?? existing.thread_key, existing.thread_id, { ...ctx, profileRevision: existing.instruction_revision })
        return this.realtime.create({
          sessionId: normalizedSessionId,
          threadId: existing.thread_id,
          threadKey: opts.threadKey ?? existing.thread_key,
          owner: opts.owner,
          cwd,
          sandbox,
          approvalPolicy,
          streamTopic: opts.streamTopic,
        })
      }
    }
    let threadId = opts.resumeThreadId
    if (threadId) {
      const recorded = await this.threads.getWithSource(opts.threadKey, ctx)
      // Trust boundary: only the requester that owns a thread resumes it, by its own key or the thread owner record.
      if (recorded?.threadId !== threadId) {
        const ownership = await this.threads.threadOwnership(threadId, opts.owner ?? '')
        if (ownership !== 'owned') throw new Error(ownership === 'unavailable' ? 'thread-key-owner-unavailable' : 'thread-key-owner-mismatch')
      }
      const summary = await this.req('thread/read', { threadId, includeTurns: false })
      if (!codexResumePolicyKnown(summary?.thread?.status?.type, threadId, recorded?.threadId)) {
        throw new Error('resume_loaded_thread_native_policy_unknown')
      }
      if (codexSandbox !== sandbox) log(`codex sandbox override for resumed thread: request=${sandbox} app-server=${codexSandbox} cwd=${cwd}`)
      if (settings) await this.unloadIdleWorkerThread(threadId)
      const resumed = await this.req('thread/resume', { threadId, model, cwd, approvalPolicy, sandbox: codexSandbox, ...{ ...overrides, developerInstructions: instructions.developerInstructions } })
      this.assertEffectiveThreadModel(resumed, model)
      threadId = resumed.threadId ?? resumed.thread?.id ?? resumed.id ?? threadId
      await this.threads.set(opts.threadKey, threadId, ctx)
    } else {
      threadId = (await this.thread(opts.threadKey, { sandbox, approvalPolicy, cwd, owner: opts.owner, profile, instructions, workerSettings: settings })).id
    }
    const created = this.realtime.create({
      sessionId: normalizedSessionId,
      threadId,
      threadKey: opts.threadKey,
      owner: opts.owner,
      cwd,
      sandbox,
      approvalPolicy,
      streamTopic: opts.streamTopic,
    })
    created.instruction_revision = instructions.revision
    return created
  }
  private assertRealtimeSessionOwner(sessionId: string | undefined, owner: string | undefined): void {
    const existing = sessionId === undefined ? null : this.realtime.get(normalizeSessionId(sessionId))
    if (existing && !realtimeSessionOwnedBy(existing, owner)) throw new Error('session_owner_mismatch')
  }
  /**
   * The session that `sessionId` names now. With `expected`, only that exact instance: a caller that
   * checked a session and then awaited never acts on a session that replaced it (12566 r8).
   */
  private currentRealtimeSession(sessionId: string, expected?: CodexRealtimeSession): CodexRealtimeSession {
    const session = this.realtime.get(normalizeSessionId(sessionId))
    if (!session || (expected && session !== expected)) throw new Error('session_not_found')
    return session
  }
  private realtimeStarts(): Map<CodexRealtimeSession, number> { return this.realtimeTurnStarts ??= new Map() }
  private realtimeTurnStarting(session: CodexRealtimeSession): boolean { return (this.realtimeStarts().get(session) ?? 0) > 0 }
  private markRealtimeTurnStart(session: CodexRealtimeSession, delta: 1 | -1): void {
    const count = (this.realtimeStarts().get(session) ?? 0) + delta
    if (count > 0) this.realtimeStarts().set(session, count)
    else this.realtimeStarts().delete(session)
  }
  /**
   * Give an idle session a fresh thread for a new native policy revision, in place. The instance, ID,
   * owner, and subscribers stay, so the ID never becomes free for another requester (12566 r8).
   */
  private async rotateRealtimeThread(session: CodexRealtimeSession, instructions: CodexNativeInstructions, profile: ResolvedAgentProfile | null | undefined): Promise<void> {
    log(`realtime session policy revision changed; rotating thread in place session=${session.session_id}`)
    await this.threads.delete(session.thread_key)
    const { id } = await this.thread(session.thread_key, { sandbox: session.sandbox, approvalPolicy: session.approval_policy,
      cwd: session.cwd, owner: session.owner, profile, instructions })
    this.realtime.rebindThread(session.session_id, id, instructions.revision)
  }
  getRealtimeSession(sessionId: string): CodexRealtimeSession | null {
    return this.realtime.get(sessionId)
  }
  listRealtimeSessions(): CodexRealtimeSession[] {
    return this.realtime.list()
  }
  async startRealtimeTurn(sessionId: string, text: string, opts: { jobId?: string; onStopped?: () => Promise<void>; clientUserMessageId?: string; beforeStart?: () => Promise<void>; expected?: CodexRealtimeSession } = {}): Promise<{ session: CodexRealtimeSession; turnId: string }> {
    const session = this.currentRealtimeSession(sessionId, opts.expected)
    if (session.active_turn_id) throw new Error('active_turn_exists')
    this.markRealtimeTurnStart(session, 1)
    try { return await this.startMarkedRealtimeTurn(session, text, opts) }
    finally { this.markRealtimeTurnStart(session, -1) }
  }
  /** The turn start of a session that is marked as starting, so no context change deletes it meanwhile. */
  private async startMarkedRealtimeTurn(session: CodexRealtimeSession, text: string, opts: { jobId?: string; onStopped?: () => Promise<void>; clientUserMessageId?: string; beforeStart?: () => Promise<void> }): Promise<{ session: CodexRealtimeSession; turnId: string }> {
    const profileResolution = resolveGatewayProfileForJob()
    const profile = profileResolution.enabled ? profileResolution.profile : undefined
    const instructions = await this.nativeInstructions(session.cwd, profile)
    if (session.instruction_revision !== instructions.revision) {
      // Loaded thread/resume can ignore instruction overrides (verified on CLI 0.155.1).
      // Rotate an idle session to a fresh thread when the policy revision changes.
      await this.rotateRealtimeThread(session, instructions, profile)
    }
    const settings = await this.readWorkerSettings()
    this.turnRouter().configure(codexTurnRouteLimits(settings))
    if (settings) {
      const overrides = codexDetachedThreadOverrides(instructions.developerInstructions)
      const config = codexWorkerThreadConfig(settings)
      const socketPath = await (this.opts?.readCoreSocketPath?.() ?? publicPeer?.readCoreSocketPath())
      if (socketPath) Object.assign(config.mcp_servers.a2a_tools, { env: { A2A_CORE_SOCK: socketPath } })
      Object.assign(overrides.config, config)
      await this.unloadIdleWorkerThread(session.thread_id)
      const resumed = await this.req('thread/resume', { threadId: session.thread_id, model: settings.model,
        cwd: session.cwd, sandbox: resolveCodexExecutionSandbox(session.sandbox, { defaultSandbox: CODEX_EXEC_SANDBOX,
          workspaceWriteSandbox: CODEX_WORKSPACE_WRITE_EXEC_SANDBOX }), approvalPolicy: session.approval_policy, ...overrides })
      this.assertEffectiveThreadModel(resumed, settings.model)
    }
    const turn: any = {
      threadId: session.thread_id,
      model: settings?.model ?? this.model,
      ...(opts.clientUserMessageId ? { clientUserMessageId: opts.clientUserMessageId } : {}),
      input: buildCodexUserTextInput(text),
    }
    Object.assign(turn, cyberTurnSelection('standard'))
    turn.effort = settings?.effort ?? this.effort
    try {
      if (localBudget) await this.checkLocalTurnBudget()
      await opts.beforeStart?.()
    }
    catch (error) {
      if (describeGatewayError(error) !== 'cwd-lease-turn-unconfirmed') await opts.onStopped?.()
      throw error
    }
    if (opts.jobId) this.stopRegistry().track(opts.jobId, session.thread_id, opts.onStopped)
    // Hold this turn's early notifications until turn/start returns its exact ID.
    const owner = session
    const route = this.turnRouter().open(owner.thread_id, (m) => this.emitRealtimeNotification(m, owner),
      (bound) => this.realtimeIncompleteTurns().set(owner.session_id, bound.turnId))
    try {
      let res: any
      try { res = await this.req('turn/start', turn) }
      catch (error) {
        if (codexTurnStartRejected(error) && opts.jobId) this.stopRegistry().noSubmission(opts.jobId)
        throw error
      }
      const turnId = String(res?.turn?.id ?? res?.turnId ?? '')
      if (!turnId) throw new Error('turn_start_missing_id')
      if (opts.jobId) this.stopRegistry().bind(opts.jobId, turnId)
      // The active turn is set before the replay, so a replayed terminal clears it.
      this.realtime.setActiveTurn(owner.session_id, turnId, 'running')
      this.turnRouter().bind(route, turnId)
      return { session, turnId }
    } finally {
      // Later notifications reach the session through its exact active turn ID.
      this.turnRouter().close(route)
    }
  }
  async steerRealtimeTurn(sessionId: string, text: string, opts: { clientUserMessageId?: string; expected?: CodexRealtimeSession } = {}): Promise<{ session: CodexRealtimeSession; turnId: string }> {
    const session = this.currentRealtimeSession(sessionId, opts.expected)
    if (!session.active_turn_id) throw new Error('no_active_turn')
    this.realtime.updateStatus(session.session_id, 'steering')
    const res = await this.req('turn/steer', {
      threadId: session.thread_id,
      expectedTurnId: session.active_turn_id,
      ...(opts.clientUserMessageId ? { clientUserMessageId: opts.clientUserMessageId } : {}),
      input: buildCodexUserTextInput(text),
    })
    const turnId = String(res?.turnId ?? session.active_turn_id)
    if (!this.realtimeSessionStale(session, 'after=turn/steer')) this.realtime.setActiveTurn(session.session_id, turnId, 'running')
    this.emitRealtimeEvent(session, 'turn_steered', { method: 'turn/steer', turn_id: turnId })
    return { session, turnId }
  }
  async injectRealtimeItems(sessionId: string, items: Array<Record<string, unknown>>, opts: { expected?: CodexRealtimeSession } = {}): Promise<CodexRealtimeSession> {
    const session = this.currentRealtimeSession(sessionId, opts.expected)
    this.realtime.updateStatus(session.session_id, 'injecting_context')
    await this.req('thread/inject_items', { threadId: session.thread_id, items })
    if (!this.realtimeSessionStale(session, 'after=thread/inject_items')) this.realtime.updateStatus(session.session_id, session.active_turn_id ? 'running' : 'ready')
    this.emitRealtimeEvent(session, 'thread_items_injected', { method: 'thread/inject_items', payload: { count: items.length } })
    return session
  }
  async interruptRealtimeTurn(sessionId: string, turnId?: string, opts: { expected?: CodexRealtimeSession } = {}): Promise<{ session: CodexRealtimeSession; turnId: string }> {
    const session = this.currentRealtimeSession(sessionId, opts.expected)
    const activeTurnId = turnId ?? session.active_turn_id
    if (!activeTurnId) throw new Error('no_active_turn')
    this.realtime.updateStatus(session.session_id, 'interrupting')
    await this.req('turn/interrupt', { threadId: session.thread_id, turnId: activeTurnId })
    this.emitRealtimeEvent(session, 'turn_interrupt_requested', { method: 'turn/interrupt', turn_id: activeTurnId })
    return { session, turnId: activeTurnId }
  }
  private stopRegistry(): WorkerTurnStops { return this.turnStops ??= new WorkerTurnStops() }
  waitForJobStop(jobId: string, timeoutMs: number): Promise<boolean> { return this.stopRegistry().wait(jobId, timeoutMs) }
  forgetStoppedJob(jobId: string): void { this.stopRegistry().forget(jobId) }

  hasActiveJob(jobId: string): boolean { return this.jobTurns.has(jobId) }

  /** Admit advisory input only to this job's exact active turn. The app-server checks expectedTurnId. */
  async steerJobTurn(jobId: string, text: string): Promise<boolean> {
    const active = this.jobTurns.get(jobId)
    if (!active?.threadId || !active.turnId || active.acceptingInput !== true || active.cancelled || active.signal?.aborted) return false
    const result = await this.req('turn/steer', {
      threadId: active.threadId, expectedTurnId: active.turnId, input: buildCodexUserTextInput(text),
    })
    if (result?.turnId && result.turnId !== active.turnId) throw new Error('peer_inbox_turn_mismatch')
    return this.jobTurns.get(jobId) === active && !active.cancelled && !active.signal?.aborted
  }

  async cancelJob(jobId: string, expectedSignal?: AbortSignal): Promise<boolean> {
    const active = this.jobTurns.get(jobId)
    if (!active || (expectedSignal && active.signal !== expectedSignal)) return false
    active.cancelled = true
    active.acceptingInput = false
    if (!active.threadId || !active.turnId) return true
    try {
      await this.req('turn/interrupt', { threadId: active.threadId, turnId: active.turnId })
      return true
    } catch {
      return false
    }
  }

  async runTurn(prompt: string, opts: { budgetMax?: number | null; onTimeout?: (timeoutMs: number) => Promise<boolean>; onStopped?: () => Promise<void>; beforeStart?: () => Promise<void>; threadKey?: string; owner?: string; jobId?: string; sandbox?: string; approvalPolicy?: string; cwd?: string; profileRevision?: string; profile?: ResolvedAgentProfile | null; cyberAccessProgram?: CyberAccessProgram; signal?: AbortSignal; onThread?: (threadId: string) => void; onReady?: () => void; timeoutMs?: number; buildPrompt?: (state: { threadId: string; reused: boolean }) => string; onDelta?: (s: string) => void } = {}): Promise<{ text: string; status: string; timedOut: boolean; timeoutMs: number; error?: string; errorInfo?: string; effectiveModel?: string }> {
    // One record follows this invocation through preparation and turn/start. Cleanup cannot erase a successor.
    const active = { threadId: '', turnId: '', acceptingInput: false, cancelled: false, signal: opts.signal }
    if (opts.jobId && this.jobTurns.has(opts.jobId)) throw new Error('job_instance_conflict')
    if (opts.jobId) this.jobTurns.set(opts.jobId, active)
    const cancelled = () => active.cancelled || opts.signal?.aborted === true || (!!opts.jobId && this.jobTurns.get(opts.jobId) !== active)
    try {
    const program = opts.cyberAccessProgram ?? 'standard'
    opts.signal?.throwIfAborted()
    await this.verifyCyberSelection(program)
    opts.signal?.throwIfAborted()
    const settings = await this.readWorkerSettings()
    const effort = settings?.effort ?? this.effort
    const model = settings?.model ?? this.model
    const TURN_TIMEOUT_MS = resolveGatewayTurnTimeoutMs(opts.timeoutMs ?? settings?.turnTimeoutMs ?? GATEWAY_TURN_TIMEOUT_MS, effort, settings?.ultraLimits ?? ULTRA_LIMITS)
    this.turnRouter().configure(codexTurnRouteLimits(settings))
    opts.signal?.throwIfAborted()
    let thread: { id: string; reused: boolean; effectiveModel?: string }
    try {
      thread = await this.thread(opts.threadKey, { sandbox: opts.sandbox ?? 'danger-full-access', approvalPolicy: opts.approvalPolicy ?? 'never', cwd: opts.cwd ?? '/tmp', profileRevision: opts.profileRevision, owner: opts.owner, profile: opts.profile, cyberAccessProgram: program, workerSettings: settings })
    } catch (e) {
      if (cancelled()) return { text: '', status: 'interrupted', timedOut: false, timeoutMs: TURN_TIMEOUT_MS }
      throw e
    }
    if (opts.signal?.aborted) {
      return { text: '', status: 'interrupted', timedOut: false, timeoutMs: TURN_TIMEOUT_MS }
    }
    const threadId = thread.id
    opts.onThread?.(threadId)
    active.threadId = threadId
    const turnPrompt = opts.buildPrompt ? opts.buildPrompt({ threadId, reused: thread.reused }) : prompt
    let text = ''; let status = 'unknown'; let done = false; let errorDetail = ''; let errorInfo = ''
    let turnId = ''
    const deltaItems = new Set<string>()
    // The turn router delivers only this turn's exact thread ID and turn ID (see codex_turn_router.ts).
    const h = (m: any) => {
      const mm: string = m.method ?? ''
      if (mm === 'turn/started') return
      if (mm === 'item/agentMessage/delta') {
        const d = codexAgentTextDelta(m)
        if (d) {
          const itemId = codexNotificationItemId(m)
          if (itemId) deltaItems.add(itemId)
          text += d
          opts.onDelta?.(d)
        }
      } else if (mm === 'item/completed') {
        const itemId = codexNotificationItemId(m)
        const completedText = codexCompletedAgentText(m)
        if (completedText && (itemId ? !deltaItems.has(itemId) : deltaItems.size === 0 && !text)) {
          text += completedText
          opts.onDelta?.(completedText)
        }
      } else if (mm === 'turn/completed') {
        status = m.params?.status ?? m.params?.turn?.status ?? 'completed'
        errorDetail = extractTurnError(m.params) || errorDetail
        errorInfo = mergeCodexTurnErrorInfo(errorInfo, codexEventErrorInfo(m.params))
        done = true
        active.acceptingInput = false
      } else if (mm === 'turn/failed') {
        errorDetail = extractTurnError(m.params) || errorDetail
        errorInfo = mergeCodexTurnErrorInfo(errorInfo, codexEventErrorInfo(m.params))
        status = (m.params?.status as string) || 'failed'
        done = true
        active.acceptingInput = false
      } else if (mm === 'error') {
        // codex-protocol ErrorNotification -- the OTHER carrier of the structured code, and until
        // now dropped entirely by this handler. Capture only: `done` stays untouched because a
        // retryable error is followed by a real terminal, and claiming the turn ended here would
        // truncate a turn that is still running. A retry that then succeeds is unaffected, since
        // error/errorInfo are only consulted when status !== 'completed'.
        if (m.params?.willRetry !== true) {
          errorDetail ||= extractTurnError(m.params)
          errorInfo = mergeCodexTurnErrorInfo(errorInfo, codexEventErrorInfo(m.params))
        }
      }
    }
    // Process-level diagnostics only: one app-server serves every job, so stderr is never attributed to a job.
    const stderrSince = this.stderrMark()
    let route: CodexTurnRoute | undefined
    let startSubmitted = false
    let stopTracked = false
    let trackRejected = false
    let startGuardRejected = false
    try {
      try {
        if (localBudget) await this.checkLocalTurnBudget(opts.budgetMax)
        await opts.beforeStart?.()
      }
      catch (error) { startGuardRejected = describeGatewayError(error) === 'cwd-lease-turn-unconfirmed'; throw error }
      if (cancelled()) {
        return { text: '', status: 'interrupted', timedOut: false, timeoutMs: TURN_TIMEOUT_MS }
      }
      if (opts.jobId) {
        trackRejected = true
        this.stopRegistry().track(opts.jobId, threadId, opts.onStopped)
        trackRejected = false; stopTracked = true
      }
      const turn: any = { threadId, model, ...cyberTurnSelection(program), input: [{ type: 'text', text: turnPrompt, text_elements: [] }] }
      if (effort) turn.effort = effort
      if (program === 'daybreakBlue') turn.sandboxPolicy = { type: 'readOnly', networkAccess: false }
      let started: any
      try {
        startSubmitted = true
        route = this.turnRouter().open(threadId, h)
        started = await this.req('turn/start', turn)
      } catch (e) {
        if (codexTurnStartRejected(e) && opts.jobId) this.stopRegistry().noSubmission(opts.jobId)
        if (cancelled()) {
          return { text: '', status: 'interrupted', timedOut: false, timeoutMs: TURN_TIMEOUT_MS }
        }
        throw e
      }
      const startedTurnId = String(started?.turn?.id ?? started?.turnId ?? '')
      // Stop proof binds the RPC's exact identifier, never an inferred notification ID.
      if (opts.jobId) this.stopRegistry().bind(opts.jobId, startedTurnId)
      // Output routing needs the same exact identifier, as the realtime path does.
      if (!startedTurnId) throw new Error('turn_start_missing_id')
      turnId = startedTurnId
      active.turnId = turnId
      active.acceptingInput = !done && !cancelled()
      this.turnRouter().bind(route, turnId)
      if (!cancelled()) opts.onReady?.()
      if (cancelled()) {
        await this.req('turn/interrupt', { threadId, turnId })
      }
      const t0 = Date.now(); while (!done && Date.now() - t0 < TURN_TIMEOUT_MS) await Bun.sleep(50)
      const timedOut = !done
      if (!timedOut && cancelled()) status = 'interrupted'
      if (timedOut) {
        status = 'timeout'
        let interruptFailure = ''
        try {
          if (opts.onTimeout) {
            if (!await opts.onTimeout(TURN_TIMEOUT_MS)) throw new Error('job_timeout_interrupt_failed')
          } else await this.req('turn/interrupt', { threadId, turnId })
        } catch (e) {
          // A terminal notification can race the interrupt RPC. That is safe;
          // only an unconfirmed still-active turn requires runtime recovery.
          if (!done) interruptFailure = `turn_timeout_interrupt_failed:${describeGatewayError(e)}`
        }
        if (!interruptFailure) {
          const interruptDeadline = Date.now() + CODEX_TIMEOUT_INTERRUPT_GRACE_MS
          while (!done && Date.now() < interruptDeadline) await Bun.sleep(50)
          if (!done) interruptFailure = 'turn_timeout_interrupt_unconfirmed'
        }
        await this.threads.delete(opts.threadKey)
        if (interruptFailure) {
          // Do not clear lifecycle capacity while Codex might still be executing.
          // Killing the app-server triggers the gateway's restart/fail-closed path.
          this.opts?.onStopping?.()
          try { this.proc.kill() } catch {}
          throw new Error(interruptFailure)
        }
        // The deadline, rather than the interrupt notification's status, is the
        // externally reported terminal cause.
        status = 'timeout'
      }
      // A buffer overflow lost output of this pending turn, so a completed status would be incomplete.
      if (done && status === 'completed' && route.lost > 0) { status = 'failed'; errorDetail ||= 'turn_output_incomplete' }
      // An in-band failure without a structured error (for example usage-limit text) is reported by
      // status only. The shared stderr may hold another job's text, so it goes to the gateway log only.
      if (done && status !== 'completed' && !errorDetail) this.logUnattributedStderr(opts.jobId, status, stderrSince)
      return { text: text.trim(), status, timedOut, timeoutMs: TURN_TIMEOUT_MS, error: errorDetail || undefined, errorInfo: errorInfo || undefined, effectiveModel: thread.effectiveModel }
    } finally {
      if (!startSubmitted && !trackRejected && !startGuardRejected) {
        if (opts.jobId && stopTracked) this.stopRegistry().noSubmission(opts.jobId)
        await opts.onStopped?.()
      }
      if (route) this.turnRouter().close(route)
    }
    } finally {
      if (opts.jobId && this.jobTurns.get(opts.jobId) === active) this.jobTurns.delete(opts.jobId)
    }
  }
  async runtimeHealthy(): Promise<boolean> {
    if (this.stopped || !this.policySelection || this.jobTurns.size || this.turnStops?.hasUnconfirmed() === true) return false
    try {
      const page = await this.req('model/list', { limit: 1, includeHidden: true })
      return Array.isArray(page?.data) && page.data.length > 0 && !this.stopped && this.jobTurns.size === 0 && this.turnStops?.hasUnconfirmed() !== true
    } catch { return false }
  }

  // Recheck after queuing and for turns that do not pass through batch admission
  // (realtime, HTTP and heartbeat). Interrupts must remain available at all times.
  private async checkLocalTurnBudget(jobBudget?: number | null) {
    const usage = await this.primaryRateLimit()
    const ceiling = await resolveCodexBudgetMaxPct(null, AGENT_ID, jobBudget)
    const decision = codexBudgetAdmission(usage, ceiling, { strict: true, allowCredits: false, minCreditBalance: 0 })
    if (!decision.admit) throw new Error('local_codex_budget_denied:' + decision.reason)
  }
  async primaryRateLimit(): Promise<CodexPrimaryRateLimit | null> {
    try { return normalizeCodexPrimaryRateLimit(await this.req('account/rateLimits/read')) } catch { return null }
  }
  stopForLeaseLoss() { this.opts?.onStopping?.(); this.stopped = true; try { this.proc.kill('SIGKILL') } catch {} }

  async rateLimitWindows(): Promise<CodexPrimaryRateLimit[]> {
    try { return normalizeCodexRateLimitWindows(await this.req('account/rateLimits/read')) } catch { return [] }
  }
  stop() { this.opts?.onStopping?.(); this.stopped = true; try { this.proc.kill() } catch {} }
}

// ── A2A bridge ────────────────────────────────────────────────────────────────
let codex: CodexAppServer
let cwdLeaseTimer: ReturnType<typeof setInterval> | undefined
let cwdAdmissionTimer: ReturnType<typeof setInterval> | undefined
let cwdLeaseRefreshPromise: Promise<boolean> | undefined
let cwdLeaseStopping = false
const leasedCwdRealpaths: string[] = []
let defaultCwdRealpath: string | undefined
const pendingApprovals = new Map<string, (d: 'accept' | 'decline') => void>()
let a2a: A2AChannel
const workerCwdLeases = new SharedWorkerCwdLeases({
  store: new RedisWorkerCwdLeaseStore(() => a2a.getRedisClient()),
  readTtlMs: async () => workerCwdLeaseTtlSchema.parse((await codex?.readWorkerSettings())?.cwdLeaseTtlMs),
  onLost: stopTurnAfterLeaseLoss,
  // Ended incarnations of this worker leave guards that only a restart can prove stopped.
  owner: { agentId: AGENT_ID, incarnation: currentProcessIncarnation },
})
type BatchJobStopCause = 'owner' | 'budget' | 'timeout' | 'lease' | 'shutdown' | 'runtime' | 'bus' | 'replaced'
type BatchJobControl = { signal: AbortSignal; cancelJob(jobId?: string): Promise<boolean>; requestStop(cause: BatchJobStopCause): boolean; nativeInterruption?: Promise<boolean>; terminalReady?: Promise<void> }
const activeJobRuntimes = new Map<string, BatchJobControl>()

function registerBatchJobControl(jobId: string, control: BatchJobControl): void {
  activeJobRuntimes.get(jobId)?.requestStop('replaced')
  activeJobRuntimes.set(jobId, control)
}

function stopBatchJobs(cause: BatchJobStopCause): void {
  for (const control of [...activeJobRuntimes.values()]) control.requestStop(cause)
}
const activeJobOwners = new Map<string, Set<string>>()
// Heartbeat wake turns in flight, for the lifecycle liveness probe.
const liveHeartbeatJobs = new Set<string>()
// Realtime terminals in delivery: the turn mapping is gone but finishWorkerJob has not run yet.
const realtimeTerminalsInDelivery = new Set<string>()
type PeerInboxJob = { jobId: string; threadKey?: string; delivery?: Promise<void>; dirty: boolean; ready: boolean; signal?: AbortSignal }
// Entries are exact job instances. Message bodies stay in the existing durable agent inbox.
const peerInboxJobs = new Map<string, PeerInboxJob>()
type PendingRealtimeTurn = { to: string; corr: string; sessionId: string } & RealtimeOutputBuffer
type TrackedRealtimeJob = RealtimeJob<CodexRealtimeSession, PendingRealtimeTurn>
/** Every realtime turn job holds one lifecycle slot and one checkout lease until a finisher takes it (12677). */
const realtimeJobs = new RealtimeJobLedger<CodexRealtimeSession, PendingRealtimeTurn>()
/** Protocol reason code: the requester's own context change replaced the session before the turn's terminal. */
export const REALTIME_SESSION_REPLACED = 'session_replaced'
const REALTIME_TERMINAL_EVENTS = new Set(['turn_completed', 'turn_failed', 'turn_interrupted'])

const sendMsg = (to: string, body: any, extra: any = {}) =>
  a2a.callTool('a2a_send', { to, body: typeof body === 'string' ? body : JSON.stringify(body), ...extra })

async function sendCriticalReply(to: string, body: any, corr: string, context: string): Promise<any> {
  const delivery = await deliverCriticalReply(() => sendMsg(to, body, { type: 'reply', corr }), ON_PATH_REPLY_RETRY)
  if (delivery.attempts > 1) log(`critical reply attempts=${delivery.attempts} context=${context} to=${to} corr=${corr}`)
  if (!sentOk(delivery.response)) log(`SEND-FAIL ${context} to=${to} corr=${corr} error=${delivery.error}`)
  return delivery.result
}

async function sendTerminalReply(to: string, body: any, corr: string, context: string, signal?: AbortSignal): Promise<any> {
  const delivery = await deliverCriticalReply(() => a2a.sendTerminalReply({
    to, body: typeof body === 'string' ? body : JSON.stringify(body), corr,
  }), { ...TERMINAL_REPLY_RETRY, signal })
  if (delivery.attempts > 1) log(`terminal reply attempts=${delivery.attempts} context=${context} to=${to} corr=${corr}`)
  if (!sentOk(delivery.response)) log(`SEND-FAIL ${context} to=${to} corr=${corr} error=${delivery.error}`)
  return delivery.result
}

// admission/reject convenience — sends a `{type:'reply', corr}` admission emit with the same
// send-failure observability as the terminal path (see emitAdmissionReply). Use for every accepted/
// rejected emit to the requester so a dropped send is logged (SEND-FAIL) instead of silently lost.
const sendAdmissionReply = (to: string, body: Record<string, any>, corr: string, job_id: string) =>
  emitAdmissionReply(async (target, payload, extra) => {
    return sendCriticalReplyOrThrow(() => sendMsg(target, payload, extra), ON_PATH_REPLY_RETRY,
      (attempts) => log(`admission reply attempts=${attempts} job=${job_id} to=${target}`))
  }, log, to, body, corr, job_id)

// the launcher used by the deterministic a2a.launch.request.v1 handler. Same launch path the
// `a2a_launch_codex_agent` MCP tool uses (remote A2A_LAUNCHER_URL control-plane, else local a2a-launch.sh),
// with codex-gw's own identity as the authorized launcher. Built lazily so env is fully loaded first.
let launcherTools: AgentLauncherTools | null = null
const invokeLaunchViaTool: LaunchInvoker = async (args) => {
  launcherTools ??= new AgentLauncherTools({ agentId: AGENT_ID, runtimeConfigResolver: runtimeConfigResolverFromRedis(getRedis()) })
  const res = await launcherTools.callTool('a2a_launch_codex_agent', args)
  const text = res?.content?.[0]?.text ?? ''
  let body: any
  try { body = JSON.parse(text) } catch { body = { ok: false, error: 'bad_launcher_result', detail: String(text).slice(0, 200) } }
  if (res?.isError && (body == null || typeof body !== 'object')) body = { ok: false, error: 'launcher_error' }
  if (res?.isError && body && typeof body === 'object' && body.ok == null) body.ok = false
  return body
}

let lastRequester = ''

/** Only one registered job can own a thread. Never infer ownership from active count or lastRequester. */
function ownsPeerInbox(job: PeerInboxJob): boolean {
  return !job.signal?.aborted && !!job.threadKey && peerInboxJobs.get(job.jobId) === job
    && [...peerInboxJobs.values()].filter(candidate => candidate.threadKey === job.threadKey).length === 1
}

function peerInboxResult(result: any): any {
  let value: any
  try { value = JSON.parse(result?.content?.[0]?.text) } catch { throw new Error('peer_inbox_bad_result') }
  if (result?.isError || value?.ok !== true) throw new Error('peer_inbox_operation_failed')
  return value
}

/** Read only unhandled advisory messages of the exact thread. Job requests keep their admission path. */
async function readPeerInbox(job: PeerInboxJob): Promise<PeerInboxEvent[]> {
  if (!ownsPeerInbox(job) || PEER_INBOX_MAX <= 0) return []
  // Body keys predate the transport's thread limit. Preserve admission for keys that no message can address.
  if (job.threadKey!.length > A2A_THREAD_MAX_LENGTH) {
    log(`A2A-INBOX held job=${job.jobId} reason=thread-not-addressable`)
    return []
  }
  if (!Number.isSafeInteger(PEER_INBOX_MAX)) throw new Error('peer_inbox_invalid_limit')
  // The configured backlog bound can exceed one query page. Read it in carrier-sized batches.
  const batchLimit = Math.min(PEER_INBOX_MAX, A2A_INBOX_MAX_LIMIT)
  let messages: Record<string, unknown>[]
  try { messages = await a2a.pendingThreadMessages(job.threadKey!, batchLimit, job.signal) }
  catch { throw new Error('peer_inbox_read_failed') }
  if (!ownsPeerInbox(job)) return []
  if (!Array.isArray(messages) || messages.length > batchLimit) throw new Error('peer_inbox_bad_page')
  const events: PeerInboxEvent[] = []
  for (const message of messages) {
    if (message.thread !== job.threadKey || !['msg', 'reply'].includes(message.type as string) || typeof message.id !== 'string'
      || !message.id || typeof message.body !== 'string' || message.handled !== false) throw new Error('peer_inbox_row_mismatch')
    events.push({ from: message.from as string, type: message.type as string, body: message.body, id: message.id,
      thread: message.thread, corr: message.corr as string || undefined, ts: message.ts as string })
  }
  return events
}

/** Ack means admitted to model input, not proof that the model consumed it (see ticket 13718). */
async function acknowledgePeerInbox(events: PeerInboxEvent[], job: PeerInboxJob): Promise<void> {
  for (const event of events) {
    if (!ownsPeerInbox(job)) return
    const result = peerInboxResult(await a2a.callTool('a2a-inbox-messages', { action: 'ack', id: event.id },
      job.signal ? { signal: job.signal, beforePublish: async () => {} } : undefined))
    if (result.message?.id !== event.id || result.message?.handled !== true) throw new Error('peer_inbox_ack_mismatch')
    log(`A2A-INBOX admitted id=${event.id} thread=${job.threadKey} job=${job.jobId}`)
  }
}

/** Serialize input admission per job. Failure leaves the durable row for its own next turn. */
function deliverPeerInbox(job: PeerInboxJob): Promise<void> {
  job.dirty = true
  if (!job.ready) return Promise.resolve()
  if (job.delivery) return job.delivery
  const delivery = (async () => {
    while (job.ready && ownsPeerInbox(job)) {
      job.dirty = false
      const events = await readPeerInbox(job)
      if (!events.length) { if (job.dirty) continue; break }
      if (!job.ready || !ownsPeerInbox(job)) break
      const admitted = await codex.steerJobTurn(job.jobId, buildPeerInboxContext(events, PEER_INBOX_ITEM_MAX_BYTES))
      if (!admitted) {
        log(`A2A-INBOX held thread=${job.threadKey} job=${job.jobId} reason=no-active-turn`)
        break
      }
      await acknowledgePeerInbox(events, job)
    }
  })().catch(() => {
    // Do not log exception text: an external tool error can contain a message body.
    log(`A2A-INBOX held thread=${job.threadKey} job=${job.jobId} reason=input-admission-failed`)
  }).finally(() => {
    if (job.delivery !== delivery) return
    job.delivery = undefined
    // A new envelope can arrive while a failed admission unwinds. Preserve that wakeup.
    if (job.dirty && job.ready && ownsPeerInbox(job)) void deliverPeerInbox(job)
  })
  job.delivery = delivery
  return delivery
}

function recordPeerInboxEvent(attrs: any): boolean {
  const thread = typeof attrs.thread === 'string' && attrs.thread ? attrs.thread : undefined
  const jobs = thread ? [...peerInboxJobs.values()].filter(job => job.threadKey === thread) : []
  const owner = jobs.length === 1 ? jobs[0] : undefined
  log(`A2A-INBOX queued id=${attrs.id ?? ''} thread=${thread ?? ''} corr=${attrs.corr ?? ''} job=${owner?.jobId ?? ''} reason=${owner ? 'active-job' : thread ? 'no-unique-owner' : 'unresolved-thread'}`)
  if (owner) void deliverPeerInbox(owner)
  return !!owner
}

function peerInboxReady(job: PeerInboxJob, initial: PeerInboxEvent[]): void {
  const previous = job.delivery
  let acknowledged = false
  job.ready = false
  const delivery = (async () => {
    await previous
    await acknowledgePeerInbox(initial, job)
    acknowledged = true
  })().catch(() => {
    log(`A2A-INBOX held thread=${job.threadKey} job=${job.jobId} reason=input-ack-failed`)
  }).finally(() => {
    if (job.delivery !== delivery) return
    job.delivery = undefined
    job.ready = ownsPeerInbox(job)
    if (job.ready && (acknowledged || job.dirty)) void deliverPeerInbox(job)
  })
  job.delivery = delivery
}

async function waitForLatePeerInbox(job: PeerInboxJob, ms: number): Promise<PeerInboxEvent[]> {
  if (ms <= 0 || PEER_INBOX_MAX <= 0) return []
  await job.delivery
  const deadline = Date.now() + ms
  do {
    job.signal?.throwIfAborted()
    const events = await readPeerInbox(job)
    if (events.length) return events
    await Bun.sleep(Math.min(100, Math.max(1, deadline - Date.now())))
  } while (Date.now() < deadline)
  return []
}

function resolveGatewayProfileForJob(): AgentProfileResolution {
  const resolution = resolveAgentProfile({ channelsDir: CHANNELS_DIR, agentId: AGENT_ID })
  if (requiresCodexStartupConfig(process.env) && resolution.enabled) {
    if (resolution.profile.role !== process.env.CODEX_AGENT_ROLE
      || (process.env.CODEX_AGENT_PROFILE_ID && resolution.profile.profileId !== process.env.CODEX_AGENT_PROFILE_ID)) {
      throw new Error('codex_startup_profile_selection_mismatch')
    }
  }
  return resolution
}

/** Read-only boot acceptance. These are the module-bound values used by actual
 * thread requests; profile selection uses the same resolver as gateway startup. */
export function resolvedGatewayStartupConfig() {
  const profile = resolveGatewayProfileForJob()
  return { model: MODEL, effort: EFFORT, role: CODEX_GW_ROLE,
    default_cwd: DEFAULT_CWD_SELECTION.cwd,
    turn_timeout_ms: GATEWAY_TURN_TIMEOUT_MS, late_inbox_followup_ms: LATE_A2A_INBOX_FOLLOWUP_MS,
    a2a_tools_startup_timeout_sec: A2A_TOOLS_STARTUP_TIMEOUT_SEC, a2a_tools_tool_timeout_sec: A2A_TOOLS_TOOL_TIMEOUT_SEC,
    worker_capacity_defaults: { ...WORKER_CAPACITY_DEFAULTS },
    profile: profile.enabled ? { profile_id: profile.profile.profileId, role: profile.profile.role, revision: profile.profile.revision } : null }
}

async function runHeartbeatWakeTurn(content: string, attrs: any): Promise<void> {
  if (!HEARTBEAT_WAKE_ENABLED) return
  const before = a2a.getWorkerLifecycle()
  if (before?.cleanup.retire_after_terminal) {
    log('HEARTBEAT-WAKE skipped: ephemeral workers are reserved for their assigned job')
    return
  }
  const lifecycleJobId = `heartbeat:${String(attrs.id ?? jid()).slice(0, 256)}`
  const reservation = await a2a.queueWorkerJob(lifecycleJobId)
  if (!reservation.ok) {
    log(`HEARTBEAT-WAKE skipped: live capacity unavailable (${reservation.reason})`)
    return
  }
  const profileResolution = (() => {
    try { return resolveGatewayProfileForJob() } catch (e) {
      log(`HEARTBEAT-WAKE profile resolution skipped: ${profileErrorDetail(e)}`)
      return null
    }
  })()
  const profile = profileResolution?.enabled ? profileResolution.profile : undefined
  const cwdResolution = resolveReadOnlyCwd(process.env.CODEX_GW_HEARTBEAT_CWD ?? DEFAULT_READONLY_CWD)
  const threadKey = process.env.CODEX_GW_HEARTBEAT_THREAD_KEY
    ?? `a2a-heartbeat:${AGENT_ID}:${typeof attrs.thread === 'string' && attrs.thread ? attrs.thread : 'default'}`
  const prompt = [
    'A2A heartbeat wake turn.',
    'This is not a new operator task, does not expect a reply, and carries no fire authority.',
    'Use the recent A2A inbox context below to check pending messages or already-authorized work.',
    'If there is no valid pending work, finish silently with a short internal acknowledgement.',
    `Heartbeat message from ${String(attrs.from ?? 'unknown')}:\n${content}`,
  ].join('\n\n')
  // Trust boundary (12566 r6): the heartbeat thread key belongs to this gateway identity.
  const threadKeyAdmission = await admitThreadKeyOwner((key, owner) => codex.claimThreadKey(key, owner), threadKey, AGENT_ID)
  if (!threadKeyAdmission.ok) {
    log(`HEARTBEAT-WAKE skipped: thread key refused (${threadKeyAdmission.detail})`)
    await a2a.rejectWorkerJob(lifecycleJobId, true)
    return
  }
  const lease = await workerCwdLeases.acquire(lifecycleJobId, cwdResolution.effective, true)
  if (!lease.ok) { await a2a.rejectWorkerJob(lifecycleJobId, true); return }
  log(`HEARTBEAT-WAKE start from=${String(attrs.from ?? 'unknown')} id=${String(attrs.id ?? '')} thread=${String(attrs.thread ?? '')}`)
  liveHeartbeatJobs.add(lifecycleJobId)
  try {
    if (!await a2a.startWorkerJob(lifecycleJobId)) throw new Error('heartbeat_lifecycle_start_failed')
    const result = await codex.runTurn(prompt, {
      threadKey,
      owner: AGENT_ID,
      jobId: lifecycleJobId,
      beforeStart: () => workerCwdLeases.verify(lifecycleJobId),
      onStopped: () => workerCwdLeases.confirmStopped(lifecycleJobId),
      sandbox: 'danger-full-access',
      approvalPolicy: 'never',
      cwd: cwdResolution.effective,
      profileRevision: profile?.revision, profile,
      timeoutMs: HEARTBEAT_TURN_TIMEOUT_MS,
      buildPrompt: () => buildCodexRuntimeTurnPrompt(prompt, {
        agentId: AGENT_ID,
        requester: String(attrs.from ?? ''),
        jobId: lifecycleJobId,
        toolsEnabled: A2A_TOOLS_ENABLED,
        profile,
        nativeInstructions: true,
        legacyPreamble: AGENT_PREAMBLE,
        cwd: cwdResolution.effective,
        threadKey,
      }),
    })
    // Heartbeat turns have no requester terminal message; successful local
    // observation is the terminal acknowledgement for lifecycle accounting.
    const wakeOutcome = workerTerminalOutcomeForStatus(result.status, result.timedOut)
    // An account usage limit arrives here as a bare status=failed with 0 bytes of output (observed on
    // agent-1/nodeb, 2026-08-16T14:52). Unclassified, that latched the worker into `error`
    // permanently -- see worker_lifecycle.ts.
    const wakeFault = wakeOutcome === 'failed' ? codexTerminalFault(result) : undefined
    await a2a.finishWorkerJob(lifecycleJobId, wakeOutcome, true, wakeFault, { requiresCredentialChange: codexCredentialRecoveryRequired(result) })
    log(`HEARTBEAT-WAKE done status=${result.status} timedOut=${result.timedOut} timeoutMs=${result.timeoutMs} outputBytes=${utf8ByteLength(result.text)}${wakeFault ? ` fault=${wakeFault}` : ''}${result.errorInfo ? ` codex_error_info=${result.errorInfo}` : ''}${result.error ? ` error=${result.error}` : ''}`)
  } catch (e) {
    await a2a.finishWorkerJob(lifecycleJobId, 'failed', true, codexTerminalFault(codexFailureSignal(e)), { requiresCredentialChange: codexCredentialRecoveryRequired(codexFailureSignal(e)) }).catch(() => {})
    log(`HEARTBEAT-WAKE failed: ${describeGatewayError(e)}`)
  } finally {
    await workerCwdLeases.release(lifecycleJobId)
    // 12677: drop the stop record now, or when the exact terminal proves the stop.
    codex.forgetStoppedJob(lifecycleJobId)
    liveHeartbeatJobs.delete(lifecycleJobId)
  }

}

function profileErrorDetail(e: unknown): string {
  return e instanceof AgentProfileError ? e.code : 'profile-error'
}

function configureApprovals() {
  // route a codex command/edit approval to a human over the bus
  codex.onApproval = async (m: any) => {
    const approval_id = `ap-${(Date.now() % 1e7).toString(36)}-${Math.floor(jobseq).toString(36)}`
    const approver = APPROVER || lastRequester || AGENT_ID
    log(`approval needed (${m.method}) -> routing to ${approver}`)
    const decided = new Promise<'accept' | 'decline'>((resolve) => {
      pendingApprovals.set(approval_id, resolve)
      setTimeout(() => { if (pendingApprovals.delete(approval_id)) resolve('decline') }, APPROVAL_TIMEOUT_MS)
    })
    await sendMsg(approver, { schema: 'codex.approval.request.v1', approval_id, method: m.method, params: m.params }, { type: 'request' }).catch(() => {})
    return decided
  }
}

function configureRealtimeEvents() {
  codex.onRealtimeEvent(handleRealtimeEvent)
  codex.onRealtimeSessionDeleted(settleDeletedRealtimeSession)
}

type RealtimeTerminalOutcome = 'completed' | 'failed' | 'cancelled'
type RealtimeJobFinish = (jobId: string, outcome: RealtimeTerminalOutcome, delivered: boolean) => Promise<unknown>

function realtimeTerminalOutcome(event: string): RealtimeTerminalOutcome {
  return event === 'turn_interrupted' ? 'cancelled' : event === 'turn_failed' ? 'failed' : 'completed'
}

function realtimeTerminalSchema(event: string): string {
  return event === 'turn_failed' ? CODEX_TURN_FAILED_SCHEMA : event === 'turn_interrupted' ? CODEX_TURN_INTERRUPTED_SCHEMA : CODEX_TURN_COMPLETED_SCHEMA
}

/** The terminal fault a realtime event carries: only the classified job faults; anything else is unclassified. */
export function realtimeTerminalFault(value: unknown): WorkerTerminalFault | undefined {
  return value === 'environment' || value === 'job' ? value : undefined
}

/** Relay one realtime event. A terminal event finishes the job of its exact turn, once (12677). */
function handleRealtimeEvent(ev: CodexRealtimeEvent, session: CodexRealtimeSession): void {
  if (session.stream_topic) void sendMsg(`topic:${session.stream_topic}`, ev)
  const job = realtimeJobs.forEvent(session, ev.turn_id)
  if (job && ev.turn_id && !job.turnId) realtimeJobs.bindTurn(job.jobId, ev.turn_id)
  const pending = job ? ownedRealtimePending(job, session) : undefined
  if (pending) accumulateRealtimeOutput(pending, ev)
  if (!job || !REALTIME_TERMINAL_EVENTS.has(ev.event)) return
  takeRealtimeJob(job.jobId)
  const outcome = realtimeTerminalOutcome(ev.event)
  const finish: RealtimeJobFinish = (jobId, result, delivered) => a2a.finishWorkerJob(jobId, result, delivered, realtimeTerminalFault(ev.payload?.terminal_fault), { requiresCredentialChange: ev.payload?.credential_recovery_required === true })
  if (!pending) {
    // HTTP realtime turns have no A2A terminal recipient. The local terminal
    // notification is authoritative for lifecycle completion.
    void finish(job.jobId, outcome, true)
    return
  }
  const turnId = ev.turn_id ?? job.turnId
  deliverRealtimeJobTerminal(job, pending, {
    schema: realtimeTerminalSchema(ev.event),
    session_id: pending.sessionId,
    thread_id: ev.thread_id,
    ...(turnId ? { turn_id: turnId } : {}),
    status: ev.status ?? (ev.event === 'turn_failed' ? 'failed' : ev.event === 'turn_interrupted' ? 'interrupted' : 'completed'),
    seq: ev.seq,
  }, outcome, finish)
}

/**
 * The A2A requester waiting for this job. Trust boundary (12566 r8): a pending turn takes events only
 * from a session that its requester owns, so a session that took over the ID never reaches it.
 */
function ownedRealtimePending(job: TrackedRealtimeJob, session: CodexRealtimeSession): PendingRealtimeTurn | undefined {
  return job.pending && realtimeSessionOwnedBy(session, job.pending.to) ? job.pending : undefined
}

function deliverRealtimeJobTerminal(job: TrackedRealtimeJob, pending: PendingRealtimeTurn, metadata: RealtimeTerminal, outcome: RealtimeTerminalOutcome, finish: RealtimeJobFinish): void {
  // Keep the job live for the stale sweep until its terminal is delivered and finished: the send can
  // retry for minutes (PR 711 review finding 2). Added in the same tick as the ledger take.
  realtimeTerminalsInDelivery.add(job.jobId)
  void deliverRealtimeTerminal({
    metadata, text: pending.text.trim(), preserveEmptyOutput: Boolean(pending.text), outcome,
    cap: a2a.getMaxSendBytes(), to: pending.to, corr: pending.corr, jobId: job.jobId,
    redis: getRedis, owner: AGENT_ID, overflow: pending.overflow, originalBytes: pending.originalBytes,
    sendTerminal: (to, body, corr, signal) => sendTerminalReply(to, body, corr, 'realtime terminal', signal),
    finish, log,
  }).catch((error) => log(`REALTIME-LIFECYCLE-FAIL ${pending.sessionId}: ${String(error)}`))
    .finally(() => { realtimeTerminalsInDelivery.delete(job.jobId) })
}

/**
 * A deleted session instance emits nothing more (12566 r8), so no terminal event can finish its jobs.
 * Each job of the instance ends now (12677). This runs inside the registry deletion, so one failed job
 * never stops the other jobs or the other deletion listeners.
 */
function settleDeletedRealtimeSession(session: CodexRealtimeSession): void {
  for (const job of realtimeJobs.takeSession(session)) {
    try { settleReplacedRealtimeJob(job) }
    catch (error) { log(`REALTIME-LIFECYCLE-FAIL ${session.session_id}: ${describeGatewayError(error)}`) }
  }
}

/**
 * End one job of a replaced session instance: an A2A requester gets one interrupted terminal with
 * reason `session_replaced`, and the lifecycle slot is freed. The checkout lease is released when the
 * exact stop proof of the turn exists; until then it stays quarantined (12566 r5).
 */
function settleReplacedRealtimeJob(job: TrackedRealtimeJob): void {
  releaseRealtimeJobResources(job.jobId)
  log(`REALTIME-SESSION-REPLACED session=${job.session.session_id} job=${job.jobId} turn=${job.turnId ?? 'unbound'}`)
  const finish: RealtimeJobFinish = (jobId, result, delivered) => a2a.finishWorkerJob(jobId, result, delivered)
  if (!job.pending) {
    void finish(job.jobId, 'cancelled', true).catch((error) => log(`REALTIME-LIFECYCLE-FAIL ${job.session.session_id}: ${String(error)}`))
    return
  }
  deliverRealtimeJobTerminal(job, job.pending, {
    schema: CODEX_TURN_INTERRUPTED_SCHEMA,
    session_id: job.pending.sessionId,
    thread_id: job.session.thread_id,
    ...(job.turnId ? { turn_id: job.turnId } : {}),
    status: 'interrupted',
    reason: REALTIME_SESSION_REPLACED,
    seq: job.session.seq,
  }, 'cancelled', finish)
}

export async function reserveRealtimeLifecycle(jobId: string, cwd: string, write: boolean, route?: WorkerReplyRouteInput,
  dependencies: { channel: Pick<A2AChannel, 'getWorkerLifecycle' | 'queueWorkerJob' | 'startWorkerJob' | 'finishWorkerJob'>; leases: WorkerCwdLeaseManager } = { channel: a2a, leases: workerCwdLeases }): Promise<{ ok: true; tracked: boolean } | { ok: false; reason: string }> {
  const { channel: a2a, leases: workerCwdLeases } = dependencies
  const lifecycle = a2a.getWorkerLifecycle()
  // Peers with a tracked lifecycle share one execution slot between realtime
  // and batch work. Public session gateways track turns too, so shutdown and
  // transport refresh cannot mistake an active turn for idle capacity.
  const lease = await workerCwdLeases.acquire(jobId, cwd, write)
  if (!lease.ok) return lease
  let callerOwnsLease = false
  try {
    if (!lifecycle || !lifecycle.policy_eligible) {
      callerOwnsLease = true
      return { ok: true, tracked: false }
    }
    const queued = await a2a.queueWorkerJob(jobId, route)
    if (!queued.ok) return { ok: false, reason: queued.reason }
    if (!await a2a.startWorkerJob(jobId)) {
      await a2a.finishWorkerJob(jobId, 'failed', true)
      return { ok: false, reason: 'lifecycle-start-failed' }
    }
    callerOwnsLease = true
    return { ok: true, tracked: true }
  } finally {
    if (!callerOwnsLease) await workerCwdLeases.release(jobId)
  }
}

async function stopTurnAfterLeaseLoss(jobId: string, remainingMs: number, isCurrent: () => boolean = () => true): Promise<void> {
  if (!isCurrent()) return
  const control = activeJobRuntimes.get(jobId)
  const runtime = codex
  control?.requestStop('lease')
  log('cwd lease lost; closing admission and stopping the affected turn')
  // Close local admission immediately. Redis failure must not delay runtime cancellation.
  const publication = a2a.suspendWorkerAdmission().catch(() => {})
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    if (!codex || !workerCwdLeases.needsStopProof(jobId)) return
    if (remainingMs <= 1) {
      if (isCurrent()) { stopBatchJobs('runtime'); runtime.stopForLeaseLoss() }
      return
    }
    const cancelled = await Promise.race([interruptLeaseOwner(jobId, Math.max(1, Math.floor(remainingMs / 2)), control), new Promise<boolean>(resolve => {
      timer = setTimeout(() => resolve(false), Math.floor(remainingMs / 2))
    })])
    if (!cancelled && isCurrent() && (!control || activeJobRuntimes.get(jobId) === control)) { stopBatchJobs('runtime'); runtime.stopForLeaseLoss() }
  } finally {
    if (timer) clearTimeout(timer)
    await publication
  }
}

async function interruptLeaseOwner(jobId: string, remainingMs: number, control = activeJobRuntimes.get(jobId)): Promise<boolean> {
  try {
    if (control) {
      if (activeJobRuntimes.get(jobId) !== control) return true
      control.requestStop('lease')
      if (!workerCwdLeases.needsStopProof(jobId)) return true
      if (!await control.nativeInterruption) return false
      return await codex.waitForJobStop(jobId, remainingMs)
    }
    if (codex.hasActiveJob(jobId)) {
      if (!await codex.cancelJob(jobId)) return false
      return await codex.waitForJobStop(jobId, remainingMs)
    }
    const realtime = realtimeJobs.get(jobId)
    if (realtime) {
      await codex.interruptRealtimeTurn(realtime.session.session_id, realtime.turnId, { expected: realtime.session })
      return await codex.waitForJobStop(jobId, remainingMs)
    }
    return !workerCwdLeases.needsStopProof(jobId)
  } catch { return false }
}

/** Remove a realtime job once and free its checkout lease. The caller that gets the job owns its terminal. */
function takeRealtimeJob(jobId: string): TrackedRealtimeJob | undefined {
  const job = realtimeJobs.take(jobId)
  if (job) releaseRealtimeJobResources(jobId)
  return job
}

/** The lease waits for the exact stop proof when the turn may still run (12566 r5). */
function releaseRealtimeJobResources(jobId: string): void {
  void workerCwdLeases.release(jobId)
  codex.forgetStoppedJob(jobId)
}

/**
 * A failed start owns its reserved job unless another finisher (a terminal event or the deletion of
 * its session instance) took it first and sent its terminal (12677).
 */
function claimFailedRealtimeStart(jobId: string, remembered: boolean): boolean {
  if (remembered) return takeRealtimeJob(jobId) !== undefined
  releaseRealtimeJobResources(jobId)
  return true
}

export type RealtimeStartStop = 'interrupt' | 'session_replaced' | 'job_ended' | 'turn_settling'

/**
 * What a failed start reply does with a turn that already started (12677). Only a turn that is still
 * active on the current session instance can still run, so only it is interrupted, and only its
 * failed interrupt fails the worker. A replaced instance is refused: a context change needs an idle
 * session, and the deletion already ended the job. An ended job or a settling turn needs nothing.
 */
export function realtimeStartStopDecision(state: { current: boolean; active: boolean; tracked: boolean }): RealtimeStartStop {
  if (!state.current) return 'session_replaced'
  if (state.active) return 'interrupt'
  return state.tracked ? 'turn_settling' : 'job_ended'
}

function realtimeStartStop(session: CodexRealtimeSession, turnId: string, jobId: string): RealtimeStartStop {
  const current = findRealtimeSession(session.session_id) === session
  return realtimeStartStopDecision({ current, active: current && session.active_turn_id === turnId, tracked: realtimeJobs.has(jobId) })
}

/**
 * What a failed start does with a turn that already started: `done` (the turn needs nothing more),
 * `fail` (fail its job here), or `hold` (the interrupt failed and the turn can still run: answer
 * once, keep the slot until the turn reports its end; PR 711 review finding 5).
 */
async function stopStartedRealtimeTurn(session: CodexRealtimeSession, turnId: string, jobId: string): Promise<'done' | 'fail' | 'hold'> {
  if (realtimeStartStop(session, turnId, jobId) === 'interrupt') {
    try {
      await codex.interruptRealtimeTurn(session.session_id, turnId, { expected: session })
      log(`realtime start failed after turn creation; interrupt requested session=${session.session_id} turn=${turnId}`)
      return 'done'
    } catch (interruptError) {
      if (realtimeStartStop(session, turnId, jobId) === 'interrupt') {
        // The model turn can still run. Never convert it into false idle capacity.
        log(`realtime start interrupt failed session=${session.session_id}: ${describeGatewayError(interruptError)}`)
        return 'hold'
      }
    }
  }
  refuseStartedRealtimeTurnStop(session, turnId, jobId)
  return 'done'
}

/** The started turn is not active on the current instance. A replaced instance's job, if still tracked, ends now. */
function refuseStartedRealtimeTurnStop(session: CodexRealtimeSession, turnId: string, jobId: string): void {
  const decision = realtimeStartStop(session, turnId, jobId)
  log(`REALTIME-START-INTERRUPT-REFUSED session=${session.session_id} turn=${turnId} reason=${decision}`)
  if (decision !== 'session_replaced') return
  const job = realtimeJobs.take(jobId)
  if (job) settleReplacedRealtimeJob(job)
}

/**
 * Trust boundary (12566 r8): a request checked `session`, then awaited. Act only while that exact
 * instance is still the session that its ID names; a replacement gets `session_not_found`.
 */
function requireCurrentRealtimeSession(session: CodexRealtimeSession): void {
  if (findRealtimeSession(session.session_id) !== session) throw new Error('session_not_found')
}

type RealtimeContext =
  | { ok: true; sessionId?: string; threadKey?: string; resumeThreadId?: string; streamTopic?: string; sandbox: string; approvalPolicy: string; cwd: string; effectiveCwd: string }
  | { ok: false; reason: string; detail?: string }

async function resolveRealtimeContext(req: Record<string, any>, from: string): Promise<RealtimeContext> {
  const sandbox = normalizeA2AJobSandbox(req.sandbox)
  const approvalPolicy = typeof req.approval_policy === 'string' ? req.approval_policy : 'never'
  const suppliedCwd = typeof req.cwd === 'string' && req.cwd.trim() ? req.cwd.trim() : undefined
  let cwd = suppliedCwd ?? DEFAULT_READONLY_CWD
  const sessionId = typeof req.session_id === 'string' && req.session_id ? req.session_id : undefined
  const threadKey = typeof req.thread_key === 'string' && req.thread_key ? req.thread_key : sessionId
  const resumeThreadId = typeof req.resume_thread_id === 'string' && req.resume_thread_id ? req.resume_thread_id : undefined
  const streamTopic = typeof req.stream_topic === 'string' && req.stream_topic ? req.stream_topic : undefined

  if (!approvalPolicyAllowed(approvalPolicy, WRITE_ENABLED)) {
    return { ok: false, reason: 'write-unauthorized', detail: 'approval-policy-not-never' }
  }

  if (!isWriteJobSandbox(sandbox)) {
    const cwdResolution = resolveReadOnlyCwd(cwd)
    if (cwdResolution.fallbackUsed) log(`READONLY-CWD-FALLBACK realtime requested=${cwdResolution.requested} effective=${cwdResolution.effective}`)
    // Not an authorization: ensureRealtimeSession applies the owner gates to this context too.
    return { ok: true, sessionId, threadKey, resumeThreadId, streamTopic, sandbox, approvalPolicy, cwd, effectiveCwd: cwdResolution.effective }
  }

  const writeJob = validateWorkspaceWriteJob({ thread_key: threadKey }, approvalPolicy, a2a.signingEnabled)
  if (!writeJob.ok) return { ok: false, reason: writeJob.reason, detail: writeJob.detail }
  const selectedCwd = await resolveGatewayWriteCwd(getRedis(), AGENT_ID, req.cwd, req.cwd_ref)
  if (!selectedCwd.ok) {
    if (selectedCwd.source === 'target-default') {
      gatewayAdmission = await inspectGatewayAdmission(getRedis(), DEFAULT_CWD_SELECTION, CWD_ROOTS)
      void a2a.refreshPresence().catch(() => {})
      return { ok: false, reason: 'capacity-unavailable', detail: selectedCwd.reason }
    }
    return { ok: false, reason: 'write-unauthorized', detail: selectedCwd.reason }
  }
  cwd = selectedCwd.cwd
  const runtimeRequesterAllowed = await runtimeWriteRequesterAllowed(from)
  const authz = await authorizeWriteJob(getRedis(), { requesterId: from, cwd, threadKey: writeJob.threadKey }, {
    allowWrite: WRITE_ENABLED, allowlist: runtimeRequesterAllowed ? [from] : [], cwdRoots: CWD_ROOTS,
  })
  if (!authz.ok) {
    if (selectedCwd.source === 'target-default' && [
      'cwd-not-absolute', 'cwd-traversal', 'cwd-missing', 'cwd-not-dir', 'cwd-outside-root', 'cwd-symlink-escape',
      'cwd-not-registered', 'cwd-registration-expired', 'cwd-registration-unavailable',
    ].includes(authz.reason)) {
      gatewayAdmission = await inspectGatewayAdmission(getRedis(), DEFAULT_CWD_SELECTION, CWD_ROOTS)
      void a2a.refreshPresence().catch(() => {})
      return { ok: false, reason: 'capacity-unavailable', detail: gatewayAdmission.reason }
    }
    return { ok: false, reason: 'write-unauthorized', detail: authz.reason }
  }
  return { ok: true, sessionId, threadKey: writeJob.threadKey, resumeThreadId, streamTopic, sandbox, approvalPolicy, cwd, effectiveCwd: authz.realpath }
}

async function ensureRealtimeSession(req: Record<string, any>, from: string): Promise<{ ok: true; session: CodexRealtimeSession } | { ok: false; reason: string; detail?: string }> {
  const ctx = await resolveRealtimeContext(req, from)
  if (!ctx.ok) return ctx
  // Trust boundary: the owner gates run for every context, read-only included, before any app-server call.
  const threadKeyAdmission = await admitThreadKeyOwner((key, owner) => codex.claimThreadKey(key, owner), ctx.threadKey, from)
  if (!threadKeyAdmission.ok) return threadKeyAdmission
  const resumeAdmission = await admitResumeOwner((threadId, owner) => codex.threadOwnership(threadId, owner), ctx.resumeThreadId, from)
  if (!resumeAdmission.ok) return resumeAdmission
  try {
    const session = await codex.createRealtimeSession({
      sessionId: ctx.sessionId,
      threadKey: ctx.threadKey,
      resumeThreadId: ctx.resumeThreadId,
      sandbox: ctx.sandbox,
      approvalPolicy: ctx.approvalPolicy,
      cwd: ctx.effectiveCwd,
      owner: from,
      streamTopic: ctx.streamTopic,
    })
    return { ok: true, session }
  } catch (e) {
    return realtimeSessionRefusal(describeGatewayError(e))
  }
}

/** Session admission refusal; thread ownership refusals use the thread-key admission reason codes. */
export function realtimeSessionRefusal(error: string): { ok: false; reason: string; detail?: string } {
  if (error === 'thread-key-owner-mismatch') return { ok: false, reason: 'thread-key-conflict', detail: error }
  if (error === 'thread-key-owner-unavailable') return { ok: false, reason: 'capacity-unavailable', detail: error }
  return { ok: false, reason: error }
}

/** The session named by a realtime request; an invalid session ID names none. */
function findRealtimeSession(sessionId: string): CodexRealtimeSession | null {
  try { return codex.getRealtimeSession(normalizeSessionId(sessionId)) } catch { return null }
}

/** Local reason for one realtime session request; only the gateway log carries it. */
export function realtimeSessionAccess(session: CodexRealtimeSession | null, requester: string): 'owned' | 'session_not_found' | 'session_owner_mismatch' {
  if (!session) return 'session_not_found'
  return realtimeSessionOwnedBy(session, requester) ? 'owned' : 'session_owner_mismatch'
}

/**
 * The external reply to a steer, inject, interrupt, or state request for a session that is missing
 * or owned by another requester. Both cases get this same reply, which echoes only the requested ID,
 * so the reply never reveals whether the session exists (12566 r7, no existence oracle).
 */
export function realtimeSessionUnavailableReply(schema: string, requestedSessionId: string): Record<string, unknown> {
  return schema === CODEX_SESSION_STATE_SCHEMA
    ? { schema: 'codex.session.not_found.v1', session_id: requestedSessionId || null }
    : { schema: CODEX_TURN_FAILED_SCHEMA, session_id: requestedSessionId || null, error: 'session_not_found' }
}

/**
 * Trust boundary (12566 r6, r7): the session of a steer, inject, interrupt, or state request, when
 * `from` owns it. A missing and a foreign session take the same path: one lookup, one local log line
 * with the reason code, and one uniform reply. No app-server call happens before the answer.
 */
async function ownedRealtimeSessionOrRefuse(schema: string, sessionId: string, from: string, corr: string): Promise<CodexRealtimeSession | null> {
  const session = findRealtimeSession(sessionId)
  const access = realtimeSessionAccess(session, from)
  if (access === 'owned') return session
  log(`REALTIME-REFUSE schema=${schema} from=${from} reason=${access}`)
  await sendCriticalReply(from, realtimeSessionUnavailableReply(schema, sessionId), corr, 'session not found')
  return null
}

async function onRealtimeInbound(req: Record<string, any>, from: string, corr: string) {
  const schema = req.schema

  if (schema === CODEX_SESSION_CREATE_SCHEMA) {
    const created = await ensureRealtimeSession(req, from)
    if (!created.ok) {
      await sendCriticalReply(from, { schema: 'codex.session.rejected.v1', reason: created.reason, detail: created.detail }, corr, 'session rejected')
      return
    }
    await sendCriticalReply(from, { schema: CODEX_SESSION_READY_SCHEMA, ...sessionPublicState(created.session) }, corr, 'session ready')
    return
  }

  if (schema === CODEX_SESSION_STATE_SCHEMA) {
    const sessionId = typeof req.session_id === 'string' ? req.session_id : ''
    const session = await ownedRealtimeSessionOrRefuse(schema, sessionId, from, corr)
    if (!session) return
    await sendCriticalReply(from, { schema: CODEX_SESSION_STATE_SCHEMA, ...sessionPublicState(session) }, corr, 'session state')
    return
  }

  if (schema === CODEX_SESSION_INPUT_SCHEMA || schema === CODEX_TURN_START_SCHEMA) {
    const created = await ensureRealtimeSession(req, from)
    if (!created.ok) {
      await sendCriticalReply(from, { schema: 'codex.session.rejected.v1', reason: created.reason, detail: created.detail }, corr, 'session rejected')
      return
    }
    const session = created.session
    const text = extractRealtimeText(req)
    if (!text.trim()) {
      await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: session.session_id, error: 'empty_input' }, corr, 'empty input')
      return
    }
    const mode = schema === CODEX_SESSION_INPUT_SCHEMA ? String(req.mode ?? 'auto') : 'start_turn'
    let lifecycleJobId: string | undefined
    let remembered = false
    let startedTurnId: string | undefined
    try {
      if ((mode === 'auto' || mode === 'steer') && session.active_turn_id) {
        const steered = await codex.steerRealtimeTurn(session.session_id, text, { clientUserMessageId: typeof req.event_id === 'string' ? req.event_id : undefined, expected: session })
        await sendCriticalReply(from, { schema: CODEX_TURN_STEERED_SCHEMA, session_id: session.session_id, thread_id: session.thread_id, turn_id: steered.turnId, status: 'running' }, corr, 'turn steered')
        return
      }
      if (mode === 'steer') {
        await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: session.session_id, error: 'no_active_turn' }, corr, 'no active turn')
        return
      }
      if (mode === 'inject') {
        const injected = await codex.injectRealtimeItems(session.session_id, [buildCodexInjectedTextItem(text)], { expected: session })
        await sendCriticalReply(from, { schema: CODEX_THREAD_INJECTED_SCHEMA, ...sessionPublicState(injected), injected: 1 }, corr, 'thread injected')
        return
      }
      const candidateLifecycleJobId = `realtime:${session.session_id}:${corr}`
      const lifecycleReservation = await reserveRealtimeLifecycle(candidateLifecycleJobId, session.cwd, true, {
        to: from, corr, failureBody: { schema: CODEX_TURN_FAILED_SCHEMA, session_id: session.session_id },
      })
      if (!lifecycleReservation.ok) {
        await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: session.session_id, error: lifecycleReservation.reason === 'lifecycle-error' ? 'lifecycle-error' : 'capacity-unavailable', detail: lifecycleReservation.reason }, corr, 'capacity unavailable')
        return
      }
      lifecycleJobId = candidateLifecycleJobId
      requireCurrentRealtimeSession(session)
      realtimeJobs.remember(lifecycleJobId, session, { to: from, corr, sessionId: session.session_id, ...createRealtimeOutputBuffer() })
      remembered = true
      const prompt = buildCodexRuntimeTurnPrompt(text, {
        agentId: AGENT_ID,
        requester: from,
        jobId: typeof req.job_id === 'string' ? req.job_id : undefined,
        streamTopic: session.stream_topic,
        toolsEnabled: A2A_TOOLS_ENABLED,
        nativeInstructions: true,
      })
      const started = await codex.startRealtimeTurn(session.session_id, prompt, { clientUserMessageId: typeof req.event_id === 'string' ? req.event_id : undefined, beforeStart: () => workerCwdLeases.verify(candidateLifecycleJobId), jobId: candidateLifecycleJobId, onStopped: () => workerCwdLeases.confirmStopped(candidateLifecycleJobId), expected: session })
      startedTurnId = started.turnId
      realtimeJobs.bindTurn(lifecycleJobId, started.turnId)
      const startedReply = await sendCriticalReply(from, { schema: CODEX_TURN_STARTED_SCHEMA, ...sessionPublicState(started.session), turn_id: started.turnId }, corr, 'turn started')
      if (!sentOk(startedReply)) throw new Error('realtime_start_delivery_failed')
      return
    } catch (e) {
      // The model turn exists. Keep lifecycle running until its terminal event; never convert a lost
      // start acknowledgement into false idle capacity while Codex may still be executing.
      if (startedTurnId && lifecycleJobId) {
        const stop = await stopStartedRealtimeTurn(session, startedTurnId, lifecycleJobId)
        if (stop === 'done') return
        if (stop === 'hold') {
          // Codex may still run the turn. Answer the requester ONCE, then hold the slot until the turn
          // reports its end: the ledger entry stays, without its requester, so the terminal event only
          // frees the slot. A timer alone never reopens it (PR 711 review finding 5).
          const job = realtimeJobs.get(lifecycleJobId)
          if (job) delete job.pending
          const terminal = await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: session.session_id, error: describeGatewayError(e) }, corr, 'turn start failed')
          await a2a.holdWorkerJob(lifecycleJobId, 'realtime-start-interrupt-failed', 'failed', sentOk(terminal))
          return
        }
      }
      if (lifecycleJobId && !claimFailedRealtimeStart(lifecycleJobId, remembered)) {
        log(`REALTIME-START-FAILED-AFTER-TERMINAL session=${session.session_id} job=${lifecycleJobId}: ${describeGatewayError(e)}`)
        return
      }
      const terminal = await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: session.session_id, error: describeGatewayError(e) }, corr, 'turn start failed')
      if (lifecycleJobId) await a2a.finishWorkerJob(lifecycleJobId, 'failed', sentOk(terminal), codexTerminalFault(codexFailureSignal(e)), { requiresCredentialChange: codexCredentialRecoveryRequired(codexFailureSignal(e)) })
      return
    }
  }

  if (schema === CODEX_TURN_STEER_SCHEMA) {
    const sessionId = typeof req.session_id === 'string' ? req.session_id : ''
    const owned = await ownedRealtimeSessionOrRefuse(schema, sessionId, from, corr)
    if (!owned) return
    const text = extractRealtimeText(req)
    try {
      const steered = await codex.steerRealtimeTurn(sessionId, text, { clientUserMessageId: typeof req.event_id === 'string' ? req.event_id : undefined, expected: owned })
      await sendCriticalReply(from, { schema: CODEX_TURN_STEERED_SCHEMA, session_id: sessionId, thread_id: steered.session.thread_id, turn_id: steered.turnId, status: 'running' }, corr, 'turn steered')
    } catch (e) {
      await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: sessionId || null, error: describeGatewayError(e) }, corr, 'turn steer failed')
    }
    return
  }

  if (schema === CODEX_THREAD_INJECT_ITEMS_SCHEMA) {
    const sessionId = typeof req.session_id === 'string' ? req.session_id : ''
    const owned = await ownedRealtimeSessionOrRefuse(schema, sessionId, from, corr)
    if (!owned) return
    const items = Array.isArray(req.items)
      ? req.items.filter((x: unknown): x is Record<string, unknown> => !!x && typeof x === 'object' && !Array.isArray(x))
      : extractRealtimeText(req).trim()
        ? [buildCodexInjectedTextItem(extractRealtimeText(req))]
        : []
    try {
      const session = await codex.injectRealtimeItems(sessionId, items, { expected: owned })
      await sendCriticalReply(from, { schema: CODEX_THREAD_INJECTED_SCHEMA, ...sessionPublicState(session), injected: items.length }, corr, 'thread injected')
    } catch (e) {
      await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: sessionId || null, error: describeGatewayError(e) }, corr, 'thread inject failed')
    }
    return
  }

  if (schema === CODEX_TURN_INTERRUPT_SCHEMA) {
    const sessionId = typeof req.session_id === 'string' ? req.session_id : ''
    const owned = await ownedRealtimeSessionOrRefuse(schema, sessionId, from, corr)
    if (!owned) return
    const turnId = typeof req.turn_id === 'string' ? req.turn_id : undefined
    try {
      const interrupted = await codex.interruptRealtimeTurn(sessionId, turnId, { expected: owned })
      await sendCriticalReply(from, { schema: CODEX_TURN_INTERRUPTED_SCHEMA, session_id: sessionId, thread_id: interrupted.session.thread_id, turn_id: interrupted.turnId, status: 'interrupting' }, corr, 'turn interrupting')
    } catch (e) {
      await sendCriticalReply(from, { schema: CODEX_TURN_FAILED_SCHEMA, session_id: sessionId || null, error: describeGatewayError(e) }, corr, 'turn interrupt failed')
    }
  }
}

/** One HTTP SSE subscriber, bound at connect time to one session instance and its owner (12566 r8). */
export type HttpSseClient = { controller: ReadableStreamDefaultController; session: CodexRealtimeSession; owner: string }
const httpSseClients = new Map<string, Set<HttpSseClient>>()
const httpRelayServers = new WeakSet<CodexAppServer>()

export function isCodexHttpLoopbackBind(host: string): boolean {
  return host === '127.0.0.1' || host === 'localhost' || host === '::1' || host === '[::1]'
}

export function codexHttpGatewayStartAllowed(bind: string, token: string): boolean {
  return isCodexHttpLoopbackBind(bind) || !!token
}

function httpJson(body: unknown, init: ResponseInit = {}): Response {
  return new Response(JSON.stringify(body), { ...init, headers: { 'content-type': 'application/json', ...(init.headers ?? {}) } })
}

function httpErr(error: string, status = 400, detail?: unknown): Response {
  return httpJson({ ok: false, error, ...(detail === undefined ? {} : { detail }) }, { status })
}

function httpAuthorized(req: Request): boolean {
  if (!HTTP_TOKEN) return true
  const auth = req.headers.get('authorization') ?? ''
  return auth === `Bearer ${HTTP_TOKEN}`
}

async function readJsonBody(req: Request): Promise<Record<string, any>> {
  try {
    const body = await req.json()
    return body && typeof body === 'object' && !Array.isArray(body) ? body as Record<string, any> : {}
  } catch {
    return {}
  }
}

function sseFrame(ev: CodexRealtimeEvent): Uint8Array {
  return new TextEncoder().encode(`event: ${ev.event}\ndata: ${JSON.stringify(ev)}\n\n`)
}

/**
 * Trust boundary (12566 r8), checked for each subscriber at delivery time. `close`: the subscriber's
 * session is no longer the current session of its ID, or the current owner is not the owner bound
 * at connect time; the subscriber gets nothing more. `skip`: the event comes from another instance.
 */
export function httpSseDelivery(client: Pick<HttpSseClient, 'session' | 'owner'>, eventSession: CodexRealtimeSession, current: CodexRealtimeSession | null): 'deliver' | 'skip' | 'close' {
  if (!current || client.session !== current || !realtimeSessionOwnedBy(current, client.owner)) return 'close'
  return eventSession === current ? 'deliver' : 'skip'
}

function detachHttpSseClient(client: HttpSseClient): void {
  const clients = httpSseClients.get(client.session.session_id)
  if (!clients) return
  clients.delete(client)
  if (!clients.size) httpSseClients.delete(client.session.session_id)
}

function closeHttpSseClient(client: HttpSseClient, reason: string): void {
  detachHttpSseClient(client)
  log(`HTTP-SSE-CLOSE session=${client.session.session_id} reason=${reason}`)
  try { client.controller.close() } catch { /* the client already cancelled the stream */ }
}

/** Attach a subscriber; false when its session stopped being current before the stream started. */
function attachHttpSseClient(client: HttpSseClient): boolean {
  if (findRealtimeSession(client.session.session_id) !== client.session) return false
  let clients = httpSseClients.get(client.session.session_id)
  if (!clients) { clients = new Set(); httpSseClients.set(client.session.session_id, clients) }
  clients.add(client)
  return true
}

/** Close every subscriber of a removed session instance; runs on every deletion path. */
function closeHttpSseSubscribers(session: CodexRealtimeSession): void {
  for (const client of [...(httpSseClients.get(session.session_id) ?? [])]) {
    if (client.session === session) closeHttpSseClient(client, 'session_deleted')
  }
}

function relayHttpRealtimeEvent(ev: CodexRealtimeEvent, session: CodexRealtimeSession): void {
  const clients = httpSseClients.get(session.session_id)
  if (!clients?.size) return
  const current = findRealtimeSession(session.session_id)
  const frame = sseFrame(ev)
  for (const client of [...clients]) {
    const delivery = httpSseDelivery(client, session, current)
    if (delivery === 'close') closeHttpSseClient(client, 'session_owner_changed')
    if (delivery !== 'deliver') continue
    try { client.controller.enqueue(frame) } catch { detachHttpSseClient(client) }
  }
}

/** Register the HTTP fanout and the close-on-delete hook once per app-server instance. */
function registerHttpRealtimeRelay(server: CodexAppServer = codex): void {
  if (httpRelayServers.has(server)) return
  httpRelayServers.add(server)
  server.onRealtimeEvent(relayHttpRealtimeEvent)
  server.onRealtimeSessionDeleted(closeHttpSseSubscribers)
}

function httpSseResponse(session: CodexRealtimeSession, owner: string): Response {
  let client: HttpSseClient | null = null
  const stream = new ReadableStream({
    start(controller) {
      client = { controller, session, owner }
      if (!attachHttpSseClient(client)) { client = null; controller.close(); return }
      controller.enqueue(new TextEncoder().encode(': connected\n\n'))
    },
    cancel() {
      if (client) detachHttpSseClient(client)
      client = null
    },
  })
  return new Response(stream, {
    headers: {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache',
      connection: 'keep-alive',
    },
  })
}

async function ensureHttpSession(reqBody: Record<string, any>, owner = HTTP_REALTIME_OWNER): Promise<{ ok: true; session: CodexRealtimeSession } | { ok: false; response: Response }> {
  const created = await ensureRealtimeSession(reqBody, owner)
  if (!created.ok) return { ok: false, response: httpErr(created.reason, 403, created.detail) }
  return { ok: true, session: created.session }
}

/**
 * Trust boundary (12566 r7): HTTP routes act only on sessions that the HTTP principal owns. A missing
 * session and a session of an A2A requester take the same path and get the same 404 reply.
 */
function httpOwnedSession(route: string, sessionId: string): CodexRealtimeSession | null {
  const session = findRealtimeSession(sessionId)
  const access = realtimeSessionAccess(session, HTTP_REALTIME_OWNER)
  if (access === 'owned') return session
  log(`HTTP-REALTIME-REFUSE route=${route} reason=${access}`)
  return null
}

async function handleHttpSessionEvent(sessionId: string, body: Record<string, any>): Promise<Response> {
  const session = httpOwnedSession('events', sessionId)
  if (!session) return httpErr('session_not_found', 404)
  const mode = String(body.mode ?? 'auto')
  const text = extractRealtimeText(body)
  let lifecycleJobId: string | undefined
  let remembered = false
  try {
    if (mode === 'interrupt') {
      const interrupted = await codex.interruptRealtimeTurn(sessionId, typeof body.turn_id === 'string' ? body.turn_id : undefined, { expected: session })
      return httpJson({ ok: true, schema: CODEX_TURN_INTERRUPTED_SCHEMA, session_id: sessionId, thread_id: interrupted.session.thread_id, turn_id: interrupted.turnId, status: 'interrupting' })
    }
    if (mode === 'inject') {
      const items = Array.isArray(body.items)
        ? body.items.filter((x: unknown): x is Record<string, unknown> => !!x && typeof x === 'object' && !Array.isArray(x))
        : text.trim()
          ? [buildCodexInjectedTextItem(text)]
          : []
      const injected = await codex.injectRealtimeItems(sessionId, items, { expected: session })
      return httpJson({ ok: true, schema: CODEX_THREAD_INJECTED_SCHEMA, ...sessionPublicState(injected), injected: items.length })
    }
    if ((mode === 'auto' || mode === 'steer') && session.active_turn_id) {
      const steered = await codex.steerRealtimeTurn(sessionId, text, { clientUserMessageId: typeof body.event_id === 'string' ? body.event_id : undefined, expected: session })
      return httpJson({ ok: true, schema: CODEX_TURN_STEERED_SCHEMA, session_id: sessionId, thread_id: steered.session.thread_id, turn_id: steered.turnId, status: 'running' })
    }
    if (mode === 'steer') return httpErr('no_active_turn', 409)
    if (!text.trim()) return httpErr('empty_input', 400)
    const candidateLifecycleJobId = `http-realtime:${sessionId}:${typeof body.event_id === 'string' ? body.event_id : jid()}`
    const lifecycleReservation = await reserveRealtimeLifecycle(candidateLifecycleJobId, session.cwd, true)
    if (!lifecycleReservation.ok) return httpErr(lifecycleReservation.reason === 'lifecycle-error' ? 'lifecycle-error' : 'capacity-unavailable', 409, lifecycleReservation.reason)
    lifecycleJobId = candidateLifecycleJobId
    requireCurrentRealtimeSession(session)
    realtimeJobs.remember(lifecycleJobId, session)
    remembered = true
    const prompt = buildCodexRuntimeTurnPrompt(text, {
      agentId: AGENT_ID,
      requester: HTTP_REALTIME_OWNER,
      jobId: typeof body.job_id === 'string' ? body.job_id : undefined,
      streamTopic: session.stream_topic,
      toolsEnabled: A2A_TOOLS_ENABLED,
      nativeInstructions: true,
    })
    const started = await codex.startRealtimeTurn(sessionId, prompt, { clientUserMessageId: typeof body.event_id === 'string' ? body.event_id : undefined, beforeStart: () => workerCwdLeases.verify(candidateLifecycleJobId), jobId: candidateLifecycleJobId, onStopped: () => workerCwdLeases.confirmStopped(candidateLifecycleJobId), expected: session })
    realtimeJobs.bindTurn(lifecycleJobId, started.turnId)
    return httpJson({ ok: true, schema: CODEX_TURN_STARTED_SCHEMA, ...sessionPublicState(started.session), turn_id: started.turnId })
  } catch (e) {
    if (lifecycleJobId && claimFailedRealtimeStart(lifecycleJobId, remembered)) await a2a.finishWorkerJob(lifecycleJobId, 'failed', true, codexTerminalFault(codexFailureSignal(e)), { requiresCredentialChange: codexCredentialRecoveryRequired(codexFailureSignal(e)) })
    return httpErr(describeGatewayError(e), 400)
  }
}

function startHttpGateway(): ReturnType<typeof Bun.serve> | undefined {
  if (HTTP_PORT <= 0) return
  if (!codexGatewayRoleAllowsRealtime(CODEX_GW_ROLE)) {
    log(`FATAL: CODEX_GW_HTTP_PORT requires realtime support, but CODEX_GW_ROLE=${CODEX_GW_ROLE}`)
    process.exit(1)
  }
  if (!codexHttpGatewayStartAllowed(HTTP_BIND, HTTP_TOKEN)) {
    log(`FATAL: CODEX_GW_HTTP_BIND=${HTTP_BIND} requires CODEX_GW_HTTP_TOKEN; refusing unauthenticated non-loopback HTTP gateway`)
    process.exit(1)
  }
  registerHttpRealtimeRelay()
  const server = Bun.serve({
    hostname: HTTP_BIND,
    port: HTTP_PORT,
    async fetch(req) {
      const url = new URL(req.url)
      if (url.pathname === '/readyz') return httpJson({ ok: true, service: 'codex-gateway', agent_id: AGENT_ID, codex_policy: codex.policyMetadata() })
      if (!httpAuthorized(req)) return httpErr('unauthorized', 401)

      if (url.pathname === '/v1/codex/sessions' && req.method === 'GET') {
        const owned = codex.listRealtimeSessions().filter(session => realtimeSessionOwnedBy(session, HTTP_REALTIME_OWNER))
        return httpJson({ ok: true, sessions: owned.map(sessionPublicState) })
      }

      if (url.pathname === '/v1/codex/sessions' && req.method === 'POST') {
        const body = await readJsonBody(req)
        const created = await ensureHttpSession({
          ...body,
          schema: CODEX_SESSION_CREATE_SCHEMA,
          session_id: body.session_id,
          thread_key: body.thread_key ?? body.session_id,
          sandbox: body.sandbox ?? 'danger-full-access',
          approval_policy: body.approval_policy ?? 'never',
          cwd: body.cwd,
        }, HTTP_REALTIME_OWNER)
        if (!created.ok) return created.response
        return httpJson({ ok: true, schema: CODEX_SESSION_READY_SCHEMA, ...sessionPublicState(created.session) })
      }

      const m = url.pathname.match(/^\/v1\/codex\/sessions\/([^/]+)(?:\/([^/]+))?$/)
      if (!m) return httpErr('not_found', 404)
      const sessionId = decodeURIComponent(m[1])
      const action = m[2] ?? ''

      if (!action && req.method === 'GET') {
        const session = httpOwnedSession('state', sessionId)
        return session ? httpJson({ ok: true, schema: CODEX_SESSION_STATE_SCHEMA, ...sessionPublicState(session) }) : httpErr('session_not_found', 404)
      }

      if (action === 'events' && req.method === 'GET') {
        const session = httpOwnedSession('stream', sessionId)
        return session ? httpSseResponse(session, HTTP_REALTIME_OWNER) : httpErr('session_not_found', 404)
      }

      if (action === 'turns' && req.method === 'POST') {
        return handleHttpSessionEvent(sessionId, { ...(await readJsonBody(req)), mode: 'start_turn' })
      }

      if (action === 'events' && req.method === 'POST') {
        return handleHttpSessionEvent(sessionId, await readJsonBody(req))
      }

      if (action === 'interrupt' && req.method === 'POST') {
        return handleHttpSessionEvent(sessionId, { ...(await readJsonBody(req)), mode: 'interrupt' })
      }

      return httpErr('not_found', 404)
    },
  })
  log(`HTTP realtime gateway listening on ${HTTP_BIND}:${HTTP_PORT} (auth=${HTTP_TOKEN ? 'bearer' : 'loopback-open'})`)
  return server
}

async function onInbound(content: string, attrs: any) {
  if (publicPeer) CODEX_GW_ROLE = await publicPeer.readGatewayRole()
  if (attrs?.feed !== 'a2a' || attrs?.kind !== 'direct') return
  // approval decisions come back as direct replies/msgs
  let parsed: any = null
  try { parsed = JSON.parse(content) } catch {}
  if (parsed?.schema === 'codex.approval.decision.v1' && parsed.approval_id) {
    const r = pendingApprovals.get(parsed.approval_id)
    if (r) { pendingApprovals.delete(parsed.approval_id); r(parsed.decision === 'accept' ? 'accept' : 'decline') }
    return
  }
  if (attrs.type !== 'request') {
    const routed = recordPeerInboxEvent(attrs)
    if (isHeartbeatCheckAttrs(attrs) && !routed) await runHeartbeatWakeTurn(content, attrs)
    return
  }
  const from = attrs.from, corr = attrs.id
  lastRequester = from
  if (parsed?.schema === CODEX_JOB_CANCEL_SCHEMA) {
    const cancelJobId = typeof parsed.job_id === 'string' && parsed.job_id.length <= 256 ? parsed.job_id : ''
    const owner = cancelJobId ? activeJobOwners.get(cancelJobId) : undefined
    const accepted = !!cancelJobId && owner?.has(from) === true && await activeJobRuntimes.get(cancelJobId)?.cancelJob(cancelJobId)
    await sendCriticalReply(from, accepted
      ? { schema: 'codex.job.cancel.accepted.v1', job_id: cancelJobId, status: 'cancelling' }
      : { schema: 'codex.job.cancel.rejected.v1', job_id: cancelJobId || null, reason: owner && !owner.has(from) ? 'not-job-owner' : 'job-not-active' },
    corr, 'job cancel')
    log(`${accepted ? 'CANCEL' : 'CANCEL-REJECT'} ${cancelJobId || '?'} from ${from}`)
    return
  }
  if (isCodexRealtimeSchema(parsed?.schema)) {
    if (!codexGatewayRoleAllowsRealtime(CODEX_GW_ROLE)) {
      await sendCriticalReply(from, { schema: 'codex.session.rejected.v1', reason: 'unsupported_schema_for_role', detail: `role=${CODEX_GW_ROLE}` }, corr, 'role rejected')
      return
    }
    await onRealtimeInbound(parsed, from, corr)
    return
  }

  // a2a.launch.request.v1 is a FIRST-CLASS deterministic schema — intercept it here, BEFORE the
  // job/plain-text path, so the launch runs and its result (worker agent_id + registered cwd + status) is
  // sent back to the requester by the transport, not by an LLM turn deciding to relay it. Returning here
  // means the launch request never reaches the plain-text model path → exactly one launch result reply.
  if (parsed?.schema === LAUNCH_REQUEST_SCHEMA) {
    const requestedAgentId = firstNonEmptyString(parsed.agent_id)
    const launchRequest = requestedAgentId
      ? parsed
      : { ...parsed, agent_id: allocateChildAgentId(AGENT_ID, firstNonEmptyString(parsed.label, parsed.job_id)) }
    await handleLaunchRequest(launchRequest, from, corr, {
      invokeLaunch: invokeLaunchViaTool,
      send: async (target, body, extra) => {
        return sendCriticalReplyOrThrow(() => sendMsg(target, body, extra), ON_PATH_REPLY_RETRY,
          (attempts) => log(`launch result attempts=${attempts} to=${target} corr=${corr}`))
      },
      log,
      authorizeRequester: runtimeLaunchRequesterAuthorization,
    })
    return
  }

  // Parse the canonical job, or turn a generic a2a_send request into a receiver-keyed one-shot job.
  // Structured jobs must keep their authorization key inside the signed JSON body; the protocol-v1
  // transport thread is routing metadata and must not be promoted into body-level write authority.
  const { isJob, job } = normalizeInboundCodexJob(parsed, content, attrs.thread, jid())
  const job_id = job.job_id || jid()
  // route ALL terminal/admission replies to `completionTo` (reply_to ?? from). A brokering
  // dispatcher (codex-gw / host-ops-gw-* / a coordinator) that launched or forwarded this worker stamps
  // reply_to=<its own id> so IT — not the transport `from` — learns the job finishing/failing (the
  // "launched-worker completion blindness" bug). Absent reply_to → completionTo === from (byte-identical
  // to today). Honor reply_to whenever it is a valid agent-id shape; else fall back to `from` and warn.
  // The worker's own a2a coordination context (promptCtx.requester below) is also bound to completionTo,
  // so when a broker stamped reply_to=<self> the worker coordinates with — and any relay keys on — the
  // agent that actually receives the deterministic completion, not the transport `from`.
  // TODO(#10746 follow-up): a deterministic transport-layer broker store-and-forward (job_id -> upstream
  // requester map that re-emits a redirected worker terminal onward) belongs in the sub-dispatch layer;
  // codex-gw dispatches sub-jobs via the LLM/MCP a2a_send tool, so wiring that map deterministically
  // requires hooking that layer and is deferred.
  const { completionTo, honored: replyToHonored, reason: replyToReason } = resolveCompletionRecipient(isJob ? job.reply_to : undefined, from)
  if (replyToHonored) {
    log(`REPLY-TO ${job_id}: routing terminal/admission replies to reply_to='${completionTo}' (from ${from})`)
  } else if (replyToReason === 'invalid') {
    log(`REPLY-TO-IGNORED ${job_id}: reply_to='${String((isJob && (job as any).reply_to) ?? '')}' from ${from} is not a deliverable agent-id (transport grammar ^[a-z0-9-]{1,64}$) — routing completion to ${from}`)
  }
  if (!codexGatewayRoleAllowsJobs(CODEX_GW_ROLE)) {
    log(`REJECT ${job_id}: job request unsupported by CODEX_GW_ROLE=${CODEX_GW_ROLE} from ${from}`)
    const rejected = await sendAdmissionReply(completionTo, { schema: 'codex.job.rejected.v1', job_id, reason: 'unsupported_schema_for_role', detail: `role=${CODEX_GW_ROLE}` }, corr, job_id)
    await a2a.rejectWorkerJob(job_id, sentOk(rejected))
    return
  }
  const reservation = await a2a.queueWorkerJob(job_id, {
    to: completionTo,
    corr,
    // The notice a requester gets if this job is lost keeps the codex failure schema it already matches.
    ...(isJob ? { failureBody: { schema: 'codex.job.failed.v1', job_id, ...(typeof job.triage_id === 'string' ? { triage_id: job.triage_id } : {}) } } : {}),
  })
  if (!reservation.ok) {
    log(`REJECT ${job_id}: live capacity unavailable (${reservation.reason}) from ${from}`)
    await sendAdmissionReply(completionTo, {
      schema: 'codex.job.rejected.v1',
      job_id,
      reason: reservation.reason === 'lifecycle-error' ? 'lifecycle-error' : 'capacity-unavailable',
      detail: reservation.reason,
      lifecycle: a2a.getWorkerLifecycle(),
    }, corr, job_id)
    return
  }
  const rejectReserved = async (body: Record<string, any>): Promise<void> => {
    let delivered = false
    try {
      delivered = sentOk(await sendAdmissionReply(completionTo, body, corr, job_id))
    } finally {
      await workerCwdLeases.release(job_id)
      await a2a.rejectWorkerJob(job_id, delivered)
    }
  }
  // Resolve a possibly claim-checked input: a large prompt rides a Redis blob + tiny
  // `input_ref` (the bus caps `args.body`); recover the FULL prompt here. No `input_ref`
  // → the inline join, unchanged (triage / eval callers are byte-for-byte identical).
  const inputMiss = { reason: '' } // set iff input_ref was present but the blob couldn't be recovered
  const prompt = (await resolveJobInput(getRedis(), job, (r) => { inputMiss.reason = r; log(`input blob ${r}`) })) || String(content)
  const sandbox = normalizeA2AJobSandbox(job.sandbox)
  // §5 triage-path contract: approval_policy + cwd come from the normalized request. A bare prompt
  // receives a receiver-generated thread key and the configured default cwd above; on write-enabled
  // gateways it must use 'never' because approvals route back to the requester.
  const approvalPolicy = isJob ? (typeof job.approval_policy === 'string' ? job.approval_policy : 'never') : defaultPlainRequestApprovalPolicy(WRITE_ENABLED)
  const suppliedCwd = typeof job.cwd === 'string' && job.cwd.trim() ? job.cwd.trim() : undefined
  let cwd = suppliedCwd ?? DEFAULT_READONLY_CWD
  const tid = typeof job.triage_id === 'string' ? { triage_id: job.triage_id } : {}
  let effectiveCwd = cwd
  let effectiveThreadKey = job.thread_key

  // #38 P1: on a write-enabled gateway, refuse any job whose approval_policy is not 'never' — for ALL
  // sandboxes; an 'on-request' policy lets the requester self-approve a codex escalation to write.
  if (!approvalPolicyAllowed(approvalPolicy, WRITE_ENABLED)) {
    log(`REJECT ${job_id}: approval_policy '${approvalPolicy}' not allowed on a write-enabled gateway (self-approval escalation risk) from ${from}`)
    await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: 'write-unauthorized', detail: 'approval-policy-not-never' })
    return
  }

  if (!isWriteJobSandbox(sandbox)) {
    const cwdResolution = resolveReadOnlyCwd(cwd)
    effectiveCwd = cwdResolution.effective
    if (cwdResolution.fallbackUsed) log(`READONLY-CWD-FALLBACK job=${job_id} requested=${cwdResolution.requested} effective=${cwdResolution.effective}`)
  }

  if (isWriteJobSandbox(sandbox)) {
    const writeJob = validateWorkspaceWriteJob(job, approvalPolicy, a2a.signingEnabled)
    if (!writeJob.ok) {
      log(`REJECT ${job_id}: write sandbox unauthorized (${writeJob.detail}) from ${from}`)
      await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: writeJob.reason, detail: writeJob.detail })
      return
    }
    effectiveThreadKey = writeJob.threadKey

    const selectedCwd = await resolveGatewayWriteCwd(getRedis(), AGENT_ID, job.cwd, job.cwd_ref)
    if (!selectedCwd.ok) {
      if (selectedCwd.source === 'target-default') {
        gatewayAdmission = await inspectGatewayAdmission(getRedis(), DEFAULT_CWD_SELECTION, CWD_ROOTS)
        void a2a.refreshPresence().catch(() => {})
        log(`REJECT ${job_id}: target default cwd unavailable (${selectedCwd.reason}) from ${from}`)
        await rejectReserved({
          schema: 'codex.job.rejected.v1',
          job_id,
          ...tid,
          reason: 'capacity-unavailable',
          detail: selectedCwd.reason,
          admission: gatewayAdmission,
        })
        return
      }
      log(`REJECT ${job_id}: cwd selector rejected (${selectedCwd.reason}) from ${from}`)
      await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: 'write-unauthorized', detail: selectedCwd.reason })
      return
    }
    cwd = selectedCwd.cwd

    const runtimeRequesterAllowed = await runtimeWriteRequesterAllowed(from)
    const authz = await authorizeWriteJob(getRedis(), { requesterId: from, cwd, threadKey: writeJob.threadKey }, {
      allowWrite: WRITE_ENABLED, allowlist: runtimeRequesterAllowed ? [from] : [], cwdRoots: CWD_ROOTS,
    })
    if (!authz.ok) {
      if (selectedCwd.source === 'target-default') {
        gatewayAdmission = await inspectGatewayAdmission(getRedis(), DEFAULT_CWD_SELECTION, CWD_ROOTS)
        void a2a.refreshPresence().catch(() => {})
      }
      if (selectedCwd.source === 'target-default' && !gatewayAdmission.ready && [
        'default-cwd-unset', 'cwd-not-absolute', 'cwd-traversal', 'cwd-missing', 'cwd-not-dir',
        'cwd-outside-root', 'cwd-symlink-escape', 'cwd-not-registered', 'cwd-registration-expired', 'cwd-registration-unavailable',
      ].includes(authz.reason)) {
        log(`REJECT ${job_id}: omitted cwd unavailable (${gatewayAdmission.reason}, source=${gatewayAdmission.cwd_source}) from ${from}`)
        await rejectReserved({
          schema: 'codex.job.rejected.v1',
          job_id,
          ...tid,
          reason: 'capacity-unavailable',
          detail: gatewayAdmission.reason,
          admission: gatewayAdmission,
        })
        return
      }
      log(`REJECT ${job_id}: write sandbox unauthorized (${authz.reason}) from ${from}`)
      await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: 'write-unauthorized', detail: authz.reason })
      return
    }
    if (selectedCwd.source === 'target-default' && !gatewayAdmission.ready) {
      gatewayAdmission = await inspectGatewayAdmission(getRedis(), DEFAULT_CWD_SELECTION, CWD_ROOTS)
      void a2a.refreshPresence().catch(() => {})
    }
    effectiveCwd = authz.realpath
  }

  // Trust boundary (12566 r6): every keyed job, write or read-only, needs a thread key that this requester owns.
  const threadKeyAdmission = await admitThreadKeyOwner((key, owner) => codex.claimThreadKey(key, owner),
    typeof effectiveThreadKey === 'string' && effectiveThreadKey.trim() ? effectiveThreadKey.trim() : undefined, from)
  if (!threadKeyAdmission.ok) {
    log(`REJECT ${job_id}: thread key refused (${threadKeyAdmission.detail}) from ${from}`)
    await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: threadKeyAdmission.reason, detail: threadKeyAdmission.detail })
    return
  }

  let profileResolution: AgentProfileResolution
  try {
    profileResolution = resolveGatewayProfileForJob()
  } catch (e) {
    const detail = profileErrorDetail(e)
    log(`REJECT ${job_id}: profile admission failed (${detail}) from ${from}`)
    await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: 'profile-unavailable', detail })
    return
  }

  let reviewSelection: ReturnType<typeof securityReviewAdmission>
  try {
    const profile = profileResolution.enabled ? profileResolution.profile : undefined
    reviewSelection = securityReviewAdmission(job, { policy: loadedSecurityReviewPolicy(), agentId: AGENT_ID,
      profileId: profile?.profileId, role: profile?.role, from, signed: a2a.signingEnabled, structured: isJob, model: MODEL })
    if (reviewSelection.selected) {
      await codex.verifyCyberSelection(reviewSelection.program)
      // Refuse a live settings model that moves the review off the signed model before acceptance.
      assertReviewSettingsModel(reviewSelection.program, (await codex.readWorkerSettings())?.model, MODEL)
    }
  } catch (e) {
    await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: 'security-review-unauthorized', detail: describeGatewayError(e) })
    return
  }
  let liveBudgetMax: number | undefined
  if (publicPeer) {
    try {
      liveBudgetMax = (await codex.readWorkerSettings())!.budgetMaxPct
    } catch {
      log(`REJECT ${job_id}: live worker settings unavailable from ${from}`)
      await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid,
        reason: 'configuration-unavailable', detail: 'worker-settings-unavailable' })
      return
    }
  }
  // Read the audited live ceiling at each admission. A validated job policy may override
  // the threshold, but cannot bypass missing or malformed gateway configuration.
  const budgetMax = await resolveCodexBudgetMaxPct(
    runtimeConfigResolverFromRedis(getRedis()), AGENT_ID, job.budget_policy?.max_primary_used_percent, liveBudgetMax,
  )
  const primaryRateLimit = await codex.primaryRateLimit()
  const used = primaryRateLimit?.usedPercent ?? null
  const quotaWindow = {
    primary_used_pct: used,
    quota_window_used_pct: used,
    quota_window_mins: primaryRateLimit?.windowDurationMins ?? null,
    quota_window_resets_at: primaryRateLimit?.resetsAt ?? null,
    credits_available: codexCreditsAvailable(primaryRateLimit?.credits ?? null),
    credits_balance: primaryRateLimit?.credits?.balance ?? null,
  }
  // Prepaid credits keep an over-budget job running; `allow_credits: false` restores the strict shed.
  // The credit floor is read from live config only when the plan budget is exhausted.
  const allowCredits = !localBudget && job.budget_policy?.allow_credits !== false
  const minCreditBalance = budgetMax !== null && allowCredits && codexOverBudget(used, budgetMax)
    ? await resolveCodexCreditMinBalance(runtimeConfigResolverFromRedis(getRedis()), AGENT_ID)
    : CODEX_CREDIT_MIN_BALANCE_NONE
  const budgetAdmission = codexBudgetAdmission(primaryRateLimit, budgetMax, { minCreditBalance, allowCredits, strict: !!localBudget })
  if (!budgetAdmission.admit) {
    const detail = budgetAdmission.reason === 'budget-config-unavailable'
      ? `budget-config-unavailable:${CODEX_BUDGET_MAX_PCT_CONFIG_KEY}`
      : undefined
    log(`REJECT ${job_id}: ${detail ?? `quota-window ${used}% >= ${budgetMax}% reset=${primaryRateLimit?.resetsAt ?? '?'}`}`)
    await rejectReserved({
      schema: 'codex.job.rejected.v1',
      job_id,
      ...tid,
      reason: 'budget-shed',
      ...(detail ? { detail } : {}),
      retry_after_ms: codexRateLimitRetryAfterMs(primaryRateLimit),
      ...quotaWindow,
    })
    return
  }
  // #4: admission MUST be a correlated reply (type:reply + corr). A real requester
  // (pitcher-analysis) matches acceptance on corr; a bare msg leaves ctx.admitted
  // unset and the degraded/deadline path mislabels gateway_status.
  // The gateway executes all turns with full access, including read-only requests.
  const cwdLease = await workerCwdLeases.acquire(job_id, effectiveCwd, true)
  if (!cwdLease.ok) {
    await rejectReserved({ schema: 'codex.job.rejected.v1', job_id, ...tid, reason: cwdLease.reason })
    return
  }
  const accepted = await sendAdmissionReply(completionTo, { schema: 'codex.job.accepted.v1', job_id, ...tid, stream_topic: job.stream_topic ?? null, ...quotaWindow, codex_policy: codex.policyMetadata() }, corr, job_id)
  if (!sentOk(accepted)) {
    await workerCwdLeases.release(job_id)
    await a2a.rejectWorkerJob(job_id, false)
    log(`REJECT ${job_id}: acceptance delivery failed; job will not run`)
    return
  }
  const profileLog = describeAgentProfileResolution(profileResolution)
  log(`ACCEPT ${job_id} from ${from} (${codexQuotaWindowLog(used, budgetMax, budgetAdmission, primaryRateLimit?.credits ?? null)}, sandbox ${sandbox}, approval ${approvalPolicy}, ${profileLog})`)

  // FAIL-CLOSED on a claim-checked-input miss: if `input_ref` was present but the blob
  // couldn't be recovered, REFUSE to run on the truncated inline preview (the silent
  // partial-prompt claim-check exists to prevent). Emit one public failure class.
  if (inputMiss.reason && isJob) {
    const terminal = await sendCriticalReply(completionTo, { schema: 'codex.job.failed.v1', job_id, ...tid, error: INPUT_BLOB_FAILURE }, corr, `input blob ${job_id}`)
    await a2a.finishWorkerJob(job_id, 'failed', sentOk(terminal))
    await workerCwdLeases.release(job_id)
    log(`FAIL: input blob ${inputMiss.reason} — refusing to run on a partial prompt`)
    return
  }

  const jobOwners = new Set([from, completionTo])
  activeJobOwners.set(job_id, jobOwners)
  const jobAbort = new AbortController()
  let jobCancelled = false, jobCommitted = false, jobPhase: 'primary' | 'local' = 'primary'
  let jobStopCause: BatchJobStopCause | undefined
  let stopTimeoutMs: number | undefined
  const jobRuntime: BatchJobControl = { signal: jobAbort.signal, async cancelJob() { return jobRuntime.requestStop('owner') }, requestStop(cause) {
    if (activeJobRuntimes.get(job_id) !== jobRuntime || jobCommitted) return false
    if (jobCancelled) return true
    jobCancelled = true
    jobStopCause = cause
    jobAbort.abort()
    if (jobPhase === 'primary') jobRuntime.nativeInterruption = codex.cancelJob(job_id, jobAbort.signal).catch(() => { log('job_cancel_interrupt_failed'); return false })
    return true
  } }
  registerBatchJobControl(job_id, jobRuntime)
  const unregisterInterruption = a2a.registerWorkerJobInterruption(job_id, (cause, terminalReady) => {
    if (cause === 'budget') { jobRuntime.terminalReady = terminalReady; return interruptOverBudgetCodexJob(job_id, jobRuntime) }
    return jobRuntime.requestStop(cause)
  })
  const onTimeout = (ms: number) => {
    stopTimeoutMs = ms
    if (!jobRuntime.requestStop('timeout')) return Promise.resolve(false)
    return jobRuntime.nativeInterruption ?? Promise.resolve(true)
  }
  const finishStoppedJob = async () => {
    jobCommitted = true
    if (jobStopCause === 'budget') await jobRuntime.terminalReady
    const owner = jobStopCause === 'owner'
    const timedOut = jobStopCause === 'budget' || jobStopCause === 'timeout'
    const error = jobStopCause === 'budget' ? 'job_budget_exceeded' : jobStopCause === 'timeout' ? 'turn_timeout' : 'worker_job_interrupted'
    const body = owner ? { schema: CODEX_JOB_CANCELLED_SCHEMA, job_id, ...tid, status: 'cancelled' }
      : { schema: 'codex.job.failed.v1', job_id, ...tid, error, status: timedOut ? 'timeout' : 'interrupted',
        ...(jobStopCause === 'timeout' ? { timeout_ms: stopTimeoutMs } : {}), ...(timedOut ? {} : { reason: jobStopCause }) }
    const terminal = await sendTerminalReply(completionTo, body, corr, `stopped ${job_id}`)
    await a2a.finishWorkerJob(job_id, owner ? 'cancelled' : timedOut ? 'timeout' : 'failed', sentOk(terminal))
  }

  let lifecycleStarted = false
  try { lifecycleStarted = await a2a.startWorkerJob(job_id) }
  catch { log('job_lifecycle_start_failed') }
  if (!lifecycleStarted) {
    jobCommitted = true
    if (jobStopCause) await finishStoppedJob()
    else {
      const terminal = await sendCriticalReply(completionTo, { schema: 'codex.job.failed.v1', job_id, ...tid, error: 'lifecycle_start_failed' }, corr, `lifecycle start ${job_id}`)
      await a2a.finishWorkerJob(job_id, 'failed', sentOk(terminal))
    }
    unregisterInterruption()
    await workerCwdLeases.release(job_id)
    log(`FAIL ${job_id}: lifecycle reservation disappeared before turn start`)
    if (activeJobOwners.get(job_id) === jobOwners) activeJobOwners.delete(job_id)
    if (activeJobRuntimes.get(job_id) === jobRuntime) activeJobRuntimes.delete(job_id)
    return
  }

  const inboxJob: PeerInboxJob = { jobId: job_id,
    threadKey: typeof effectiveThreadKey === 'string' && effectiveThreadKey.trim() ? effectiveThreadKey.trim() : undefined, dirty: false, ready: false, signal: jobAbort.signal }
  peerInboxJobs.set(job_id, inboxJob)

  // Run in the background so the durable inbox keeps flowing while a turn is
  // active. This is required for owner cancellation and approval replies; live
  // lifecycle admission enforces the signed concurrency limit.
  void (async () => {
    try {
    let seq = 0
    const profile = profileResolution.enabled ? profileResolution.profile : undefined
    jobAbort.signal.throwIfAborted()
    const initialInbox = await readPeerInbox(inboxJob)
    jobAbort.signal.throwIfAborted()
    const peerInboxContext = buildPeerInboxContext(initialInbox, PEER_INBOX_ITEM_MAX_BYTES)
    const threadKeyForRun = typeof effectiveThreadKey === 'string' && effectiveThreadKey.trim() ? effectiveThreadKey.trim() : undefined
    const promptCtx = {
      agentId: AGENT_ID,
      // #10746 Fix #4: bind the worker's a2a coordination requester to completionTo (reply_to ?? from),
      // so a brokered worker points at the agent that receives its completion, not the transport `from`.
      requester: completionTo,
      jobId: job_id,
      streamTopic: typeof job.stream_topic === 'string' ? job.stream_topic : undefined,
      toolsEnabled: A2A_TOOLS_ENABLED,
      profile,
      legacyPreamble: AGENT_PREAMBLE,
      peerInboxContext,
      cwd: effectiveCwd,
      threadKey: threadKeyForRun,
    }
    let draftThreadId = ''
    let fallbackPrompt = prompt
    let { text, status, timedOut, timeoutMs, error: turnError, errorInfo: turnErrorInfo, effectiveModel: primaryEffectiveModel } = await codex.runTurn(prompt, {
      budgetMax,
      onThread: (threadId) => { draftThreadId = threadId },
      onReady: () => peerInboxReady(inboxJob, initialInbox),
      threadKey: threadKeyForRun, owner: from, jobId: job_id, onTimeout, beforeStart: () => workerCwdLeases.verify(job_id), onStopped: () => workerCwdLeases.confirmStopped(job_id), sandbox, approvalPolicy, cwd: effectiveCwd, profileRevision: profile?.revision, profile, cyberAccessProgram: reviewSelection.program, signal: jobAbort.signal,
      buildPrompt: () => buildCodexRuntimeTurnPrompt(prompt, { ...promptCtx, nativeInstructions: true }),
      onDelta: job.stream_topic ? (d) => { void sendMsg(`topic:${job.stream_topic}`, { schema: 'codex.job.delta.v1', job_id, ...tid, seq: seq++, text: d }) } : undefined,
    })
    if (isJob && !jobCancelled && !timedOut && status === 'completed' && LATE_A2A_INBOX_FOLLOWUP_MS > 0) {
      inboxJob.ready = false
      const lateInbox = await waitForLatePeerInbox(inboxJob, LATE_A2A_INBOX_FOLLOWUP_MS)
      const lateInboxContext = buildPeerInboxContext(lateInbox, PEER_INBOX_ITEM_MAX_BYTES)
      jobAbort.signal.throwIfAborted()
      if (lateInboxContext) {
        log(`LATE-INBOX-FOLLOWUP ${job_id}: ${LATE_A2A_INBOX_FOLLOWUP_MS}ms settle captured peer context`)
        fallbackPrompt = `${prompt}\n\n${buildCodexLateInboxPrompt({ threadId: '', draftThreadId, draft: text, inbox: lateInboxContext })}`
        const followup = await codex.runTurn('', {
          budgetMax,
          onReady: () => peerInboxReady(inboxJob, lateInbox),
          threadKey: threadKeyForRun, owner: from, jobId: job_id, onTimeout, beforeStart: () => workerCwdLeases.verify(job_id), onStopped: () => workerCwdLeases.confirmStopped(job_id), sandbox, approvalPolicy, cwd: effectiveCwd, profileRevision: profile?.revision, profile, cyberAccessProgram: reviewSelection.program, signal: jobAbort.signal,
          buildPrompt: ({ threadId }) => buildCodexRuntimeTurnPrompt(buildCodexLateInboxPrompt({
            threadId, draftThreadId, draft: text, inbox: lateInboxContext,
          }), { ...promptCtx, peerInboxContext: undefined, nativeInstructions: true }),
        })
        if (!followup.timedOut && followup.status === 'completed' && followup.text.trim()) {
          text = followup.text
          status = followup.status
          turnError = followup.error
        } else if (followup.status !== 'completed' || followup.timedOut) {
          status = followup.status; timedOut = followup.timedOut; timeoutMs = followup.timeoutMs
          turnError = followup.error; turnErrorInfo = followup.errorInfo
        } else {
          log(`LATE-INBOX-FOLLOWUP ${job_id}: keeping original output status=${followup.status} timedOut=${followup.timedOut}`)
        }
      }
    }
    let localPolicyMetadata: Record<string, unknown> | undefined
    let reviewRetry: Record<string, unknown> | undefined
    const reviewPolicy = loadedSecurityReviewPolicy()
    if (reviewSelection.selected && reviewPolicy && !jobCancelled) {
      const localAbort = new AbortController()
      jobPhase = 'local'
      const signal = AbortSignal.any([jobAbort.signal, localAbort.signal])
      try {
        const routed = await runBoundedReviewFallback({ policy: reviewPolicy, agentId: AGENT_ID, jobId: job_id,
          selected: true, primary: { text, status, timedOut, timeoutMs, error: turnError, errorInfo: turnErrorInfo }, prompt: fallbackPrompt,
          signal: jobAbort.signal, store: getRedis(), stop: cause => {
            localAbort.abort()
            if (cause === 'timeout') { stopTimeoutMs = reviewPolicy.fallback!.timeout_ms; jobRuntime.requestStop('timeout') }
          },
          run: async (_retryId, boundMs) => {
            const fallback = reviewPolicy.fallback!
            await probeReviewFallback(fallback.endpoint, boundMs, fetch, signal)
            signal.throwIfAborted()
            return runLocalReadOnlyReview({ fallback, cwd: effectiveCwd, prompt: fallbackPrompt, signal })
          },
        })
        reviewRetry = routed.retry
        // Only an executed local outcome can replace primary execution metadata.
        if (routed.localOutcome) {
          if (routed.result.effectiveModel) localPolicyMetadata = { requested_model: reviewPolicy.fallback!.endpoint.model,
            effective_model: routed.result.effectiveModel, requested_effort: reviewPolicy.fallback!.effort,
            provider: reviewPolicy.fallback!.endpoint.id, evidence: 'local-responses-model' }
          text = routed.result.text; status = routed.result.status; timedOut = routed.result.timedOut
          timeoutMs = routed.result.timeoutMs; turnError = routed.result.error; turnErrorInfo = routed.result.errorInfo
        }
      } finally { localAbort.abort() }
    }
    if (jobStopCause) { await finishStoppedJob(); return }
    // No await separates the final cancellation check from this outcome commit.
    jobCommitted = true
    const reviewEvidence = reviewSelection.selected ? { security_review: securityReviewReceipt(MODEL, reviewSelection.program, primaryEffectiveModel),
      ...(reviewRetry ? { security_review_retry: reviewRetry } : {}) } : {}
    // final delta marker so streaming consumers know the stream ended (lossy-tolerant)
    if (job.stream_topic) void sendMsg(`topic:${job.stream_topic}`, { schema: 'codex.job.delta.v1', job_id, ...tid, seq: seq++, text: '', final: true })

    const bodyCap = a2a.getMaxSendBytes()
    if (timedOut) {
      const partialBudget = Math.max(0, Math.min(2048, bodyCap - 512))
      const partial = partialBudget > 0 ? truncateToBytes(text, partialBudget).text : ''
      let terminal: any = null
      if (isJob) {
        terminal = await sendTerminalReply(completionTo, {
          schema: 'codex.job.failed.v1',
          job_id,
          ...tid,
          error: 'turn_timeout',
          timeout_ms: timeoutMs,
          ...(partial ? { partial_output: partial } : {}),
        }, corr, `timeout ${job_id}`)
      } else {
        terminal = await sendTerminalReply(completionTo, `(error: turn_timeout after ${timeoutMs}ms)${partial ? `\n\n${partial}` : ''}`, corr, `timeout ${job_id}`)
      }
      await a2a.finishWorkerJob(job_id, 'timeout', sentOk(terminal))
      log(`TIMEOUT ${job_id}: turn exceeded ${timeoutMs}ms${partial ? ` partial=${partial.length}c` : ''}`)
      return
    }
    // in-band codex turn failure (status!=completed, e.g. usage-limit/quota) — surface the reason as
    // codex.job.failed.v1 instead of a silent completed/0c reply. (observability: no more silent-0c hunts.)
    if (status !== 'completed') {
      const detail = codexTurnFailureDetail(status, turnError)
      let terminal: any = null
      const outcome = workerTerminalOutcomeForStatus(status)
      const fault = outcome === 'failed' ? codexTerminalFault({ errorInfo: turnErrorInfo, error: turnError }) : undefined
      if (isJob) {
        const partialBudget = Math.max(0, Math.min(2048, bodyCap - 512))
        const partial = text && partialBudget > 0 ? truncateToBytes(text, partialBudget).text : ''
        terminal = await sendTerminalReply(completionTo, codexJobFailureReply({ outcome, jobId: job_id, tid, status, error: turnError, partial, evidence: reviewEvidence, errorInfo: turnErrorInfo, fault }), corr, `failed ${job_id}`)
      } else {
        terminal = await sendTerminalReply(completionTo, `(error: ${detail})${text ? `\n\n${text}` : ''}`, corr, `failed ${job_id}`)
      }
      await a2a.finishWorkerJob(job_id, outcome, sentOk(terminal), fault, { requiresCredentialChange: codexCredentialRecoveryRequired({ errorInfo: turnErrorInfo, error: turnError }) })
      log(`FAIL ${job_id}: status=${status}${fault ? ` fault=${fault}` : ''}${turnErrorInfo ? ` codex_error_info=${turnErrorInfo}` : ''} codex_error=${detail.slice(0, 200)}`)
      return
    }
    if (isJob) {
      // byte-safe completed reply: inline if it fits; else claim-check (lossless blob+ref
      // + marked preview); else (Redis down) explicit byte-truncation. Never silent.
      const wrap: WrapFn = (t, extra) => ({ schema: 'codex.job.completed.v1', job_id, ...tid, status, output: t, codex_policy: localPolicyMetadata ?? codex.policyMetadata(), ...reviewEvidence, ...(extra ?? {}) })
      const plan = planReply(text, bodyCap, wrap)
      let reply: any
      let putRef: BlobRef | null = null
      if (plan.kind === 'inline') {
        reply = wrap(plan.output)
      } else if (plan.kind === 'claimcheck') {
        try {
          putRef = await putBlob(getRedis(), { text })
          reply = wrap(plan.preview, { output_preview: true, result_ref: putRef.result_ref, sha256: putRef.sha256, len: putRef.len, encoding: putRef.encoding, expires_at: putRef.expires_at, truncated: false })
        } catch (be) {
          const tp = fitTruncate(text, bodyCap, wrap)
          reply = wrap(tp.output, { truncated: true, original_bytes: tp.original_bytes, emitted_bytes: tp.emitted_bytes })
          log(`BLOB-FAIL ${job_id}: ${be} — byte-truncated ${tp.original_bytes}->${tp.emitted_bytes}B`)
        }
      } else {
        reply = wrap(plan.output, { truncated: true, original_bytes: plan.original_bytes, emitted_bytes: plan.emitted_bytes })
        log(`TRUNCATE ${job_id}: ${plan.original_bytes}->${plan.emitted_bytes}B (cap ${bodyCap})`)
      }
      const res = await sendTerminalReply(completionTo, reply, corr, `completed ${job_id}`)
      if (!sentOk(res)) {
        if (canSendTooLargeFallback(res)) {
          if (putRef) await delBlob(getRedis(), putRef.result_ref).catch(() => {})
          const fallback = await sendTerminalReply(completionTo, { schema: 'codex.job.failed.v1', job_id, ...tid, error: 'reply_too_large' }, corr, `oversize ${job_id}`)
          await a2a.finishWorkerJob(job_id, 'failed', sentOk(fallback))
          log(`SEND-FAIL ${job_id}: completed reply too large — sent failed.v1 (no DONE)`)
        } else {
          await a2a.finishWorkerJob(job_id, 'failed', false)
          log(`SEND-FAIL ${job_id}: completed reply undelivered error=${sendError(res)} (no fallback)`)
        }
      } else {
        await a2a.finishWorkerJob(job_id, 'completed', true)
        log(`DONE ${job_id} status=${status} ${text.length}c${plan.kind !== 'inline' ? ` [${plan.kind}]` : ''}`)
      }
    } else {
      // plain-text form: body IS the string (no schema to carry a ref) → inline or byte-truncate.
      const full = text || `(no output, status=${status})`
      let out = full
      if (utf8ByteLength(full) > bodyCap) {
        const marker = '\n…[truncated]'
        const mb = utf8ByteLength(marker)
        // reserve marker space; if the cap is smaller than the marker itself
        // (pathological), drop the marker and hard byte-truncate to the cap.
        out = bodyCap >= mb ? truncateToBytes(full, bodyCap - mb).text + marker : truncateToBytes(full, bodyCap).text
        log(`TRUNCATE ${job_id} (plain): ${utf8ByteLength(full)}->${utf8ByteLength(out)}B`)
      }
      const res = await sendTerminalReply(completionTo, out, corr, `completed ${job_id}`)
      if (!sentOk(res)) {
        if (canSendTooLargeFallback(res)) {
          const fallback = await sendTerminalReply(completionTo, '(error: reply_too_large)', corr, `oversize ${job_id}`)
          await a2a.finishWorkerJob(job_id, 'failed', sentOk(fallback))
        } else {
          await a2a.finishWorkerJob(job_id, 'failed', false)
        }
        log(`SEND-FAIL ${job_id} (plain): error=${sendError(res)}`)
      } else {
        await a2a.finishWorkerJob(job_id, 'completed', true)
        log(`DONE ${job_id} status=${status} ${text.length}c`)
      }
    }
    } catch (e) {
      if (jobCancelled && !jobCommitted) {
        jobCommitted = true
        await finishStoppedJob()
        return
      }
      jobCommitted = true
      const error = describeGatewayError(e)
      const terminal = await sendTerminalReply(completionTo, { schema: 'codex.job.failed.v1', job_id, ...tid, error }, corr, `exception ${job_id}`)
      await a2a.finishWorkerJob(job_id, 'failed', sentOk(terminal), e instanceof SecurityReviewAdmissionError ? 'job' : codexTerminalFault(codexFailureSignal(e)), { requiresCredentialChange: codexCredentialRecoveryRequired(codexFailureSignal(e)) })
      log(`FAIL ${job_id}: ${error}`)
    } finally {
      unregisterInterruption()
      if (activeJobRuntimes.get(job_id) === jobRuntime) {
        await workerCwdLeases.release(job_id)
        if (activeJobRuntimes.get(job_id) === jobRuntime) codex.forgetStoppedJob(job_id)
      }
      if (peerInboxJobs.get(job_id) === inboxJob) peerInboxJobs.delete(job_id)
      if (activeJobOwners.get(job_id) === jobOwners) activeJobOwners.delete(job_id)
      if (activeJobRuntimes.get(job_id) === jobRuntime) activeJobRuntimes.delete(job_id)
    }
  })()
}

async function preregisterStaticWriteCwds() {
  if (!WRITE_ENABLED || PREREGISTER_CWDS.length === 0) return
  for (const rawCwd of PREREGISTER_CWDS) {
    const canonical = canonicalizeCwd(rawCwd, CWD_ROOTS)
    if (!canonical.ok) {
      log(`cwd preregister skipped cwd=${rawCwd} reason=${canonical.reason}`)
      continue
    }
    const ok = await registerCwd(getRedis(), canonical.realpath)
    log(`cwd preregister ${ok ? 'ok' : 'failed'} cwd=${rawCwd} realpath=${canonical.realpath}`)
  }
}

async function refreshGatewayAdmissionPresence(publish = true): Promise<WorkerAdmissionMetadata> {
  if (publicPeer) CODEX_GW_ROLE = await publicPeer.readGatewayRole()
  gatewayAdmission = await inspectGatewayAdmission(getRedis(), DEFAULT_CWD_SELECTION, CWD_ROOTS)
  if (publish && a2a?.isStarted()) await a2a.refreshPresence().catch(() => {})
  return gatewayAdmission
}

function startGatewayAdmissionMonitor(): void {
  if (!WRITE_ENABLED || cwdAdmissionTimer) return
  cwdAdmissionTimer = setInterval(() => {
    void refreshGatewayAdmissionPresence().catch(() => {})
  }, CWD_ADMISSION_REFRESH_MS)
  cwdAdmissionTimer.unref?.()
}

function stopGatewayAdmissionMonitor(): void {
  if (cwdAdmissionTimer) clearInterval(cwdAdmissionTimer)
  cwdAdmissionTimer = undefined
}

function refreshWriteCwdLeases(): Promise<boolean> {
  if (cwdLeaseStopping) return Promise.resolve(false)
  if (cwdLeaseRefreshPromise) return cwdLeaseRefreshPromise
  cwdLeaseRefreshPromise = (async () => {
    let allOk = true
    for (const realpath of leasedCwdRealpaths) {
      const ok = await registerCwd(getRedis(), realpath, { ttlS: CWD_LEASE_TTL_S })
      if (!ok) allOk = false
    }
    if (defaultCwdRealpath) {
      // Register the signed default even when bootstrap LEASE_CWDS is empty.
      // Keep auto-default entries out of explicit-lease shutdown deletion: the
      // registry is shared and another live worker may use the same workspace.
      if (!leasedCwdRealpaths.includes(defaultCwdRealpath)
        && !await registerCwd(getRedis(), defaultCwdRealpath, { ttlS: CWD_LEASE_TTL_S })) allOk = false
      const selected = await registerTargetCwdSelector(getRedis(), AGENT_ID, GATEWAY_CWD_REF, defaultCwdRealpath, {
        ttlS: CWD_LEASE_TTL_S,
        isDefault: true,
      })
      if (!selected.ok) allOk = false
    }
    await refreshGatewayAdmissionPresence()
    return allOk
  })().finally(() => { cwdLeaseRefreshPromise = undefined })
  return cwdLeaseRefreshPromise
}

async function startWriteCwdLeases(): Promise<void> {
  if (!WRITE_ENABLED) return
  cwdLeaseStopping = false
  for (const rawCwd of LEASE_CWDS) {
    const canonical = canonicalizeCwd(rawCwd, CWD_ROOTS)
    if (!canonical.ok) throw new Error(`cwd_lease_invalid:${rawCwd}:${canonical.reason}`)
    if (!leasedCwdRealpaths.includes(canonical.realpath)) leasedCwdRealpaths.push(canonical.realpath)
  }
  if (DEFAULT_CWD_SELECTION.cwd && DEFAULT_CWD_SELECTION.defaultState === 'one') {
    const canonicalDefault = canonicalizeCwd(DEFAULT_CWD_SELECTION.cwd, CWD_ROOTS)
    if (canonicalDefault.ok) defaultCwdRealpath = canonicalDefault.realpath
    else log(`cwd selector default unavailable source=${DEFAULT_CWD_SELECTION.source} reason=${canonicalDefault.reason}`)
  }
  if (!defaultCwdRealpath) {
    // A configuration change from one default to zero/ambiguous must not leave
    // the prior process's still-live selector usable until its TTL expires.
    await revokeTargetCwdSelector(getRedis(), AGENT_ID, GATEWAY_CWD_REF)
  }
  if (!await refreshWriteCwdLeases()) throw new Error('cwd_lease_registration_failed')
  cwdLeaseTimer = setInterval(() => {
    void refreshWriteCwdLeases().then((ok) => {
      if (!ok) log(`cwd lease refresh failed; authorization will fail closed at expiry ttl_s=${CWD_LEASE_TTL_S}`)
    })
  }, CWD_LEASE_REFRESH_MS)
  cwdLeaseTimer.unref?.()
  log(`cwd lease active paths=${leasedCwdRealpaths.length} selector=${defaultCwdRealpath ? 'one' : DEFAULT_CWD_SELECTION.defaultState} ttl_s=${CWD_LEASE_TTL_S} refresh_ms=${CWD_LEASE_REFRESH_MS}`)
}

async function stopWriteCwdLeases(): Promise<void> {
  cwdLeaseStopping = true
  if (cwdLeaseTimer) clearInterval(cwdLeaseTimer)
  cwdLeaseTimer = undefined
  await cwdLeaseRefreshPromise?.catch(() => {})
  for (const realpath of leasedCwdRealpaths.splice(0)) {
    const ok = await unregisterCwd(getRedis(), realpath)
    log(`cwd lease unregister ${ok ? 'ok' : 'failed'} realpath=${realpath}`)
  }
  if (defaultCwdRealpath) {
    const ok = await revokeTargetCwdSelector(getRedis(), AGENT_ID, GATEWAY_CWD_REF)
    log(`cwd selector revoke ${ok ? 'ok' : 'failed'} ref=${GATEWAY_CWD_REF}`)
    defaultCwdRealpath = undefined
  }
}

/**
 * the liveness of a realtime turn job, from the realtime job ledger (12677). `true`
 * while its turn can still run, `false` once the turn is over or its session instance is gone, and
 * `undefined` for a start whose turn is not bound while no turn runs (the stale sweep resolves that
 * only past its ceiling). `null`: not a realtime job.
 */
function codexRealtimeJobLive(jobId: string): boolean | undefined | null {
  const job = realtimeJobs.get(jobId)
  return realtimeLedgerJobLive(job, !!job && !!codex && findRealtimeSession(job.session.session_id) === job.session)
}

/**
 * Pure part of codexRealtimeJobLive. `current`: the job's session instance is still the one its ID
 * names. A bound turn is live only while it is the session's active turn.
 */
export function realtimeLedgerJobLive(
  job: { session: { active_turn_id?: string | null }; turnId?: string } | undefined,
  current: boolean,
): boolean | undefined | null {
  if (!job) return null
  if (!current) return false
  if (job.turnId) return job.session.active_turn_id === job.turnId
  return job.session.active_turn_id ? true : undefined
}

/**
 * stop the captured batch controller before a budget notice can yield.
 * The channel owns that notice; the batch terminal waits for its attempt to settle.
 * Realtime sessions and heartbeat turns keep their existing native interruption paths.
 */
async function interruptOverBudgetCodexJob(jobId: string, expected = activeJobRuntimes.get(jobId)): Promise<boolean> {
  if (expected) {
    const stopped = expected.requestStop('budget')
    log(`BUDGET-EXCEEDED ${jobId.slice(0, 80)} interrupt=${stopped ? 'requested' : 'stale-instance'}`)
    return stopped
  }
  // Release-01.10.06a realtime job ledger (12677): the entry stays; the turn's own terminal event
  // then frees the held slot, and the channel suppresses a second terminal on the same corr.
  const job = realtimeJobs.get(jobId)
  if (job) {
    const turnId = job.turnId ?? job.session.active_turn_id
    if (turnId && codex) await codex.interruptRealtimeTurn(job.session.session_id, turnId, { expected: job.session })
    log(`BUDGET-EXCEEDED realtime session=${job.session.session_id}${turnId ? ` interrupt=${turnId}` : ' no-active-turn'}`)
    return true
  }
  const cancelled = await codex.cancelJob(jobId)
  log(`BUDGET-EXCEEDED ${jobId.slice(0, 80)} interrupt=${cancelled ? 'requested' : 'no-turn'}`)
  return cancelled
}

/**
 * The interrupted job is still live after the grace: the app-server is wedged. Exit non-zero so the
 * service manager starts a clean gateway and app-server (the same path as an app-server crash).
 */
function restartWedgedCodexRuntime(reason: string): void {
  stopBatchJobs('runtime')
  log(`FATAL: codex runtime wedged (${reason}); exiting so the service manager restarts the gateway and its app-server`)
  stopGatewayAdmissionMonitor()
  const boundMs = a2a?.getWorkerRecoveryPolicy().probeTimeoutMs ?? 0
  void Promise.race([
    Promise.resolve(a2a?.failWorker('codex-runtime-wedged')).catch(() => {})
      .then(() => stopWriteCwdLeases().catch(() => {}))
      .then(() => a2a?.stop().catch(() => {})),
    Bun.sleep(2 * boundMs),
  ]).finally(() => {
    try { codex.stop() } catch {}
    process.exit(1)
  })
}

function codexWorkState(): CodexWorkState {
  return {
    activeJobs: activeJobOwners,
    heartbeatJobs: liveHeartbeatJobs,
    realtimeJobLive: codexRealtimeJobLive,
    terminalsInDelivery: realtimeTerminalsInDelivery,
    anySessionActive: () => !!codex && codex.listRealtimeSessions().some((session) => !!session.active_turn_id),
  }
}

/**
 * drop the bookkeeping of a frozen job before the lifecycle sweep resolves it. The
 * sweep resolves only a job this gateway reports NOT live, so there is no turn to interrupt here:
 * this never stops running work (PR 711 review finding 1). Taking the ledger entry makes the sweep
 * its only finisher: a late terminal event finds nothing to end.
 */
function forgetStaleCodexJob(jobId: string): void {
  const job = takeRealtimeJob(jobId)
  if (job) {
    log(`STALE-JOB realtime session=${job.session.session_id} resolved by the lifecycle sweep`)
    return
  }
  log(`STALE-JOB ${jobId.slice(0, 80)} resolved by the lifecycle sweep`)
}

/**
 * the bus fault lives in this process (wedged client, closed NATS, or another live
 * owner of this agent id). Exit non-zero so systemd (Restart=always) or Docker (unless-stopped)
 * starts a clean process. Presence is released first, bounded, so the successor is not refused as
 * a duplicate.
 */
function exitForBusRestart(reason: string): void {
  stopBatchJobs('bus')
  log(`FATAL: bus unrecoverable in this process (${reason}); exiting so the service manager restarts the gateway`)
  stopGatewayAdmissionMonitor()
  const boundMs = a2a?.getWorkerRecoveryPolicy().probeTimeoutMs
  void Promise.race([
    stopWriteCwdLeases().catch(() => {}).then(() => a2a?.stop().catch(() => {})),
    Bun.sleep(boundMs ?? 0),
  ]).finally(() => {
    try { codex.stop() } catch {}
    process.exit(1)
  })
}

function handleCodexRuntimeExit(code: number | null): void {
  stopBatchJobs('runtime')
  log(`FATAL: codex app-server exited code=${code ?? 'unknown'}; stopping gateway so supervisor can restart with clean session state`)
  stopGatewayAdmissionMonitor()
  void Promise.resolve(a2a?.failWorker('codex-runtime-exited')).catch(() => {})
    .then(() => stopWriteCwdLeases().catch(() => {}))
    .then(() => a2a?.stop().catch(() => {}))
    .finally(() => process.exit(1))
}

async function shutdownCodexGateway(): Promise<void> {
  stopBatchJobs('shutdown')
  stopGatewayAdmissionMonitor()
  const before = a2a.getWorkerLifecycle()
  if (before?.state !== 'terminal' && before?.state !== 'error') await a2a.drainWorker('shutdown').catch(() => {})
  const lifecycle = a2a.getWorkerLifecycle()
  if ((lifecycle?.active_count ?? 0) > 0 || (lifecycle?.queue_count ?? 0) > 0) await a2a.failWorker('shutdown-active-work').catch(() => {})
  await stopWriteCwdLeases().catch(() => {})
  await a2a.stop().catch(() => {})
  codex.stop()
  process.exit(0)
}

/** Log the startup recovery of checkout guards; a store fault leaves the guards as they are. */
async function recoverEndedCwdLeases(): Promise<void> {
  try {
    const result = await workerCwdLeases.recoverEndedIncarnations()
    if (result.recovered || result.kept) log(`cwd lease recovery recovered=${result.recovered} kept=${result.kept}`)
  } catch (error) {
    log(`cwd lease recovery failed; guards kept (${error instanceof Error ? error.message : String(error)})`)
  }
}

export async function main() {
  if (localBudget) await requireCodexBudgetConfig(null, AGENT_ID)
  else if (!publicPeer) await awaitCodexBudgetConfig(CODEX_BUDGET_MAX_PCT_CONFIG_KEY, {
    read: () => resolveCodexBudgetMaxPct(runtimeConfigResolverFromRedis(getRedis()), AGENT_ID),
    policy: preflightRetryPolicyFrom(() => readWorkerRecoveryPolicy(runtimeConfigResolverFromRedis(getRedis()), AGENT_ID)),
    log: line => console.error(line),
  })
  if (requiresCodexStartupConfig(process.env) && process.env.CODEX_GW_DEFAULT_CWD && !DEFAULT_CWD_SELECTION.cwd) {
    throw new Error('codex_startup_default_cwd_unavailable')
  }
  const managedContractIssue = managedGatewayContractIssue()
  if (managedContractIssue) {
    log(`FATAL: managed worker contract violation (${managedContractIssue}); unrestricted write-enabled execution is mandatory`)
    process.exit(1)
  }
  let startupProfile: AgentProfileResolution | undefined
  try {
    startupProfile = resolveGatewayProfileForJob()
    log(`startup ${describeAgentProfileResolution(startupProfile)}`)
  } catch (e) {
    log(`FATAL: agent profile startup failed (${profileErrorDetail(e)})`)
    process.exit(1)
  }
  // A review gateway with a local fallback keeps one active job whatever the hot signed value says (30a rule).
  // One clamp owns the effective value. The channel applies it to every capacity it receives: the start
  // value, the legacy signed reader below and the public signed settings (review #831 R2-1).
  const capacityCeiling = () => reviewFallbackCeiling(loadedSecurityReviewPolicy())
  const capacityClamp = new CodexCapacityClamp({ ceiling: capacityCeiling, onClamp: event => log(JSON.stringify(event)) })
  const legacyCapacity = publicPeer ? undefined : new LegacyCodexWorkerCapacity(
    () => runtimeConfigResolverFromRedis(getRedis()), AGENT_ID, reason => log(`worker capacity warning: ${reason}`),
    WORKER_CAPACITY_DEFAULTS)
  a2a = new A2AChannel(onInbound, {
    enabled: true,
    agentId: AGENT_ID,
    ...publicPeer?.channelOptions,
    workerMaxActive: WORKER_CAPACITY_DEFAULTS.maxActive,
    effectiveWorkerCapacity: configured => capacityClamp.apply(configured),
    workerMaxQueue: WORKER_CAPACITY_DEFAULTS.maxQueue,
    readWorkerCapacity: legacyCapacity ? () => legacyCapacity.read() : undefined,
    profilePresence: startupProfile?.enabled
      ? profilePresenceFromResolvedProfile(startupProfile.profile)
      : undefined,
    workerRuntimeHealth: async () => !!codex && activeJobOwners.size === 0 && realtimeJobs.size === 0 && await codex.runtimeHealthy(),
    readWorkerCredentialRevision: async () => (await publicPeer?.readCodexWorkerSettings())?.credentialRevision ?? 0,
    workerExecutionPolicyProvider: () => workerExecutionPolicyFromEnv(process.env, gatewayAdmission),
    // the worker heals itself. Tunables come from the signed configuration plane; a
    // signed `errorRecoveryBackoffMs` worker setting sets the first runtime-failure backoff.
    workerRecoveryPolicySource: async () => {
      const read = await readWorkerRecoveryPolicy(publicPeer ? null : runtimeConfigResolverFromRedis(getRedis()), AGENT_ID)
      return read && withErrorBackoffBase(read, (await codex?.readWorkerSettings())?.errorRecoveryBackoffMs)
    },
    workerJobLiveness: (jobId, phase) => codexWorkerJobLive(jobId, phase, codexWorkState()),
    workerRuntimeBusy: () => codexGatewayBusy(codexWorkState()),
    workerJobBudgetMs: () => codexJobBudgetMs(Math.max(GATEWAY_TURN_TIMEOUT_MS, HEARTBEAT_TURN_TIMEOUT_MS), LATE_A2A_INBOX_FOLLOWUP_MS,
      REALTIME_DELIVERY_MS + terminalReplyWindowMs(a2a.getPubTimeoutMs())),
    workerReadinessProbe: async () => codexQuotaReadiness(codex ? await codex.rateLimitWindows() : []),
    onWorkerStaleJob: forgetStaleCodexJob,
    onWorkerJobBudgetExceeded: async jobId => { await interruptOverBudgetCodexJob(jobId) },
    onWorkerRuntimeWedged: restartWedgedCodexRuntime,
    onBusUnrecoverable: exitForBusRestart,
  })
  if (WRITE_ENABLED && !a2a.signingEnabled) {
    log(`FATAL: CODEX_GW_ALLOW_WRITE is set but the A2A channel is running with signing OFF (A2A_DEV_NO_AUTH). workspace-write requires a cryptographically verified sender — env.from is spoofable under signing-off (write + allowlist bypass). Refusing to start.`)
    process.exit(1)
  }
  // Public identity enrollment and starting capacity precede any model/shim process.
  await a2a.start()
  if (!a2a.isStarted()) {
    log(`FATAL: could not join the bus as '${AGENT_ID}' (duplicate agent-id? another instance alive, or stale presence). Exiting.`)
    process.exit(1)
  }
  // Before admission opens: clear checkout guards that an ended incarnation of this worker held.
  await recoverEndedCwdLeases()
  codex = new CodexAppServer({
    onStopping: () => stopBatchJobs('runtime'),
    onExit: handleCodexRuntimeExit,
  })
  configureApprovals()
  configureRealtimeEvents()
  await codex.init()
  await preregisterStaticWriteCwds()
  await startWriteCwdLeases()
  await refreshGatewayAdmissionPresence()
  await a2a.markWorkerReady()
  startGatewayAdmissionMonitor()
  startHttpGateway()
  const primaryRateLimit = await codex.primaryRateLimit()
  log(`bus joined as '${AGENT_ID}' (role=${CODEX_GW_ROLE}, codex primary quota-window ${primaryRateLimit?.usedPercent ?? '?'}%). contracts: jobs=${codexGatewayRoleAllowsJobs(CODEX_GW_ROLE) ? 'on' : 'off'} realtime=${codexGatewayRoleAllowsRealtime(CODEX_GW_ROLE) ? 'on' : 'off'}.`)

  for (const sig of ['SIGTERM', 'SIGINT'] as const) process.on(sig, shutdownCodexGateway)
}

export async function runCodexGatewayMain(
  entrypoint: () => Promise<void>,
  terminate: (code: number) => unknown = (code) => process.exit(code),
  fatalLog: (...args: unknown[]) => void = (...args) => console.error(...args),
): Promise<void> {
  try {
    await entrypoint()
  } catch (error) {
    fatalLog(`[codex-gw ${AGENT_ID}] FATAL: gateway initialization failed`, error)
    terminate(1)
  }
}

/**
 * Shared process entry for `bun codex_gateway.ts` and `bun codex_gateway_boot.ts`.
 * The boot wrapper calls it after the signed startup snapshot is installed, so the
 * budget preflight flag behaves the same through both entry points.
 */
export async function codexGatewayEntrypoint(argv: readonly string[] = process.argv.slice(2)): Promise<void> {
  if (argv.includes('--check-budget-config')) {
    try {
      const value = publicPeer ? (await publicPeer.readCodexWorkerSettings()).budgetMaxPct
        : await requireCodexBudgetConfig(localBudget ? null : runtimeConfigResolverFromRedis(getRedis()), AGENT_ID)
      process.stdout.write(`${JSON.stringify({ ok: true, agent_id: AGENT_ID, key: CODEX_BUDGET_MAX_PCT_CONFIG_KEY, value })}\n`)
    } finally {
      _redis?.close()
    }
    return
  }
  await main()
}

if (import.meta.main) await runCodexGatewayMain(() => codexGatewayEntrypoint())
