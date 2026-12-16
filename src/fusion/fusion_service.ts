// fusion_service.ts — STANDING Alloyium Panel bus service.
//
// Joins the A2A bus as `fusion-svc` and answers Alloyium Panel jobs: dispatches
// a prompt to a panel of different models in parallel, then an Opus judge
// synthesizes one answer (consensus / contradictions / unique insights).
//   panel  = Opus (the RUNNING claude-gw, over the bus)  +  GPT-5.6 SOL (the RUNNING codex-gw app-server, over the bus)
//   judge  = Opus (claude-gw)
// Both Opus legs go through claude-gw (persistent Claude CLI session) — NO `claude -p`
// one-shot is spawned here. Mirrors the Codex gateway dispatch exactly.
//
// Contract:
//   inbound  request -> fusion-svc inbox:
//     { schema:'fusion.job.request.v1', job_id?, prompt, input_file?, input_ref?, models?, judge?, panel_only? }
//     input_ref = { result_ref, sha256, len } — a claim-check Redis blob (REMOTE-SAFE: nodeb
//       reads it; preferred over input_file, which must be a SAME-HOST path).
//     (a bare text body is wrapped as {prompt:<text>}.)
//   reply    type:reply, corr=<req id>:
//     { schema:'fusion.job.completed.v1', job_id, fused, panel:{...}, models:[...],
//       degraded?, degradation_reason?, missing_legs?, leg_states?, attempts?, deadline_at?, mode? }
//     | { schema:'fusion.job.failed.v1', job_id, error, timeout_ms?, missing_legs?, leg_states?, attempts?, deadline_at? }
//
// The orchestration lives in fusion_orchestrator.ts (importable/testable WITHOUT the live
// bus). This file only wires the real A2AChannel + Redis to it.
//
// every accepted fusion.job.request.v1 gets EXACTLY ONE bounded terminal reply —
// per-leg timeouts (FUSION_PANEL_LEG_TIMEOUT_MS), an overall job deadline
// (FUSION_JOB_DEADLINE_MS), bounded retry of a LOST leg (FUSION_PANEL_LEG_MAX_RETRIES,
// default 1), and a degraded/panel-only path when a leg or the judge is lost.
//
// The private adapter retains its legacy enforced model-wait floor and derived
// deadline. Enrolled public Cortex uses the bounded signed fusionPolicy instead:
// model waits, retry budget, gateway ceilings and input limits are explicit live
// values, captured together with the allowlist at each admission.
//
// A lost leg is still timed out and retried. A WORKING leg is never abandoned, and an
// abandoned leg is now CANCELLED on its gateway rather than left running.
//
// ADVISORY ONLY in the sense that a fusion ANSWER carries no fire authority: nothing here
// places an order or acts on a reply. Do NOT read it as a statement about execution posture.
// The codex leg does NOT run read-only. codex_gateway forces danger-full-access for every
// job (normalizeA2AJobSandbox / resolveCodexExecutionSandbox / isWriteJobSandbox all ignore
// the requested sandbox by design), and codex-gw runs its CLI with
// --dangerously-bypass-approvals-and-sandbox in a container that mounts the host git tree,
// ~/.codex, the ops SSH key and the a2a secrets. A panel leg is therefore a privileged
// execution, and the prompt it executes comes from whoever sent the fusion request.
//
// Fusion is a privileged deputy, so A2AChannel first verifies the signed direct envelope and
// binds its sender to attrs.from; fusion_orchestrator then requires that verified principal to
// match the live fusion.ingress_requesters entry before resolving input or dispatching either leg.
// Exact grants come from the live runtime-config plane; no deployment default grants access.
import { A2AChannel } from '../transport/a2a-channel.ts'
import type { RedisClient } from 'bun'
import { createResilientRedis } from '../transport/redis_client.ts'
import { readFusionIngressRequesters } from '../launch/fleet_host_identity.ts'
import { runtimeConfigResolverFromRedis } from '../runtime/runtime_config_consumer.ts'
import type { BlobRedis } from '../transport/output_transport.ts'
import { DEFAULT_CODEX_PANEL_MODEL, createFusionOrchestrator, resolveFusionConfig } from './fusion_orchestrator.ts'

const publicPeer = import.meta.main
  ? await (await import('../runtime/public_peer_runtime.ts')).openPublicPeerRuntime('cortex', process.env.RUNTIME_CONFIG_BOOTSTRAP_FILE)
  : undefined
// Only the private adapter resolves legacy environment settings. Public jobs take
// one signed live snapshot at admission and retain it through terminal delivery.
const FUSION_CFG = publicPeer ? undefined : resolveFusionConfig({ ...process.env, FUSION_INGRESS_REQUESTER_ALLOWLIST: undefined })
const AGENT_ID = publicPeer?.principalId ?? process.env.A2A_AGENT_ID ?? 'fusion-svc'
const CODEX_GW = publicPeer?.gatewayPrincipals.codex ?? process.env.CODEX_GW_ID ?? 'codex-gw'
const CLAUDE_GW = publicPeer?.gatewayPrincipals.claude ?? process.env.CLAUDE_GW_ID ?? 'claude-gw'
// Default 60s so the window spans at least one full A2AChannel duplicate/stale-presence
// retry cycle (the retry interval is ~30s) rather than racing it.
// Validated like every other numeric key. Raw Number() turned a blank into 0 and 'abc' into NaN,
// and either made the retry window below skip entirely — the startup hardening silently absent.
const BUS_JOIN_WAIT_MS = (() => {
  if (publicPeer) return undefined
  const raw = process.env.FUSION_BUS_JOIN_WAIT_MS
  if (raw === undefined) return 60_000
  const n = Number(raw)
  if (raw.trim() !== '' && Number.isFinite(n) && n > 0) return n
  console.error(
    `[fusion-svc] INVALID CONFIG VALUE: FUSION_BUS_JOIN_WAIT_MS was set to a value that is not a ` +
    `positive number of milliseconds. Using 60000ms (60s). ` +
    `Fix the deployment: this configuration is not what it claims to be.`,
  )
  return 60_000
})()
const log = (...a: any[]) => console.error(`[fusion-svc]`, ...a)

let a2a: A2AChannel
let _redis: RedisClient | null = null
const redis = (): BlobRedis => (_redis ??= createResilientRedis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379', { label: 'fusion-service' })) as unknown as BlobRedis

const orch = createFusionOrchestrator({
  agentId: AGENT_ID,
  claudeGw: CLAUDE_GW,
  codexGw: CODEX_GW,
  send: (to, body, extra = {}) => a2a.callTool('a2a_send', { to, body: typeof body === 'string' ? body : JSON.stringify(body), ...extra }),
  redis,
  maxSendBytes: () => a2a.getMaxSendBytes(),
  config: FUSION_CFG,
  readConfig: publicPeer?.readFusionConfig,
  ...(publicPeer ? { requestLifecycle: {
    begin: (requestId: string) => a2a.beginWorkerRequest(requestId),
    finish: (requestId: string, delivered: boolean) => a2a.finishWorkerRequest(requestId, delivered),
  } } : {}),
  ...(publicPeer ? {} : { ingressRequesters: () => readFusionIngressRequesters(runtimeConfigResolverFromRedis(redis() as RedisClient), AGENT_ID) }),
  log,
})

export async function main() {
  const cfg = publicPeer ? await publicPeer.readFusionConfig() : FUSION_CFG!
  a2a = new A2AChannel(orch.onInbound as any, { enabled: true, agentId: AGENT_ID, ...publicPeer?.channelOptions,
    publicTransportIdle: () => orch.isTransportIdle(),
  })
  if (!a2a.signingEnabled) {
    log('FATAL: fusion ingress requires cryptographically verified A2A envelopes; A2A_DEV_NO_AUTH is forbidden')
    process.exit(1)
  }
  await a2a.start()
  // #10747 (startup hardening): do NOT exit the instant isStarted() is false — a duplicate/
  // stale-presence flap is retried internally by A2AChannel. Give that retry a bounded window
  // before giving up, so a transient presence collision does not silently strand requesters.
  if (!a2a.isStarted()) {
    const startedAt = Date.now()
    let joinPolicy = publicPeer ? await publicPeer.readFusionConfig() : undefined
    const waitMs = () => joinPolicy?.busJoinWaitMs ?? BUS_JOIN_WAIT_MS!
    log(`bus not started yet (duplicate id / stale presence?) — waiting up to ${waitMs()}ms for A2AChannel retry`)
    while (!a2a.isStarted() && Date.now() - startedAt < waitMs()) {
      await Bun.sleep(joinPolicy?.busJoinPollMs ?? 1000)
      if (publicPeer) joinPolicy = await publicPeer.readFusionConfig()
    }
  }
  if (!a2a.isStarted()) { log('FATAL: could not join bus within the retry window (duplicate id / stale presence?)'); process.exit(1) }
  if (publicPeer) await a2a.markWorkerReady()
  log(`bus joined as '${AGENT_ID}'. Alloyium Panel fusion.job.* ready (panel: opus via ${CLAUDE_GW} + ${DEFAULT_CODEX_PANEL_MODEL} via ${CODEX_GW}, judge: opus via ${CLAUDE_GW}). ` +
    `bounds: leg=${cfg.panelLegTimeoutMs}ms judge=${cfg.judgeTimeoutMs}ms deadline=${cfg.jobDeadlineMs}ms retries=${cfg.legMaxRetries}; ingress_requesters=${cfg.ingressRequesterAllowlist.length}.`)
}

if (import.meta.main) await main()
