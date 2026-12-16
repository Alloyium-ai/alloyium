#!/usr/bin/env bun
import { resolve } from 'node:path'
import { createHash } from 'node:crypto'
import { mkdirSync, writeFileSync, renameSync } from 'node:fs'
import { openLiveConfig } from '../runtime/live_config_bootstrap.ts'
import { loadCodexStartupConfig } from '../codex/codex_startup_config.ts'
import { resolveAgentProfile } from '../agents/agent_profile.ts'
import { readResearchCodexPolicy, researchRequestText, researchThreadKey, researchConversationId, assertResearchCodexStartupScope, type PendingResearchRequest } from './quant_research_codex_policy.ts'
import { ResearchCodexMcp } from './quant_research_codex_mcp.ts'
import { recoverResearchRequests, ResearchDeliveryState, deliverResearchReply } from './quant_research_codex_recovery.ts'
import { requireResearchCodexLogin } from './quant_research_codex_login.ts'
import { RESEARCH_CODEX_PEER_ID } from './research_reviewer_peers.ts'

/** A separate ingress reuses the maintained App Server gateway and core research tools. */
export async function runResearchCodex() {
  const consumer = openLiveConfig(process.env.A2A_RESEARCH_CODEX_BOOTSTRAP_FILE!, { requireLiveSourceObservation: true })
  if (consumer.deploymentId !== 'dev' || consumer.requesterId !== RESEARCH_CODEX_PEER_ID
    || process.env.A2A_AGENT_ID !== RESEARCH_CODEX_PEER_ID) throw new Error('research_codex_identity_required')
  const readPolicy = () => readResearchCodexPolicy(consumer.resolver, consumer.requesterId)
  const policy = await readPolicy()
  await loadCodexStartupConfig(consumer.resolver)
  assertResearchCodexStartupScope(process.env)
  process.env.CODEX_GW_A2A_SHIM_BIN = '/usr/local/bin/a2a-shim-tool-only'
  // Bootstrap names are immutable identity and storage bindings, never caller input.
  if (!process.env.A2A_CORE_SOCK || !process.env.CODEX_HOME || !process.env.A2A_SIGNING_KEY) throw new Error('research_codex_storage_required')
  process.env.CODEX_GW_THREAD_STORE_PREFIX = `alloyium:codex:${RESEARCH_CODEX_PEER_ID}:thread:`
  const resolved = resolveAgentProfile({ channelsDir: resolve(import.meta.dir, '../..'), agentId: RESEARCH_CODEX_PEER_ID,
    env: { CODEX_AGENT_ROLE: 'quant-research', CODEX_AGENT_PROFILE_REQUIRED: '1' } })
  if (!resolved.enabled || !resolved.profile.prompt.document?.required) throw new Error('research_codex_prompt_required')
  const profile = resolved.profile
  mkdirSync(policy.cwd, { recursive: true, mode: 0o700 })
  mkdirSync(process.env.CODEX_HOME, { recursive: true, mode: 0o700 })
  const login = requireResearchCodexLogin(process.env.CODEX_HOME)
  console.error(JSON.stringify({ event: 'research_codex_login_ready', ...login }))
  const { CodexAppServer, requireCodexBudgetConfig, codexBudgetAdmission } = await import('../../codex_gateway.ts')
  const server = new CodexAppServer({ researchOnly: true, onExit: () => process.exit(1),
    onInstructionApplied: proof => console.error(JSON.stringify({ schema: 'alloyium.research.instructions.v1', peerId: RESEARCH_CODEX_PEER_ID,
      profileRevision: profile.revision, soulSha256: createHash('sha256').update(profile.soul.markdown).digest('hex'),
      promptSha256: profile.prompt.document!.sha256, ...proof })) })
  await server.init()
  console.error(JSON.stringify({ schema: 'alloyium.research.runtime.v1', peerId: RESEARCH_CODEX_PEER_ID,
    runtime: 'codex-app-server', protocol: 'json-rpc-stdio', policy: server.policyMetadata() }))
  let running = false, stopped = false, activeCount = 0, queuedCount = 0
  const delivery = new ResearchDeliveryState()
  const health = () => {
    writeFileSync('/state/health.pending', JSON.stringify({ peerId: RESEARCH_CODEX_PEER_ID, runtime: 'codex-app-server',
      at: new Date().toISOString(), state: activeCount ? 'running' : 'idle', active_count: activeCount, queue_count: queuedCount,
      last_terminal: delivery.snapshot(), profileRevision: profile.revision, promptSha256: profile.prompt.document!.sha256 }), { mode: 0o600 })
    renameSync('/state/health.pending', '/state/health.json')
  }
  const shim = new ResearchCodexMcp(policy.rpcTimeoutMs, () => { void recover() })
  const reply = (request: PendingResearchRequest, text: string, limit: number) => deliverResearchReply(request, text, limit, {
    list: async afterRequestId => (await shim.tool('a2a_quant_research_pending', afterRequestId ? { afterRequestId } : {})).result,
    send: body => shim.tool('a2a_send', { to: request.operator, type: 'reply', corr: request.id, thread: request.conversation, body }),
    settle: () => delivery.settle(request.id),
    onDelivered: id => console.error(JSON.stringify({ schema: 'alloyium.research.reply.v1', requestId: request.id, replyId: id, threadKey: researchThreadKey(request) })),
  })
  async function processRequest(request: PendingResearchRequest) {
    const current = await readPolicy()
    if (!(current.requesters ?? current.operators).includes(request.operator)) return
    delivery.begin(request.id); health()
    let text: string
    try { text = researchRequestText(request, current) }
    catch { await reply(request, 'Request denied: the research peer accepts bounded text and exact operator decisions only.', current.maxReplyBytes); return }
    const ceiling = await requireCodexBudgetConfig(consumer.resolver, RESEARCH_CODEX_PEER_ID)
    const admission = codexBudgetAdmission(await server.primaryRateLimit(), ceiling, { allowCredits: false, minCreditBalance: 0 })
    if (!admission.admit) { await reply(request, `Codex request blocked: ${admission.reason}.`, current.maxReplyBytes); return }
    const threadKey = researchThreadKey(request)
    const owner = await server.claimThreadKey(threadKey, request.operator)
    if (!owner.ok) throw new Error('research_thread_owner_denied')
    const result = await server.runTurn(`Conversation ID: ${researchConversationId(request)}\nOperator request ID: ${request.id}\nThe runtime delivers your reply. Do not send the reply yourself.\n\n${text}`,
      { threadKey, owner: request.operator, jobId: request.id, cwd: current.cwd, approvalPolicy: 'never', sandbox: 'read-only', profile })
    await readPolicy()
    const body = result.status === 'completed' && result.text.trim() ? result.text : `Codex request failed: ${result.errorInfo || result.error || result.status}.`
    await reply(request, body, current.maxReplyBytes)
  }
  async function recover() {
    if (running || stopped) return
    running = true
    try {
      // The core stores verified operator requests before delivery. This also recovers after restart.
      const pendingIds = await recoverResearchRequests({
        list: async afterRequestId => {
          await readPolicy()
          const page = await shim.tool('a2a_quant_research_pending', afterRequestId ? { afterRequestId } : {})
          return page.result
        },
        onPage: count => { queuedCount = count },
        process: async request => {
          queuedCount--; activeCount = 1; health()
          try { await processRequest(request) } finally { activeCount = 0; health() }
        },
        onError: request => { console.error(JSON.stringify({ event: 'research_codex_request_failed', requestId: request.id })) },
      })
      delivery.reconcilePending(pendingIds); health()
    } catch { console.error('research_codex_recovery_failed') }
    finally { running = false }
  }
  await shim.start()
  const timer = setInterval(() => { health(); void recover() }, policy.recoveryIntervalMs)
  health()
  void recover()
  for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => {
    stopped = true; clearInterval(timer); shim.stop(); server.stop(); consumer.close(); process.exit(0)
  })
}
if (import.meta.main) runResearchCodex().catch(error => {
  const message = error instanceof Error && /^research_[a-z_]+$/.test(error.message) ? error.message : 'research_codex_start_failed'
  console.error(message); process.exit(1)
})
