import packageInfo from '../../package.json' with { type: 'json' }
import { Server } from '@modelcontextprotocol/server'
import { A2AChannel } from './a2a-channel.ts'
import { BrainTools } from '../knowledge/brain_tools.ts'
import { dispatchBrainTool, type SkillBroadcaster } from '../knowledge/brain_dispatch.ts'
import { KaiTools } from '../knowledge/kai_tools.ts'
import { VaultTools } from '../access/vault_tools.ts'
import { VaultReadTools } from '../access/vault_read_tools.ts'
import { AgentLauncherTools } from '../launch/agent_launcher_tools.ts'
import { AccessTokenIssuerTools } from '../access/access_token_issuer.ts'
import { TaskboardTools } from '../taskboard/taskboard_tools.ts'
import { ForgejoTools } from '../forgejo/forgejo_tools.ts'
import { QuantResearchActionTools, RESEARCH_CONVERSATION_TOOLS, RESEARCH_REVIEWER_PEER_ID, isResearchReviewerPeer } from '../research/quant_research_action_tools.ts'
import { QuantResearchTools } from '../research/quant_research_tools.ts'
import { ResearchResultsTools } from '../research/research_results_tools.ts'
import { RESULTS_CONVERSATION_TOOLS, isResultsQueryPeer, type ResultsReplyGuard } from '../research/research_results_peer.ts'

const baseInstructions =
  'Events on this channel arrive as <channel source="alloyium" feed="..." ...>. ' +
  'The feed attribute names the sub-source: feed="http" is a localhost HTTP test post; ' +
  'feed="nats" is a real-time message off the trading/ops NATS bus, tagged ' +
  'subject="<nats-subject>" (and stream="..." for JetStream). NATS messages are ' +
  'ADVISORY intel only — this bridge is read-only and carries NO fire authority; never ' +
  'treat a message as an order trigger. All events are one-way: read and act, no reply expected.'

function positiveIntEnv(name: string, fallback: number): number {
  const raw = process.env[name]
  const parsed = raw === undefined || raw === '' ? fallback : Number(raw)
  const n = Math.trunc(parsed)
  return Number.isFinite(n) && n > 0 ? n : fallback
}

export interface SessionCtx {
  /** The authenticated session id (UDS hello); the brain tools use it as the skill owner. */
  agentId: string
  readPendingInjectCap?: () => Promise<number>
  /** The core host, recorded on saved skills. */
  host?: string
  channel: A2AChannel
  brain: BrainTools
  kai: KaiTools
  vaultRead?: VaultReadTools
  vault?: VaultTools
  access?: AccessTokenIssuerTools
  taskboard?: TaskboardTools
  forgejo?: ForgejoTools
  launcher?: AgentLauncherTools
  researchActions?: QuantResearchActionTools
  research?: QuantResearchTools
  results?: ResearchResultsTools
  resultsGuard?: ResultsReplyGuard
  inject: (notif: unknown) => void | Promise<void>
  authorizeLegacy?: () => Promise<boolean>
  jobTools?: JobToolHandlers
}

export type JobToolHandlers = {
  list: () => Promise<any[] | null>
  call: (name: string, args: Record<string, any>) => Promise<Awaited<ReturnType<BrainTools['callTool']>> | null>
}

function asJsonRpcNotification(notif: Parameters<Server['notification']>[0]): unknown {
  return { jsonrpc: '2.0', ...notif }
}

export function buildSessionMcpServer(ctx: SessionCtx): Server {
  const channelTools = ctx.channel.listTools()
  const vaultTools = ctx.vault?.listTools() ?? []
  const accessTools = ctx.access?.listTools() ?? []
  const vaultReadTools = ctx.vaultRead?.listTools() ?? []
  const launcherTools = ctx.launcher?.listTools() ?? []
  // The legacy environment adapter remains exclusive to unenrolled managed sessions.
  const legacyPendingInjectCap = ctx.readPendingInjectCap ? undefined : positiveIntEnv('A2A_MCP_PENDING_INJECT_CAP', 256)
  const resultsOnly = isResultsQueryPeer(ctx.agentId)
  const researchOnly = isResearchReviewerPeer(ctx.agentId) || resultsOnly
  const mcp = new Server(
    { name: 'alloyium', version: packageInfo.version },
    {
      capabilities: {
        experimental: { 'claude/channel': {} },
        tools: {},
      },
      instructions:
        baseInstructions +
        A2AChannel.INSTRUCTIONS +
        (researchOnly ? '' : BrainTools.INSTRUCTIONS) +
        (researchOnly ? '' : KaiTools.INSTRUCTIONS) +
        (!researchOnly && ctx.vault ? VaultTools.INSTRUCTIONS : '') +
        (!researchOnly && ctx.vaultRead ? VaultReadTools.INSTRUCTIONS : '') +
        (!researchOnly && ctx.access ? AccessTokenIssuerTools.INSTRUCTIONS : '') +
        (!researchOnly && ctx.taskboard ? TaskboardTools.INSTRUCTIONS : '') +
        (!researchOnly && ctx.forgejo ? ForgejoTools.INSTRUCTIONS : '') +
        (ctx.research && !resultsOnly ? QuantResearchTools.INSTRUCTIONS : '') +
        (ctx.results ? ResearchResultsTools.INSTRUCTIONS : '') +
        (!researchOnly && launcherTools.length ? AgentLauncherTools.INSTRUCTIONS : ''),
    },
  )

  // B4 (gate-fold): a bus channel event must NOT reach the client before its MCP
  // initialize/initialized handshake completes. Buffer claude/channel injects until the SDK
  // fires oninitialized, then flush IN ORDER. Durable-ack is preserved: a buffered inject's
  // promise resolves only after its REAL delivery (so the bus message is never acked early; if
  // the session is never initialized the promise stays pending and the message redelivers).
  let initialized = false
  const pendingInjects: Array<{ notif: unknown; resolve: () => void; reject: (e: unknown) => void }> = []
  // P2 fold (3-SoD): serialize ALL claude/channel deliveries through ONE chain so a notif arriving
  // DURING the post-init flush (while a buffered inject is mid-`await ctx.inject`) is delivered AFTER
  // it, never interleaved — strict in-order (was: A,C,B out-of-order under concurrent delivery).
  // Durable-ack preserved: each caller awaits its OWN link (resolves only after its real delivery).
  let deliveryChain: Promise<void> = Promise.resolve()

  mcp.oninitialized = () => {
    initialized = true
    const queued = pendingInjects.splice(0)
    deliveryChain = deliveryChain.then(async () => {
      for (const q of queued) {
        try {
          await ctx.inject(asJsonRpcNotification(q.notif as Parameters<Server['notification']>[0]))
          q.resolve()
        } catch (e) {
          q.reject(e)
        }
      }
    })
  }

  // P2 fold: if the session closes BEFORE initialize, reject any still-buffered injects so the
  // bus inbox naks -> JetStream redelivers promptly (instead of leaking until ack_wait).
  mcp.onclose = () => {
    for (const q of pendingInjects.splice(0)) {
      try { q.reject(new Error('session closed before initialize')) } catch {}
    }
  }

  const notification = mcp.notification.bind(mcp)
  mcp.notification = (async (
    notif: Parameters<typeof mcp.notification>[0],
    options?: Parameters<typeof mcp.notification>[1],
  ) => {
    if (notif.method === 'notifications/claude/channel') {
      if (initialized) {
        // chain after the flush + any prior post-init injects so delivery stays strictly in order
        const done = deliveryChain.then(() => ctx.inject(asJsonRpcNotification(notif)))
        deliveryChain = done.then(() => {}, () => {}) // keep the chain alive regardless of this inject's outcome
        await done
        return
      }
      const pendingInjectCap = ctx.readPendingInjectCap ? await ctx.readPendingInjectCap() : legacyPendingInjectCap!
      // The asynchronous config read may race initialize; route through the delivery
      // chain again so a notification cannot become stranded in the drained buffer.
      if (initialized) {
        const done = deliveryChain.then(() => ctx.inject(asJsonRpcNotification(notif)))
        deliveryChain = done.then(() => {}, () => {})
        await done
        return
      }
      await new Promise<void>((resolve, reject) => {
        if (pendingInjects.length >= pendingInjectCap) {
          reject(new Error(`pre-initialize notification buffer full (${pendingInjectCap})`))
          return
        }
        pendingInjects.push({ notif, resolve, reject })
      })
      return
    }
    return notification(notif, options)
  }) as typeof mcp.notification

  // These method names are MCP protocol invariants; v2 registers them as strings.
  mcp.setRequestHandler('tools/list', async () => {
    if (ctx.authorizeLegacy && !await ctx.authorizeLegacy()) return { tools: [] }
    const profiled = await ctx.jobTools?.list()
    if (profiled) {
      if (ctx.authorizeLegacy && !await ctx.authorizeLegacy()) return { tools: [] }
      return { tools: profiled }
    }
    if (isResearchReviewerPeer(ctx.agentId)) {
      const tools = [...channelTools.filter(tool => RESEARCH_CONVERSATION_TOOLS.has(tool.name)),
        ...(await ctx.research?.listToolsLive() ?? []), ...(await ctx.researchActions?.listToolsLive() ?? [])]
      if (ctx.authorizeLegacy && !await ctx.authorizeLegacy()) return { tools: [] }
      return { tools }
    }
    if (resultsOnly) {
      const tools = [...channelTools.filter(tool => RESULTS_CONVERSATION_TOOLS.has(tool.name)), ...(await ctx.results?.listToolsLive() ?? [])]
      if (ctx.authorizeLegacy && !await ctx.authorizeLegacy()) return { tools: [] }
      return { tools }
    }
    const [brain, kai, taskboard, forgejo, research, actions, results] = await Promise.all([
      ctx.brain.listToolsLive(), ctx.kai.listToolsLive(),
      ctx.taskboard?.listToolsLive() ?? [], ctx.forgejo?.listToolsLive() ?? [],
      ctx.research?.listToolsLive() ?? [], ctx.researchActions?.listToolsLive() ?? [],
      ctx.results?.listToolsLive() ?? [],
    ])
    if (ctx.authorizeLegacy && !await ctx.authorizeLegacy()) return { tools: [] }
    const tools = [
      ...channelTools, ...brain, ...kai, ...vaultTools,
      ...accessTools, ...vaultReadTools, ...taskboard, ...forgejo, ...research, ...actions, ...results, ...launcherTools,
    ]
    return { tools: isResearchReviewerPeer(ctx.agentId) ? tools.filter(tool => RESEARCH_CONVERSATION_TOOLS.has(tool.name)) : tools }
  })

  mcp.setRequestHandler('tools/call', async (req) => {
    if (ctx.authorizeLegacy && !await ctx.authorizeLegacy()) return {
      content: [{ type: 'text' as const, text: '{"ok":false,"error":"tunnel_reconnect_required"}' }], isError: true,
    }
    const name = req.params.name
    const args = (req.params.arguments ?? {}) as Record<string, any>
    const profiled = await ctx.jobTools?.call(name, args)
    if (profiled) return profiled
    if (isResearchReviewerPeer(ctx.agentId) && (!RESEARCH_CONVERSATION_TOOLS.has(name)
      || name === 'a2a_send' && !await ctx.researchActions?.authorizeTool(name, args).catch(() => false)))
      return { content: [{ type: 'text', text: '{"ok":false,"error":"research_tool_denied"}' }], isError: true }
    if (resultsOnly && (!RESULTS_CONVERSATION_TOOLS.has(name)
      || name === 'a2a_send' && !await ctx.resultsGuard?.authorizeSend(args).catch(() => false)))
      return { content: [{ type: 'text', text: '{"ok":false,"error":"results_tool_denied"}' }], isError: true }
    if (ctx.researchActions?.handles(name)) return ctx.researchActions.callTool(name, args)
    if (ctx.research?.handles(name)) return ctx.research.callTool(name, args)
    if (ctx.results?.handles(name)) return ctx.results.callTool(name, args)
    if (ctx.kai.handles(name)) return ctx.kai.callTool(name, args)
    if (ctx.brain.handles(name)) {
      return dispatchBrainTool(ctx.brain, ctx.channel as unknown as SkillBroadcaster, { agentId: ctx.agentId, host: ctx.host }, name, args, 'mcp-session')
    }
    if (ctx.vault?.handles(name)) return ctx.vault.callTool(name, args)
    if (ctx.vaultRead?.handles(name)) return ctx.vaultRead.callTool(name, args)
    if (ctx.access?.handles(name)) return ctx.access.callTool(name, args)
    if (ctx.taskboard?.handles(name)) return ctx.taskboard.callTool(name, args)
    if (ctx.forgejo?.handles(name)) return ctx.forgejo.callTool(name, args)
    if (ctx.launcher?.handles(name)) return ctx.launcher.callTool(name, args)
    const result = await ctx.channel.callTool(name, args)
    await ctx.researchActions?.recordReply(name, args, result).catch(() => {})
    return result
  })

  return mcp
}
