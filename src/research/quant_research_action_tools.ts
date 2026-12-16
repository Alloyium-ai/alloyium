import { z } from 'zod'
import { QuantResearchActions } from './quant_research_actions.ts'
import { ResearchActionStore } from './quant_research_action_store.ts'
import { MountedResearchController } from './quant_research_controller.ts'
import { researchPlanSchema, sha256 } from './quant_research_action_contract.ts'
import { type ResearchActionConfig } from './quant_research_action_config.ts'
import { canonical, redactValue, type ResearchSnapshot } from './quant_research_contract.ts'

const names = ['a2a_quant_research_propose', 'a2a_quant_research_dispatch', 'a2a_quant_research_followup',
  'a2a_quant_research_remember', 'a2a_quant_research_recall', 'a2a_quant_research_pending', 'a2a_quant_research_capabilities'] as const
const hashArgs = z.object({ planHash: sha256 }).strict()
const conversationArgs = z.object({ conversationId: z.string().regex(/^[a-zA-Z0-9_-]{1,128}$/) }).strict()
const pendingArgs = z.object({ afterRequestId: z.string().min(1).max(128).optional() }).strict()
export { RESEARCH_REVIEWER_PEER_ID, RESEARCH_CODEX_PEER_ID, isResearchReviewerPeer } from './research_reviewer_peers.ts'
export const RESEARCH_CONVERSATION_TOOLS = new Set<string>(['a2a_send', 'a2a_peers', 'a2a-inbox-messages',
  'a2a_quant_research_snapshot', ...names])
type Options = { readConfig: () => Promise<ResearchActionConfig | null>; snapshot: () => Promise<ResearchSnapshot> }

/** This facade contains all writable reviewer tools. The snapshot tool stays read-only. */
export class QuantResearchActionTools {
  private service: QuantResearchActions | null = null
  private store: ResearchActionStore | null = null
  private binding: string | null = null
  constructor(private readonly options: Options) {}
  close(): void { this.store?.close(); this.store = null; this.service = null }
  handles(name: string): boolean { return (names as readonly string[]).includes(name) }
  async authorizeTool(name: string, args: Record<string, unknown>): Promise<boolean> {
    if (!RESEARCH_CONVERSATION_TOOLS.has(name)) return false
    if (name === 'a2a_quant_research_dispatch') return (await this.options.readConfig())?.dispatchEnabled === true
    if (name !== 'a2a_send') return true
    const config = await this.options.readConfig()
    if (!config || typeof args.to !== 'string' || !(config.requesters ?? config.operators).includes(args.to)) return false
    if ((args.type ?? 'msg') === 'msg') return config.operators.includes(args.to)
    if (args.type !== 'reply' || typeof args.corr !== 'string') return false
    await this.actions()
    const request = this.store?.inboundRequest(args.corr)
    return !!request && request.operator === args.to && (!args.thread || request.conversation === args.thread)
  }
  private async actions(): Promise<QuantResearchActions> {
    const config = await this.options.readConfig()
    if (!config) throw new Error('research_actions_not_enrolled')
    const binding = canonical({ statePath: config.statePath, controller: config.controller })
    if (this.binding && this.binding !== binding) throw new Error('research_mount_change_requires_restart')
    if (this.service) return this.service
    this.binding = binding
    this.store = new ResearchActionStore(config.statePath)
    this.service = new QuantResearchActions({ store: this.store, readPolicy: this.options.readConfig,
      controller: new MountedResearchController(config.controller), candidate: async (source, id) => {
        const snapshot = await this.options.snapshot()
        const sourceState = snapshot.sources.find(row => row.id === source)
        const matches = snapshot.records.filter(row => row.sourceId === source).flatMap(record => record.candidates
          .filter(candidate => candidate.trialId === id).map(candidate => ({ record, candidate })))
        if (matches.length !== 1) return null
        const { record, candidate } = matches[0]
        const evidence = candidate?.evidence
        if (!record || !evidence?.candidateVersion || !evidence.dataHash || !evidence.sourceHash) return null
        return { version: evidence.candidateVersion, dataHash: evidence.dataHash, sourceHash: evidence.sourceHash,
          evidenceHash: record.receiptHash, stale: evidence.freshness !== 'fresh' || sourceState?.state !== 'fresh' || Date.now() > Date.parse(snapshot.freshUntil) }
      } })
    return this.service
  }
  async operatorMessage(content: string, attrs: Record<string, string>): Promise<unknown | null> {
    const config = await this.options.readConfig()
    if (!config) return null
    const actions = await this.actions()
    if (attrs.feed === 'a2a' && attrs.kind === 'direct' && attrs.type === 'request'
      && (config.requesters ?? config.operators).includes(attrs.from) && attrs.id && content.length <= 65536) {
      this.store!.inbound(attrs.id, attrs.from, attrs.thread ?? attrs.id, content)
    }
    return actions.operatorMessage(content, attrs)
  }
  async recordReply(name: string, args: Record<string, unknown>, result: any): Promise<void> {
    if (name !== 'a2a_send' || args.type !== 'reply' || typeof args.corr !== 'string' || result?.isError) return
    const receipt = JSON.parse(result.content?.[0]?.text ?? '{}')
    if (receipt.ok === true && typeof receipt.id === 'string') this.store?.replied(args.corr, { envelopeId: receipt.id, at: new Date().toISOString() })
  }
  async listToolsLive(): Promise<any[]> {
    let config: ResearchActionConfig | null
    try { config = await this.options.readConfig(); if (!config) return [] } catch { return [] }
    return names.filter(name => name !== 'a2a_quant_research_dispatch' || config?.dispatchEnabled).map(name => ({ name, description: {
      a2a_quant_research_propose: 'Store an immutable bounded plan or revision. This starts no worker. Operator approval arrives as a separate signed request.',
      a2a_quant_research_dispatch: 'Submit the exact operator-approved plan to the existing controller. Admission remains separate from publication.',
      a2a_quant_research_followup: 'Read the authoritative controller receipt and compare original and new artifacts.',
      a2a_quant_research_remember: 'Store an evidence-linked conversation note and pending followup in scoped durable memory. This grants no approval.',
      a2a_quant_research_capabilities: 'Read configured template, image, dataset and budget scope. This is not controller admission.',
      a2a_quant_research_pending: 'Read verified operator requests that lack an outbound reply receipt. Use their exact IDs for restart recovery.',
      a2a_quant_research_recall: 'Recall scoped conversation notes, operator decisions and followup receipts.',
    }[name], annotations: { readOnlyHint: ['a2a_quant_research_recall', 'a2a_quant_research_followup', 'a2a_quant_research_pending', 'a2a_quant_research_capabilities'].includes(name),
      destructiveHint: false, idempotentHint: true, openWorldHint: false },
    inputSchema: name === 'a2a_quant_research_pending' ? z.toJSONSchema(pendingArgs)
      : name === 'a2a_quant_research_capabilities' ? { type: 'object', properties: {}, additionalProperties: false }
      : name === 'a2a_quant_research_propose' ? { type: 'object', additionalProperties: false,
      properties: { plan: z.toJSONSchema(researchPlanSchema) }, required: ['plan'] }
      : name === 'a2a_quant_research_remember' ? { type: 'object', additionalProperties: false,
        properties: { conversationId: { type: 'string', maxLength: 128 }, text: { type: 'string', maxLength: 2048 },
          evidence: { type: 'array', minItems: 1, maxItems: 16, items: { type: 'object', properties: { uri: { type: 'string' }, sha256: { type: 'string' } }, required: ['uri', 'sha256'], additionalProperties: false } }, pending: { type: 'boolean' } },
        required: ['conversationId', 'text', 'evidence', 'pending'] }
      : z.toJSONSchema(name === 'a2a_quant_research_recall' ? conversationArgs : hashArgs) }))
  }
  async callTool(name: string, args: Record<string, unknown>): Promise<any> {
    const wrap = (value: unknown, error = false) => ({ content: [{ type: 'text', text: JSON.stringify(redactValue(value)) }], ...(error ? { isError: true } : {}) })
    try {
      if (name === 'a2a_quant_research_dispatch' && !(await this.options.readConfig())?.dispatchEnabled) throw new Error('research_dispatch_disabled')
      const actions = await this.actions()
      let result: unknown
      if (name === 'a2a_quant_research_capabilities') {
        z.object({}).strict().parse(args)
        const config = (await this.options.readConfig())!
        result = { dispatchEnabled: config.dispatchEnabled, configuredScope: { templates: config.templates, images: config.images, datasets: config.datasets,
          maxTrials: config.maxTrials, maxCpuSeconds: config.maxCpuSeconds, maxGpuSeconds: config.maxGpuSeconds, maxMemoryBytes: config.maxMemoryBytes }, controllerAdmissionRequired: true }
      }
      else if (name === 'a2a_quant_research_pending') result = this.store!.pendingReplies(pendingArgs.parse(args).afterRequestId)
      else if (name === 'a2a_quant_research_propose') result = await actions.propose(z.object({ plan: researchPlanSchema }).strict().parse(args).plan)
      else if (name === 'a2a_quant_research_dispatch') result = await actions.dispatch(hashArgs.parse(args).planHash)
      else if (name === 'a2a_quant_research_followup') result = await actions.refresh(hashArgs.parse(args).planHash)
      else if (name === 'a2a_quant_research_remember') result = actions.remember(args)
      else if (name === 'a2a_quant_research_recall') result = actions.recall(conversationArgs.parse(args).conversationId)
      else throw new Error('unknown_tool')
      return wrap({ ok: true, result })
    } catch (error) {
      const message = error instanceof Error ? error.message : ''
      return wrap({ ok: false, error: /^[a-z_]{1,80}$/.test(message) ? message : 'research_action_rejected' }, true)
    }
  }
}
