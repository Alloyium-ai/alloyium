import { createHash } from 'node:crypto'
import { buildAgentProfileBootstrap, buildCodexAgentTurnPrompt, CODEX_DETACHED_NO_INTERACTIVE_PROMPT_DIRECTIVE, type CodexAgentTurnPromptContext } from './codex_agent_tools.ts'

export type CodexNativeInstructions = { developerInstructions: string; revision: string }
export type CodexInstructionRpc = (method: string, params: Record<string, unknown>) => Promise<any>

/** No per-thread pending state: Codex persists this configuration before accepting user input. */
export function buildCodexNativeInstructions(ctx: CodexAgentTurnPromptContext, operatorInstructions = '', learning: readonly string[] = []): CodexNativeInstructions {
  const guidance = ctx.profile?.role === 'quant-research' ? [buildAgentProfileBootstrap(ctx.profile, ctx), CODEX_DETACHED_NO_INTERACTIVE_PROMPT_DIRECTIVE].join('\n\n') : ctx.toolsEnabled === false ? CODEX_DETACHED_NO_INTERACTIVE_PROMPT_DIRECTIVE : buildCodexAgentTurnPrompt('', {
    agentId: ctx.agentId,
    toolsEnabled: ctx.toolsEnabled,
    messageTemplate: ctx.messageTemplate,
    messageTemplateVars: ctx.messageTemplateVars,
    profile: ctx.profile,
    profileBootstrap: true,
    legacyPreamble: ctx.legacyPreamble,
  })
  const native = operatorInstructions ? `${operatorInstructions}\n\n${guidance}` : guidance
  // Config can already include an installed block. Never duplicate it on resume.
  // Tool-disabled and restricted profiles retain only their existing policy.
  const append = ctx.toolsEnabled !== false && ctx.profile?.role !== 'quant-research'
    && ctx.profile?.role !== 'research-results'
    ? learning.filter(layer => !native.includes(layer.trim())).join('\n') : ''
  const developerInstructions = append ? native + '\n\n' + append : native
  return { developerInstructions, revision: createHash('sha256').update(developerInstructions).digest('hex') }
}

/** Read effective project configuration; never replace operator instructions with the fleet policy alone. */
export async function resolveCodexNativeInstructions(rpc: CodexInstructionRpc, cwd: string, ctx: CodexAgentTurnPromptContext, learning: readonly string[] = []): Promise<CodexNativeInstructions> {
  const response = await rpc('config/read', { cwd, includeLayers: false })
  if (!response?.config || typeof response.config !== 'object') throw new Error('codex_operator_config_missing')
  const operator = response.config.developer_instructions
  if (operator != null && typeof operator !== 'string') throw new Error('codex_operator_instructions_invalid')
  return buildCodexNativeInstructions(ctx, operator ?? '', learning)
}

/** A loaded thread can ignore resume overrides; permit it only with a matching native-policy record. */
export function codexResumePolicyKnown(status: unknown, threadId: string, recordedThreadId?: string): boolean {
  return status === 'notLoaded' || (!!recordedThreadId && recordedThreadId === threadId)
}

/** Carry the draft only when the follow-up cannot see the original assistant message. */
export function buildCodexLateInboxPrompt(ctx: { threadId: string; draftThreadId: string; draft: string; inbox: string }): string {
  return [
    'Late A2A peer inbox messages arrived after your previous draft.',
    'Review the late messages, especially correlated worker accepted/completed replies or plain worker verdicts.',
    'If they answer the requested coordination task, update the final response to reflect them. Otherwise preserve the original result and mention the late messages only if relevant.',
    ctx.inbox,
    ...(ctx.threadId === ctx.draftThreadId && ctx.draftThreadId ? [] : [`Previous draft:\n${ctx.draft || '(empty)'}`]),
  ].join('\n\n')
}
