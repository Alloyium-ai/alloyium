// One brain-tool dispatch for the three MCP surfaces (a2a_core.ts, mcp_session.ts, webhook.ts).
//
// It passes the authenticated session identity to BrainTools and announces a saved skill on the
// bus. Only a save in the curated `fleet` category may be global (decision D4, design section 8);
// the event takes the tags that the tool stored, not the tags the model sent.
import type { BrainTools, SkillCaller } from './brain_tools.ts'
import { FLEET_CATEGORY } from './skill_namespace.ts'

type ToolResult = Awaited<ReturnType<BrainTools['callTool']>>

export type SkillBroadcastInput = {
  name: string
  slug: string
  source: string
  backend?: string
  body: string
  tags: string[]
  globalEligible: boolean
}

export type SkillBroadcaster = {
  broadcastSkillCreated?: (input: SkillBroadcastInput) => Promise<{ ok: boolean; error?: string }>
}

/** The bus event input for one successful a2a_skill_save, or undefined when nothing was written. */
export function skillBroadcastInput(result: ToolResult, args: Record<string, any>): SkillBroadcastInput | undefined {
  if (result.isError) return undefined
  let out: any
  try { out = JSON.parse(result.content?.[0]?.text ?? '') } catch { return undefined }
  if (out?.ok !== true || out.unchanged === true) return undefined
  if (typeof out.name !== 'string' || typeof out.slug !== 'string' || typeof out.source !== 'string') return undefined
  return {
    name: out.name,
    slug: out.slug,
    source: out.source,
    backend: typeof out.backend === 'string' ? out.backend : undefined,
    body: typeof args.body === 'string' ? args.body : '',
    tags: Array.isArray(out.tags) ? out.tags.filter((tag: unknown): tag is string => typeof tag === 'string') : [],
    globalEligible: out.owner === FLEET_CATEGORY,
  }
}

/**
 * Run one brain tool for an authenticated caller. A skill broadcast runs in the background and
 * its failure is logged; it never changes the tool result.
 */
export async function dispatchBrainTool(
  brain: Pick<BrainTools, 'callTool'>,
  channel: SkillBroadcaster | undefined,
  caller: SkillCaller | undefined,
  name: string,
  args: Record<string, any>,
  label: string,
): Promise<ToolResult> {
  const res = await brain.callTool(name, args, caller)
  if (name !== 'a2a_skill_save' || typeof channel?.broadcastSkillCreated !== 'function') return res
  const input = skillBroadcastInput(res, args)
  if (!input) return res
  void channel.broadcastSkillCreated(input).then(
    (b) => { if (!b?.ok) console.error(`[${label}] skill broadcast failed`, b?.error) },
    (e) => console.error(`[${label}] skill broadcast wiring error`, e),
  )
  return res
}
