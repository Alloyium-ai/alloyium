// Private integration seam. Only an authenticated, explicitly paired owner may copy
// a whole personal page into a private workspace draft. No fleet-wide broadcast.
import { dispatchBrainTool } from '../knowledge/brain_dispatch.ts'
import { parseSkillRef, isReservedCategory, skillSlug } from '../knowledge/skill_namespace.ts'
import type { ToolCall } from '../../enterprise/src/compute.ts'
import type { BrainTools, SkillCaller } from '../knowledge/brain_tools.ts'

type Binding = {
  caller: SkillCaller
  category: string
  // Revalidate the installation, registered agent, human owner and task at each boundary.
  authorize: (operation: string, resource: string) => Promise<boolean>
}
type Destination = (draft: { kind: 'skill'; title: string; body: string; refs: string[] }) => Promise<unknown>

export async function copyPersonalPage(
  brain: Pick<BrainTools, 'callTool'>,
  binding: Binding,
  ref: string,
  expectedBodyEtag: string,
  savePrivate: Destination,
) {
  const parsed = parseSkillRef(ref, 80)
  if (!parsed.ok || parsed.value.category !== binding.category ||
      isReservedCategory(binding.category) || !expectedBodyEtag ||
      !await binding.authorize('private.manage_own', ref)) throw new Error('unavailable')
  const result = await dispatchBrainTool(brain, undefined, binding.caller, 'a2a_skill_get', { name: ref }, 'enterprise')
  if (result.isError || result.content?.[0]?.type !== 'text') throw new Error('unavailable')
  const page = JSON.parse(result.content[0].text)
  if (page.ok !== true || page.ref !== ref || page.owner !== binding.category ||
      page.body_etag !== expectedBodyEtag || page.slug !== skillSlug(parsed.value) ||
      typeof page.body !== 'string' || !page.body || page.truncated ||
      !await binding.authorize('private.manage_own', ref)) throw new Error('unavailable')
  return savePrivate({kind:'skill', title:parsed.value.name, body:page.body, refs:[]})
}

// The broker supplies a task-specific callback. Provider authorization must still
// succeed. Only the two projected read paths are reachable through this adapter.
export function taskboardReader(binding: Binding, call: ToolCall): ToolCall {
  return async (tool, args) => {
    const epic = tool === 'a2a_taskboard_epic_tasks'
    if (!epic && tool !== 'a2a_taskboard_get_task_dependencies') throw new Error('unavailable')
    const ids = epic ? [args.project_id, args.epic_id] : [args.task_id]
    if (!ids.every(n => Number.isSafeInteger(n) && n > 0)) throw new Error('unavailable')
    const resource = ids.join('/')
    if (!await binding.authorize(tool, resource)) throw new Error('unavailable')
    const data = await call(tool, epic
      ? {project_id:ids[0], epic_id:ids[1], limit:50}
      : {task_id:ids[0], limit:50, offset:0})
    if (!await binding.authorize(tool, resource)) throw new Error('unavailable')
    return data
  }
}
