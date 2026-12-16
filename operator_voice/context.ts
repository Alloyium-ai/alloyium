import { bearer, boundedFetch } from './http.ts'
import { operatorPolicy, VoiceError, type PolicyReader } from './policy.ts'

/** Only read work items and approved Brain context; ticket mutation is outside this voice contract. */
export class VoiceContext {
  constructor(readonly read: PolicyReader, readonly fetcher: typeof fetch = fetch) {}
  async task(operator: string, task: number): Promise<Record<string, unknown>> {
    if (!Number.isSafeInteger(task) || task <= 0) throw new VoiceError('voice_task_invalid')
    const policy = await this.read()
    const settings = policy.context
    const { body } = await boundedFetch(settings.taskboardUrl.replace(/\/$/, '') + '/api/tasks/' + task, { headers: await bearer(settings.taskboardTokenFile) }, settings.timeoutMs, settings.maxResultBytes, this.fetcher)
    const result = JSON.parse(new TextDecoder().decode(body))
    if (result.id !== task || !operatorPolicy(policy, operator).allowedProjects.includes(result.project_id)) throw new VoiceError('voice_project_scope_denied')
    return { id: result.id, project_id: result.project_id, title: result.title, status: result.status, description: result.description }
  }
  async memory(operator: string, query: string, signal?: AbortSignal): Promise<unknown> {
    const policy = await this.read()
    operatorPolicy(policy, operator)
    if (!query.trim() || Buffer.byteLength(query) > policy.limits.maxTextBytes) throw new VoiceError('voice_query_invalid')
    const settings = policy.context
    const { body } = await boundedFetch(settings.brainUrl.replace(/\/$/, '') + '/api/search', { method: 'POST', headers: { ...await bearer(settings.brainTokenFile), 'Content-Type': 'application/json' }, body: JSON.stringify({ q: query, source_id: settings.brainSource, environments: settings.brainEnvironments, mode: 'fts', limit: settings.maxResults }), signal }, settings.timeoutMs, settings.maxResultBytes, this.fetcher)
    return JSON.parse(new TextDecoder().decode(body))
  }
}
