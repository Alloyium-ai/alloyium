import { validCodexEffort, validCodexModel } from '../codex/codex_fleet_defaults.ts'
import { CODEX_THINKING_LEVELS } from '../codex/codex_thinking_levels.ts'

export type OneshotExecutionOverride = { backend?: 'codex' | 'pi'; model?: string; effort?: string; endpoint?: string }

export function parseOneshotExecutionOverride(value: unknown): OneshotExecutionOverride {
  if (value == null) return {}
  if (typeof value !== 'object' || Array.isArray(value)) throw Error('oneshot_execution_override_invalid')
  const result: Record<string, string> = {}
  for (const [key, field] of Object.entries(value)) {
    if (!['backend', 'model', 'effort', 'endpoint'].includes(key) || !validCodexModel(field)) {
      throw Error('oneshot_execution_override_invalid')
    }
    result[key] = field
  }
  if (result.backend && !['codex', 'pi'].includes(result.backend)) throw Error('oneshot_execution_backend_invalid')
  if (result.effort && !validCodexEffort(result.effort)) throw Error('oneshot_execution_effort_invalid')
  return result as OneshotExecutionOverride
}

export const ticketDevelopmentProperties = {
  development_mode: { type: 'string', enum: ['queued', 'self'], description: 'Use self when the assigned agent is already developing this ticket.' },
  execution: {
    type: ['object', 'null'], additionalProperties: false,
    description: 'Requested developer execution settings. Null restores the configured defaults.',
    properties: {
      backend: { type: 'string', enum: ['codex', 'pi'] },
      model: { type: 'string', minLength: 1, maxLength: 128 },
      effort: { type: 'string', enum: [...CODEX_THINKING_LEVELS] },
      endpoint: { type: 'string', minLength: 1, maxLength: 128, description: 'Enrolled endpoint identifier for local inference.' },
    },
  },
}

/** Pick only the supported development fields. Omission preserves existing settings on PATCH. */
export function ticketDevelopmentFields(input: Record<string, unknown>) {
  const fields: { development_mode?: 'queued' | 'self'; execution?: OneshotExecutionOverride | null } = {}
  if ('development_mode' in input) {
    if (input.development_mode !== 'queued' && input.development_mode !== 'self') return null
    fields.development_mode = input.development_mode
  }
  if ('execution' in input) {
    try {
      fields.execution = input.execution === null ? null : parseOneshotExecutionOverride(input.execution)
    } catch {
      return null
    }
  }
  return fields
}

/** Older Taskboard APIs may accept the write but discard unknown fields. */
export function confirmsDevelopmentFields(requested: NonNullable<ReturnType<typeof ticketDevelopmentFields>>, stored: unknown): boolean {
  if (!Object.keys(requested).length) return true
  if (!stored || typeof stored !== 'object') return false
  const task = stored as Record<string, unknown>
  if (requested.development_mode !== undefined && requested.development_mode !== task.development_mode) return false
  if (requested.execution === undefined) return true
  if (requested.execution === null) return task.execution === null
  const profile = task.execution
  return !!profile && typeof profile === 'object' && !Array.isArray(profile)
    && Object.entries(requested.execution).every(([key, value]) => (profile as Record<string, unknown>)[key] === value)
}
