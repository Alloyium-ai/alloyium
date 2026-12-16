import { z } from 'zod'
import { CODEX_THINKING_LEVELS } from '../codex/codex_thinking_levels.ts'

// Counts must fit JavaScript integers; its timers use signed 32-bit milliseconds.
const count = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
const milliseconds = z.number().int().positive().max(2 ** 31 - 1)
const cwdLeaseTtl = milliseconds.min(1000)
export const workerCwdLeaseTtlSchema = cwdLeaseTtl.default(60000)
// Notifications held for one thread while its turn/start response is pending. The window is one RPC round trip.
const turnRouteBufferMax = z.number().int().min(1).max(65536)
export const codexTurnRouteBufferMaxSchema = turnRouteBufferMax.default(1024)
// At most one dropped-notification log line per interval; the counters keep every drop.
const turnRouteDropLogInterval = milliseconds.min(1000)
export const codexTurnRouteDropLogIntervalSchema = turnRouteDropLogInterval.default(60000)
const seconds = z.number().positive().max((2 ** 31 - 1) / 1000)
// Model and effort names are single-line CLI protocol arguments.
const name = z.string().trim().min(1).regex(/^[^\r\n\0]+$/)
const common = { maxBytes: count, turnTimeoutMs: milliseconds, model: name, effort: name }
export const codexWorkerCapacityLimitSchema = z.number().int().min(1).max(8)
export const codexWorkerSettingsSchema = z.object({
  kind: z.literal('codex'), ...common, effort: z.enum(CODEX_THINKING_LEVELS),
  maxActive: codexWorkerCapacityLimitSchema.optional(),
  maxQueue: codexWorkerCapacityLimitSchema.optional(),
  // First runtime-failure backoff; worker_recovery_policy.ts withErrorBackoffBase applies its bounds.
  errorRecoveryBackoffMs: milliseconds.optional(),
  cwdLeaseTtlMs: cwdLeaseTtl.optional(),
  turnRouteBufferMax: turnRouteBufferMax.optional(),
  turnRouteDropLogIntervalMs: turnRouteDropLogInterval.optional(),
  credentialRevision: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER).optional(),
  // Utilization percentages are defined on the closed mathematical interval [0,100].
  budgetMaxPct: z.number().min(0).max(100),
  mcpStartupTimeoutSeconds: seconds,
  mcpToolTimeoutSeconds: seconds,
  ultraLimits: z.object({ maxThreads: count, maxDepth: count, jobMaxRuntimeSeconds: count, maxTurnTimeoutMs: milliseconds }).strict(),
}).strict().refine(value => value.effort !== 'ultra' || value.turnTimeoutMs <= value.ultraLimits.maxTurnTimeoutMs)
export const claudeWorkerSettingsSchema = z.object({
  kind: z.literal('claude'), ...common,
  pool: count, sessionMaxTurns: count, threadMaxTurns: count,
  maxActive: count, maxThreads: count, spawnLivenessMs: milliseconds,
}).strict()
export const workerSettingsSchema = z.union([codexWorkerSettingsSchema, claudeWorkerSettingsSchema])
export type CodexWorkerSettings = z.infer<typeof codexWorkerSettingsSchema>
export type ClaudeWorkerSettings = z.infer<typeof claudeWorkerSettingsSchema>

/** Translate validated live limits into the app-server's per-thread config protocol. */
export function codexWorkerThreadConfig(settings: CodexWorkerSettings) {
  const value = codexWorkerSettingsSchema.parse(settings)
  return {
    // a2a_tools is the enrolled shared-core MCP server's protocol name.
    mcp_servers: { a2a_tools: { startup_timeout_sec: value.mcpStartupTimeoutSeconds, tool_timeout_sec: value.mcpToolTimeoutSeconds } },
    model_reasoning_effort: value.effort,
    ...(value.effort === 'ultra' ? { agents: { max_threads: value.ultraLimits.maxThreads, max_depth: value.ultraLimits.maxDepth,
      job_max_runtime_seconds: value.ultraLimits.jobMaxRuntimeSeconds } } : {}),
  }
}

/** Omitted signed limits retain serial admission. */
export function codexWorkerCapacity(settings: CodexWorkerSettings) {
  const value = codexWorkerSettingsSchema.parse(settings)
  return { maxActive: value.maxActive ?? 1, maxQueue: value.maxQueue ?? 1 }
}

/** Live notification routing limits; omitted signed values use the schema defaults. */
export function codexTurnRouteLimits(settings?: Pick<CodexWorkerSettings, 'turnRouteBufferMax' | 'turnRouteDropLogIntervalMs'>) {
  return {
    bufferMax: codexTurnRouteBufferMaxSchema.parse(settings?.turnRouteBufferMax),
    dropLogIntervalMs: codexTurnRouteDropLogIntervalSchema.parse(settings?.turnRouteDropLogIntervalMs),
  }
}
