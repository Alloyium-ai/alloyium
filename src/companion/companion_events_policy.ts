import { z } from 'zod'

const duration = z.number().int().positive().max(2147483647)
const bytes = z.number().int().positive().max(Number.MAX_SAFE_INTEGER)
export const MCP_EVENT_MAX_BYTES = 262144 // ChatGPT limits each complete event to 256 KiB.
export type EventMutationControl = { signal?: AbortSignal; onCommit?(): void }
export const COMPANION_INBOUND_EVENT = 'a2a.message.received'
export const companionEventsPolicySchema = z.strictObject({
  names: z.array(z.literal(COMPANION_INBOUND_EVENT)).min(1),
  default_ttl_ms: duration, min_ttl_ms: duration, max_ttl_ms: duration, allow_no_expiry: z.boolean(),
  verification_cache_ms: duration, rotation_ms: duration, poll_ms: duration, timeout_ms: duration,
  max_attempts: z.number().int().positive(), retry_min_ms: duration, retry_max_ms: duration,
  preview_max_bytes: bytes.max(MCP_EVENT_MAX_BYTES), callback_response_max_bytes: bytes,
  resolver_url: z.url().refine(value => { const url = new URL(value); return url.protocol === 'https:' && !url.username && !url.password && !url.hash }),
}).superRefine((policy, ctx) => {
  if (policy.min_ttl_ms > policy.default_ttl_ms || policy.default_ttl_ms > policy.max_ttl_ms
    || policy.retry_min_ms > policy.retry_max_ms || new Set(policy.names).size !== policy.names.length)
    ctx.addIssue({ code: 'custom', message: 'invalid event limits' })
})
export type CompanionEventsPolicy = z.infer<typeof companionEventsPolicySchema>
export const eventFiltersSchema = z.strictObject({
  from: z.string().regex(/^[a-z0-9-]{1,64}$/).optional(), type: z.enum(['msg', 'request', 'reply']).optional(),
  corr: z.string().min(1).max(128).optional(), thread: z.string().max(128).optional(),
  schema: z.string().min(1).max(128).optional(), job_id: z.string().min(1).max(128).optional(),
})
const destination = z.strictObject({ mode: z.literal('webhook'), url: z.string().url() })
export const eventSubscribeSchema = z.strictObject({
  name: z.literal(COMPANION_INBOUND_EVENT), arguments: eventFiltersSchema.default({}),
  delivery: destination.extend({ secret: z.string() }), cursor: z.string().nullable().optional(),
  ttlMs: z.number().int().positive().nullable().optional(),
})
export const eventUnsubscribeSchema = z.strictObject({
  name: z.literal(COMPANION_INBOUND_EVENT), arguments: eventFiltersSchema.default({}), delivery: destination,
})
export const eventPayloadSchema = {
  type: 'object', properties: {
    id: { type: 'string' }, from: { type: 'string' }, to: { type: 'string' }, type: { enum: ['msg', 'request', 'reply'] },
    ts: { type: 'string' }, body: { type: 'string' }, corr: { type: ['string', 'null'] }, thread: { type: ['string', 'null'] },
    body_truncated: { type: 'boolean' }, read_tool: { type: 'string' },
  }, required: ['id', 'from', 'to', 'type', 'ts', 'body', 'corr', 'thread'], additionalProperties: false,
}
