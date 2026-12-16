import { z } from 'zod'
import type { TunnelPolicy } from './tunnel_policy.ts'

/** A signed grant follows the registered dev bus, including future peers. */
export const companionFleetScopeSchema = z.strictObject({
  mode: z.literal('registered-dev-fleet'), deployment_id: z.literal('dev'), bus_id: z.string().min(1),
})
export const fleetPeerId = z.string().regex(/^[a-z0-9-]{1,64}$/)

export function hasFleetScope(policy: TunnelPolicy): boolean {
  return policy.peer_scope?.mode === 'registered-dev-fleet'
    && policy.peer_scope.deployment_id === policy.deployment_id && policy.peer_scope.bus_id === policy.bus_id
}

export function peerArgument(policy: TunnelPolicy): z.ZodType<string> {
  return hasFleetScope(policy) ? fleetPeerId : z.enum(policy.peer_ids as [string, ...string[]])
}

/** This schema follows the native inbox. All operations bind to the authenticated peer. */
export function companionInboxArguments(policy: TunnelPolicy): z.ZodType {
  return z.strictObject({
    action: z.enum(['list', 'read', 'ack', 'wait']), id: z.string().min(1).max(128).optional(),
    handled: z.boolean().optional(), from: fleetPeerId.optional(), type: z.enum(['msg', 'request', 'reply']).optional(),
    corr: z.string().min(1).max(128).optional(), thread: z.string().max(128).optional(),
    since: z.string().refine(value => Number.isFinite(Date.parse(value))).optional(),
    schema: z.string().min(1).max(128).optional(), job_id: z.string().min(1).max(128).optional(),
    contains: z.string().min(1).max(512).optional(),
    timeout_ms: z.number().int().positive().max(Math.min(600000, policy.limits.call_timeout_ms)).optional(),
    poll_ms: z.number().int().min(25).max(5000).optional(),
    limit: z.number().int().min(1).max(Math.min(200, policy.limits.max_list_items)).optional(), cursor: z.string().optional(),
  }).superRefine((args, ctx) => {
    if ((args.action === 'read' || args.action === 'ack') && !args.id
      || args.action === 'wait' && args.cursor) ctx.addIssue({ code: 'custom', message: 'invalid inbox operation' })
  })
}
