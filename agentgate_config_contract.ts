// SPDX-License-Identifier: AGPL-3.0-only
import { z } from 'zod'
export const SUBJECT = 'agentgate-control'
export const TARGET = 'service:agentgate'
export const SETTINGS_KEY = 'agentgate.control.settings'
export const DEPLOYMENT_KEY = 'agentgate.control.deployment'
// This package repository is a trust identity, not an operational override.
export const CONTROL_IMAGE_REPOSITORY = 'forge.example.invalid/sample-owner/alloyium-policy-control'
const origin = z.url().refine(value => { const u = new URL(value); return u.protocol === 'https:' && !u.username && !u.password && !u.search && !u.hash && (!u.pathname || u.pathname === '/') })
const issuer = z.url().refine(value => { const u = new URL(value); return u.protocol === 'https:' && !u.username && !u.password && !u.search && !u.hash })
export const settingsSchema = z.strictObject({
  schema: z.literal('agentgate.control.settings.v1'), public_url: origin,
  oidc_issuer: issuer, oidc_client_id: z.string().min(1).max(128),
  group_roles: z.record(z.string().min(1).max(128), z.array(z.enum(['viewer', 'auditor', 'editor', 'approver', 'admin'])).min(1).max(5)).refine(value => Object.keys(value).length <= 64),
  listen: z.string().regex(/^(127\.0\.0\.1|0\.0\.0\.0):[1-9][0-9]{0,4}$/).refine(value => Number(value.split(':')[1]) <= 65535),
  session_seconds: z.number().int().min(60).max(3600),
})
export const deploymentSchema = z.strictObject({
  schema: z.literal('agentgate.control.deployment.v1'),
  image_artifact: z.literal('agentgate-control-image'),
  host_bind: z.string().regex(/^(127\.0\.0\.1)$/),
  host_port: z.number().int().min(1024).max(65535),
  volume_name: z.string().regex(/^agentgate-[a-z0-9-]{1,48}$/),
})
export type Settings = z.infer<typeof settingsSchema>


