import { z } from 'zod'

// This namespace is a protocol boundary. The caller never selects a Vault path.
export const JOB_SITE_NAMESPACE = 'alloyium-dev/chatgpt/companion/job-sites'
export const JOB_SITE_TOOLS = ['a2a_job_site_generate_store', 'a2a_job_site_store_received', 'a2a_job_site_retrieve'] as const
export type JobSiteTool = typeof JOB_SITE_TOOLS[number]
const reference = z.array(z.string().regex(/^[A-Za-z0-9_.-]+$/).refine(part => part !== '.' && part !== '..')).min(1).max(32)
const positive = z.number().int().positive().max(2_147_483_647)
export const jobSitePolicySchema = z.strictObject({
  approval_mode: z.enum(['disabled', 'delegation', 'receipt']),
  owner_peer_id: z.string().regex(/^companion-[a-z0-9-]+-[1-9][0-9]*$/),
  delegation_actor: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/).nullable(),
  vault_origin: z.string().refine(value => {
    try { const url = new URL(value); return url.protocol === 'https:' && url.origin === value && !url.username && !url.password } catch { return false }
  }),
  access_ref: reference, locator_ref: reference,
  locator_fingerprint: z.string().regex(/^(?:[a-f0-9]{2}:){31}[a-f0-9]{2}$/),
  timeout_ms: positive, max_response_bytes: positive.max(1024 * 1024),
}).refine(value => JSON.stringify(value.access_ref) !== JSON.stringify(value.locator_ref)
  && value.access_ref[0] !== 'opt' && value.locator_ref[0] !== 'opt'
  && value.access_ref[0] !== 'tmp' && value.locator_ref[0] !== 'tmp'
  && (value.approval_mode === 'delegation' ? value.delegation_actor !== null : value.delegation_actor === null))
export type JobSitePolicy = z.infer<typeof jobSitePolicySchema>
export function isJobSiteTool(name: string): name is JobSiteTool { return (JOB_SITE_TOOLS as readonly string[]).includes(name) }
export function isJobSiteWrite(name: string): boolean { return isJobSiteTool(name) && name !== 'a2a_job_site_retrieve' }
export function privateReference(parts: string[]): string { return `/${parts.join('/')}` }

/** Keep case-sensitive account identifiers stable and refuse lossy site normalization. */
export const accountId = z.string().min(1).max(256).refine(value => value === value.trim()
  && value === value.normalize('NFC') && !/[\p{Cc}\p{Cf}\p{Cs}]/u.test(value))
export const siteOrigin = z.string().max(512).refine(value => {
  try {
    const url = new URL(value)
    return url.protocol === 'https:' && !url.username && !url.password && !url.search && !url.hash
      && url.pathname === '/' && /^https:\/\/[^/?#\s]+\/?$/i.test(value)
      && !/[\p{Cc}\p{Cf}\p{Cs}\\]/u.test(value) && value === value.trim()
  } catch { return false }
})
export const opaqueVersion = z.string().regex(/^(?:[a-f0-9]{2}:){31}[a-f0-9]{2}$/)
export const loginValue = z.string().min(1).max(1024).refine(value => !/[\p{Cc}\p{Cs}]/u.test(value))
export const generationConstraints = z.strictObject({
  length: z.number().int().min(20).max(128).default(32),
  alphabet: z.string().min(2).max(94).regex(/^[!-~]+$/).refine(value => new Set(value).size === value.length)
    .default('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!#$%&()*+,-./:;<=>?@[]^_{|}~'),
}).refine(value => value.length * Math.log2(value.alphabet.length) >= 128)
const identity = { site: siteOrigin, account: accountId }
export function jobSiteArguments(name: JobSiteTool): z.ZodType {
  if (name === 'a2a_job_site_retrieve') return z.strictObject({ ...identity,
    fields: z.array(z.enum(['username', 'password'])).min(1).max(2).refine(fields => new Set(fields).size === fields.length) })
  const write = { ...identity, username: loginValue, expected_version: opaqueVersion.optional() }
  return name === 'a2a_job_site_store_received'
    ? z.strictObject({ ...write, password: loginValue })
    : z.strictObject({ ...write, constraints: generationConstraints.optional() })
}
