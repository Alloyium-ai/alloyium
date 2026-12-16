import { z } from 'zod'

// Enrollment suffix and schema tag are wire-protocol invariants in the existing
// configured public-key namespace. They never select an operational Redis host.
export const PUBLIC_VERIFICATION_HISTORY_SUFFIX = ':verification-history'
const publicKey = z.string().refine(value => {
  const bytes = Buffer.from(value, 'base64')
  // RFC 8032 Ed25519 raw public keys contain exactly 32 bytes.
  return bytes.length === 32 && bytes.toString('base64') === value
})
// JavaScript timeout values use signed 32-bit milliseconds.
export const publicVerificationTimeoutSchema = z.number().int().positive().max(2 ** 31 - 1)
const publicationBoundary = z.object({
  stream: z.string().min(1), created: z.iso.datetime(),
  // JS/nats.js represent stream sequence numbers as safe integers.
  lastSequence: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
}).strict()
const identity = z.object({ version: z.uuid(), publicKey, publishedAfter: publicationBoundary.optional() }).strict()
export const publicVerificationHistorySchema = z.object({
  schema: z.literal('alloyium.a2a.verification-history.v1'),
  current: identity,
  previous: z.array(identity.extend(publicationBoundary.shape).strict()),
}).strict().refine(value => new Set([value.current.version, ...value.previous.map(key => key.version)]).size === value.previous.length + 1)
export type PublicVerificationHistory = z.infer<typeof publicVerificationHistorySchema>

/** Transport-owned metadata, never fields supplied by a signed envelope. */
export type InboundPublication = { stream: string; sequence: number }
