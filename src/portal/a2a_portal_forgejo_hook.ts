// a2a_portal_forgejo_hook.ts — receive Forgejo webhooks and hand each event to the A2A agent that
// asked for the work that repo/PR/commit belongs to.
//
// PURE module: no import-time side effects, no socket, no listener. Safe to import from `bun test`.
// The portal owns the HTTP route (`POST /api/hooks/forgejo`) and hands the raw delivery here, so the
// signature rule, the event filter, the recipient resolution and the dedupe are testable without a
// bus, a listener or a Forgejo instance.
//
// Why a receiver at all (ticket 13577, spec B): Forgejo 11.0.1+gitea-1.22.0 has no dedicated
// review-verdict webhook event. A review that runs as a one-shot job therefore reports its outcome
// through the terminal-event relay (a2a_portal_oneshot_relay.ts) and nothing else, and a requester
// that wanted to know what happened to its PR afterwards had to poll. A Forgejo `custom` hook POSTs
// the PR event here instead, and the PR event that names the reviewed head stands in for the verdict
// event that does not exist. See "The pull_request + head-match verdict derivation" below.
//
// Trust model, stated plainly:
//   Actor              — Forgejo's webhook delivery. There is no session, no cookie and no API token
//                        on this endpoint; the delivery's own HMAC-SHA256 signature IS the credential.
//   Source of truth    — the hook secret (a file the host mounts in, or the operator's env fallback),
//                        compared against the signature over the exact bytes that arrived.
//   Scope              — one event, relayed as one direct A2A `msg` to ONE recipient that must be a
//                        known A2A agent id. Nothing here writes a Forgejo resource, reads a repo, or
//                        accepts an identity the payload claims for itself beyond the recipient routing
//                        hint below.
//   Fail closed        — no secret configured, no signature, wrong signature, malformed envelope: every
//                        one is refused before the payload is parsed, so an unsigned POST can never
//                        reach an agent's inbox.
//
// Adoption boundary (Rule 4, one atomic revision per work unit): ONE webhook delivery is the work
// unit. At its boundary `handleDelivery` reads the hook secret from the provider (which re-reads the
// secret file per delivery inside the configured cache window) and reads every bound that delivery
// needs from the settings the portal pinned at boot. Nothing about a delivery is cached across
// deliveries except two bounded, TTL-expiring lookup structures: the secret cache and the requester
// index. A rotated secret file therefore takes effect on the next delivery with no restart and no
// rebuild — a rotated secret is an urgent value, read on every use, and it does not wait for any
// boundary.
//
// Urgent-update class (Rule 4): the secret. It is read at the start of every delivery, so a rotation
// (or removing the secret entirely) applies to the very next delivery: with no secret every delivery is
// refused, so a consumer never relies on a pass granted under a looser configuration. The numeric
// bounds are boot-time settings, like every other portal tunable this module sits beside; the portal
// has no live-config plane for its own knobs (follow-up, pre-existing).

import { createHmac, timingSafeEqual } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import {
  ONESHOT_RELAY_MESSAGE_TYPE,
  ONESHOT_RELAY_SENT_SUFFIX,
  ONESHOT_RELAY_SENT_TTL_SEC,
  type KnownAgentIds,
  type OneShotRelaySendArgs,
} from './a2a_portal_oneshot_relay.ts'
import { DEFAULT_ONESHOT_PREFIX, type OneShotRedis } from './a2a_portal_queue.ts'

/* ── Protocol constants (true invariants: wire names and formats, fixed by ticket 13577) ── */

/** The route the portal serves the hook on. Forgejo's `custom` hook Payload URL ends here. */
export const FORGEJO_HOOK_PATH = '/api/hooks/forgejo'

/** The event-name header Forgejo sends. */
export const FORGEJO_HOOK_EVENT_HEADER = 'x-forgejo-event'

/** The signature header Forgejo sends: an HMAC-SHA256 hex digest of the raw request body. */
export const FORGEJO_HOOK_SIGNATURE_HEADER = 'x-forgejo-signature'

/** The event types this receiver relays. Anything else is acknowledged and dropped (see below). */
export const FORGEJO_HOOK_EVENTS = ['pull_request', 'pull_request_comment', 'actions'] as const

/** The schema tag the relayed message body carries, fixed by ticket 13577. */
export const FORGEJO_EVENT_SCHEMA = 'forgejo.event.v1'

/**
 * The member prefix this receiver uses inside the terminal-event relay's own dedupe set.
 *
 * The hook and the relay share `oneshot:a2arelay:sent`. A hook member could otherwise collide with a
 * job's `<id>#<status>` member, so every hook member carries this namespace and a `#` separator, which
 * a queue job id never starts with.
 */
export const FORGEJO_HOOK_SENT_NAMESPACE = 'forgejo'

/**
 * The signature forms the receiver parses: Forgejo sends a bare hex digest, the GitHub-compatible form
 * carries a `sha256=` prefix. Anything else is refused: this is a format, not a value, so there is no
 * "best guess" that keeps the endpoint honest.
 */
const SIGNATURE_HEX_RE = /^[0-9a-f]{64}$/i
const SIGNATURE_PREFIX_RE = /^sha256=/i

/** A repo slug: `owner/name`, the form `repository.full_name` carries. */
const MAX_FIELD_CHARS = 512

/* ── Bounds for every operator-tunable value (Rule 1: no operational value without a bound) ── */

export const DEFAULT_FORGEJO_HOOK_MAX_BODY_BYTES = 262_144
export const DEFAULT_FORGEJO_HOOK_MAX_ATTEMPTS = 3
export const DEFAULT_FORGEJO_HOOK_RETRY_BASE_MS = 500
export const DEFAULT_FORGEJO_HOOK_INDEX_TTL_MS = 21_600_000
export const DEFAULT_FORGEJO_HOOK_INDEX_MAX = 512
export const DEFAULT_FORGEJO_HOOK_SECRET_CACHE_MS = 60_000

/**
 * The lower bounds exist because a body cap below one Forgejo PR payload, an index that cannot hold a
 * handful of jobs, or a TTL that expires before the job it indexes finishes, all silently turn the
 * verdict routing back into "send everything to the default agent".
 */
export const MIN_FORGEJO_HOOK_MAX_BODY_BYTES = 1_024
export const MAX_FORGEJO_HOOK_MAX_BODY_BYTES = 8_388_608
export const MIN_FORGEJO_HOOK_MAX_ATTEMPTS = 1
export const MAX_FORGEJO_HOOK_MAX_ATTEMPTS = 10
export const MAX_FORGEJO_HOOK_RETRY_BASE_MS = 60_000
export const MIN_FORGEJO_HOOK_INDEX_TTL_MS = 1_000
export const MAX_FORGEJO_HOOK_INDEX_TTL_MS = 86_400_000
export const MIN_FORGEJO_HOOK_INDEX_MAX = 1
export const MAX_FORGEJO_HOOK_INDEX_MAX = 8_192
export const MAX_FORGEJO_HOOK_SECRET_CACHE_MS = 3_600_000

/**
 * The sum of the retry backoff a single delivery can spend at the worst-case bounds.
 *
 * Bounding the product, not just each factor, is what keeps one hostile-or-failing send path from
 * pinning a request handler: 9 retries at 60 s each is 45 minutes of sleeping inside one request, so
 * the retry budget is capped independently of `maxAttempts` and `retryBaseMs`.
 */
export const MAX_FORGEJO_HOOK_RETRY_BUDGET_MS = 120_000

/** The env knobs. Every value comes from configuration; none of them is a secret value by default. */
export const FORGEJO_HOOK_ENV = {
  /** Preferred secret source: a path to a file the host mounts into the container (Vault-issued). */
  secretFile: 'FORGEJO_WEBHOOK_SECRET_FILE',
  /** Fallback secret source: the value itself. Kept for local dev; the file form is preferred. */
  secret: 'FORGEJO_WEBHOOK_SECRET',
  /** Recipient for an event no tracked job owns. Empty means the portal's own agent id. */
  defaultAgent: 'FORGEJO_WEBHOOK_DEFAULT_AGENT',
  enabled: 'A2A_PORTAL_FORGEJO_HOOK_ENABLED',
  maxBodyBytes: 'A2A_PORTAL_FORGEJO_HOOK_MAX_BODY_BYTES',
  maxAttempts: 'A2A_PORTAL_FORGEJO_HOOK_MAX_ATTEMPTS',
  retryBaseMs: 'A2A_PORTAL_FORGEJO_HOOK_RETRY_BASE_MS',
  indexTtlMs: 'A2A_PORTAL_FORGEJO_HOOK_INDEX_TTL_MS',
  indexMax: 'A2A_PORTAL_FORGEJO_HOOK_INDEX_MAX',
  secretCacheMs: 'A2A_PORTAL_FORGEJO_HOOK_SECRET_CACHE_MS',
} as const

/* ── Result types ── */

/**
 * Every reason a delivery can end with. Each one is a fixed error code: a caller never sees a raw
 * exception message, and a log line never carries payload content (SR-10).
 *
 * `delivered`        — signed, parsed, relayed to one A2A agent.
 * `duplicate`        — this event was relayed before; acknowledged so Forgejo stops retrying.
 * `ignored_event`    — a well-formed event of a type outside FORGEJO_HOOK_EVENTS; acknowledged, not relayed.
 *                      (A hook switched off by configuration never gets here: the portal does not start
 *                      the receiver and its route answers 503 `forgejo_hook_not_started`.)
 * `no_secret`        — no secret is configured, so nothing can be verified: every delivery is refused.
 * `missing_signature`/`bad_signature_format`/`bad_signature` — the credential is absent, unparseable or wrong.
 * `missing_event`    — no event header: an envelope this protocol does not define.
 * `body_too_large`   — over the configured cap, refused before the body was read to the end.
 * `malformed_body`   — not JSON, or not an object.
 * `missing_repo`     — a signed payload with no repository slug; nothing can be routed without it.
 * `unknown_recipient`— the resolved recipient is not a known A2A agent id (or that lookup failed).
 * `send_failed`      — the A2A send stayed failed after the bounded retries.
 * `internal_error`   — a fault inside the receiver. Fixed code, no exception text: the message of an
 *                      internal error is not for Forgejo to read, and it must not be dressed up as a
 *                      caller's malformed input.
 */
export type ForgejoHookReason =
  | 'delivered'
  | 'duplicate'
  | 'ignored_event'
  | 'no_secret'
  | 'missing_signature'
  | 'bad_signature_format'
  | 'bad_signature'
  | 'missing_event'
  | 'bad_method'
  | 'body_too_large'
  | 'malformed_body'
  | 'missing_repo'
  | 'unknown_recipient'
  | 'send_failed'
  | 'internal_error'

/** What one delivery produced. `to` is set only when something was relayed. */
export type ForgejoHookResult = {
  ok: boolean
  status: number
  reason: ForgejoHookReason
  /** The event name as it arrived (lowercased), when an event header was present. */
  event?: string
  /** The A2A agent the event went to, when it went anywhere. */
  to?: string
  /** A fixed, redacted detail. Never a payload fragment, never a secret. */
  detail?: string
  /** True when this delivery matched a tracked review job's head, i.e. it is the verdict signal. */
  verdict: boolean
}

/** The HTTP envelope of one delivery, handed over by the portal's route. */
export type ForgejoHookDelivery = {
  method: string
  /** The `x-forgejo-event` header value, or null when absent. */
  headerEvent: string | null
  /** The `x-forgejo-signature` header value, or null when absent. */
  headerSignature: string | null
  /** The body exactly as it arrived, decoded as UTF-8 text. Never logged. */
  rawBody: string
}

/** The body of one relayed message: exactly the field set ticket 13577 specifies. */
export type ForgejoEventMessage = {
  schema: string
  event: string
  repo: string
  number: string
  state: string
  head: string
  actor: string
  ts: string
}

/**
 * The parts that identify which tracked job an event belongs to.
 *
 * `pr` is deliberately separate from the message's `number`: for a `pull_request` event they are the
 * same PR number, but a comment's `number` is the comment id while the routing key is
 * still the PR it was written on. Routing on `pr` and publishing `number` are two different jobs.
 */
export type ForgejoEventParts = {
  event: string
  repo: string
  pr: string
  head: string
  number: string
  state: string
  actor: string
}

/** The shape of one `JobRequesterIndex` record. */
export type JobRequesterRecord = {
  repo: string
  pr: string
  head: string
  requester: string
}

/** What {@link JobRequesterIndex} did with one remember() call. */
export type JobRequesterRememberOutcome = 'recorded' | 'replaced' | 'ignored_incomplete' | 'ignored_unknown_repo'

/** The operator-facing state of the receiver. It reports the secret's source, never its value. */
export type ForgejoHookStatus = {
  listening: boolean
  secret_configured: boolean
  secret_source: ForgejoSecretSource
  dedupe: boolean
  deliveries: number
  delivered: number
  duplicates: number
  ignored: number
  refused: number
  failed: number
  /** Deliveries that matched a tracked review job's head — the verdict signal count. */
  verdicts: number
  last_event: string
  last_to: string
  last_delivery_at: number
  last_error: string
  max_attempts: number
  max_body_bytes: number
  requester_index_size: number
}

/* ── The secret provider ── */

/** Where the current hook secret came from. A name, never a value. */
export type ForgejoSecretSource = 'file' | 'env' | 'none'

/**
 * The hook secret, read on every use.
 *
 * `read()` re-reads the secret file inside the cache window so a rotation applies without a restart
 * (Rule 4) and outside it immediately. A file that cannot be read is reported as `none`, never as a
 * stale success: a secret the portal cannot read is a secret that is not configured.
 */
export type ForgejoSecretProvider = {
  /** The current secret text, or '' when none is configured or readable. */
  read(): string
  /** Which source produced the value read last (or `none` before the first read). */
  source(): ForgejoSecretSource
}

/** Clamp to a bounded integer, falling back when the value is missing or not a number at all. */
/**
 * Read one bounded integer out of configuration.
 *
 * Args:
 *   raw: The configured value — a string from the environment, a number from a caller, or nothing.
 *   fallback: The documented default.
 *   min: The lowest value accepted.
 *   max: The highest value accepted.
 *
 * Returns:
 *   The value clamped to `[min, max]`, or `fallback` when it is absent, blank or not a number.
 *
 * A BLANK string means "not configured", and takes the documented default rather than `Number('')`,
 * which is 0 and would be clamped to `min`. The distinction matters: Compose passes an empty value
 * through when an operator sets `FOO=` in its env file, and a body cap that silently lands on its
 * minimum rejects every real payload while looking configured.
 */
function clampInt(raw: number | string | undefined, fallback: number, min: number, max: number): number {
  const text = typeof raw === 'number' ? String(raw) : (raw ?? '').trim()
  if (!text) return fallback
  const n = Number(text)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, Math.trunc(n)))
}

/** Wrap a log sink so a faulty sink can never break a delivery. */
function safeLogSink(sink: ForgejoHookOptions['log']): NonNullable<ForgejoHookOptions['log']> {
  if (!sink) return () => {}
  return (level, message, fields) => {
    try {
      sink(level, message, fields)
    } catch {
      // The sink is the receiver's error channel; there is nowhere louder to report a sink fault, and
      // losing a log line must never cost a delivery or turn a verified event into an unverified one.
    }
  }
}

/**
 * Build the hook secret provider from the portal's env.
 *
 * Args:
 *   env: The environment to read; defaults to `process.env`. Only two of its keys matter here, and
 *     neither is read for anything but a secret source.
 *   opts: `readFile` and `now` are injectable so tests never touch a real path or a real clock.
 *
 * Returns:
 *   A {@link ForgejoSecretProvider}. `FORGEJO_WEBHOOK_SECRET_FILE` wins over `FORGEJO_WEBHOOK_SECRET`
 *   so a Vault-issued, host-mounted file is the production path; the env value is the documented
 *   fallback for a developer box. A blank or whitespace-only value is "not configured", never a secret
 *   of `""` — an empty HMAC key would sign every delivery identically and silently accept the world.
 *
 * Side effects:
 *   Reads the secret file at most once per `A2A_PORTAL_FORGEJO_HOOK_SECRET_CACHE_MS` (0 re-reads on
 *   every delivery). The value is never logged, never returned in a status, never put in a child env.
 */
export function forgejoHookSecretProvider(
  env: Record<string, string | undefined> = process.env,
  opts: {
    readFile?: (path: string) => string | null
    now?: () => number
    cacheMs?: number
  } = {},
): ForgejoSecretProvider {
  const file = (env[FORGEJO_HOOK_ENV.secretFile] ?? '').trim()
  const inline = (env[FORGEJO_HOOK_ENV.secret] ?? '').trim()
  const cacheMs = clampInt(opts.cacheMs ?? env[FORGEJO_HOOK_ENV.secretCacheMs], DEFAULT_FORGEJO_HOOK_SECRET_CACHE_MS, 0, MAX_FORGEJO_HOOK_SECRET_CACHE_MS)
  const now = opts.now ?? (() => Date.now())
  const read = opts.readFile ?? readFileText
  let cached = ''
  let cachedAt = 0
  let have = false
  let current: ForgejoSecretSource = 'none'
  // A reader that throws is a missing secret, never a delivery that fails inside the receiver: the
  // secret read sits on every delivery's path, before the signature check.
  const readQuiet = (path: string): string | null => {
    try {
      return read(path)
    } catch {
      return null
    }
  }
  return {
    read(): string {
      if (!file && !inline) {
        current = 'none'
        return ''
      }
      if (file) {
        if (!have || now() - cachedAt >= cacheMs) {
          const value = readQuiet(file)
          cached = value === null ? '' : value.trim()
          cachedAt = now()
          have = true
        }
        if (cached) {
          current = 'file'
          return cached
        }
      }
      current = inline ? 'env' : 'none'
      return inline
    },
    source(): ForgejoSecretSource {
      return current
    },
  }
}

/**
 * Read one secret file as text.
 *
 * Args:
 *   path: The file the operator configured.
 *
 * Returns:
 *   The file's text, or null when it cannot be read. A read failure is a configuration state the status
 *   endpoint reports (`secret_configured: false`); it never throws into a delivery, and the failure
 *   text is never surfaced, because the path itself is operator configuration.
 */
function readFileText(path: string): string | null {
  try {
    // Synchronous on purpose: this runs on the delivery path, once per cache window, on a small
    // tmpfs-mounted secret file. An async read would need the whole provider to be async, and the
    // portal reads the secret inside a request handler that has nothing else to wait for.
    if (!existsSync(path)) return null
    return readFileSync(path, 'utf8')
  } catch {
    return null
  }
}

/**
 * The hook's settings from the portal's env, with the defaults above standing in for blanks.
 *
 * Args:
 *   env: The environment to read; defaults to `process.env`.
 *
 * Returns:
 *   Every bound the receiver needs, each clamped to its documented range. The secret is NOT here: it
 *   comes from {@link forgejoHookSecretProvider}, because this object is serialized by the status
 *   endpoint and a secret must never be part of it.
 */
export function forgejoHookSettings(env: Record<string, string | undefined> = process.env): {
  enabled: boolean
  maxBodyBytes: number
  maxAttempts: number
  retryBaseMs: number
  indexTtlMs: number
  indexMax: number
  secretCacheMs: number
  defaultAgent: string
} {
  const on = ['1', 'true', 'on', 'yes']
  const flag = (env[FORGEJO_HOOK_ENV.enabled] ?? '').trim().toLowerCase()
  return {
    enabled: on.includes(flag),
    maxBodyBytes: clampInt(env[FORGEJO_HOOK_ENV.maxBodyBytes], DEFAULT_FORGEJO_HOOK_MAX_BODY_BYTES, MIN_FORGEJO_HOOK_MAX_BODY_BYTES, MAX_FORGEJO_HOOK_MAX_BODY_BYTES),
    maxAttempts: clampInt(env[FORGEJO_HOOK_ENV.maxAttempts], DEFAULT_FORGEJO_HOOK_MAX_ATTEMPTS, MIN_FORGEJO_HOOK_MAX_ATTEMPTS, MAX_FORGEJO_HOOK_MAX_ATTEMPTS),
    retryBaseMs: clampInt(env[FORGEJO_HOOK_ENV.retryBaseMs], DEFAULT_FORGEJO_HOOK_RETRY_BASE_MS, 0, MAX_FORGEJO_HOOK_RETRY_BASE_MS),
    indexTtlMs: clampInt(env[FORGEJO_HOOK_ENV.indexTtlMs], DEFAULT_FORGEJO_HOOK_INDEX_TTL_MS, MIN_FORGEJO_HOOK_INDEX_TTL_MS, MAX_FORGEJO_HOOK_INDEX_TTL_MS),
    indexMax: clampInt(env[FORGEJO_HOOK_ENV.indexMax], DEFAULT_FORGEJO_HOOK_INDEX_MAX, MIN_FORGEJO_HOOK_INDEX_MAX, MAX_FORGEJO_HOOK_INDEX_MAX),
    secretCacheMs: clampInt(env[FORGEJO_HOOK_ENV.secretCacheMs], DEFAULT_FORGEJO_HOOK_SECRET_CACHE_MS, 0, MAX_FORGEJO_HOOK_SECRET_CACHE_MS),
    defaultAgent: (env[FORGEJO_HOOK_ENV.defaultAgent] ?? '').trim(),
  }
}

/* ── Signature ── */

/**
 * The HMAC-SHA256 hex digest of one body under one secret.
 *
 * Args:
 *   secret: The hook secret.
 *   rawBody: The body exactly as it arrived.
 *
 * Returns:
 *   The lowercase hex digest Forgejo sends in `x-forgejo-signature`. Forgejo signs the raw body and
 *   nothing else — no timestamp, no delivery id prefix — which is why this takes only those two inputs
 *   and why the portal hands over the body verbatim instead of a re-serialized object.
 */
export function computeForgejoHookSignature(secret: string, rawBody: string): string {
  return createHmac('sha256', Buffer.from(secret, 'utf8')).update(Buffer.from(rawBody, 'utf8')).digest('hex')
}

/**
 * Parse a signature header into a bare hex digest.
 *
 * Args:
 *   header: The `x-forgejo-signature` value, or null.
 *
 * Returns:
 *   The lowercased 64-char hex digest, or '' when the header is absent, blank or not a digest in either
 *   supported form. Unknown forms are rejected rather than guessed at (IB-8): treating an unparseable
 *   signature as "probably fine" would be a signature check that always passes.
 */
export function parseForgejoHookSignature(header: string | null | undefined): string {
  const raw = (header ?? '').trim()
  if (!raw) return ''
  const bare = SIGNATURE_PREFIX_RE.test(raw) ? raw.slice('sha256='.length).trim() : raw
  return SIGNATURE_HEX_RE.test(bare) ? bare.toLowerCase() : ''
}

/**
 * Compare a presented signature header with the digest of the body, in constant time.
 *
 * Args:
 *   header: The raw `x-forgejo-signature` header value, or null when it was absent.
 *   secret: The configured hook secret.
 *   rawBody: The body exactly as it arrived.
 *
 * Returns:
 *   `'match'`, or `'bad_signature'` when the header is present but is not the body's digest, or
 *   `'bad_signature_format'` when no digest could be parsed out of it. The header is parsed here rather
 *   than by each caller, so no caller can compare an unparseable value and call it a mismatch.
 *
 * Implementation note (SR: the check must be constant-time): `timingSafeEqual` throws on unequal
 * lengths, so the length is compared first. That leaks the digest's length and nothing else; a
 * variable-time string comparison would leak, byte by byte and request by request, where a guessed
 * digest starts agreeing with the real one, which is exactly how a forgeable webhook gets built.
 */
export function verifyForgejoHookSignature(
  header: string | null | undefined,
  secret: string,
  rawBody: string,
): 'match' | 'bad_signature' | 'bad_signature_format' {
  const presented = parseForgejoHookSignature(header)
  if (!presented) return 'bad_signature_format'
  const want = Buffer.from(computeForgejoHookSignature(secret, rawBody), 'utf8')
  const got = Buffer.from(presented, 'utf8')
  if (got.length !== want.length) return 'bad_signature'
  return timingSafeEqual(got, want) ? 'match' : 'bad_signature'
}

/* ── Payload extraction ── */

/** Trim a payload field to a bounded, printable-free-of-NUL string. Never a whole payload. */
function field(value: unknown): string {
  if (typeof value === 'number' && Number.isFinite(value)) return String(value)
  if (typeof value !== 'string') return ''
  return value.trim().slice(0, MAX_FIELD_CHARS)
}

/** The repo slug, from whichever shape of repository object this event carries. */
function repoSlug(payload: Record<string, unknown>): string {
  const repo = payload.repository
  if (!repo || typeof repo !== 'object') return ''
  const rec = repo as Record<string, unknown>
  return normalizeForgejoRepo(field(rec.full_name) || field(rec.name))
}

/** The first non-empty value among `paths`, each a dotted path into the payload. */
function firstString(payload: unknown, paths: readonly string[]): string {
  for (const path of paths) {
    let node: unknown = payload
    for (const part of path.split('.')) {
      if (!node || typeof node !== 'object') break
      node = (node as Record<string, unknown>)[part]
      if (node === undefined || node === null) break
    }
    const value = field(node)
    if (value) return value
  }
  return ''
}

/**
 * Normalize a repo slug for index keys and message bodies.
 *
 * Args:
 *   repo: `owner/name`, with or without a leading VCS URL and a `.git` suffix.
 *
 * Returns:
 *   The last two path segments, lowercased: `owner/repo` for a slug, and `owner/repo` for a clone URL
 *   that carries a host. Lowercasing is a protocol fact about Forgejo (it treats repo names
 *   case-insensitively), not a normalization of an operational value: the index must not hold two keys
 *   for one repo, or the same PR can be routed to two different agents depending on how the payload
 *   spelled it.
 */
export function normalizeForgejoRepo(repo: string): string {
  let value = (repo ?? '').trim().toLowerCase()
  if (!value) return ''
  const scheme = value.indexOf('://')
  if (scheme >= 0) value = value.slice(scheme + 3)
  // Strip the host from both a URL and the scp-like `host:owner/repo` clone form: in the second, the
  // colon comes before the first slash, so a plain host/path split would keep the host in the slug.
  const colon = value.indexOf(':')
  const slash = value.indexOf('/')
  if (colon > 0 && (slash < 0 || colon < slash)) value = value.slice(colon + 1)
  if (value.endsWith('.git')) value = value.slice(0, -'.git'.length)
  const parts = value.split('/').filter((part) => part.length > 0)
  if (parts.length === 0) return ''
  return parts.slice(-2).join('/')
}

/**
 * The parts of one Forgejo event that the relay and the routing need.
 *
 * Args:
 *   event: The lowercased event name (one of {@link FORGEJO_HOOK_EVENTS}).
 *   payload: The parsed JSON body, which must be an object.
 *
 * Returns:
 *   `{event, repo, pr, head, number, state, actor}`, with '' for anything the payload does not carry.
 *   Per event type:
 *     `pull_request`        — the PR's own number, head sha and state.
 *     `pull_request_comment`— the PR number the comment sits on, and the COMMENT id as `number`, which
 *                             is what ticket 13577 specifies for a comment ("a comment contributes its
 *                             own id as number").
 *     `actions`             — the CI run (or task) id as `number`, its head sha and its status, plus the
 *                             PR number a workflow run was triggered from when Forgejo names one.
 *
 *   An unknown event name is not this function's problem: the caller filters on
 *   {@link FORGEJO_HOOK_EVENTS} first, so this switch never has to guess.
 */
export function extractForgejoEventParts(event: string, payload: unknown): ForgejoEventParts {
  const source = payload && typeof payload === 'object' ? (payload as Record<string, unknown>) : {}
  const repo = repoSlug(source)
  switch (event) {
    case 'pull_request':
      return {
        event,
        repo,
        pr: firstString(source, ['pull_request.number', 'number']),
        head: firstString(source, ['pull_request.head.sha', 'after']),
        number: firstString(source, ['pull_request.number', 'number']),
        state: firstString(source, ['pull_request.state', 'action']),
        actor: firstString(source, ['sender.login', 'pull_request.user.login']),
      }
    case 'pull_request_comment':
      return {
        event,
        repo,
        pr: firstString(source, ['pull_request.number', 'issue.number', 'comment.pull_request.number']),
        head: firstString(source, ['pull_request.head.sha', 'comment.pull_request.head.sha']),
        number: firstString(source, ['comment.id']),
        state: firstString(source, ['action']),
        actor: firstString(source, ['comment.user.login', 'sender.login']),
      }
    case 'actions':
      return {
        event,
        repo,
        pr: firstString(source, ['run.pull_requests.0.number', 'pull_request.number']),
        head: firstString(source, ['run.head_sha', 'sha', 'head_sha']),
        number: firstString(source, ['run.id', 'task.id']),
        state: firstString(source, ['run.status', 'task.status', 'action']),
        actor: firstString(source, ['sender.login', 'run.display_actor']),
      }
    default:
      return { event, repo, pr: '', head: '', number: '', state: '', actor: '' }
  }
}

/**
 * The dedupe member for one delivery.
 *
 * Args:
 *   parts: The extracted event parts.
 *
 * Returns:
 *   `forgejo:<event>:<repo>#<pr>#<number>#<head>`, so Forgejo's own retries of the same delivery — and
 *   a hook that fires twice on one action — occupy one slot, while a later action on the same PR (a new
 *   head, a new comment id) is a different member and still gets relayed. The `forgejo:` prefix keeps the
 *   hook out of the terminal relay's `<job id>#<status>` members in the same set, and neither a repo
 *   slug, a PR number nor a sha can contain `:` or `#`, so no event can forge another event's member.
 */
export function forgejoDedupeMember(parts: ForgejoEventParts): string {
  return `${FORGEJO_HOOK_SENT_NAMESPACE}:${parts.event}:${parts.repo}#${parts.pr}#${parts.number}#${parts.head}`
}

/**
 * Build the message body for one event: exactly the field set ticket 13577 fixes.
 *
 * Args:
 *   parts: The extracted event parts.
 *   ts: The ISO-8601 timestamp the receiver stamped the delivery with.
 *
 * Returns:
 *   The `forgejo.event.v1` body. No payload text — not a title, not a comment body — ever travels: an
 *   A2A `msg` lands in an agent's inbox and is stored there, so the event's identifiers are the payload
 *   and the content stays behind the API the receiving agent can read on its own.
 */
export function buildForgejoEventMessage(parts: ForgejoEventParts, ts: string): ForgejoEventMessage {
  return {
    schema: FORGEJO_EVENT_SCHEMA,
    event: parts.event,
    repo: parts.repo,
    number: parts.number,
    state: parts.state,
    head: parts.head,
    actor: parts.actor,
    ts,
  }
}

/* ── The requester index ── */

/**
 * The in-process map from a repo/PR/head to the A2A agent that asked for the work on it.
 *
 * What it is: the portal records the triple out of every terminal job event the relay delivers, so this
 * index is exactly "the review jobs still remembered, and who asked for them". The relay's terminal body
 * (`oneshot.job.terminal.v1`, built in a2a_portal_oneshot_relay.ts) carries `repo`, `pr` and `head`,
 * which is why recording costs no read: the value is already in the message the portal just sent.
 *
 * ── The pull_request + head-match verdict derivation (ticket 13577 spec B8), spelled out ──
 *
 *   1. A review runs as a one-shot job. Its terminal event carries the repo, the PR number and the
 *      exact head sha it reviewed. The relay delivers that outcome to the job's `requester`, and the
 *      portal calls {@link JobRequesterIndex.remember} with those four values at that moment.
 *   2. Forgejo has no review-verdict webhook event (11.0.1+gitea-1.22.0). The event that DOES name the
 *      reviewed commit is the `pull_request` event: its payload carries the same triple,
 *      `repository.full_name`, `pull_request.number`, `pull_request.head.sha`.
 *   3. So a `pull_request` event is treated as the verdict signal for a tracked review job when all
 *      three parts match one record: same repo slug (normalized), same PR number, same head sha. All
 *      three, never fewer — a repo-only or PR-only match is the same repo moving on to some other
 *      commit, and routing that to a review's requester would hand an agent a verdict about a commit it
 *      never reviewed.
 *   4. On a match the event goes to that job's requester (the agent that asked for the review) instead
 *      of to the configured default agent, and the receiver counts it as a `verdict`. On no match the
 *      event is still relayed — to the default agent — because an untracked repo's PR events are still
 *      events somebody configured the hook to receive.
 *   5. The match is a ROUTING decision only. It never authorizes anything, never widens what the
 *      recipient may do, and never overrides the signature check, which is the only thing that
 *      authenticates a delivery. The index is built from events the relay already authenticated by
 *      being on the queue's own bus.
 *
 * Bounded twice over, because it lives as long as the portal process: entries expire after `ttlMs` and
 * the index holds at most `max` records, evicting the oldest. An unbounded map here would be a slow leak
 * on a long-lived portal, and a portal that OOMs loses the relay too.
 *
 * Concurrency: one portal process owns this map, and `remember`/`lookup` are synchronous, so no
 * interleaving can tear a record. It is deliberately not shared across processes: two portal processes
 * each remembering what they delivered is correct, and a shared key would need a bus read on every
 * delivery for no gain.
 */
export class JobRequesterIndex {
  private readonly ttlMs: number
  private readonly max: number
  private readonly now: () => number
  private readonly entries = new Map<string, { requester: string; at: number }>()

  constructor(opts: { ttlMs?: number; max?: number; now?: () => number } = {}) {
    this.ttlMs = clampInt(opts.ttlMs, DEFAULT_FORGEJO_HOOK_INDEX_TTL_MS, MIN_FORGEJO_HOOK_INDEX_TTL_MS, MAX_FORGEJO_HOOK_INDEX_TTL_MS)
    this.max = clampInt(opts.max, DEFAULT_FORGEJO_HOOK_INDEX_MAX, MIN_FORGEJO_HOOK_INDEX_MAX, MAX_FORGEJO_HOOK_INDEX_MAX)
    this.now = opts.now ?? (() => Date.now())
  }

  /** The key one record lives under. Every part is normalized so one PR has exactly one key. */
  static key(parts: { repo: string; pr: string; head: string }): string {
    return `${normalizeForgejoRepo(parts.repo)}#${(parts.pr ?? '').trim()}#${(parts.head ?? '').trim().toLowerCase()}`
  }

  /** How many records are held right now (expired ones included until the next prune). */
  get size(): number {
    return this.entries.size
  }

  /**
   * Remember who asked for the work on one repo/PR/head.
   *
   * Args:
   *   record: The triple plus the requesting agent id.
   *
   * Returns:
   *   `'recorded'`, `'replaced'` (a later terminal event for the same head re-points it),
   *   `'ignored_incomplete'` when any part is missing — an incomplete record could match an event that
   *   has no PR or no head, which is a false verdict — or `'ignored_unknown_repo'` when the repo slug
   *   does not normalize to `owner/name`.
   *
   * Side effects: prunes expired records, and evicts the oldest once `max` is exceeded.
   */
  remember(record: JobRequesterRecord): JobRequesterRememberOutcome {
    const repo = normalizeForgejoRepo(record?.repo ?? '')
    const pr = (record?.pr ?? '').trim()
    const head = (record?.head ?? '').trim().toLowerCase()
    const requester = (record?.requester ?? '').trim()
    if (!repo || !pr || !head || !requester) return 'ignored_incomplete'
    if (!repo.includes('/')) return 'ignored_unknown_repo'
    this.prune()
    const key = JobRequesterIndex.key({ repo, pr, head })
    const had = this.entries.has(key)
    this.entries.delete(key)
    this.entries.set(key, { requester, at: this.now() })
    while (this.entries.size > this.max) {
      const oldest = this.entries.keys().next()
      if (oldest.done) break
      this.entries.delete(oldest.value)
    }
    return had ? 'replaced' : 'recorded'
  }

  /**
   * The agent that asked for the work on this exact repo/PR/head.
   *
   * Args:
   *   parts: The event's repo, PR number and head sha.
   *
   * Returns:
   *   The requester's agent id, or '' when nothing is tracked. Missing input returns '' rather than a
   *   partial match: no part of the triple is ever treated as a wildcard (point 3 of the derivation
   *   above), which is what keeps a payload that omits a head from matching a tracked review.
   */
  lookup(parts: { repo: string; pr: string; head: string }): string {
    const repo = normalizeForgejoRepo(parts?.repo ?? '')
    const pr = (parts?.pr ?? '').trim()
    const head = (parts?.head ?? '').trim().toLowerCase()
    if (!repo || !pr || !head) return ''
    const key = JobRequesterIndex.key({ repo, pr, head })
    const hit = this.entries.get(key)
    if (!hit) return ''
    if (this.now() - hit.at >= this.ttlMs) {
      this.entries.delete(key)
      return ''
    }
    return hit.requester
  }

  /** Forget everything. Used on shutdown and by tests. */
  clear(): void {
    this.entries.clear()
  }

  /** Drop every record older than the TTL. Runs on each write, so reads stay one map hit. */
  private prune(): void {
    const cutoff = this.now() - this.ttlMs
    for (const [key, entry] of this.entries) {
      if (entry.at <= cutoff) this.entries.delete(key)
    }
  }
}

/* ── The receiver ── */

/** Options {@link ForgejoHookReceiver} takes; every operational value is injectable. */
export interface ForgejoHookOptions {
  /** The hook secret, read on every delivery. A provider, so a rotation applies without a restart. */
  secret: ForgejoSecretProvider
  /** The queue bus for the shared dedupe set, or null to run without dedupe. */
  redis: OneShotRedis | null
  /** The known A2A agent ids. A recipient outside this set is refused (fails closed). */
  knownAgents: KnownAgentIds
  /** The portal's A2A send path. It must reject (throw or return a rejected promise) on failure. */
  send: (args: OneShotRelaySendArgs) => unknown
  /** Where an event no tracked job owns goes. */
  defaultAgent: () => string
  /** The repo/PR/head → requester index that carries the verdict signal. */
  requesters: JobRequesterIndex
  /** The queue's key prefix; defaults to the queue's own `oneshot:`. */
  prefix?: string
  /** Sends per delivery before it is refused, clamped to 1..MAX_FORGEJO_HOOK_MAX_ATTEMPTS. */
  maxAttempts?: number
  /** First retry backoff in ms, clamped to 0..MAX_FORGEJO_HOOK_RETRY_BASE_MS. */
  retryBaseMs?: number
  /** The largest body accepted, clamped to its documented bounds. */
  maxBodyBytes?: number
  /** The shared dedupe set's TTL in seconds; defaults to the relay's own TTL. */
  sentTtlSec?: number
  /** The clock, injectable so tests do not sleep. */
  now?: () => number
  /** The backoff sleeper, injectable so tests do not sleep. */
  sleep?: (ms: number) => Promise<void>
  /** The sink for log lines; the portal passes console.error. Never receives a body or a secret. */
  log?: (level: 'info' | 'warn' | 'error', message: string, fields?: Record<string, unknown>) => void
}

/**
 * The Forgejo webhook receiver: verify, filter, resolve one recipient, relay once.
 *
 * Order is the security contract and is fixed: the envelope is checked before the payload is parsed,
 * and the signature is checked before anything is trusted, so an unsigned POST never reaches an inbox.
 */
export class ForgejoHookReceiver {
  private readonly secret: ForgejoSecretProvider
  private readonly redis: OneShotRedis | null
  private readonly knownAgents: KnownAgentIds
  private readonly send: (args: OneShotRelaySendArgs) => unknown
  private readonly defaultAgent: () => string
  private readonly requesters: JobRequesterIndex
  private readonly prefix: string
  private readonly maxAttempts: number
  private readonly retryBaseMs: number
  private readonly retryBudgetMs: number
  private readonly maxBodyBytes: number
  private readonly sentTtlSec: number
  private readonly now: () => number
  private readonly sleep: (ms: number) => Promise<void>
  private readonly log: NonNullable<ForgejoHookOptions['log']>

  private deliveries = 0
  private deliveredCount = 0
  private duplicateCount = 0
  private ignoredCount = 0
  private refusedCount = 0
  private failedCount = 0
  private verdictCount = 0
  private lastEvent = ''
  private lastTo = ''
  private lastDeliveryAt = 0
  private lastError = ''

  constructor(opts: ForgejoHookOptions) {
    if (!opts.secret || typeof opts.secret.read !== 'function') throw new TypeError('the hook needs a secret provider with a read()')
    if (typeof opts.send !== 'function') throw new TypeError('the hook needs an a2a send()')
    if (typeof opts.defaultAgent !== 'function') throw new TypeError('the hook needs a defaultAgent()')
    if (!opts.requesters || typeof opts.requesters.lookup !== 'function') throw new TypeError('the hook needs a requester index with a lookup()')
    if (!opts.knownAgents) throw new TypeError('the hook needs a knownAgents()')
    this.secret = opts.secret
    this.redis = opts.redis ?? null
    this.knownAgents = opts.knownAgents
    this.send = opts.send
    this.defaultAgent = opts.defaultAgent
    this.requesters = opts.requesters
    this.prefix = opts.prefix ?? DEFAULT_ONESHOT_PREFIX
    if (!this.prefix.endsWith(':')) throw new TypeError('the queue prefix must end with ":"')
    this.maxAttempts = clampInt(opts.maxAttempts, DEFAULT_FORGEJO_HOOK_MAX_ATTEMPTS, MIN_FORGEJO_HOOK_MAX_ATTEMPTS, MAX_FORGEJO_HOOK_MAX_ATTEMPTS)
    this.retryBaseMs = clampInt(opts.retryBaseMs, DEFAULT_FORGEJO_HOOK_RETRY_BASE_MS, 0, MAX_FORGEJO_HOOK_RETRY_BASE_MS)
    this.maxBodyBytes = clampInt(opts.maxBodyBytes, DEFAULT_FORGEJO_HOOK_MAX_BODY_BYTES, MIN_FORGEJO_HOOK_MAX_BODY_BYTES, MAX_FORGEJO_HOOK_MAX_BODY_BYTES)
    this.sentTtlSec = clampInt(opts.sentTtlSec, ONESHOT_RELAY_SENT_TTL_SEC, 1, Number.MAX_SAFE_INTEGER)
    this.retryBudgetMs = Math.min(MAX_FORGEJO_HOOK_RETRY_BUDGET_MS, this.retryBaseMs * (2 ** this.maxAttempts - 1))
    this.now = opts.now ?? (() => Date.now())
    this.sleep = opts.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)))
    this.log = safeLogSink(opts.log)
  }

  /** The dedupe set: the terminal relay's own set, under the queue's prefix. */
  get sentKey(): string {
    return `${this.prefix}${ONESHOT_RELAY_SENT_SUFFIX}`
  }

  /** The operator-facing state. Reports the secret's source, never its value. */
  status(): ForgejoHookStatus {
    return {
      listening: true,
      secret_configured: this.secret.read().length > 0,
      secret_source: this.secret.source(),
      dedupe: this.redis !== null,
      deliveries: this.deliveries,
      delivered: this.deliveredCount,
      duplicates: this.duplicateCount,
      ignored: this.ignoredCount,
      refused: this.refusedCount,
      failed: this.failedCount,
      verdicts: this.verdictCount,
      last_event: this.lastEvent,
      last_to: this.lastTo,
      last_delivery_at: this.lastDeliveryAt,
      last_error: this.lastError,
      max_attempts: this.maxAttempts,
      max_body_bytes: this.maxBodyBytes,
      requester_index_size: this.requesters.size,
    }
  }

  /**
   * Handle one webhook delivery.
   *
   * Args:
   *   delivery: The method, the two headers and the body exactly as they arrived.
   *
   * Returns:
   *   A {@link ForgejoHookResult} with the HTTP status to answer with. Never throws: every internal
   *   fault becomes a refusal with a fixed code, so a route handler cannot leak a stack trace to
   *   Forgejo or lose the delivery counters.
   *
   * Answers, and why each is what it is:
   *   200 `delivered`        — relayed.
   *   200 `duplicate`        — already relayed. Acknowledged, so Forgejo stops retrying a delivery that
   *                            did land (retrying a success is how an inbox gets a second copy).
   *   200 `ignored_event`    — a well-formed event of a type nobody asked for. Acknowledged for the
   *                            same reason: 4xx here would be retried forever.
   *   400 `missing_event` / `malformed_body` / `missing_repo` — the envelope or the payload is not what
   *                            this protocol defines. A signature that verifies does not make a
   *                            malformed payload acceptable.
   *   401 `no_secret` / `missing_signature` / `bad_signature_format` / `bad_signature` — the credential
   *                            is missing or wrong. This is the fail-closed gate.
   *   405 `bad_method`       — not POST.
   *   413 `body_too_large`   — over the cap.
   *   502 `unknown_recipient` / `send_failed` — refused, and the dedupe member is NOT written, so
   *                            Forgejo's own retry can still deliver it once the bus or the peer is back.
   *   500 `internal_error`   — a fault inside the receiver, with a fixed detail and no exception text.
   */
  async handleDelivery(delivery: ForgejoHookDelivery): Promise<ForgejoHookResult> {
    this.deliveries += 1
    const event = (delivery?.headerEvent ?? '').trim().toLowerCase()
    if (event) this.lastEvent = event
    this.lastDeliveryAt = this.now()
    try {
      const result = await this.route(delivery, event)
      if (result.reason === 'delivered') this.deliveredCount += 1
      else if (result.reason === 'duplicate') this.duplicateCount += 1
      else if (result.reason === 'ignored_event') this.ignoredCount += 1
      else if (result.reason === 'send_failed' || result.reason === 'unknown_recipient') this.failedCount += 1
      else this.refusedCount += 1
      if (result.to) this.lastTo = result.to
      return result
    } catch (e) {
      // One unexpected fault is one refused delivery, with a fixed code and no exception text in the
      // response: the message of an internal error is not for Forgejo to read.
      this.failedCount += 1
      this.lastError = e instanceof Error ? e.message : String(e)
      this.log('error', 'a forgejo hook delivery could not be processed', { event })
      return { ok: false, status: 500, reason: 'internal_error', event, verdict: false, detail: 'hook_processing_failed' }
    }
  }

  /** The ordered gates. Kept separate from handleDelivery so the counters have one home. */
  private async route(delivery: ForgejoHookDelivery, event: string): Promise<ForgejoHookResult> {
    const method = (delivery?.method ?? 'POST').trim().toUpperCase()
    if (method !== 'POST') return refuse('bad_method', 405, event)
    if (typeof delivery?.rawBody !== 'string') return refuse('malformed_body', 400, event, 'no_body')
    // Cap on the byte length, not the character count: the signature is over bytes, and a multi-byte
    // payload would otherwise slip past a length check made in characters.
    if (Buffer.byteLength(delivery.rawBody, 'utf8') > this.maxBodyBytes) return refuse('body_too_large', 413, event)

    // ── The credential, before anything else ──
    const secret = this.secret.read()
    if (!secret) {
      this.lastError = 'no_secret_configured'
      return refuse('no_secret', 401, event, `set ${FORGEJO_HOOK_ENV.secretFile} or ${FORGEJO_HOOK_ENV.secret}`)
    }
    if (!delivery.headerSignature || !delivery.headerSignature.trim()) return refuse('missing_signature', 401, event)
    const verdict = verifyForgejoHookSignature(delivery.headerSignature, secret, delivery.rawBody)
    if (verdict !== 'match') return refuse(verdict === 'bad_signature_format' ? 'bad_signature_format' : 'bad_signature', 401, event)

    // ── Only now is the payload believed, and only then is it parsed ──
    if (!event) return refuse('missing_event', 400, event)
    if (!(FORGEJO_HOOK_EVENTS as readonly string[]).includes(event)) {
      return { ok: true, status: 200, reason: 'ignored_event', event, verdict: false }
    }
    let payload: unknown
    try {
      payload = JSON.parse(delivery.rawBody)
    } catch {
      // No parse-error text is kept: it quotes the input, and the input is the customer's payload.
      return refuse('malformed_body', 400, event)
    }
    if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return refuse('malformed_body', 400, event)
    const parts = extractForgejoEventParts(event, payload)
    if (!parts.repo) return refuse('missing_repo', 400, event)

    // ── Dedupe, in the terminal relay's own set ──
    const member = forgejoDedupeMember(parts)
    if (await this.alreadySent(member)) return { ok: true, status: 200, reason: 'duplicate', event, verdict: false }

    // ── Resolve exactly one recipient, and prove it is a real A2A agent ──
    const tracked = this.requesters.lookup({ repo: parts.repo, pr: parts.pr, head: parts.head })
    const to = tracked || this.defaultAgent()
    if (!to) {
      this.lastError = 'no_recipient_configured'
      return refuse('unknown_recipient', 502, event, `no tracked job owns this event and ${FORGEJO_HOOK_ENV.defaultAgent} is empty`)
    }
    if (!(await this.isKnownAgent(to))) {
      this.lastError = 'recipient_not_known'
      return refuse('unknown_recipient', 502, event, 'resolved recipient is not a known A2A agent')
    }

    const isVerdict = Boolean(tracked)
    if (isVerdict) {
      this.verdictCount += 1
      this.log('info', 'a pull_request event matched a tracked review job head; relayed as its verdict signal', {
        event, repo: parts.repo, pr: parts.pr, head: parts.head.slice(0, 40), to,
      })
    }
    const body = JSON.stringify(buildForgejoEventMessage(parts, new Date(this.now()).toISOString()))
    if (await this.publish(to, body)) {
      await this.markSent(member)
      return { ok: true, status: 200, reason: 'delivered', event, to, verdict: isVerdict }
    }
    this.lastError = 'send_failed'
    this.log('error', 'a forgejo hook event could not be relayed; refused so Forgejo retries it', { event, to, attempts: this.maxAttempts })
    return { ok: false, status: 502, reason: 'send_failed', event, to, verdict: isVerdict, detail: 'a2a_send_failed' }
  }

  /**
   * Relay one event, retrying a failed send within both an attempt count and a wall-clock budget.
   *
   * Args:
   *   to: The resolved recipient.
   *   body: The `forgejo.event.v1` message body.
   *
   * Returns:
   *   True on the first success. False once the attempts run out or the backoff would spend more than
   *   {@link MAX_FORGEJO_HOOK_RETRY_BUDGET_MS} — this runs inside a request handler, so an unbounded
   *   retry budget would pin a Forgejo request (and its own delivery timeout) on a dead bus.
   */
  private async publish(to: string, body: string): Promise<boolean> {
    let waited = 0
    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      try {
        await this.send({ to, type: ONESHOT_RELAY_MESSAGE_TYPE, body })
        return true
      } catch (e) {
        this.lastError = e instanceof Error ? e.message : String(e)
        const backoff = this.retryBaseMs * 2 ** (attempt - 1)
        if (attempt >= this.maxAttempts || waited + backoff > this.retryBudgetMs) return false
        this.log('warn', 'the forgejo hook send failed; retrying', { to, attempt, error: this.lastError })
        waited += backoff
        await this.sleep(backoff)
      }
    }
    return false
  }

  /** True when the resolved recipient is a known A2A agent id. A failed lookup fails closed. */
  private async isKnownAgent(to: string): Promise<boolean> {
    try {
      return (await this.knownAgents()).has(to)
    } catch (e) {
      this.lastError = e instanceof Error ? e.message : String(e)
      this.log('error', 'the forgejo hook could not resolve the known A2A agents')
      return false
    }
  }

  /**
   * True when this event was relayed before.
   *
   * Returns:
   *   False when dedupe is off (no queue Redis), and false when the set cannot be read. A bus fault costs
   *   a possible duplicate, never a lost event — that is the same posture the terminal relay takes, and
   *   the alternative (refuse on an unreadable set) would make a Redis blip drop signed events.
   */
  private async alreadySent(member: string): Promise<boolean> {
    if (!this.redis) return false
    try {
      return Number(await this.redis.send('SISMEMBER', [this.sentKey, member])) > 0
    } catch (e) {
      this.lastError = e instanceof Error ? e.message : String(e)
      this.log('warn', 'the forgejo hook could not read its dedupe set', { member })
      return false
    }
  }

  /** Record the relayed event in the shared set and keep the set bounded by its TTL. */
  private async markSent(member: string): Promise<void> {
    if (!this.redis) return
    try {
      await this.redis.send('SADD', [this.sentKey, member])
      await this.redis.send('EXPIRE', [this.sentKey, String(this.sentTtlSec)])
    } catch (e) {
      // The event reached its inbox, so a lost dedupe write costs at most one re-delivery on a retry.
      this.lastError = e instanceof Error ? e.message : String(e)
      this.log('warn', 'the forgejo hook could not record its dedupe member', { member })
    }
  }
}

/** One refusal, with a fixed code and an optional fixed detail. Never payload content. */
function refuse(reason: ForgejoHookReason, status: number, event: string, detail?: string): ForgejoHookResult {
  return { ok: false, status, reason, event, verdict: false, ...(detail ? { detail } : {}) }
}
