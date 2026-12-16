// Pure safety helpers for fusion_client.ts. Keep these separate because the client joins the
// live bus at module load time, while these functions must remain testable without Redis or NATS.

const REDIS_URL_IN_TEXT_RE = /\brediss?:\/\/[^\s'\"<>()[\]{}]+/gi

/** Remove URL userinfo. Invalid URLs are omitted because they can contain raw credentials. */
export function redactUrlCredentials(raw: string): string {
  try {
    const url = new URL(raw)
    if (!url.hostname) return '<invalid URL>'
    if (url.username || url.password) {
      url.username = 'redacted'
      url.password = ''
    }
    return url.toString()
  } catch {
    return '<invalid URL>'
  }
}

/** Retain the Redis-only validation used by claim-check diagnostics. */
export function redactRedisUrlCredentials(raw: string): string {
  const safe = redactUrlCredentials(raw)
  return /^rediss?:\/\//.test(safe) ? safe : '<invalid Redis URL>'
}

/** Format the claim-check failure without exposing configured or error-embedded Redis userinfo. */
export function formatClaimCheckFailure(redisUrl: string, error: unknown): string {
  const safeUrl = redactRedisUrlCredentials(redisUrl)
  const detail = String(error)
    .split(redisUrl).join(safeUrl)
    .replace(REDIS_URL_IN_TEXT_RE, (url) => redactRedisUrlCredentials(url))
  return `[client] FATAL: cannot claim-check input to Redis (${safeUrl}) — is it reachable from this host? ${detail}`
}
