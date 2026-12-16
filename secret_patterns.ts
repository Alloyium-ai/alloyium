// Shared by skill summaries and Brain write validation. Report only the class on rejection.
const SECRET_PATTERNS = {
  pem_block: /-----BEGIN(?:(?!-----BEGIN)[\s\S])*?-----END[A-Z0-9 ]*-----/g,
  prefixed_token: /\b(?:sk|rk|pk|ghp|gho|xox[baprs])[-_][A-Za-z0-9-]{12,}\b/g,
  aws_access_key: /\bAKIA[0-9A-Z]{16}\b/g,
  webhook_url: /https?:\/\/(?:hooks\.slack(?:-gov)?\.com\/services\/|(?:(?:canary|ptb)\.)?discord(?:app)?\.com\/api(?:\/v\d+)?\/webhooks\/)[^\s<>"'`]+/gi,
}

const LONG_TOKEN = /[A-Za-z0-9_-]{40,}/g
const GIT_SHA = /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/
const HYPHENATED_SLUG = /^[a-z0-9]+-(?:[a-z0-9]+(?:-[a-z0-9]+)*-?)?$/
const SNAKE_CASE_NAME = /^[a-z][a-z0-9]*(?:_[a-z0-9]+)+$/
// A work-folder name: lowercase hyphenated words with one UTC stamp (20261215T1610Z). No other uppercase.
const STAMPED_SLUG = /^[a-z0-9]+(?:-[a-z0-9]+)*-\d{8}T\d{4,6}Z(?:-[a-z0-9]+)*$/
const SHA_CONTEXT_CHARS = 32
const SLUG_SEGMENT_CHARS = 24
const SHA_LABEL = /(?<![a-z0-9])(?:(?:commit|sha|head|base|tip|rev|tree|digest)(?![a-z0-9])|sha256:)|\/commits?\//i
const CREDENTIAL_WORD = /(?<![a-z0-9])(?:auth(?:entication|orization)?|bearer|tokens?|pass(?:word|wd|phrase)?|pwd|secrets?|credentials?|pat|(?:(?:api|private|access|client|signing)[_-]?)?keys?)(?![a-z0-9])/i
const URL_PASSWORD_PREFIX = /:\/\/[^\s/?#@]*:$/

// Check the entire candidate so a SHA or slug inside a longer token cannot exempt it.
function isProofIdentifier(candidate: string, text: string, offset: number): boolean {
  if (GIT_SHA.test(candidate)) {
    const context = text.slice(Math.max(0, offset - SHA_CONTEXT_CHARS), offset)
    if (text[offset + candidate.length] === '@' && URL_PASSWORD_PREFIX.test(context)) return false
    return SHA_LABEL.test(context) && !CREDENTIAL_WORD.test(context)
  }
  // A UTC stamp alone is insufficient proof in a credential field.
  if (STAMPED_SLUG.test(candidate)) {
    const context = text.slice(Math.max(0, offset - SHA_CONTEXT_CHARS), offset)
    if (CREDENTIAL_WORD.test(context) || (text[offset + candidate.length] === '@' && URL_PASSWORD_PREFIX.test(context))) return false
  }
  return (HYPHENATED_SLUG.test(candidate) || SNAKE_CASE_NAME.test(candidate) || STAMPED_SLUG.test(candidate))
    && candidate.split(/[-_]/).every(segment => segment.length <= SLUG_SEGMENT_CHARS)
}

export function matchedSecretClass(text: string): string | undefined {
  const specific = Object.entries(SECRET_PATTERNS).find(([, pattern]) => text.search(pattern) >= 0)?.[0]
  if (specific) return specific
  for (const match of text.matchAll(LONG_TOKEN)) {
    if (!isProofIdentifier(match[0], text, match.index)) return 'long_token'
  }
}

export function scrubSecrets(text: string): string {
  // Use the original offsets for SHA context even when a preceding match is redacted.
  const matches = Object.values(SECRET_PATTERNS).flatMap(pattern => [...text.matchAll(pattern)])
  for (const match of text.matchAll(LONG_TOKEN)) {
    if (!isProofIdentifier(match[0], text, match.index)) matches.push(match)
  }
  matches.sort((left, right) => left.index - right.index)
  let output = ''
  let end = 0
  for (const match of matches) {
    if (match.index >= end) output += text.slice(end, match.index) + '[redacted]'
    end = Math.max(end, match.index + match[0].length)
  }
  return output + text.slice(end)
}
