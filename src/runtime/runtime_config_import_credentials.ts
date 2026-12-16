// Shared credential policy for import validation, classification and redaction.
import { isFullGitCommit } from '../agents/git_commit.ts'
const MAX_DECODE_BYTES = 16 * 1024
const MAX_DECODE_LAYERS = 3
const MAX_DECODE_VARIANTS = 64
// Retain only short strings already proved safe, separately for each policy mode.
// Repeated schema keys and ids otherwise repeat bounded decoding on every walk.
const SAFE_STRING_CACHES = Array.from({ length: 4 }, () => new Set<string>())
const MAX_SAFE_CACHE_ENTRIES = 512
const MAX_SAFE_CACHE_LENGTH = 192

const CREDENTIAL_KEY_RE = /(?:^|[^a-z0-9])(?:api[_-]?key|access[_-]?key|secrets?|passwords?|passwd|pwd|private[_-]?key|credentials?|tokens?|authorization|auth[_-]?header|cookies?|session[_-]?(?:id|key|cookie)|client[_-]?secret|bearer|dsn|signing[_-]?key|ssh[_-]?key|encryption[_-]?key|passphrase|seed)(?:$|[^a-z0-9])/i
// Value shapes that are refused wherever they appear. The generator handles agent ids and role
// names only, so anything that looks like a credential is a mistake, never a valid input.
const EXPLICIT_CREDENTIAL_PATTERNS: readonly RegExp[] = [
  /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----/i,
  /-----BEGIN [A-Z ]*CERTIFICATE-----/,
  // A DSN with a password; the user part may be empty (`redis://:pw@host`).
  // A secret in a query parameter (`?token=`, `&password=`, `#sig=`).
  /[?&#](?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|auth|sig|signature|key)=[^&\s]+/i,
  // A key=value or key: value credential inside a string.
  /\b(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|client[_-]?secret)\s*[:=]\s*\S+/i,
  /\b(?:bearer|basic)\s+[A-Za-z0-9+/_=.-]{8,}/i,
  /(?:^|[^A-Za-z0-9])(?:sk|pk|rk)-[A-Za-z0-9_-]{16,}/,
  /(?:^|[^A-Za-z0-9])(?:ghp|gho|ghs|ghu|glpat|xox[abps])[_-][A-Za-z0-9_-]{10,}/,
  /(?:^|[^A-Za-z0-9])eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/,
  // Cloud access key ids and 40-character secret keys (no hyphen; agent ids carry hyphens).
  /\bAKIA[0-9A-Z]{16}\b/i,
]

const OPAQUE_CREDENTIAL_PATTERNS: readonly RegExp[] = [
  /(?:^|[^A-Za-z0-9+/=])[A-Za-z0-9+/]{40}(?:$|[^A-Za-z0-9+/=])/,
  /(?:^|[^A-Za-z0-9+/=_-])[A-Za-z0-9+/=_-]{48,}(?:$|[^A-Za-z0-9+/=_-])/,
  // A hex run of 32 or more characters: an API key or a hash, never an agent id.
  /(?:^|[^A-Fa-f0-9])[A-Fa-f0-9]{32,}(?:$|[^A-Fa-f0-9])/,
]

/** Inspect raw and bounded decoded forms using the same credential policy. */
export function isCredentialMaterial(value: string, kind: 'key' | 'value' = 'value', skipOpaque = false): boolean {
  const cache = SAFE_STRING_CACHES[(kind === 'key' ? 2 : 0) + (skipOpaque ? 1 : 0)]
  if (value.length <= MAX_SAFE_CACHE_LENGTH && cache.has(value)) return false
  const unsafe = classifyCredentialMaterial(value, kind, skipOpaque)
  if (!unsafe && value.length <= MAX_SAFE_CACHE_LENGTH) {
    if (cache.size >= MAX_SAFE_CACHE_ENTRIES) cache.delete(cache.values().next().value!)
    cache.add(value)
  }
  return unsafe
}

function classifyCredentialMaterial(value: string, kind: 'key' | 'value', skipOpaque: boolean): boolean {
  if (Buffer.byteLength(value) > MAX_DECODE_BYTES) return true
  const pending = [{ value, layer: 0, lossy: false }]
  const seen = new Set<string>()
  while (pending.length) {
    const current = pending.pop()!
    if (Buffer.byteLength(current.value) > MAX_DECODE_BYTES) return true
    const identity = JSON.stringify([current.value, current.lossy])
    if (seen.has(identity)) continue
    seen.add(identity)
    if (seen.size > MAX_DECODE_VARIANTS) return true
    // Hash grammars may have incidental binary decodings. Explicit credential forms in
    // those decodings still receive Tier 1; raw controls are always refused.
    if (!current.lossy && (!skipOpaque || current.layer === 0) && /[\p{Cc}\p{Cf}\p{Cs}]/u.test(current.value)) return true
    // Cheap opaque checks precede decoding. Every regexp starts at a fixed delimiter or
    // literal prefix; scheme scanning below never retries an unanchored greedy prefix.
    if (!skipOpaque && OPAQUE_CREDENTIAL_PATTERNS.some(pattern => pattern.test(current.value))) return true
    if (EXPLICIT_CREDENTIAL_PATTERNS.some(pattern => pattern.test(current.value))
      || credentialScheme(current.value) || credentialAssignment(current.value)) return true
    // Exact credential names, including camel case, are material in text too.
    if (current.value.split(/\s+/).some(credentialName)
      || (current.value.match(/[A-Z][A-Z0-9_]{2,}/g) ?? []).some(credentialKey)) return true
    if ((kind === 'key' || current.layer > 0) && credentialKey(current.value)) return true
    const decoded = decodeForms(current.value)
    if (decoded === null) return true
    if (current.layer >= MAX_DECODE_LAYERS) {
      // Refuse a still-encoded form rather than allowing a fourth layer to hide material.
      if (decoded.length) return true
      continue
    }
    for (const next of decoded) pending.push({ ...next, layer: current.layer + 1 })
  }
  return false
}

function credentialKey(value: string): boolean {
  const separated = value.replace(/([a-z0-9])([A-Z])/g, '$1_$2').replace(/[^A-Za-z0-9]+/g, '_')
  return CREDENTIAL_KEY_RE.test(`_${separated}_`)
}

function credentialName(value: string): boolean {
  const separated = value.replace(/([a-z0-9])([A-Z])/g, '$1_$2')
  const match = CREDENTIAL_KEY_RE.exec(`_${separated}_`)
  return match !== null && match[0].length === separated.length + 2
}

/** Free text is bounded and cannot carry controls or opaque encoded runs. */
export function isUnsafeImportFreeText(value: string): boolean {
  return Buffer.byteLength(value) > 2000 || /[\p{Cc}\p{Cf}\p{Cs}]/u.test(value) || /[A-Za-z0-9+/_-]{24,}={0,2}/.test(value)
}

/** The import schema has two named text fields plus arbitrary config-value strings. */
export function isImportFreeTextPath(path: string): boolean {
  return /\.provenance\.reason$/.test(path) || /\.projects\[\d+\]\.name$/.test(path)
    || /\.config\[\d+\]\.value(?:$|\.|\[)/.test(path)
}

type DecodedForm = { value: string; lossy: boolean }

function decodeForms(value: string): DecodedForm[] | null {
  // A closed ISO timestamp cannot contain credentials. Its millisecond suffix can
  // coincidentally decode as short base64 containing controls.
  if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value)) return []
  const forms: DecodedForm[] = []
  const escaped = decodeJsonEscapes(value)
  if (escaped === null) return null
  if (escaped !== value) forms.push({ value: escaped, lossy: false })
  if (/%[0-9a-f]{2}/i.test(value)) {
    // Marker lengths are ambiguous; deleting neighbours can hide literal name letters.
    // Refuse mixed valid/malformed escapes at every layer instead of guessing a repair.
    if (/%(?![0-9a-f]{2})/i.test(value)) return null
    let lossy = false
    const decoded = value.replace(/(?:%[0-9a-f]{2})+/gi, run => {
      const bytes = Buffer.from(run.replaceAll('%', ''), 'hex')
      const form = decodeBytes(bytes)
      lossy ||= form.lossy
      return form.value
    })
    if (lossy) return null
    forms.push({ value: decoded, lossy })
  } else if (value.includes('%')) {
    const variants = malformedMarkerForms(value)
    if (variants === null) return null
    forms.push(...variants)
  }
  for (const run of value.match(/(?:^|[^a-f0-9])([a-f0-9]{4,})(?=$|[^a-f0-9])/gi) ?? []) {
    const hex = run.replace(/^[^a-f0-9]/i, '')
    for (const offset of [0, 1]) {
      const body = hex.slice(offset, offset + Math.floor((hex.length - offset) / 2) * 2)
      if (body.length < 4) continue
      const decoded = decodeBytes(Buffer.from(body, 'hex'))
      // Short numeric ids also have incidental binary hex interpretations. Inspect
      // explicit forms and names in them without treating binary controls as text.
      forms.push({ value: decoded.value, lossy: decoded.lossy || /[\p{Cc}\p{Cf}\p{Cs}]/u.test(decoded.value) })
    }
    if (forms.length >= MAX_DECODE_VARIANTS) return null
  }
  const compact = value.replace(/([A-Za-z0-9+/_-])\s+(?=[A-Za-z0-9+/_-])/g, '$1')
  const runs = new Set([value, compact].flatMap(candidate => candidate.match(/[A-Za-z0-9+/_-]{4,}=*/g) ?? []))
  for (const trimmed of runs) {
    const body = trimmed.replace(/=+$/, '')
    if (body.length % 4 === 1) continue
    try {
      const bytes = Buffer.from(trimmed, 'base64url')
      const normalized = body.replaceAll('+', '-').replaceAll('/', '_')
      const canonical = bytes.toString('base64url') === normalized
      // The base plane inspected permissive base64 decodings of runs >= 16.
      // Noncanonical padding bits must not hide the same explicit credential.
      if (canonical || trimmed.length >= 16) {
        const { value: decoded, lossy } = decodeBytes(bytes)
        if (decoded !== value) forms.push({ value: decoded, lossy: lossy || !canonical })
      }
    } catch {}
    if (forms.length >= MAX_DECODE_VARIANTS) return null
  }
  return forms
}

/** Decode literal JSON escapes before checking labels, with the shared layer and byte bounds. */
function decodeJsonEscapes(value: string): string | null {
  if (/\\u(?![a-f0-9]{4})/i.test(value)) return null
  const simple: Record<string, string> = { '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' }
  return value.replace(/\\(?:u([a-f0-9]{4})|(["\\/bfnrt]))/gi, (_match, unicode: string | undefined, escape: string) =>
    unicode === undefined ? simple[escape.toLowerCase()]! : String.fromCharCode(Number.parseInt(unicode, 16)))
}

/** Inspect ambiguous marker lengths without removing any surrounding literal run. */
function malformedMarkerForms(value: string): DecodedForm[] | null {
  const markers = /%[^%0-9a-f]{0,2}/gi
  let count = 1
  for (const marker of value.matchAll(markers)) {
    count *= marker[0].length
    if (count > MAX_DECODE_VARIANTS) return null
  }
  return Array.from({ length: count }, (_, variant) => {
    let choices = variant
    const decoded = value.replace(markers, marker => {
      const length = 1 + choices % marker.length
      choices = Math.floor(choices / marker.length)
      return marker.slice(length)
    })
    return { value: decoded, lossy: false }
  })
}

function decodeBytes(bytes: Buffer): DecodedForm {
  try {
    return { value: new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes), lossy: false }
  } catch {
    return { value: new TextDecoder('utf-8', { ignoreBOM: true }).decode(bytes), lossy: true }
  }
}

/** Scan delimiters once, then inspect the adjacent scheme and authority once. */
function credentialScheme(value: string): boolean {
  let sectionStart = 0
  // Each section ends at whitespace or the first @; failed password candidates
  // never rescan the rest of a long string for a missing terminator.
  for (const boundary of value.matchAll(/[\s@]/g)) {
    if (boundary[0] === '@' && credentialSchemeBeforeAt(value.slice(sectionStart, boundary.index))) return true
    sectionStart = boundary.index + 1
  }
  return false
}

function credentialSchemeBeforeAt(value: string): boolean {
  let offset = 0
  for (;;) {
    const delimiter = value.indexOf('://', offset)
    if (delimiter < 0) return false
    offset = delimiter + 3
    let start = delimiter
    while (start > 0 && /[a-z0-9+.-]/i.test(value[start - 1])) start--
    const scheme = value.slice(start, delimiter)
    if (!/^[a-z]|[+.-][a-z]/i.test(scheme)) continue
    let end = offset
    while (end < value.length && !/[/:@]/.test(value[end])) end++
    // Preserve the importer's stricter rule: a password may include a slash.
    if (value[end] === ':' && end < value.length - 1) return true
  }
}

function credentialAssignment(value: string): boolean {
  for (const match of value.matchAll(/[:=]/g)) {
    let start = match.index
    while (start > 0 && /\s/.test(value[start - 1])) start--
    const end = start
    while (start > 0 && /[a-z0-9_-]/i.test(value[start - 1])) start--
    let content = match.index + 1
    while (content < value.length && /\s/.test(value[content])) content++
    if (content < value.length && credentialKey(value.slice(start, end))) return true
  }
  return false
}

/** Only a schema-level project repository URL receives the owner/repository exception. */
export function isImportRepoUrlPath(path: string): boolean {
  return /^\$(?:\.document)?\.projects\[\d+\]\.repo_url$/.test(path)
}

/** A generated freshness field name is safe only at its closed schema position. */
export function isCredentialKeyAtPath(value: string, path: string): boolean {
  if (value === 'authorization_stale_after_ms'
    && /^\$(?:\.document)?(?:\.snapshot)?\.freshness\.authorization_stale_after_ms$/.test(path)) return false
  return isCredentialMaterial(value, 'key')
}

// Each exemption is tied to a complete schema field and a bounded grammar. Long
// unbroken alphanumeric words remain opaque: this preserves the earlier structural
// free-text cells and token-shaped URL segments, even inside an otherwise valid slug.
const IDENTIFIER_BLOB_RE = /[A-Fa-f0-9]{32,}|[A-Za-z0-9]{24,}/
const IDENTIFIER_GRAMMARS: Readonly<Record<string, RegExp>> = {
  'acl_rules.rule_id': /^[a-z0-9][a-z0-9._-]{0,127}$/,
  'acl_rules.subject_pattern': /^(?:\*|[A-Za-z0-9][A-Za-z0-9._:-]{0,254}\*?)$/,
  'acl_rules.target_pattern': /^(?:\*|[A-Za-z0-9][A-Za-z0-9._:-]{0,254}\*?)$/,
  'acl_rules.capability_pattern': /^(?:\*|[A-Za-z0-9][A-Za-z0-9._:-]{0,254}\*?)$/,
  'projects.project_id': /^[a-z0-9][a-z0-9._-]{0,127}$/,
  'projects.name': /^[A-Za-z0-9][A-Za-z0-9 ._-]{0,127}$/,
  'projects.base_ref': /^(?=.{1,255}$)[A-Za-z0-9][A-Za-z0-9._-]*(?:\/[A-Za-z0-9][A-Za-z0-9._-]*)*$/,
  'projects.policy_ref': /^(?=.{1,512}$)[A-Za-z0-9][A-Za-z0-9._:-]*(?:\/[A-Za-z0-9][A-Za-z0-9._:-]*)*$/,
  'projects.workspace_selector': /^(?=.{1,1000}$)\/?[A-Za-z0-9][A-Za-z0-9._-]*(?:\/[A-Za-z0-9][A-Za-z0-9._-]*)*$/,
}

/** The caller, rather than untrusted JSON keys, selects the document schema. */
export type ImportDocumentKind = 'import-document' | 'project-map' | 'import-report' | 'access-policy' | 'other'

/** Whether a complete schema identifier may skip only the opaque heuristics. */
export function isImportIdentifierValue(value: string, path: string, documentKind: ImportDocumentKind = 'other'): boolean {
  // Only a generated import report contains the real document under $.document.
  const root = documentKind === 'import-report' ? '$.document' : '$'
  if (!['import-document', 'project-map', 'import-report'].includes(documentKind) || !path.startsWith(root + '.')) return false
  const schemaPath = '$' + path.slice(root.length)
  if (documentKind === 'project-map' && !/^\$\.projects\[\d+\]\.[a-z_]+$/.test(schemaPath)) return false
  if (!/^\$\.(acl_rules|projects)\[\d+\]\.[a-z_]+$/.test(schemaPath)) return false
  if (IDENTIFIER_BLOB_RE.test(value)) return false
  if (isImportRepoUrlPath(schemaPath)) {
    const parts = ownerRepoUrlParts(value)
    // URL parsing can normalize host spellings. Bound and check the raw authority
    // too, so an escaped host or a binary blob cannot become an exempt URL.
    // Preserve Tier 1 on each component: exact credential names are not whole URL tokens.
    return value.length <= 1000 && parts !== null
      && /^(?:https?|ssh):\/\/[A-Za-z0-9.-]{1,253}(?::[0-9]{1,5})?\//i.test(value)
      && parts.every(part => !IDENTIFIER_BLOB_RE.test(part) && !isCredentialMaterial(part, 'value', true))
  }
  const field = /^\$\.(acl_rules|projects)\[\d+\]\.([a-z_]+)$/.exec(schemaPath)
  const grammar = field ? IDENTIFIER_GRAMMARS[`${field[1]}.${field[2]}`] : undefined
  return grammar?.exec(value)?.[0] === value
    && (!['base_ref', 'policy_ref'].includes(field?.[2] ?? '') || !value.includes('..'))
}

/** Apply field grammars before the shared bounded credential inspection. */
export function isStandingAgentConfigIdentifier(value: string, path: string, configKey?: string): boolean {
  return ((configKey === 'access-policy.launcher' && /\.allowed_creators\[\d+\]$/.test(path))
      || (configKey === 'pm.contract' && /\.(?:agent_ids\[\d+\]|subject_pattern)$/.test(path))
      || (configKey === 'launcher.standing_agent_ids' && /\.value\[\d+\]$/.test(path)))
    && /^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value(?:\[\d+\]|\.(?:allowed_creators\[\d+\]|agent_ids\[\d+\]|subject_pattern))$/.test(path)
    && /^[a-z0-9-]{1,64}\*?$/.test(value) && !IDENTIFIER_BLOB_RE.test(value)
}

/** A scoped workflow repository is exactly owner/name, with credential checks on each component. */
export function isScopedWorkflowRepoIdentifier(value: string, path: string, configKey?: string): boolean {
  if (!/^(?:task|epic)\.[1-9][0-9]*\.oneshot\.repo$/.test(configKey ?? '')
    || !/^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value$/.test(path)
    || value.length > 201 || !/^[A-Za-z0-9][A-Za-z0-9._-]*\/[A-Za-z0-9][A-Za-z0-9._-]*$/.test(value)) return false
  return value.split('/').every(part => part !== '.' && part !== '..' && !IDENTIFIER_BLOB_RE.test(part)
    && !isCredentialMaterial(part, 'value', true))
}

/** Full source pins receive an identifier exemption only in a typed scoped workflow source. */
export function isScopedWorkflowSourceIdentifier(value: string, path: string, configKey?: string): boolean {
  return /^(?:task|epic)\.[1-9][0-9]*\.oneshot\.source_sha$/.test(configKey ?? '')
    && /^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value$/.test(path)
    && isFullGitCommit(value)
}

/** A startup CWD is a path, not free text. Inspect every component with the FULL
 * credential policy; only the whole-path encoded-run heuristic is inapplicable. */
export function startupCwdConfigPathParts(value: string, path: string, configKey?: string): string[] | null {
  if (!/^(?:agent\.[a-z0-9-]{1,64}|codex\.startup)\.codex\.gw\.default\.cwd$/.test(configKey ?? '')
    || !/^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value$/.test(path)
    || value.length > 4096 || !/^\/(?:[A-Za-z0-9_. -]+(?:\/[A-Za-z0-9_. -]+)*)?$/.test(value)) return null
  const parts = value.split('/').filter(Boolean)
  return parts.some(part => part === '.' || part === '..') ? null : parts
}

/** Scope bundles carry structured identifiers. Inspect each component for credential material. */
export function roleScopeConfigParts(value: string, path: string, configKey?: string): string[] | null {
  if (configKey === 'pm.contract'
    && /^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value\.(?:working_branch_patterns|protected_branches|repo_owners)\[\d+\]$/.test(path)
    && value.length <= 128 && /^[A-Za-z0-9_./*-]+$/.test(value) && !value.includes('..')) {
    return value.split('/').filter(Boolean)
  }

  if (!((configKey === 'access-policy.launcher' && /\.allowed_scopes\[\d+\]$/.test(path)) || configKey === 'access-policy.roles')
    || !/^\$(?:\.document(?:\.snapshot)?)?\.config\[\d+\]\.value\.[A-Za-z0-9_.-]{1,64}(?:\.scopes)?\[\d+\]$/.test(path)
    || value.length > 512 || !/^(?:taskboard|forgejo|vault):[A-Za-z0-9_.:/*-]+$/.test(value)
    || value.includes('..')) return null
  // `secrets` is a Vault mount identifier in a scope, not credential material.
  return value.split(/[:/]+/).filter((part, index) => part && !(value.startsWith('vault:path:') && index === 2 && part === 'secrets'))
}

export function isCredentialMaterialAtPath(value: string, path: string, generatedReport = false, documentKind: ImportDocumentKind = 'other', configKey?: string): boolean {
  if (isScopedWorkflowSourceIdentifier(value, path, configKey)) return isCredentialMaterial(value, 'value', true)
  if ((documentKind === 'import-document' || documentKind === 'import-report') && (isStandingAgentConfigIdentifier(value, path, configKey) || isScopedWorkflowRepoIdentifier(value, path, configKey))) {
    return isCredentialMaterial(value, 'value', true)
  }
  const scopeParts = roleScopeConfigParts(value, path, configKey)
  if (scopeParts) return scopeParts.some(part => isCredentialMaterial(part, 'value', true))
  const cwdParts = documentKind === 'import-document' || documentKind === 'import-report'
    ? startupCwdConfigPathParts(value, path, configKey) : null
  if (cwdParts) return cwdParts.some(part => isCredentialMaterial(part))
  if (isImportIdentifierValue(value, path, documentKind)) return isCredentialMaterial(value, 'value', true)
  if (isImportFreeTextPath(path) && isUnsafeImportFreeText(value)) return true
  // Only callers producing a generated report can exempt its derived handles.
  // Generated handles have a closed hex grammar and are already sensitivity-gated.
  if (generatedReport && (/^\$\.inventory\.conflicts\[\d+\]\.variants\[\d+\]\.fingerprint$/.test(path) && /^[a-f0-9]{16}$/.test(value)
    || /^\$\.report\.dropped\[\d+\]\.value_sha256$/.test(path) && /^[a-f0-9]{12}$/.test(value))) return isCredentialMaterial(value, 'value', true)
  const parts = isImportRepoUrlPath(path) ? ownerRepoUrlParts(value) : null
  return parts ? parts.some(part => isCredentialMaterial(part)) : isCredentialMaterial(value)
}

const REPO_PATH_SEGMENT_RE = /^[A-Za-z0-9._-]+$/

/** Host and owner/repo segments of a credential-free repository URL, or null for another shape. */
export function ownerRepoUrlParts(value: string): string[] | null {
  // URL normalizes dot segments and backslashes. Validate the raw path first.
  const raw = /^(https?|ssh):\/\/([^/?#\\]+)\/([^?#]*)$/i.exec(value)
  if (!raw) return null
  const segments = raw[3].split('/')
  if (segments.length !== 2 || segments.some(segment => !REPO_PATH_SEGMENT_RE.test(segment)
    || segment === '.' || segment === '..' || /%2f|%5c|%2e/i.test(segment))) return null
  if (segments[0].length > 40 || segments[1].length > 100) return null
  let url: URL
  try {
    url = new URL(value)
  } catch {
    return null
  }
  if (!['http:', 'https:', 'ssh:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) return null
  return [url.host, ...segments]
}

/** Closed program-generated codes; operator messages are details, never codes. */
const RUNTIME_CONFIG_ERROR_CODES = new Set([
  'runtime_config_validation_failed',
  'runtime_config_migration_out_of_order',
  'runtime_config_migration_not_recorded',
  'runtime_config_migration_file_name_invalid',
  'revision_missing_surfaces',
  'rollback_missing_surfaces',
  'bad_authorization_stale_ms',
  'bad_configuration_stale_ms',
  'bad_project_mode',
  'import_source_limit',
  'input_refused',
  'out_exists',
  'out_unwritable',
  'authorization_stale_ms_required',
  'bad_access_policy_document',
  'bad_actor_id',
  'bad_argument',
  'bad_artifact_digest',
  'bad_artifact_digests',
  'bad_authorization-stale-ms',
  'bad_capabilities',
  'bad_configuration-stale-ms',
  'bad_dates',
  'bad_deployment_id',
  'bad_deployments',
  'bad_enabled',
  'bad_env_key',
  'bad_identity',
  'bad_import_row',
  'bad_import_shape',
  'bad_import_source_ref',
  'bad_import_value_type',
  'bad_inventory_source',
  'bad_inventory_source_shape',
  'bad_json',
  'bad_legacy_import_collections',
  'bad_legacy_import_document',
  'bad_legacy_import_schema',
  'bad_mode',
  'bad_presence_wait_ms',
  'bad_project-mode',
  'bad_project_map',
  'bad_project_repo_url',
  'bad_reason',
  'bad_revision',
  'bad_schema',
  'bad_source-revision',
  'bad_source_commit',
  'bad_value_json',
  'base_ref_required',
  'caller_asserted_actor_forbidden',
  'capability',
  'configuration_stale_ms_required',
  'database_url_required',
  'deployment',
  'deployment_required',
  'enabled_required',
  'entry_id_required',
  'file',
  'freshness_required',
  'import_collection_limit',
  'import_cycle',
  'import_depth_limit',
  'import_document_invalid',
  'import_document_missing_surfaces',
  'import_node_limit',
  'import_string_limit',
  'input_file_bad_utf8',
  'input_file_too_large',
  'inventory_source_bad_json',
  'inventory_sources_required',
  'key',
  'legacy_import_missing_surfaces',
  'migrate_positional_rejected',
  'mode_required',
  'name',
  'out_is_an_input',
  'policy_ref_required',
  'project_id_required',
  'project_mode_required',
  'projection_failed',
  'projection_pending',
  'reason',
  'redis_url_required',
  'repo_url_required',
  'requester_binding_cycle',
  'requester_binding_origin_mismatch',
  'requester_binding_origin_missing',
  'requester_binding_transport_mismatch',
  'revision_required',
  'rule_id_required',
  'runtime_config_activation_receipt_conflict',
  'runtime_config_active_revision_changed',
  'runtime_config_admin_capability_denied',
  'runtime_config_admin_clock_skew_invalid',
  'runtime_config_admin_credential_expired',
  'runtime_config_admin_credential_file_required',
  'runtime_config_admin_credential_invalid',
  'runtime_config_admin_credential_untrusted',
  'runtime_config_admin_deployment_denied',
  'runtime_config_admin_reason_invalid',
  'runtime_config_admin_request_id_invalid',
  'runtime_config_admin_unauthenticated',
  'runtime_config_clone_source_missing',
  'runtime_config_commit_content_changed',
  'runtime_config_commit_hash_mismatch',
  'runtime_config_consumer_anchor_invalid',
  'runtime_config_consumer_anchor_key_invalid',
  'runtime_config_consumer_anchor_key_missing',
  'runtime_config_consumer_anchor_missing',
  'runtime_config_consumer_state_invalid',
  'runtime_config_consumer_state_key_missing',
  'runtime_config_consumer_state_lock_timeout',
  'runtime_config_crypto_hold_timeout_invalid',
  'runtime_config_database_url_required',
  'runtime_config_deployment_mismatch',
  'runtime_config_deployment_missing',
  'runtime_config_failed',
  'runtime_config_initial_policy_required',
  'runtime_config_legacy_source_bad_collections',
  'runtime_config_legacy_source_bad_schema',
  'runtime_config_legacy_source_ref_invalid',
  'runtime_config_legacy_source_write_surface_not_legacy',
  'runtime_config_no_committed_revision',
  'runtime_config_parent_argument_mismatch',
  'runtime_config_parent_conflict',
  'runtime_config_policy_missing',
  'runtime_config_projection_claim_lost',
  'runtime_config_projection_claim_required',
  'runtime_config_projection_deployment_scope_invalid',
  'runtime_config_projection_deployment_scope_mismatch',
  'runtime_config_projection_lease_invalid',
  'runtime_config_projection_pending',
  'runtime_config_projection_signing_key_file_required',
  'runtime_config_projection_signing_key_id_required',
  'runtime_config_projection_snapshot_invalid',
  'runtime_config_projector_deployment_id_invalid',
  'runtime_config_projector_deployment_id_required',
  'runtime_config_projector_id_invalid',
  'runtime_config_projector_retry_range_invalid',
  'runtime_config_rebuild_requires_current_committed_revision',
  'runtime_config_rebuild_rollback_refused',
  'runtime_config_redis_url_required',
  'runtime_config_request_id_conflict',
  'runtime_config_revision_missing',
  'runtime_config_revision_not_committed',
  'runtime_config_revision_not_mutable',
  'runtime_config_revision_not_validated',
  'runtime_config_rollback_source_not_committed',
  'runtime_config_signing_key_file_required',
  'runtime_config_signing_key_id_invalid',
  'runtime_config_signing_key_id_required',
  'runtime_config_signing_seed_invalid',
  'runtime_config_trust_admin_clock_skew_invalid',
  'runtime_config_trust_file_required',
  'runtime_config_trust_key_id_invalid',
  'runtime_config_trust_keys_invalid',
  'runtime_config_trust_public_key_invalid',
  'runtime_config_trust_schema_invalid',
  'runtime_config_validation_conflict',
  'runtime_config_validation_stale',
  'secret_key_refused',
  'secret_material_refused',
  'secret_value_refused',
  'source_revision_required',
  'standing_agent_ids_empty',
  'subject',
  'target',
  'unknown_import_field',
  'unknown_runtime_config_command',
  'unknown_surface',
  'unreadable_file',
  'unsafe_access_policy_document',
  'unsafe_input_file',
  'unsafe_project_map',
  'value_json_required',
  'workspace_selector_required',
])

/** Return only a code emitted by a known runtime-config failure site. */
export function runtimeConfigErrorCode(value: string): string | null {
  return RUNTIME_CONFIG_ERROR_CODES.has(value) ? value : null
}
