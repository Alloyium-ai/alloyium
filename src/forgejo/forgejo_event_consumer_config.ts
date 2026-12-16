/**
 * Settings of the Forgejo event consumer: one JSON file, validated with bounds, re-read at run time.
 *
 * The rules (keys, shapes, bounds, cross-checks, restart-only fields) are data in
 * `forgejo_event_consumer_settings.schema.json`. This module validates with that file, and the
 * sample-owner/example-cluster CI validates each overlay settings.json with a byte copy of it, so both
 * sides apply one rule set.
 *
 * The file is a Kubernetes ConfigMap mounted as a volume (sample-owner/example-cluster
 * clusters/nodeb-kind/alloyium/forgejo-event-consumer), so the git commit that changes it is the
 * audit record (actor, reason, revision) and a revert is the rollback. The consumer re-reads the
 * file when the mount directory changes (`forgejo_event_consumer_reload.ts`). Nothing operational
 * has a code default: every value comes from the file.
 *
 * Restart fields (schema `restart: true`: bus and Redis addresses, connect timeout, stream,
 * subject prefix, durable name, queue prefix, health port) are read only at start. A change to
 * one of them ends the process cleanly, and the pod restarts with the new values.
 */
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import SCHEMA from '../../config/forgejo_event_consumer_settings.schema.json'

export const LOG_LEVELS = ['debug', 'info', 'warn', 'error'] as const
export type LogLevel = (typeof LOG_LEVELS)[number]

/** Hex characters of a settings revision id (display width only). */
const REVISION_HEX_CHARS = 12

/** The isolated verdict delivery section; absent or `enabled: "off"` means no verdict consumption. */
export type VerdictSettings = {
  enabled: boolean
  repos: string[]
  environment: string
  requester: string
  durable: string
  signingKeyFile: string
  busNatsUrl: string
  busRedisUrl: string
  recordTtlDays: number
}

/** One validated settings revision. */
export type ConsumerSettings = {
  nats: { url: string, stream: string, subjectPrefix: string, durable: string, connectTimeoutMs: number }
  redis: { url: string }
  intake: { prefix: string, requester: string, endpoint: string, recordTtlDays: number }
  scope: { repos: string[], excludeRepos: string[], basePatterns: string[], codeReviewerLogin: string, securityAuditorLogin?: string }
  trust: { publisher: string, publicKeys: string[] }
  forgejo: { url: string, tokenFile: string, timeoutMs: number }
  consumer: { ackWaitSeconds: number, maxDeliver: number, maxAckPending: number }
  fetch: { batch: number, expiresMs: number }
  retry: { baseSeconds: number, maxSeconds: number }
  health: { port: number, staleAfterSeconds: number }
  logLevel: LogLevel
  verdict?: VerdictSettings
}

/** One node of the settings schema file. */
export type SchemaNode =
  | { type: 'object', keys: Record<string, SchemaNode>, optional?: boolean }
  | { type: 'text', pattern: string, restart?: boolean, optional?: boolean }
  | { type: 'whole', min: number, max: number, restart?: boolean }
  | { type: 'list', min: number, max: number, item: string, restart?: boolean }
  | { type: 'enum', values: string[], restart?: boolean }

/** One operand of a cross-check: the product of field values and numbers, or the sum of such products. */
export type SchemaCheckOperand = Array<string | number> | { sum: Array<Array<string | number>> }

/** One cross-check: the value of `left` compared with the value of `right`. */
export type SchemaCheck = { left: SchemaCheckOperand, op: '<' | '<=', right: SchemaCheckOperand, message: string }

/** The settings schema file. */
export type SettingsSchema = { id: string, root: SchemaNode, checks: SchemaCheck[] }

/** The schema the consumer validates with. */
export const SETTINGS_SCHEMA = SCHEMA as unknown as SettingsSchema

/** A settings file that cannot be adopted. */
export class SettingsError extends Error {
  constructor(readonly errors: string[]) {
    super(`settings rejected: ${errors.join('; ')}`)
    this.name = 'SettingsError'
  }
}

type Raw = Record<string, unknown>

function isObject(value: unknown): value is Raw {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

const joinPath = (at: string, key: string): string => (at ? `${at}.${key}` : key)

/** The value at a dotted path, or undefined. */
export function valueAt(raw: unknown, path: string): unknown {
  return path.split('.').reduce<unknown>((value, key) => (isObject(value) ? value[key] : undefined), raw)
}

function nodeErrors(node: SchemaNode, value: unknown, at: string): string[] {
  switch (node.type) {
    case 'object':
      return objectErrors(node, value, at)
    case 'text':
      if (node.optional && value === undefined) return []
      return typeof value === 'string' && new RegExp(node.pattern).test(value) ? [] : [`${at} is missing or does not match /${node.pattern}/`]
    case 'whole':
      return Number.isSafeInteger(value) && (value as number) >= node.min && (value as number) <= node.max
        ? [] : [`${at} must be a whole number from ${node.min} to ${node.max}`]
    case 'list': {
      const item = new RegExp(node.item)
      const ok = Array.isArray(value) && value.length >= node.min && value.length <= node.max
        && value.every((entry) => typeof entry === 'string' && item.test(entry))
      return ok ? [] : [`${at} must be a list of ${node.min} to ${node.max} valid patterns`]
    }
    case 'enum':
      return node.values.includes(value as string) ? [] : [`${at} must be one of ${node.values.join(', ')}`]
  }
}

function objectErrors(node: Extract<SchemaNode, { type: 'object' }>, value: unknown, at: string): string[] {
  // An optional object (an additive section such as `verdict`) may be absent: the section is
  // simply not in force. A present value is validated like any other object.
  if (value === undefined) return node.optional ? [] : [`${at || 'settings'} must be an object`]
  if (!isObject(value)) return [`${at || 'settings'} must be an object`]
  // Own-property check only: `key in node.keys` walks the prototype chain, so a settings key
  // named `toString`, `constructor` or a JSON-parsed own `__proto__` would be accepted.
  const unknown = Object.keys(value).filter((key) => !Object.hasOwn(node.keys, key)).map((key) => `${joinPath(at, key)} is not a known key`)
  const inner = Object.entries(node.keys).flatMap(([key, child]) => nodeErrors(child, value[key], joinPath(at, key)))
  return [...unknown, ...inner]
}

function product(raw: unknown, terms: Array<string | number>): number {
  return terms.reduce<number>((acc, term) => acc * (typeof term === 'number' ? term : Number(valueAt(raw, term))), 1)
}

/** The value of one operand: a product of terms, or the sum of the products of its groups. */
function operandValue(raw: unknown, operand: SchemaCheckOperand): number {
  if (Array.isArray(operand)) return product(raw, operand)
  return operand.sum.reduce<number>((acc, terms) => acc + product(raw, terms), 0)
}

function checkErrors(schema: SettingsSchema, raw: unknown): string[] {
  return schema.checks.filter((check) => {
    const left = operandValue(raw, check.left)
    const right = operandValue(raw, check.right)
    return !(check.op === '<' ? left < right : left <= right)
  }).map((check) => check.message)
}

/**
 * Every problem of one parsed settings document under a schema.
 *
 * The cross-checks run only when every field is valid, so a check never reads a bad value.
 */
export function schemaErrors(schema: SettingsSchema, raw: unknown): string[] {
  const errors = nodeErrors(schema.root, raw, '')
  return errors.length ? errors : checkErrors(schema, raw)
}

/** The dotted paths of the restart-only fields of a schema. */
export function restartPaths(node: SchemaNode = SETTINGS_SCHEMA.root, at = ''): string[] {
  if (node.type === 'object') return Object.entries(node.keys).flatMap(([key, child]) => restartPaths(child, joinPath(at, key)))
  return node.restart ? [at] : []
}

const text = (raw: unknown, path: string): string => valueAt(raw, path) as string
const whole = (raw: unknown, path: string): number => valueAt(raw, path) as number
const list = (raw: unknown, path: string): string[] => [...new Set(valueAt(raw, path) as string[])]

function toSettings(raw: unknown): ConsumerSettings {
  const settings: ConsumerSettings = {
    nats: { url: text(raw, 'nats.url'), stream: text(raw, 'nats.stream'), subjectPrefix: text(raw, 'nats.subject_prefix'), durable: text(raw, 'nats.durable'), connectTimeoutMs: whole(raw, 'nats.connect_timeout_ms') },
    redis: { url: text(raw, 'redis.url') },
    intake: { prefix: text(raw, 'intake.prefix'), requester: text(raw, 'intake.requester'), endpoint: text(raw, 'intake.endpoint'), recordTtlDays: whole(raw, 'intake.record_ttl_days') },
    scope: {
      repos: list(raw, 'scope.repos'), excludeRepos: list(raw, 'scope.exclude_repos'), basePatterns: list(raw, 'scope.base_patterns'),
      codeReviewerLogin: text(raw, 'scope.code_reviewer_login'),
      securityAuditorLogin: valueAt(raw, 'scope.security_auditor_login') as string | undefined,
    },
    trust: { publisher: text(raw, 'trust.publisher'), publicKeys: list(raw, 'trust.public_keys') },
    forgejo: { url: text(raw, 'forgejo.url'), tokenFile: text(raw, 'forgejo.token_file'), timeoutMs: whole(raw, 'forgejo.timeout_ms') },
    consumer: { ackWaitSeconds: whole(raw, 'consumer.ack_wait_seconds'), maxDeliver: whole(raw, 'consumer.max_deliver'), maxAckPending: whole(raw, 'consumer.max_ack_pending') },
    fetch: { batch: whole(raw, 'fetch.batch'), expiresMs: whole(raw, 'fetch.expires_ms') },
    retry: { baseSeconds: whole(raw, 'retry.base_seconds'), maxSeconds: whole(raw, 'retry.max_seconds') },
    health: { port: whole(raw, 'health.port'), staleAfterSeconds: whole(raw, 'health.stale_after_seconds') },
    logLevel: text(raw, 'log_level') as LogLevel,
  }
  if (valueAt(raw, 'verdict') !== undefined) {
    settings.verdict = {
      enabled: text(raw, 'verdict.enabled') === 'on',
      repos: list(raw, 'verdict.repos'),
      environment: text(raw, 'verdict.environment'),
      requester: text(raw, 'verdict.requester'),
      durable: text(raw, 'verdict.durable'),
      signingKeyFile: text(raw, 'verdict.signing_key_file'),
      busNatsUrl: text(raw, 'verdict.bus_nats_url'),
      busRedisUrl: text(raw, 'verdict.bus_redis_url'),
      recordTtlDays: whole(raw, 'verdict.record_ttl_days'),
    }
  }
  return settings
}

/**
 * Validate one parsed settings document.
 *
 * Args:
 *   raw: The parsed JSON.
 *
 * Returns:
 *   The settings. Raises SettingsError with every problem found.
 */
export function validateSettings(raw: unknown): ConsumerSettings {
  const errors = schemaErrors(SETTINGS_SCHEMA, raw)
  if (errors.length) throw new SettingsError(errors)
  const settings = toSettings(raw)
  if (settings.verdict?.enabled && !settings.scope.securityAuditorLogin) {
    throw new SettingsError(['verdict delivery requires scope.security_auditor_login'])
  }
  if (settings.scope.securityAuditorLogin?.toLowerCase() === settings.scope.codeReviewerLogin.toLowerCase()) {
    throw new SettingsError(['scope.security_auditor_login must differ from scope.code_reviewer_login'])
  }
  return settings
}

/** The restart-only fields whose values differ between two parsed documents. */
export function restartChanges(before: unknown, after: unknown): string[] {
  return restartPaths().filter((path) => JSON.stringify(valueAt(before, path)) !== JSON.stringify(valueAt(after, path)))
}

/** What one read of the file found. */
export type Refresh =
  | { kind: 'unchanged' }
  | { kind: 'candidate', revision: string, settings: ConsumerSettings, raw: unknown }
  | { kind: 'rejected', revision: string, errors: string[] }
  | { kind: 'restart_required', revision: string, fields: string[] }

/**
 * The settings file in force: the last adopted revision.
 *
 * `read` validates the file and returns a candidate; `adopt` puts a candidate in force. The caller
 * adopts a candidate only after it applied the candidate to the bus (`forgejo_event_consumer_reload.ts`),
 * so the revision in force always equals what the durable consumer has.
 */
export class SettingsFile {
  private settings: ConsumerSettings
  private raw: unknown
  private revisionId: string

  /**
   * Read and validate the first revision. Raises SettingsError or an I/O error: a process that
   * cannot read a valid first revision does not start.
   */
  constructor(private readonly path: string, private readonly readText: (path: string) => string = (p) => readFileSync(p, 'utf8')) {
    const text = this.readText(this.path)
    this.raw = parseJson(text)
    this.settings = validateSettings(this.raw)
    this.revisionId = revisionOf(text)
  }

  /** The settings in force. */
  get current(): ConsumerSettings {
    return this.settings
  }

  /** The revision id in force (a hash of the file text). */
  get revision(): string {
    return this.revisionId
  }

  /** Re-read the file. Nothing is adopted here. */
  read(): Refresh {
    let text: string
    try {
      text = this.readText(this.path)
    } catch (err) {
      return { kind: 'rejected', revision: this.revisionId, errors: [`read failed: ${(err as Error).message}`] }
    }
    const revision = revisionOf(text)
    if (revision === this.revisionId) return { kind: 'unchanged' }
    let raw: unknown
    let next: ConsumerSettings
    try {
      raw = parseJson(text)
      next = validateSettings(raw)
    } catch (err) {
      return { kind: 'rejected', revision, errors: err instanceof SettingsError ? err.errors : [(err as Error).message] }
    }
    const fields = restartChanges(this.raw, raw)
    if (fields.length) return { kind: 'restart_required', revision, fields }
    return { kind: 'candidate', revision, settings: next, raw }
  }

  /** Put a candidate from `read` in force. */
  adopt(candidate: Extract<Refresh, { kind: 'candidate' }>): void {
    this.settings = candidate.settings
    this.raw = candidate.raw
    this.revisionId = candidate.revision
  }
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    throw new SettingsError(['settings file is not valid JSON'])
  }
}

function revisionOf(text: string): string {
  return createHash('sha256').update(text).digest('hex').slice(0, REVISION_HEX_CHARS)
}
