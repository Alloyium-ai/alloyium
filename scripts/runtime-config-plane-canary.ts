#!/usr/bin/env bun
// Runtime configuration plane acceptance canary (ticket 11200, epic 10182).
//
// This canary drives the REAL administration CLI (`bun run runtime-config`) and the REAL
// outbox projector (`RuntimeConfigOutboxProjector`, the code the `runtime-config` compose
// profile runs) against a throwaway PostgreSQL and a throwaway Redis. It prints one PASS/FAIL
// row per acceptance item plus the evidence that produced the verdict.
//
// SAFETY: pure preflight canonicalizes DSN hosts and refuses live names/addresses. Execution
// additionally requires this run's labeled internal network, verifies EVERY DNS answer against
// its inspected container addresses/subnets, and pins the URLs to verified IPs before connecting.
// `--preflight-only` performs only the pure check; it never claims DNS/network verification.
//
// HARNESS CONTRACT (CI and local runs): choose a fresh lowercase [a-z0-9-] run id (1..64 chars,
// starting with a letter/digit), pass --run-id or RUNTIME_CONFIG_CANARY_RUN_ID. Create an INTERNAL
// network named runtime-config-pr-<run-id>, with label alloyium.runtime-config-canary.run-id=<run-id>.
// Name its PostgreSQL and Redis containers runtime-config-pr-<run-id>-postgres/-redis and set the
// SAME label on each at creation. No published ports; use tmpfs data. After creating both, export
// RUNTIME_CONFIG_CANARY_NETWORK_INSPECT="$(docker network inspect runtime-config-pr-<run-id>)".
// This network-only JSON contains no container environment/secrets. The PostgreSQL workflow
// supplies both env variables. A local harness must do the same; unlabeled legacy runs refuse.
// Allow only those container names (or runtime-config-pr-*). With no container options, outages
// use verified-closed loopback ports and dump/restore is an explicit SKIP; no Docker socket needed.
//
// Optional --pg-container/--redis-container/--pg-dump-container require access to docker inspect.
// Each is resolved to an immutable ID and freshly inspected before EVERY stop/start/exec. It
// must carry the run label, have only the run network, and match the verified endpoint IP. For
// stop/start, create it with a static --ip so Docker's IPAMConfig preserves that address while
// stopped. Commands use the verified immutable ID, never the supplied name. A local run is:
//   bun scripts/runtime-config-plane-canary.ts --run-id "$run_id" \
//     --database-url "$throwaway_database_url" --redis-url "$throwaway_redis_url" \
//     --allowed-host 'runtime-config-pr-*' --work-dir "$canary_work_dir"
// Network inspect is a trusted harness handoff, not a user-authentication boundary: do not supply
// fabricated JSON. Live resolved addresses are refused independently of that handoff.
import { createHash, randomUUID } from 'node:crypto'
import { mkdir, writeFile } from 'node:fs/promises'
import { lookup } from 'node:dns/promises'
import { BlockList, isIP } from 'node:net'
import { join } from 'node:path'
import { RedisClient, SQL } from 'bun'
import { PostgresRuntimeConfigRepository } from '../src/runtime/runtime_config_control_plane.ts'
import {
  MemoryProjectionConsumerStateStore,
  RedisRuntimeConfigProjection,
  RedisRuntimeConfigProvider,
  runtimeConfigActiveKey,
  runtimeConfigSnapshotKey,
  type ProjectionLastGoodEvent,
  type RuntimeConfigRedis,
} from '../src/runtime/runtime_config_projection.ts'
import { RuntimeConfigOutboxProjector } from '../src/runtime/runtime_config_projector.ts'
import {
  RuntimeConfigResolver,
  REGISTERED_RUNTIME_CONFIG_SURFACES,
  bindDirectRequester,
  isValidDeploymentId,
  redactRuntimeConfigOutput,
  snapshotSha256,
  type ProjectionReadResult,
  type RuntimeConfigSnapshot,
} from '../src/runtime/runtime_config_plane.ts'
import { loadRuntimeConfigProjectionSigner, loadRuntimeConfigTrust } from '../src/runtime/runtime_config_trust.ts'

export const CANARY_MIGRATION = 'migrations/2026081401_runtime_config_plane.sql'
export const LIVE_DATABASE_NAME = 'alloyium_runtime_config'
const LIVE_DATABASE_FAMILY = /^alloyium_(runtime_)?config(_[a-z0-9]+)*$/i
export const CANARY_RUN_LABEL = 'alloyium.runtime-config-canary.run-id'
/** Deployments this canary creates always carry this prefix; anything else in the target is foreign. */
export const CANARY_DEPLOYMENT_PREFIX = 'canary-'
const REDIS_KEY_PREFIX = 'alloyium:runtime-config:'
const REDIS_OP_TIMEOUT_MS = 5_000
/**
 * Default deployment-id draw limit. The snapshot rule refuses about 0.1% of random suffixes, so
 * 8 refused draws in a row means the run id itself is refused.
 */
export const DEFAULT_DEPLOYMENT_ID_DRAWS = 8
/**
 * Accepted range of the draw limit. At least one draw must run. Above 64 draws a refusal only comes
 * later: at a 0.1% refusal rate, 64 refused draws in a row do not occur for a valid run id.
 */
export const DEPLOYMENT_ID_DRAWS_BOUNDS = { min: 1, max: 64 } as const

/** Hosts that run a live service the canary must never touch, with the reason. */
const LIVE_HOSTS: Record<string, string> = {
  nodeb: 'nodeb is the production database host',
  'db-server': 'db-server is the production database host',
  'platform-postgres': 'platform-postgres is the shared live plane database server on 5440',
  '192.0.2.243': '192.0.2.243 is nodeb, the production database host',
  nodea: 'nodea runs the live Redis on 16379',
  nodealias: 'nodealias is nodea, which runs the live Redis on 16379',
  '192.0.2.45': '192.0.2.45 is nodea, which runs the live Redis on 16379',
  nodec: 'nodec runs the shared container registry',
}
const LIVE_PORTS: Record<string, number[]> = {
  '192.0.2.243': [5440, 5432],
  '192.0.2.45': [16379, 5432],
  nodea: [16379, 5432],
  nodealias: [16379, 5432],
}

export type CanaryRow = { item: string; status: 'PASS' | 'FAIL' | 'SKIP'; evidence: string }

export type LastGoodStaleEvidence = {
  verifiedRead: ProjectionReadResult
  insideBoundRead: ProjectionReadResult
  afterBoundRead: ProjectionReadResult
  noSnapshotRead: ProjectionReadResult
  insideBoundEvents: ProjectionLastGoodEvent[]
  afterBoundEvents: ProjectionLastGoodEvent[]
  deploymentId: string
  surface: string
}

/** R4 policy: serve verified last-good at any age, alert after the bound, deny without one. */
export function verifiesLastGoodStaleBehavior(evidence: LastGoodStaleEvidence): boolean {
  const { verifiedRead, insideBoundRead, afterBoundRead, noSnapshotRead } = evidence
  if (!verifiedRead.ok) return false
  const { snapshot } = verifiedRead
  const hash = snapshotSha256(snapshot)
  const bound = snapshot.freshness.authorization_stale_after_ms
  const servesVerified = (read: ProjectionReadResult): boolean => read.ok
    && read.snapshot.revision === snapshot.revision && snapshotSha256(read.snapshot) === hash
    && read.telemetry.effective_revision === snapshot.revision && read.telemetry.projection_sha256 === hash
    && read.telemetry.stale === true && read.telemetry.fallback === true && read.telemetry.source === 'last-known-good'
  const insideAge = insideBoundRead.telemetry.stale_age_ms
  const afterAge = afterBoundRead.telemetry.stale_age_ms
  const event = evidence.afterBoundEvents[0]
  return servesVerified(insideBoundRead) && insideAge !== null && insideAge >= 0 && insideAge <= bound
    && servesVerified(afterBoundRead) && afterAge !== null && afterAge > bound
    && evidence.insideBoundEvents.length === 0 && evidence.afterBoundEvents.length === 1
    && event?.event === 'projection_stale' && event.level === 'error'
    && event.deployment_id === evidence.deploymentId && event.purpose === 'authorization'
    && event.surface === evidence.surface && event.project_registry === false
    && event.reason === 'last_good_age_exceeded' && event.alert_trigger === 'freshness_bound'
    && event.source === 'last-known-good'
    && event.revision === snapshot.revision && event.projection_sha256 === hash
    && event.stale_age_ms === afterAge && event.freshness_bound_ms === bound && event.alert_after_ms === 600_000
    && !noSnapshotRead.ok && noSnapshotRead.reason === 'projection_invalid'
    && noSnapshotRead.telemetry.source === 'store-unavailable' && noSnapshotRead.telemetry.fallback === false
    && noSnapshotRead.telemetry.effective_revision === null
}

/** A SHA-256 digest in lower-case hex, as `digest('hex')` and PostgreSQL `encode(..., 'hex')` emit it (a format invariant). */
const SHA256_HEX = /^[a-f0-9]{64}$/

/**
 * How `runtime-config revision inspect` prints a stored snapshot hash.
 *
 * The CLI passes every receipt through `redactRuntimeConfigOutput`. That policy also decodes a
 * trusted hash field and refuses an ambiguous decoding, so a small share of genuine SHA-256
 * digests print as a redaction marker (ticket 12720). The receipt is display output, not the
 * stored value.
 */
export function inspectHashRendering(storedHash: string): unknown {
  const receipt = redactRuntimeConfigOutput({ document: { metadata: { snapshot_sha256: storedHash } } }) as {
    document: { metadata: { snapshot_sha256: unknown } }
  }
  return receipt.document.metadata.snapshot_sha256
}

/** Step 4 hashes: the database column, the Redis pointer, the recomputed Redis snapshot and the CLI receipt. */
export type RecoveryHashes = { stored: string; pointer: string; recomputed: string; inspected: unknown }

/**
 * Step 4 hash agreement, or the mismatch evidence.
 *
 * The stored hash, the pointer hash and the recomputed snapshot hash must be one SHA-256 digest.
 * The CLI receipt must be exactly the output-policy rendering of the stored hash: a receipt that
 * shows another digest, or that skips the policy, still fails.
 */
export function recoveryHashMismatch(hashes: RecoveryHashes): string | null {
  const expectedInspect = inspectHashRendering(hashes.stored)
  if (SHA256_HEX.test(hashes.stored) && hashes.pointer === hashes.stored && hashes.recomputed === hashes.stored
    && hashes.inspected === expectedInspect) return null
  const head = (value: unknown): string => String(value).slice(0, 16)
  return `hash mismatch db=${head(hashes.stored)} pointer=${head(hashes.pointer)} recomputed=${head(hashes.recomputed)} ` +
    `cli_inspect=${head(hashes.inspected)} expected_cli_inspect=${head(expectedInspect)}`
}

export type PreflightTarget = { label: 'database' | 'redis'; url: string }

export type PreflightInput = {
  targets: PreflightTarget[]
  allowedHostPatterns: string[]
  /** An additional live application database name to refuse alongside the known live names. */
  liveDatabaseName?: string
}

export type PreflightRefusal = { rule: string; message: string }

export class CanaryRefusal extends Error {
  constructor(readonly refusals: PreflightRefusal[]) {
    super(`runtime_config_canary_refused: ${refusals.map((entry) => entry.message).join(' | ')}`)
    this.name = 'CanaryRefusal'
  }
}

/** Acceptance failure retains the complete redacted evidence table for the CLI. */
export class CanaryFailure extends Error {
  constructor(readonly rows: CanaryRow[]) {
    super(`canary_failed:${rows.at(-1)?.item ?? 'unknown'}`)
    this.name = 'CanaryFailure'
  }
}

/**
 * Pure refusal check. It reads the DSN text only: no DNS lookup, no socket, no client is
 * created. A caller that reaches this function with a live DSN is refused before anything on
 * the wire can happen.
 */
export function evaluatePreflight(input: PreflightInput): PreflightRefusal[] {
  const refusals: PreflightRefusal[] = []
  if (!input.allowedHostPatterns.length) {
    refusals.push({
      rule: 'throwaway_allowlist_missing',
      message: 'no --allowed-host was given; the canary refuses to run without an explicit throwaway allowlist',
    })
  }
  const liveDatabaseName = input.liveDatabaseName ?? LIVE_DATABASE_NAME
  for (const target of input.targets) {
    let parsed: URL
    try {
      parsed = new URL(target.url)
    } catch {
      refusals.push({ rule: 'unparsable_url', message: `${target.label} URL is not a URL` })
      continue
    }
    const scheme = parsed.protocol.replace(/:$/, '')
    const expected = target.label === 'database' ? ['postgres', 'postgresql'] : ['redis', 'rediss']
    if (!expected.includes(scheme)) {
      refusals.push({ rule: 'wrong_scheme', message: `${target.label} URL scheme ${scheme} is not one of ${expected.join('/')}` })
      continue
    }
    const host = canonicalizeHost(parsed.hostname)
    const port = parsed.port ? Number(parsed.port) : null
    const liveReason = LIVE_HOSTS[host]
    if (liveReason) {
      refusals.push({ rule: 'live_host', message: `${target.label} host ${host} is refused: ${liveReason}` })
      if (port != null && (LIVE_PORTS[host] ?? []).includes(port)) {
        refusals.push({ rule: 'live_port', message: `${target.label} ${host}:${port} is a live service port` })
      }
      continue
    }
    if (!input.allowedHostPatterns.some((pattern) => globMatches(host, pattern))) {
      refusals.push({
        rule: 'host_not_in_throwaway_allowlist',
        message: `${target.label} host ${host} is not a throwaway container created for this run: add it to --allowed-host if this run created it`,
      })
    }
    if (target.label === 'database') {
      const database = decodeURIComponent(parsed.pathname.replace(/^\//, ''))
      if (LIVE_DATABASE_FAMILY.test(database) || database === liveDatabaseName) {
        refusals.push({
          rule: 'live_database_name',
          message: `database name ${database} is the live application database; use a canary database name`,
        })
      }
    }
  }
  return refusals
}

/** Throw once with every refusal, so an operator sees all of them at the same time. */
export function assertPreflight(input: PreflightInput): void {
  const refusals = evaluatePreflight(input)
  if (refusals.length) throw new CanaryRefusal(refusals)
}

/** Before this invocation writes anything, EVERY existing active key is foreign. */
export function findForeignActiveKeys(keys: string[]): string[] {
  return [...keys]
}

/** Deployments this canary would not have written in its own throwaway database. */
export function findForeignDeployments(deployments: string[], ownedDeploymentId?: string): string[] {
  return deployments.filter((id) => id !== ownedDeploymentId)
}

function globMatches(value: string, pattern: string): boolean {
  // Wildcards denote container names, never DNS suffixes, userinfo or address aliases.
  if (pattern.includes('*') && !/^[a-z0-9-]+$/i.test(value)) return false
  const source = canonicalizeHost(pattern)
    .split('*')
    .map((part) => part.replace(/[.+?^${}()|[\]\\]/g, '\\$&'))
    .join('.*')
  return new RegExp(`^${source}$`, 'i').test(value)
}

/** Canonical host/address spelling, including legacy IPv4 and IPv4-mapped IPv6. */
export function canonicalizeHost(value: string): string {
  const host = value.toLowerCase().replace(/\.+$/, '').replace(/^\[|\]$/g, '')
  try {
    const normalized = new URL(`http://${host.includes(':') ? `[${host}]` : host}`).hostname
      .replace(/^\[|\]$/g, '')
    const mapped = /^::ffff:([a-f0-9]{1,4}):([a-f0-9]{1,4})$/.exec(normalized)
    if (!mapped) return normalized
    const high = parseInt(mapped[1], 16)
    const low = parseInt(mapped[2], 16)
    return `${high >> 8}.${high & 255}.${low >> 8}.${low & 255}`
  } catch {
    return host
  }
}

/** Sanitized Docker network inspect: no container environment or credentials. */
export type CanaryNetwork = {
  Id: string
  Name: string
  Internal: boolean
  Labels: Record<string, string>
  IPAM: { Config: { Subnet: string }[] }
  Containers: Record<string, { Name: string; IPv4Address: string; IPv6Address: string }>
}
export type CanaryResolver = (host: string) => Promise<string[]>
const resolveHost: CanaryResolver = async (host) => (await lookup(host, { all: true })).map((answer) => answer.address)

function refuse(rule: string, message: string): never {
  throw new CanaryRefusal([{ rule, message }])
}

/** Require the harness-created internal network for this invocation. */
export function assertRunNetwork(network: CanaryNetwork, runId: string): void {
  if (!/^[a-z0-9][a-z0-9-]{0,63}$/.test(runId)) refuse('run_id', 'a safe per-run id is required')
  if (network.Name !== `runtime-config-pr-${runId}` || network.Internal !== true
    || network.Labels?.[CANARY_RUN_LABEL] !== runId || !/^[a-f0-9]{64}$/.test(network.Id)
    || !network.IPAM?.Config?.length || !network.Containers || !Object.keys(network.Containers).length) {
    refuse('throwaway_network', 'a labeled internal network inspect for this run is required')
  }
}

/** Resolve every answer before any connection, verify membership, and pin the selected IP. */
export async function verifyDestinations(
  targets: PreflightTarget[], network: CanaryNetwork, runId: string, resolve: CanaryResolver = resolveHost,
): Promise<Record<'database' | 'redis', string>> {
  assertRunNetwork(network, runId)
  const subnets = new BlockList()
  for (const { Subnet } of network.IPAM.Config) {
    const [address, bits] = Subnet.split('/')
    const family = isIP(address)
    if (!family || !/^\d+$/.test(bits ?? '')) refuse('throwaway_network', 'invalid throwaway subnet')
    subnets.addSubnet(address, Number(bits), family === 4 ? 'ipv4' : 'ipv6')
  }
  const members = new Set(Object.values(network.Containers).flatMap((container) =>
    [container.IPv4Address, container.IPv6Address].filter(Boolean).map((ip) => canonicalizeHost(ip.split('/')[0]))))
  const pinned = {} as Record<'database' | 'redis', string>
  for (const target of targets) {
    const url = new URL(target.url)
    const host = canonicalizeHost(url.hostname)
    const answers = isIP(host) ? [host] : await withTimeout(resolve(host), 5_000, 'dns.resolve')
    if (!answers.length) refuse('destination_address', `${target.label} resolved to no addresses`)
    for (const answer of answers) {
      const address = canonicalizeHost(answer)
      const family = isIP(address)
      if (LIVE_HOSTS[address] || !family || !members.has(address)
        || !subnets.check(address, family === 4 ? 'ipv4' : 'ipv6')) {
        refuse('destination_address', `${target.label} resolves outside this run's throwaway network or to a live address`)
      }
    }
    const address = canonicalizeHost(answers[0])
    url.hostname = isIP(address) === 6 ? `[${address}]` : address
    pinned[target.label] = url.toString()
  }
  return pinned
}

function loadRunNetwork(raw: string | undefined): CanaryNetwork {
  try {
    const parsed: unknown = JSON.parse(raw ?? '')
    if (!Array.isArray(parsed) || parsed.length !== 1 || !parsed[0]) throw new Error('invalid inspect')
    return parsed[0] as CanaryNetwork
  } catch {
    return refuse('throwaway_network', 'RUNTIME_CONFIG_CANARY_NETWORK_INSPECT must contain one network inspect')
  }
}

// ---------------------------------------------------------------------------------------------
// Process helpers
// ---------------------------------------------------------------------------------------------

export function redact(output: string): string {
  return String(output)
    .replace(/(?:postgres(?:ql)?|rediss?):\/\/[^\s"']+/gi, '[redacted-url]')
    .replace(/password=[^\s&"']+/gi, 'password=[redacted]')
}

export async function findClosedLoopbackPort(): Promise<number> {
  for (let attempt = 0; attempt < 20; attempt++) {
    const server = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: { data() {}, open() {}, drain() {}, close() {}, error() {} },
    })
    const port = server.port
    server.stop(true)
    if (await isLoopbackPortClosed(port)) return port
  }
  throw new Error('canary_no_closed_loopback_port')
}

export async function isLoopbackPortClosed(port: number): Promise<boolean> {
  try {
    const socket = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: { data() {}, open() {}, drain() {}, close() {}, error() {} },
    })
    socket.end()
    return false
  } catch {
    return true
  }
}

async function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`canary_timeout:${label}`)), ms)
  })
  try {
    return await Promise.race([promise, timeout])
  } finally {
    if (timer) clearTimeout(timer)
  }
}

type CommandResult = { code: number; stdout: string; stderr: string }

async function run(command: string[], options: { cwd?: string; env?: Record<string, string>; stdin?: Uint8Array; timeoutMs?: number } = {}): Promise<CommandResult> {
  const proc = Bun.spawn(command, {
    cwd: options.cwd,
    env: { ...Bun.env, ...(options.env ?? {}) } as Record<string, string>,
    stdin: options.stdin ? new Blob([options.stdin]) : 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  })
  const timer = setTimeout(() => { try { proc.kill() } catch {} }, options.timeoutMs ?? 60_000)
  try {
    const [stdout, stderr, code] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ])
    return { code, stdout, stderr }
  } finally {
    clearTimeout(timer)
  }
}

/** The CLI prints the resolved script line first, then the JSON receipt. */
export function parseCliJson(text: string): any | null {
  const start = text.indexOf('{')
  const end = text.lastIndexOf('}')
  if (start < 0 || end < start) return null
  try {
    return JSON.parse(text.slice(start, end + 1))
  } catch {
    return null
  }
}

export type ContainerIdentity = {
  Id: string
  Labels: Record<string, string>
  Networks: Record<string, { NetworkID: string; IPAddress: string; IPAMConfig?: { IPv4Address?: string } | null }>
}

export type OwnedContainer = { id: string; network: CanaryNetwork; runId: string; endpointUrl: string }
type VerifiedContainers = Partial<Record<'pgContainer' | 'redisContainer' | 'pgDumpContainer', OwnedContainer>>

/** Verify only sanitized inspect fields; no container environment is read. */
export function verifyContainerOwnership(
  container: ContainerIdentity, network: CanaryNetwork, runId: string, endpointUrl: string, requireStaticIp = false,
): string {
  assertRunNetwork(network, runId)
  const attachment = container.Networks?.[network.Name]
  const member = network.Containers[container.Id]
  const address = canonicalizeHost(attachment?.IPAddress || attachment?.IPAMConfig?.IPv4Address || '')
  const endpoint = canonicalizeHost(new URL(endpointUrl).hostname)
  if (!/^[a-f0-9]{64}$/.test(container.Id) || container.Labels?.[CANARY_RUN_LABEL] !== runId
    || Object.keys(container.Networks ?? {}).length !== 1 || attachment?.NetworkID !== network.Id
    || !member || canonicalizeHost(member.IPv4Address.split('/')[0]) !== endpoint || address !== endpoint) {
    refuse('container_ownership', 'container label, immutable id, network and endpoint must belong to this run')
  }
  if (requireStaticIp && canonicalizeHost(attachment?.IPAMConfig?.IPv4Address ?? '') !== endpoint) {
    refuse('container_ownership', 'outage injection requires a matching static IPv4 reservation')
  }
  return container.Id
}

async function inspectContainer(reference: string): Promise<ContainerIdentity> {
  // Limit the inspect output to identity fields: full inspect would disclose environment secrets.
  const format = '{"Id":{{json .Id}},"Labels":{{json .Config.Labels}},"Networks":{{json .NetworkSettings.Networks}}}'
  const result = await run(['docker', 'inspect', '--type', 'container', '--format', format, reference])
  if (result.code !== 0) refuse('container_ownership', 'cannot inspect the requested throwaway container')
  try {
    return JSON.parse(result.stdout) as ContainerIdentity
  } catch {
    return refuse('container_ownership', 'invalid container identity inspection')
  }
}

async function prepareContainers(options: CanaryOptions, network: CanaryNetwork, runId: string): Promise<VerifiedContainers> {
  const containers: VerifiedContainers = {}
  for (const key of ['pgContainer', 'redisContainer', 'pgDumpContainer'] as const) {
    const reference = options[key]
    if (!reference) continue
    const endpointUrl = key === 'redisContainer' ? options.redisUrl : options.databaseUrl
    const id = verifyContainerOwnership(
      await inspectContainer(reference), network, runId, endpointUrl, key !== 'pgDumpContainer',
    )
    containers[key] = { id, network, runId, endpointUrl }
  }
  return containers
}

/** Recheck ownership at the moment of action, then operate on the immutable ID. */
export async function runContainer(
  owned: OwnedContainer, action: 'stop' | 'start' | 'exec', args: string[] = [],
  options: { stdin?: Uint8Array; timeoutMs?: number } = {},
): Promise<CommandResult> {
  const id = verifyContainerOwnership(
    await inspectContainer(owned.id), owned.network, owned.runId, owned.endpointUrl, action !== 'exec',
  )
  if (id !== owned.id) refuse('container_ownership', 'immutable container identity changed')
  return await run(['docker', action, ...(options.stdin ? ['-i'] : []), id, ...args], options)
}

// ---------------------------------------------------------------------------------------------
// Canary options and runner
// ---------------------------------------------------------------------------------------------

export type CanaryOptions = {
  repoRoot: string
  databaseUrl: string
  redisUrl: string
  allowedHostPatterns: string[]
  workDir: string
  deploymentId?: string
  /** When set, the canary stops and starts this throwaway container to inject the failure. */
  pgContainer?: string
  redisContainer?: string
  /** When set, the canary `docker exec`s pg_dump and psql in this throwaway container. */
  pgDumpContainer?: string
  /** Harness identity and sanitized network inspect; required even without lifecycle injection. */
  runId?: string
  networkInspect?: string
  /**
   * Deployment-id draw limit; when absent, DEFAULT_DEPLOYMENT_ID_DRAWS. Option only: platform rule 2
   * forbids an environment override (agent-1 ruling 710b6513, PR 577).
   */
  deploymentIdDraws?: number
  nowMs?: () => number
}

export type CanaryResult = {
  deploymentId: string
  rows: CanaryRow[]
  notes: string[]
  revisionIds: Record<string, number>
  workDir: string
}

/** Redis access that can be cut without moving the DSN, exactly like a stopped server. */
export class SwitchableRedis implements RuntimeConfigRedis {
  private live: RedisClient | null = null
  private replacement: RedisClient | null = null
  down = false

  constructor(private readonly liveUrl: string, private readonly replacementUrl: string) {}

  async get(key: string): Promise<string | null> {
    return await withTimeout(this.client().get(key), REDIS_OP_TIMEOUT_MS, 'redis.get')
  }

  async send(command: string, args: string[]): Promise<unknown> {
    return await withTimeout(this.client().send(command, args), REDIS_OP_TIMEOUT_MS, 'redis.send')
  }

  /** Drop the pooled connection so a restarted server gets a fresh one. */
  resetLive(): void {
    try { this.live?.close() } catch {}
    this.live = null
  }

  close(): void {
    try { this.live?.close() } catch {}
    try { this.replacement?.close() } catch {}
    this.live = null
    this.replacement = null
  }

  private client(): RedisClient {
    if (this.down) return (this.replacement ??= new RedisClient(this.replacementUrl))
    return (this.live ??= new RedisClient(this.liveUrl))
  }
}

/**
 * A fresh deployment id for this run that the snapshot rule accepts.
 *
 * The suffix is random. The plane refuses a deployment id that its credential classifier flags
 * (`isValidDeploymentId`, applied in `validateRuntimeConfigSnapshot`), and the refusal surfaced as
 * a random `config.set` failure (ticket 12720). A refused draw is replaced; a run id that the rule
 * always refuses stops the canary before it creates any resource.
 */
export function canaryDeploymentId(runId: string, draws: number, drawSuffix: () => string = () => randomUUID().slice(0, 8)): string {
  validateDeploymentIdDraws(draws)
  for (let draw = 0; draw < draws; draw++) {
    const deploymentId = `${CANARY_DEPLOYMENT_PREFIX}${runId}-${drawSuffix()}`
    if (isValidDeploymentId(deploymentId)) return deploymentId
  }
  return refuse('deployment_ownership', 'the snapshot rule refuses every canary deployment id drawn for this run id')
}

/** Refuse a draw limit that is not an integer inside DEPLOYMENT_ID_DRAWS_BOUNDS. There is no clamp. */
export function validateDeploymentIdDraws(draws: number): number {
  const { min, max } = DEPLOYMENT_ID_DRAWS_BOUNDS
  if (!Number.isSafeInteger(draws) || draws < min || draws > max) {
    refuse('deployment_id_draws', `deploymentIdDraws must be an integer from ${min} to ${max}`)
  }
  return draws
}

/** The draw limit for a run: the validated option, or the default when the option is absent. */
export function resolveDeploymentIdDraws(options: Pick<CanaryOptions, 'deploymentIdDraws'>): number {
  return options.deploymentIdDraws === undefined ? DEFAULT_DEPLOYMENT_ID_DRAWS : validateDeploymentIdDraws(options.deploymentIdDraws)
}

/** Require a safe canary deployment namespace owned by exactly this harness run. */
export function assertCanaryDeployment(deploymentId: string, runId: string): void {
  const prefix = `${CANARY_DEPLOYMENT_PREFIX}${runId}-`
  if (!/^[a-z0-9][a-z0-9-]{0,63}$/.test(runId) || !/^[a-z0-9-]{1,128}$/.test(deploymentId)
    || !deploymentId.startsWith(prefix) || deploymentId.length <= prefix.length) {
    refuse('deployment_ownership', 'deployment must be canary-<this-run-id>-<safe-suffix>')
  }
}

/**
 * Run the whole acceptance matrix.
 *
 * The wrapper owns every long-lived resource the steps create. A FAIL row throws, so without this
 * the Redis client would keep the event loop alive and the process would hang instead of exiting
 * with the failure: a canary that cannot report a failure is useless, and a test that imports this
 * function would hang the whole suite.
 */
export async function runCanary(options: CanaryOptions): Promise<CanaryResult> {
  const runId = options.runId ?? process.env.RUNTIME_CONFIG_CANARY_RUN_ID ?? ''
  const deploymentId = options.deploymentId ?? canaryDeploymentId(runId, resolveDeploymentIdDraws(options))
  assertCanaryDeployment(deploymentId, runId)
  options = { ...options, deploymentId }
  assertPreflight({
    targets: [{ label: 'database', url: options.databaseUrl }, { label: 'redis', url: options.redisUrl }],
    allowedHostPatterns: options.allowedHostPatterns,
  })
  const network = loadRunNetwork(options.networkInspect ?? process.env.RUNTIME_CONFIG_CANARY_NETWORK_INSPECT)
  const pinned = await verifyDestinations([
    { label: 'database', url: options.databaseUrl }, { label: 'redis', url: options.redisUrl },
  ], network, runId)
  options = { ...options, runId, databaseUrl: pinned.database, redisUrl: pinned.redis }
  const containers = await prepareContainers(options, network, runId)
  const closedReplacement = await closedUrlFor(options.redisUrl)
  const switchable = new SwitchableRedis(options.redisUrl, closedReplacement)
  try {
    return await runCanarySteps(options, switchable, closedReplacement, containers)
  } finally {
    switchable.close()
  }
}

async function runCanarySteps(options: CanaryOptions, switchable: SwitchableRedis, closedReplacement: string, containers: VerifiedContainers): Promise<CanaryResult> {
  const nowMs = options.nowMs ?? Date.now
  const rows: CanaryRow[] = []
  const notes: string[] = []
  const revisionIds: Record<string, number> = {}
  const deploymentId = options.deploymentId!
  const secretsDir = join(options.workDir, 'secrets')
  await mkdir(secretsDir, { recursive: true, mode: 0o700 })

  const add = (item: string, status: CanaryRow['status'], evidence: string): void => {
    rows.push({ item, status, evidence: redact(evidence).slice(0, 3000) })
  }
  const fail = (item: string, evidence: string): never => {
    add(item, 'FAIL', evidence)
    throw new CanaryFailure([...rows])
  }

  // Pure preflight and verified destination/container identity ran before any resource creation.

  // An independent canary database keeps this canary out of any shared integration database.
  const sourceUrl = new URL(options.databaseUrl)
  const canaryDatabase = `runtime_config_canary_${randomUUID().replaceAll('-', '').slice(0, 12)}`
  const databaseUrl = new URL(options.databaseUrl)
  databaseUrl.pathname = `/${canaryDatabase}`

  const maintenance = new PostgresRuntimeConfigRepository(options.databaseUrl)
  try {
    // The throwaway cluster administrator provisions roles; the migration only validates them.
    for (const role of ['alloyium_runtime_config_reader', 'alloyium_runtime_config_author', 'alloyium_runtime_config_projector']) {
      await maintenance.sql.unsafe(`DO $$ BEGIN
        CREATE ROLE ${role} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
      EXCEPTION WHEN duplicate_object THEN NULL; END $$`)
    }
    await maintenance.sql.unsafe(`CREATE DATABASE ${canaryDatabase}`)
  } finally {
    await maintenance.close().catch(() => {})
  }

  const liveRedis = new RedisClient(options.redisUrl)
  try {
    const activeKeys = await withTimeout(scanKeys(liveRedis, `${REDIS_KEY_PREFIX}*:active`), REDIS_OP_TIMEOUT_MS, 'redis.scan')
    const foreign = findForeignActiveKeys(activeKeys)
    if (foreign.length) {
      throw new CanaryRefusal([{
        rule: 'live_redis_active_key',
        message: `refused: ${foreign.length} pre-existing Redis :active key(s) are not owned by this invocation`,
      }])
    }
  } finally {
    liveRedis.close()
  }

  const foreignDeployments = await dbQuery(databaseUrl.toString(), `SELECT deployment_id FROM alloyium_runtime_config.deployment`)
    .then((queryRows) => findForeignDeployments(queryRows.map((row) => String(row.deployment_id)), deploymentId))
    .catch(() => [] as string[])
  if (foreignDeployments.length) {
    throw new CanaryRefusal([{
      rule: 'foreign_plane_data',
      message: `refused: the canary database holds ${foreignDeployments.length} deployment(s) that this canary did not create`,
    }])
  }
  add('0.preflight', 'PASS',
    `allowed_hosts=[${options.allowedHostPatterns.join(',')}] deployment=${deploymentId} canary_database=${canaryDatabase} foreign_active_keys=0 foreign_deployments=0`)

  // ---- Credentials ---------------------------------------------------------------------------
  const mint = await run(['bun', 'scripts/mint-runtime-config-credentials.ts', 'init',
    '--out-dir', secretsDir,
    '--deployment', deploymentId,
    '--subject', 'canary-admin',
    '--ttl-hours', '2',
  ], { cwd: options.repoRoot })
  if (mint.code !== 0) fail('0.preflight', `mint init failed: ${mint.stderr}`)
  const trustFile = join(secretsDir, 'trust.json')
  const seedFile = join(secretsDir, 'projection-signing.seed')
  const adminCredential = join(secretsDir, 'admin-credential.json')
  const issuerSeed = join(secretsDir, 'admin-issuer.seed')

  const scopedCredential = join(secretsDir, 'scoped-credential.json')
  const scoped = await run(['bun', 'scripts/mint-runtime-config-credentials.ts', 'credential',
    '--admin-key', issuerSeed, '--key-id', 'admin-issuer-1',
    '--deployment', deploymentId, '--subject', 'canary-readonly',
    '--credential-id', 'canary-readonly-1',
    '--capability', 'runtime-config.revision.read',
    '--out', scopedCredential,
  ], { cwd: options.repoRoot })
  if (scoped.code !== 0) fail('0.preflight', `mint scoped credential failed: ${scoped.stderr}`)

  const foreignCredential = join(secretsDir, 'foreign-credential.json')
  const foreign = await run(['bun', 'scripts/mint-runtime-config-credentials.ts', 'credential',
    '--admin-key', issuerSeed, '--key-id', 'admin-issuer-1',
    '--deployment', 'canary-foreign-deployment', '--subject', 'canary-foreign',
    '--credential-id', 'canary-foreign-1',
    '--out', foreignCredential,
  ], { cwd: options.repoRoot })
  if (foreign.code !== 0) fail('0.preflight', `mint foreign credential failed: ${foreign.stderr}`)

  const cliEnv = (credential = adminCredential): Record<string, string> => ({
    DATABASE_URL: databaseUrl.toString(),
    REDIS_URL: options.redisUrl,
    ALLOYIUM_DEPLOYMENT_ID: deploymentId,
    RUNTIME_CONFIG_TRUST_FILE: trustFile,
    RUNTIME_CONFIG_ADMIN_CREDENTIAL_FILE: credential,
    RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_ID: 'projector-1',
    RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_FILE: seedFile,
  })
  const cli = async (args: string[], credential?: string): Promise<{ receipt: any; result: CommandResult }> => {
    const result = await run(['bun', 'run', 'runtime-config', ...args], { cwd: options.repoRoot, env: cliEnv(credential), timeoutMs: 120_000 })
    return { receipt: parseCliJson(result.code === 0 ? result.stdout : result.stderr), result }
  }
  const cliOk = async (args: string[], credential?: string): Promise<any> => {
    const { receipt, result } = await cli(args, credential)
    if (result.code !== 0 || receipt?.ok !== true) {
      fail(args.slice(0, 2).join('.'), `CLI ${args.join(' ')} failed code=${result.code} error=${receipt?.error ?? redact(result.stderr).slice(0, 200)}`)
    }
    return receipt
  }
  const cliError = async (args: string[], credential?: string): Promise<string> => {
    const { receipt, result } = await cli(args, credential)
    return result.code !== 0 ? String(receipt?.error ?? redact(result.stderr).slice(0, 200)) : 'no_error'
  }

  // ---- 1. Migration idempotency --------------------------------------------------------------
  // The CLI verb `migrate` cannot apply this file at this commit: the repository hands
  // `sql.file()` a pooled connection and Bun rejects a multi-statement file there. The canary
  // therefore applies the migration through the same entry point the CLI calls
  // (`PostgresRuntimeConfigRepository.migrate`) with the single connection Bun requires.
  const help = await run(['bun', 'run', 'runtime-config', '--help'], { cwd: options.repoRoot, timeoutMs: 60_000 })
  if (help.code !== 0) {
    notes.push(`DEFECT scripts/runtime-config.ts:24: "bun run runtime-config --help" exits ${help.code} with ${parseCliJson(help.stderr)?.error ?? 'unknown'}; the CLI has no usage text and no --help verb`)
  }
  const migrateWithoutPlaceholder = await cliError(['migrate', '--reason', 'canary migration'])
  if (migrateWithoutPlaceholder !== 'no_error') {
    notes.push(`DEFECT scripts/runtime-config.ts:25: "bun run runtime-config migrate --reason <r>" (the form in docs/runbooks/runtime-config-plane.md:106) fails with "${migrateWithoutPlaceholder}"; the parser destructures [group, action, ...rest], so a discarded positional token is required`)
  }
  const cliMigrateError = await cliError(['migrate', '_', '--reason', 'canary migration'])
  notes.push(cliMigrateError === 'no_error'
    ? 'CLI migrate verb applied the migration'
    : `DEFECT scripts/runtime-config.ts:43 + runtime_config_control_plane.ts:317: bun run runtime-config migrate fails with "${cliMigrateError}"; the canary applied the migration through PostgresRuntimeConfigRepository.migrate with a max:1 pool`)

  const firstPool = new SQL(databaseUrl.toString(), { max: 1 })
  const migrationRepo = new PostgresRuntimeConfigRepository(firstPool)
  let catalogOne: string
  try {
    await migrationRepo.migrate(join(options.repoRoot, CANARY_MIGRATION))
    catalogOne = await catalogFingerprint(migrationRepo)
    await migrationRepo.migrate(join(options.repoRoot, CANARY_MIGRATION))
  } finally {
    await migrationRepo.close().catch(() => {})
  }
  const secondPool = new SQL(databaseUrl.toString(), { max: 1 })
  const secondRepo = new PostgresRuntimeConfigRepository(secondPool)
  let catalogTwo: string
  try {
    catalogTwo = await catalogFingerprint(secondRepo)
  } finally {
    await secondRepo.close().catch(() => {})
  }
  const schemaMigration = await dbQuery(databaseUrl.toString(),
    `SELECT count(*)::int AS rows, min(migration_id) AS migration_id, min(applied_at)::text AS applied_at
      FROM alloyium_runtime_config.schema_migration WHERE migration_id=$1`, [CANARY_MIGRATION.split('/').pop()!.replace(/\.sql$/, '')])
  const migrationRows = Number(schemaMigration[0]?.rows ?? -1)
  if (migrationRows !== 1 || catalogOne !== catalogTwo) {
    fail('1.migration-idempotency', `apply_twice schema_migration_rows=${migrationRows} catalog_equal=${catalogOne === catalogTwo}`)
  }
  add('1.migration-idempotency', 'PASS',
    `applied 2026081401_runtime_config_plane twice; schema_migration rows=${migrationRows} id=${schemaMigration[0]?.migration_id} applied_at=${schemaMigration[0]?.applied_at}; ` +
    `catalog fingerprint after 1st apply and after 2nd apply are identical (${catalogOne.slice(0, 24)}); ` +
    `apply path: PostgresRuntimeConfigRepository.migrate (CLI verb error: ${cliMigrateError})`)

  // ---- 2/3/6/7. Lifecycle, no-restart effectiveness, semantics, migration paths --------------
  const trust = await loadRuntimeConfigTrust(trustFile)
  const signer = await loadRuntimeConfigProjectionSigner('projector-1', seedFile)
  const stateStore = new MemoryProjectionConsumerStateStore()
  const lastGoodEvents: ProjectionLastGoodEvent[] = []
  const provider = new RedisRuntimeConfigProvider(switchable, deploymentId, trust.projectionVerifier, stateStore,
    Date.now, () => {}, { onLastGood: (event) => lastGoodEvents.push(event) })
  // ONE resolver instance for the whole run: it is never rebuilt, so any change it observes
  // needed no build, no container recreation and no service restart.
  const resolver = new RuntimeConfigResolver(provider)
  const admin = bindDirectRequester('agent-1-pm-9', ['developer'])

  const projectorOnce = async (redis: RuntimeConfigRedis = switchable): Promise<any> => {
    const repository = new PostgresRuntimeConfigRepository(databaseUrl.toString())
    try {
      const projector = new RuntimeConfigOutboxProjector(
        repository,
        (id) => new RedisRuntimeConfigProjection(redis, id, signer, trust.projectionVerifier),
        { deploymentId, workerId: 'canary-projector', leaseMs: 30_000, retryBaseMs: 500, retryMaxMs: 5_000, pollMs: 500 },
      )
      return await projector.runOnce()
    } finally {
      await repository.close().catch(() => {})
    }
  }
  const activate = async (revision: number, label: string): Promise<any> => {
    const outcome = await projectorOnce()
    if (outcome.state !== 'projected' || outcome.job.revision !== revision) {
      fail(label, `projector runOnce returned ${outcome.state} for revision ${outcome.job?.revision ?? 'none'}, expected ${revision}`)
    }
    return outcome
  }
  const currentState = async (): Promise<{ committed_revision: number | null; active_revision: number | null }> => {
    const queryRows = await dbQuery(databaseUrl.toString(),
      `SELECT committed_revision::int AS committed_revision, active_revision::int AS active_revision FROM alloyium_runtime_config.deployment WHERE deployment_id=$1`, [deploymentId])
    return { committed_revision: queryRows[0]?.committed_revision ?? null, active_revision: queryRows[0]?.active_revision ?? null }
  }
  const pointer = async (): Promise<{ revision: number; snapshot_sha256: string } | null> => {
    const raw = await withTimeout(switchable.get(runtimeConfigActiveKey(deploymentId)), REDIS_OP_TIMEOUT_MS, 'pointer')
    if (raw == null) return null
    const envelope = JSON.parse(raw)
    return { revision: Number(envelope.payload.revision), snapshot_sha256: String(envelope.payload.snapshot_sha256) }
  }
  const snapshotKeyExists = async (revision: number): Promise<boolean> =>
    (await withTimeout(switchable.get(runtimeConfigSnapshotKey(deploymentId, revision)), REDIS_OP_TIMEOUT_MS, 'snapshot.get')) != null
  const modeObservations: string[] = []
  const observeSurfaceMode = async (revision: number, surface: string, capability: string, legacy: boolean): Promise<{ mode: string; allowed: boolean; shadow: boolean }> => {
    const decision = await resolver.authorize({ requester: admin, capability, target: 'agent:x', surface, legacy: () => legacy })
    modeObservations.push(`rev${revision}:${surface}=${decision.migration_mode}/allowed=${decision.allowed}/legacy_allowed=${decision.legacy_allowed}/shadow_mismatch=${decision.shadow_mismatch}`)
    return { mode: decision.migration_mode, allowed: decision.allowed, shadow: decision.shadow_mismatch }
  }

  // Revision 1: initial draft, legacy modes, one exact deny rule, one project.
  const first = await cliOk(['revision', 'begin', '--reason', 'canary baseline', '--authorization-stale-ms', '1500', '--configuration-stale-ms', '30000', '--project-mode', 'shadow'])
  if (first.revision !== 1) fail('2.cli-lifecycle', `first begin returned revision ${first.revision}, expected 1`)
  revisionIds.baseline = first.revision
  await cliOk(['config', 'set', '--revision', '1', '--entry-id', 'flag', '--key', 'canary.flag', '--value-json', '"legacy-v"', '--subject', 'agent-1-pm-*', '--reason', 'canary baseline'])
  await cliOk(['acl', 'deny', '--revision', '1', '--rule-id', 'deny-exact', '--subject', 'agent-1-pm-7', '--target', 'agent:*', '--capability', 'agent.launch.create', '--reason', 'canary baseline'])
  await cliOk(['project', 'put', '--revision', '1', '--project-id', 'canary-alpha', '--name', 'canary-alpha',
    '--repo-url', 'https://forge.example.invalid/sample-owner/canary-alpha.git', '--base-ref', 'main', '--policy-ref', 'main',
    '--workspace-selector', '/project/canary-alpha', '--roles', 'developer', '--reason', 'canary baseline'])
  for (const surface of Object.keys(REGISTERED_RUNTIME_CONFIG_SURFACES)) {
    await cliOk(['migration', 'set', '--revision', '1', '--surface', surface, '--mode', 'legacy', '--reason', 'canary baseline'])
  }
  const validated1 = await cliOk(['revision', 'validate', '--revision', '1', '--reason', 'canary baseline'])
  const committed1 = await cliOk(['revision', 'commit', '--revision', '1', '--reason', 'canary baseline'])
  const inspected1 = await cliOk(['revision', 'inspect', '--revision', '1', '--reason', 'canary baseline'])
  if (inspected1.document?.metadata?.state !== 'committed') fail('2.cli-lifecycle', `revision 1 state after commit is ${inspected1.document?.metadata?.state}`)
  await activate(1, '2.cli-lifecycle')
  await observeSurfaceMode(1, 'codex-gateway.write', 'codex.job.write', true)
  await observeSurfaceMode(1, 'launcher.create', 'agent.launch.create', false)
  const projectBeforeChange = await resolver.project({ requester: admin, selector: 'canary-beta', legacy: () => null })

  // Revision 2: store cutover for the launcher surface, a NEW wildcard ACL rule, a NEW project,
  // an updated config value, a short-lived config entry, and shadow mode on the other surface.
  const expiringAt = new Date(nowMs() + 3_000).toISOString()
  const second = await cliOk(['revision', 'begin', '--reason', 'canary store cutover'])
  revisionIds.storeCutover = second.revision
  await cliOk(['config', 'set', '--revision', String(second.revision), '--entry-id', 'flag', '--key', 'canary.flag', '--value-json', '"store-v"', '--subject', 'agent-1-pm-*', '--reason', 'canary store cutover'])
  await cliOk(['config', 'set', '--revision', String(second.revision), '--entry-id', 'expiring', '--key', 'canary.expiring', '--value-json', '"v"', '--valid-until', expiringAt, '--reason', 'canary store cutover'])
  await cliOk(['acl', 'grant', '--revision', String(second.revision), '--rule-id', 'allow-wild', '--subject', 'agent-1-pm-*', '--target', 'agent:*', '--capability', 'agent.launch.create', '--reason', 'canary store cutover'])
  await cliOk(['project', 'put', '--revision', String(second.revision), '--project-id', 'canary-beta', '--name', 'canary-beta',
    '--repo-url', 'https://forge.example.invalid/sample-owner/canary-beta.git', '--base-ref', 'main', '--policy-ref', 'main',
    '--workspace-selector', '/project/canary-beta', '--roles', 'developer', '--reason', 'canary store cutover'])
  await cliOk(['migration', 'set', '--revision', String(second.revision), '--surface', 'launcher.create', '--mode', 'store', '--reason', 'canary store cutover'])
  await cliOk(['migration', 'set', '--revision', String(second.revision), '--surface', 'codex-gateway.write', '--mode', 'shadow', '--reason', 'canary store cutover'])
  await cliOk(['migration', 'set', '--revision', String(second.revision), '--mode', 'store', '--reason', 'canary store cutover'])
  await cliOk(['revision', 'validate', '--revision', String(second.revision), '--reason', 'canary store cutover'])
  const committed2 = await cliOk(['revision', 'commit', '--revision', String(second.revision), '--reason', 'canary store cutover'])
  await activate(second.revision, '3.no-restart-effectiveness')
  const wildcardDecision = await resolver.authorize({ requester: admin, capability: 'agent.launch.create', target: 'agent:x', surface: 'launcher.create', legacy: () => false })
  const exactDenyDecision = await resolver.authorize({ requester: bindDirectRequester('agent-1-pm-7'), capability: 'agent.launch.create', target: 'agent:x', surface: 'launcher.create', legacy: () => false })
  const configAfterChange = await resolver.config({ requester: admin, key: 'canary.flag', surface: 'launcher.create', legacy: () => ({ found: true, value: 'legacy-v' }) })
  const projectAfterChange = await resolver.project({ requester: admin, selector: 'canary-beta', legacy: () => null })
  const shadowObservation = await observeSurfaceMode(second.revision, 'codex-gateway.write', 'codex.job.write', true)

  if (!(projectAfterChange.found && projectAfterChange.allowed) || wildcardDecision.rule_id !== 'allow-wild' || wildcardDecision.allowed !== true) {
    fail('3.no-restart-effectiveness',
      `project=${JSON.stringify({ found: projectAfterChange.found, allowed: projectAfterChange.allowed, reason: projectAfterChange.reason })} wildcard=${wildcardDecision.allowed}/${wildcardDecision.rule_id}`)
  }
  add('3.no-restart-effectiveness', 'PASS',
    `revision ${second.revision} added project canary-beta (before: found=${projectBeforeChange.found}/${projectBeforeChange.reason}; after: found=${projectAfterChange.found} allowed=${projectAfterChange.allowed} reason=${projectAfterChange.reason}) ` +
    `and ACL allow-wild subject=agent-1-pm-* (allowed=${wildcardDecision.allowed} rule=${wildcardDecision.rule_id} wildcard_match=${wildcardDecision.wildcard_match}); ` +
    `both observed by the SAME RuntimeConfigResolver instance created before revision ${second.revision}, in the same process: no build, no container recreation, no service restart`)

  // Revision 3: intersection observed. Revision 4: store, committed but NOT activated.
  const third = await cliOk(['revision', 'begin', '--reason', 'canary intersection'])
  revisionIds.intersection = third.revision
  await cliOk(['migration', 'set', '--revision', String(third.revision), '--surface', 'codex-gateway.write', '--mode', 'intersection', '--reason', 'canary intersection'])
  await cliOk(['revision', 'validate', '--revision', String(third.revision), '--reason', 'canary intersection'])
  await cliOk(['revision', 'commit', '--revision', String(third.revision), '--reason', 'canary intersection'])
  await activate(third.revision, '7.migration-paths')
  const intersectionObservation = await observeSurfaceMode(third.revision, 'codex-gateway.write', 'codex.job.write', true)

  const fourth = await cliOk(['revision', 'begin', '--reason', 'canary store'])
  revisionIds.store = fourth.revision
  await cliOk(['migration', 'set', '--revision', String(fourth.revision), '--surface', 'codex-gateway.write', '--mode', 'store', '--reason', 'canary store'])
  await cliOk(['revision', 'validate', '--revision', String(fourth.revision), '--reason', 'canary store'])
  const committed4 = await cliOk(['revision', 'commit', '--revision', String(fourth.revision), '--reason', 'canary store'])

  // ---- 4. Redis failure after a durable commit ------------------------------------------------
  const beforeOutageState = await currentState()
  const beforeOutagePointer = await pointer()
  const snapshotKeyBeforeRecovery = await snapshotKeyExists(fourth.revision)
  const redisFailureMode = options.redisContainer ? 'container-stop' : 'closed-port'
  const cutRedis = async (): Promise<string> => {
    if (options.redisContainer) {
      const result = await runContainer(containers.redisContainer!, 'stop', [], { timeoutMs: 60_000 })
      if (result.code !== 0) fail('4.redis-outage-recovery', `docker stop ${options.redisContainer} failed: ${result.stderr}`)
      return `docker stop ${options.redisContainer}`
    }
    switchable.down = true
    return 'redis switched to a verified-closed loopback port'
  }
  const restoreRedis = async (): Promise<string> => {
    if (options.redisContainer) {
      const result = await runContainer(containers.redisContainer!, 'start', [], { timeoutMs: 60_000 })
      if (result.code !== 0) fail('4.redis-outage-recovery', `docker start ${options.redisContainer} failed: ${result.stderr}`)
      if (!await waitForRedis(options.redisUrl)) fail('4.redis-outage-recovery', 'redis did not answer PING after docker start')
      switchable.resetLive()
      return `docker start ${options.redisContainer}`
    }
    switchable.down = false
    switchable.resetLive()
    return 'redis switched back to the throwaway container'
  }

  if (beforeOutageState.committed_revision !== fourth.revision || beforeOutageState.active_revision !== third.revision) {
    fail('4.redis-outage-recovery',
      `before outage committed=${beforeOutageState.committed_revision} active=${beforeOutageState.active_revision}, expected committed=${fourth.revision} active=${third.revision}`)
  }
  if (beforeOutagePointer?.revision !== third.revision || snapshotKeyBeforeRecovery) {
    fail('4.redis-outage-recovery',
      `before outage pointer=${beforeOutagePointer?.revision} snapshot_key_for_${fourth.revision}=${snapshotKeyBeforeRecovery}, expected pointer=${third.revision} and no snapshot key`)
  }
  const outageAction = await cutRedis()
  const failedRun = await projectorOnce()
  const afterFailureState = await currentState()
  const outboxAfterFailure = await dbQuery(databaseUrl.toString(),
    `SELECT state, last_error_code FROM alloyium_runtime_config.projection_outbox WHERE deployment_id=$1 AND revision=$2`, [deploymentId, fourth.revision])
  const revision4AfterFailure = await dbQuery(databaseUrl.toString(),
    `SELECT state, failure_code FROM alloyium_runtime_config.revision WHERE deployment_id=$1 AND revision=$2`, [deploymentId, fourth.revision])
  if (afterFailureState.active_revision !== third.revision || outboxAfterFailure[0]?.state !== 'failed' || !revision4AfterFailure[0]?.failure_code) {
    fail('4.redis-outage-recovery',
      `after redis outage active=${afterFailureState.active_revision} outbox=${outboxAfterFailure[0]?.state} failure_code=${revision4AfterFailure[0]?.failure_code} projector=${failedRun.state}`)
  }
  const restoreAction = await restoreRedis()

  const rebuilt = await cliOk(['projection', 'rebuild', '--reason', 'canary redis recovery'])
  const observations: number[] = []
  let reading = true
  const reader = (async () => {
    while (reading) {
      const read = await provider.read({ purpose: 'authorization', surface: 'launcher.create' })
      if (read.ok) observations.push(read.snapshot.revision)
      await Bun.sleep(5)
    }
  })()
  await Bun.sleep(20)
  const recovered = await projectorOnce()
  reading = false
  await reader
  const afterRecoveryState = await currentState()
  const afterRecoveryPointer = await pointer()
  const revision4 = await cliOk(['revision', 'inspect', '--revision', String(fourth.revision), '--reason', 'canary redis recovery'])
  // The database column is the authority. The CLI receipt is display output (ticket 12720).
  const storedRevision4 = await dbQuery(databaseUrl.toString(),
    `SELECT snapshot_sha256 FROM alloyium_runtime_config.revision WHERE deployment_id=$1 AND revision=$2`, [deploymentId, fourth.revision])
  const dbHash = String(storedRevision4[0]?.snapshot_sha256 ?? '')
  const inspectedHash: unknown = revision4.document?.metadata?.snapshot_sha256
  const redisEnvelope = JSON.parse(await withTimeout(switchable.get(runtimeConfigSnapshotKey(deploymentId, fourth.revision)), REDIS_OP_TIMEOUT_MS, 'snapshot.get'))
  const recomputed = snapshotSha256(redisEnvelope.payload as RuntimeConfigSnapshot)
  const tornReads = [...new Set(observations.filter((revision) => revision !== third.revision && revision !== fourth.revision))]
  const snapshotKeyAfterRecovery = await snapshotKeyExists(fourth.revision)
  if (afterRecoveryState.active_revision !== fourth.revision || afterRecoveryPointer?.revision !== fourth.revision) {
    fail('4.redis-outage-recovery',
      `after recovery active=${afterRecoveryState.active_revision} pointer=${afterRecoveryPointer?.revision}, expected ${fourth.revision}`)
  }
  if (tornReads.length || !observations.includes(fourth.revision)) {
    fail('4.redis-outage-recovery', `reader observed revisions ${JSON.stringify([...new Set(observations)])} (torn=${JSON.stringify(tornReads)})`)
  }
  const hashMismatch = recoveryHashMismatch({ stored: dbHash, pointer: afterRecoveryPointer.snapshot_sha256, recomputed, inspected: inspectedHash })
  if (hashMismatch) fail('4.redis-outage-recovery', hashMismatch)
  add('4.redis-outage-recovery', 'PASS',
    `injection=${redisFailureMode} (${outageAction}); durable commit revision ${fourth.revision} sha256=${String(committed4.snapshot_sha256).slice(0, 16)}; ` +
    `during the outage: outbox state=${outboxAfterFailure[0]?.state} error=${outboxAfterFailure[0]?.last_error_code}, revision state=${revision4AfterFailure[0]?.state} failure_code=${revision4AfterFailure[0]?.failure_code}, projector=${failedRun.state}, active_revision stayed ${afterFailureState.active_revision} with pointer ${beforeOutagePointer?.revision} (nothing half-applied); ` +
    `recovery: ${restoreAction}, projection rebuild queued=${rebuilt.queued}, projector=${recovered.state}, active_revision=${afterRecoveryState.active_revision}, pointer revision=${afterRecoveryPointer.revision}, snapshot key present=${snapshotKeyAfterRecovery}; ` +
    `a concurrent reader observed only revisions ${JSON.stringify([...new Set(observations)].sort())} (atomic pointer move, no torn read); db sha256=${dbHash.slice(0, 16)}==pointer ${afterRecoveryPointer.snapshot_sha256.slice(0, 16)}==redis snapshot recompute ${recomputed.slice(0, 16)}; ` +
    `cli revision inspect printed the stored hash ${inspectedHash === dbHash ? 'verbatim' : `as the output-policy rendering ${String(inspectedHash).slice(0, 16)}`}`)

  // ---- 5. PostgreSQL failure ------------------------------------------------------------------
  const pgDownUrl = downDatabaseUrl(databaseUrl.toString(), closedReplacement)
  const pgFailureMode = options.pgContainer ? 'container-stop' : 'closed-port'
  const cutPostgres = async (): Promise<string> => {
    if (!options.pgContainer) return 'postgres switched to a verified-closed loopback port'
    const result = await runContainer(containers.pgContainer!, 'stop', [], { timeoutMs: 60_000 })
    if (result.code !== 0) fail('5.postgres-down-read', `docker stop ${options.pgContainer} failed: ${result.stderr}`)
    return `docker stop ${options.pgContainer}`
  }
  const restorePostgres = async (): Promise<string> => {
    if (!options.pgContainer) return 'postgres switched back to the throwaway container'
    const result = await runContainer(containers.pgContainer!, 'start', [], { timeoutMs: 60_000 })
    if (result.code !== 0) fail('5.postgres-down-read', `docker start ${options.pgContainer} failed: ${result.stderr}`)
    if (!await waitForPostgres(databaseUrl.toString())) fail('5.postgres-down-read', 'postgres did not answer after docker start')
    return `docker start ${options.pgContainer}`
  }
  const pgOutageAction = await cutPostgres()
  const pgReadWhileDown = await run(['bun', 'run', 'runtime-config', 'revision', 'inspect', '--revision', String(fourth.revision), '--reason', 'canary postgres down'],
    { cwd: options.repoRoot, env: { ...cliEnv(), DATABASE_URL: options.pgContainer ? databaseUrl.toString() : pgDownUrl }, timeoutMs: 30_000 })
  const pgReadError = parseCliJson(redact(pgReadWhileDown.stderr))?.error ?? redact(pgReadWhileDown.stderr).trim().split('\n').slice(-1)[0]?.slice(0, 120) ?? 'unknown'
  const readWhilePostgresDown = await provider.read({ purpose: 'authorization', surface: 'launcher.create' })
  const pgRestoreAction = await restorePostgres()
  if (pgReadWhileDown.code === 0) fail('5.postgres-down-read', 'the PostgreSQL-backed CLI read succeeded while PostgreSQL was down')
  if (!readWhilePostgresDown.ok || readWhilePostgresDown.snapshot.revision !== fourth.revision) {
    fail('5.postgres-down-read', `redis read while postgres down: ok=${readWhilePostgresDown.ok} revision=${readWhilePostgresDown.ok ? readWhilePostgresDown.snapshot.revision : 'n/a'}`)
  }
  add('5.postgres-down-read', 'PASS',
    `injection=${pgFailureMode} (${pgOutageAction}); the PostgreSQL-backed CLI read failed code=${pgReadWhileDown.code} error=${pgReadError}; ` +
    `the active Redis projection stayed readable: revision=${readWhilePostgresDown.snapshot.revision} source=${readWhilePostgresDown.telemetry.source} sha256=${String(readWhilePostgresDown.telemetry.projection_sha256).slice(0, 16)}; ${pgRestoreAction}`)

  // ---- 6. Semantics: last-good serving and alert, typed denial, precedence, audit chain --------
  const expiringRead = await resolver.config({ requester: admin, key: 'canary.expiring', surface: 'launcher.create', legacy: () => ({ found: true, value: 'v' }) })
  lastGoodEvents.length = 0
  const liveReadBefore = await provider.read({ purpose: 'authorization', surface: 'launcher.create' })
  if (!liveReadBefore.ok) fail('6.semantics', 'the provider could not read the live projection before the stale-bound check')
  const staleOutageAction = await cutRedis()
  const immediateRead = await provider.read({ purpose: 'authorization', surface: 'launcher.create' })
  const insideBoundEvents = [...lastGoodEvents]
  await Bun.sleep(2_000)
  const afterBoundRead = await provider.read({ purpose: 'authorization', surface: 'launcher.create' })
  // Preserve the observed plane authority, but give this new consumer no cache or durable record.
  const emptyProvider = new RedisRuntimeConfigProvider(switchable, deploymentId, trust.projectionVerifier, stateStore,
    Date.now, () => {}, { lastGoodStore: null })
  const noSnapshotRead = await emptyProvider.read({ purpose: 'authorization', surface: 'launcher.create' })
  const staleRestoreAction = await restoreRedis()
  const deniedCapability = await cliError(['revision', 'begin', '--reason', 'canary denial'], scopedCredential)
  const deniedDeployment = await cliError(['revision', 'begin', '--reason', 'canary denial'], foreignCredential)
  const deniedActor = await cliError(['revision', 'begin', '--reason', 'canary denial', '--actor', 'canary-admin'])
  const auditIntegrity = await auditChainReport(databaseUrl.toString(), deploymentId)
  const tamper = await dbQuery(databaseUrl.toString(),
    `UPDATE alloyium_runtime_config.audit_event SET reason='canary tamper' WHERE deployment_id=$1`, [deploymentId])
    .then(() => 'accepted')
    .catch((error) => String(error?.message ?? error))

  const staleBoundOk = verifiesLastGoodStaleBehavior({
    verifiedRead: liveReadBefore, insideBoundRead: immediateRead, afterBoundRead, noSnapshotRead,
    insideBoundEvents, afterBoundEvents: lastGoodEvents, deploymentId, surface: 'launcher.create',
  })
  const denialOk = deniedCapability === 'runtime_config_admin_capability_denied'
    && deniedDeployment === 'runtime_config_admin_deployment_denied'
    && deniedActor === 'caller_asserted_actor_forbidden'
  const precedenceOk = wildcardDecision.rule_id === 'allow-wild' && wildcardDecision.allowed === true
    && exactDenyDecision.allowed === false && exactDenyDecision.rule_id === 'deny-exact' && exactDenyDecision.effect === 'deny'
  const auditOk = auditIntegrity.brokenLinks === 0 && auditIntegrity.badHashes === 0 && auditIntegrity.firstIsNull
    && auditIntegrity.events >= 5 && /runtime_config_audit_immutable/.test(tamper)
  const semanticsOk = staleBoundOk && denialOk && precedenceOk && auditOk && expiringRead.found === false
  if (!semanticsOk) {
    fail('6.semantics',
      `last_good_stale_behavior=${staleBoundOk} (inside_bound=${JSON.stringify(immediateRead.telemetry)} past_bound=${JSON.stringify({ ok: afterBoundRead.ok, reason: afterBoundRead.ok ? null : afterBoundRead.reason, ...afterBoundRead.telemetry })} events=${JSON.stringify(lastGoodEvents)} no_snapshot=${JSON.stringify(noSnapshotRead)}) ` +
      `typed_denial=${denialOk} (${deniedCapability} / ${deniedDeployment} / ${deniedActor}) precedence=${precedenceOk} audit=${auditOk} expired_entry_found=${expiringRead.found}`)
  }
  add('6.semantics', 'PASS',
    `verified revision ${liveReadBefore.telemetry.effective_revision} (authorization_stale_after_ms=1500): inside the bound after ${staleOutageAction} the read served last-known-good (ok=${immediateRead.ok} stale=${immediateRead.telemetry.stale} source=${immediateRead.telemetry.source} age_ms=${immediateRead.telemetry.stale_age_ms}); ` +
    `past the bound still served the same verified snapshot (ok=${afterBoundRead.ok} stale=${afterBoundRead.telemetry.stale} source=${afterBoundRead.telemetry.source} age_ms=${afterBoundRead.telemetry.stale_age_ms}); projection_stale event level=error alert_after_ms=600000; ` +
    `empty-cache consumer with no durable last-good record denied (ok=${noSnapshotRead.ok} reason=${noSnapshotRead.ok ? 'n/a' : noSnapshotRead.reason}) (${staleRestoreAction}); ` +
    `expired config entry (valid_until) found=${expiringRead.found}; typed denial: scoped credential=${deniedCapability}, foreign deployment=${deniedDeployment}, asserted actor=${deniedActor}; ` +
    `precedence on the store surface: agent-1-pm-7 -> ${exactDenyDecision.allowed ? 'allow' : 'deny'} rule=${exactDenyDecision.rule_id} effect=${exactDenyDecision.effect}, agent-1-pm-9 -> ${wildcardDecision.allowed ? 'allow' : 'deny'} rule=${wildcardDecision.rule_id} wildcard_match=${wildcardDecision.wildcard_match}; ` +
    `audit chain: events=${auditIntegrity.events} broken_links=${auditIntegrity.brokenLinks} bad_hashes=${auditIntegrity.badHashes} first_previous_null=${auditIntegrity.firstIsNull} kinds=${auditIntegrity.kinds} tamper_rejected=${tamper.slice(0, 40)}`)

  // ---- 7. Migration paths and rollback --------------------------------------------------------
  const storeObservation = await observeSurfaceMode(fourth.revision, 'codex-gateway.write', 'codex.job.write', true)
  const rollback = await cliOk(['revision', 'rollback', '--source-revision', '1', '--reason', 'canary rollback to revision 1'])
  revisionIds.rollback = rollback.revision
  await activate(rollback.revision, '7.migration-paths')
  const rollbackMode = await observeSurfaceMode(rollback.revision, 'codex-gateway.write', 'codex.job.write', true)
  const rollbackLauncher = await observeSurfaceMode(rollback.revision, 'launcher.create', 'agent.launch.create', false)
  const rollbackConfig = await resolver.config({ requester: admin, key: 'canary.flag', surface: 'launcher.create', legacy: () => ({ found: true, value: 'legacy-v' }) })
  const rollbackProject = await resolver.project({ requester: admin, selector: 'canary-beta', legacy: () => null })
  const rollbackWildcard = await resolver.authorize({ requester: admin, capability: 'agent.launch.create', target: 'agent:x', surface: 'launcher.create', legacy: () => false })
  const rollbackRevision = await cliOk(['revision', 'inspect', '--revision', String(rollback.revision), '--reason', 'canary rollback'])
  const modesOk = modeObservations.some((entry) => entry.startsWith(`rev${first.revision}:codex-gateway.write=legacy/`))
    && shadowObservation.mode === 'shadow' && intersectionObservation.mode === 'intersection' && storeObservation.mode === 'store'
  const rollbackOk = rollbackMode.mode === 'legacy' && rollbackLauncher.mode === 'legacy'
    && rollbackConfig.value === 'legacy-v' && rollbackProject.found === false && rollbackWildcard.allowed === false
    && Number(rollbackRevision.document?.metadata?.rollback_of_revision) === 1
  if (!modesOk || !rollbackOk) {
    fail('7.migration-paths',
      `modes=${modesOk} (${modeObservations.join(' ; ')}) rollback=${rollbackOk} (mode=${rollbackMode.mode} launcher=${rollbackLauncher.mode} config=${rollbackConfig.value} project_found=${rollbackProject.found} wildcard_allowed=${rollbackWildcard.allowed})`)
  }
  add('7.migration-paths', 'PASS',
    `surface codex-gateway.write observed in every mode: ${modeObservations.join(' ; ')}; ` +
    `the store migration for launcher.create is revision ${second.revision} and its rollback is revision ${rollback.revision} (rollback_of_revision=${rollbackRevision.document?.metadata?.rollback_of_revision}); ` +
    `after the rollback codex-gateway.write=${rollbackMode.mode} launcher.create=${rollbackLauncher.mode} config canary.flag=${rollbackConfig.value} canary-beta found=${rollbackProject.found} wildcard allowed=${rollbackWildcard.allowed}`)

  // ---- 8. Durability ---------------------------------------------------------------------------
  const preDump = await durabilityFingerprint(databaseUrl.toString(), deploymentId)
  if (!options.pgDumpContainer) {
    add('8.pg-dump-restore', 'SKIP',
      'no --pg-dump-container was given, so no pg_dump client was reachable from this process; provide a verified throwaway --pg-dump-container for this row')
  } else {
    const restoreDatabase = `runtime_config_canary_restore_${randomUUID().replaceAll('-', '').slice(0, 8)}`
    const pgUser = sourceUrl.username || 'postgres'
    const created = await runContainer(containers.pgDumpContainer!, 'exec', [
      'psql', '-U', pgUser, '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c', `CREATE DATABASE ${restoreDatabase}`], { timeoutMs: 60_000 })
    if (created.code !== 0) fail('8.pg-dump-restore', `create restore database failed: ${redact(created.stderr).slice(0, 300)}`)
    const dump = await runContainer(containers.pgDumpContainer!, 'exec', ['pg_dump', '-U', pgUser, '-d', canaryDatabase], { timeoutMs: 120_000 })
    if (dump.code !== 0) fail('8.pg-dump-restore', `pg_dump failed: ${redact(dump.stderr).slice(0, 300)}`)
    const dumpBytes = Buffer.from(dump.stdout, 'utf8')
    const dumpPath = join(options.workDir, `${canaryDatabase}.dump.sql`)
    await writeFile(dumpPath, dumpBytes)
    const dumpSha = createHash('sha256').update(dumpBytes).digest('hex')
    const restore = await runContainer(containers.pgDumpContainer!, 'exec', [
      'psql', '-U', pgUser, '-d', restoreDatabase, '-v', 'ON_ERROR_STOP=1'],
      { stdin: dumpBytes, timeoutMs: 120_000 })
    if (restore.code !== 0) fail('8.pg-dump-restore', `psql restore failed: ${redact(restore.stderr).slice(0, 400)}`)
    const restoreUrl = new URL(databaseUrl.toString())
    restoreUrl.pathname = `/${restoreDatabase}`
    const postDump = await durabilityFingerprint(restoreUrl.toString(), deploymentId)
    const agrees = preDump.maxRevision === postDump.maxRevision && preDump.snapshotSha256 === postDump.snapshotSha256
      && preDump.auditEvents === postDump.auditEvents && preDump.chainHead === postDump.chainHead
    if (!agrees) {
      fail('8.pg-dump-restore',
        `pg_dump/restore disagree: max_revision ${preDump.maxRevision}/${postDump.maxRevision} sha ${preDump.snapshotSha256.slice(0, 16)}/${postDump.snapshotSha256.slice(0, 16)} audit ${preDump.auditEvents}/${postDump.auditEvents}`)
    }
    add('8.pg-dump-restore', 'PASS',
      `pg_dump of ${canaryDatabase} (${dumpBytes.length} bytes, sha256=${dumpSha.slice(0, 16)}) restored into ${restoreDatabase}; ` +
      `max_revision=${postDump.maxRevision}==${preDump.maxRevision} snapshot_sha256=${postDump.snapshotSha256.slice(0, 16)}==${preDump.snapshotSha256.slice(0, 16)} ` +
      `audit_events=${postDump.auditEvents}==${preDump.auditEvents} chain_head=${postDump.chainHead.slice(0, 16)}==${preDump.chainHead.slice(0, 16)}`)
  }

  // ---- 2. Full lifecycle summary ---------------------------------------------------------------
  const projectionInspect = await cliOk(['projection', 'inspect', '--reason', 'canary lifecycle'])
  const distinctRevisions = new Set(Object.values(revisionIds))
  const lifecycleOk = revisionIds.baseline === 1 && distinctRevisions.size === 5
    && projectionInspect.active_revision === revisionIds.rollback
    && projectionInspect.drift === false && projectionInspect.reason === 'in-sync'
  if (!lifecycleOk) {
    fail('2.cli-lifecycle',
      `revisions=${JSON.stringify(revisionIds)} projection_inspect=${JSON.stringify({ active: projectionInspect.active_revision, drift: projectionInspect.drift, reason: projectionInspect.reason })}`)
  }
  add('2.cli-lifecycle', 'PASS',
    `through bun run runtime-config: revision ${revisionIds.baseline} author (revision begin, config set, acl deny, project put, migration set), validate (${String(validated1.snapshot_sha256).slice(0, 16)}), commit (${String(committed1.snapshot_sha256).slice(0, 16)}, state=${inspected1.document?.metadata?.state}), project+activate (projector runOnce); ` +
    `revision ${revisionIds.storeCutover} update (config set, acl grant, project put, migration set, commit ${String(committed2.snapshot_sha256).slice(0, 16)}); ` +
    `revision ${revisionIds.intersection}; revision ${revisionIds.store} (commit ${String(committed4.snapshot_sha256).slice(0, 16)}); revision ${revisionIds.rollback} rollback of revision ${revisionIds.baseline}; ` +
    `read: revision inspect + projection inspect active_revision=${projectionInspect.active_revision} drift=${projectionInspect.drift} reason=${projectionInspect.reason}`)

  rows.sort((left, right) => left.item.localeCompare(right.item))
  return { deploymentId, rows, notes, revisionIds, workDir: options.workDir }
}

// ---------------------------------------------------------------------------------------------
// Small helpers used by the steps above
// ---------------------------------------------------------------------------------------------

async function closedUrlFor(url: string): Promise<string> {
  const port = await findClosedLoopbackPort()
  const parsed = new URL(url)
  parsed.hostname = '127.0.0.1'
  parsed.port = String(port)
  return parsed.toString()
}

function downDatabaseUrl(databaseUrl: string, closedUrl: string): string {
  const closed = new URL(closedUrl)
  const parsed = new URL(databaseUrl)
  parsed.hostname = closed.hostname
  parsed.port = closed.port
  return parsed.toString()
}

async function scanKeys(redis: RedisClient, pattern: string): Promise<string[]> {
  const keys: string[] = []
  let cursor = '0'
  do {
    const reply = await redis.send('SCAN', [cursor, 'MATCH', pattern, 'COUNT', '200']) as [string, string[]]
    cursor = String(reply?.[0] ?? '0')
    for (const key of reply?.[1] ?? []) keys.push(String(key))
  } while (cursor !== '0')
  return keys
}

async function waitForRedis(url: string): Promise<boolean> {
  for (let attempt = 0; attempt < 60; attempt++) {
    const client = new RedisClient(url)
    try {
      const pong = await withTimeout(client.send('PING', []) as Promise<unknown>, 2_000, 'ping')
      if (String(pong).toUpperCase() === 'PONG') return true
    } catch {
      // keep waiting
    } finally {
      try { client.close() } catch {}
    }
    await Bun.sleep(500)
  }
  return false
}

async function waitForPostgres(databaseUrl: string): Promise<boolean> {
  for (let attempt = 0; attempt < 60; attempt++) {
    const repository = new PostgresRuntimeConfigRepository(databaseUrl)
    try {
      await repository.sql.unsafe('SELECT 1')
      return true
    } catch {
      // keep waiting
    } finally {
      await repository.close().catch(() => {})
    }
    await Bun.sleep(500)
  }
  return false
}

async function dbQuery(databaseUrl: string, statement: string, values: unknown[] = []): Promise<any[]> {
  const repository = new PostgresRuntimeConfigRepository(databaseUrl)
  try {
    return await repository.sql.unsafe(statement, values)
  } finally {
    await repository.close().catch(() => {})
  }
}

type SqlExecutorLike = { sql: { unsafe(query: string, values?: unknown[]): Promise<any[]> } }

async function catalogFingerprint(repository: SqlExecutorLike): Promise<string> {
  const functions = await repository.sql.unsafe(`SELECT count(*)::int AS n, md5(string_agg(pg_get_functiondef(p.oid), chr(10) ORDER BY p.oid)) AS digest
    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'alloyium_runtime_config'`)
  const structures = await repository.sql.unsafe(`SELECT md5(string_agg(x, chr(10) ORDER BY x)) AS digest FROM (
      SELECT 'c:'||c.relname||':'||pg_get_constraintdef(con.oid) AS x FROM pg_constraint con
        JOIN pg_class c ON c.oid = con.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname='alloyium_runtime_config'
      UNION ALL SELECT 'i:'||i.relname||':'||pg_get_indexdef(i.oid) FROM pg_index ix
        JOIN pg_class i ON i.oid = ix.indexrelid JOIN pg_namespace n ON n.oid = i.relnamespace WHERE n.nspname='alloyium_runtime_config'
      UNION ALL SELECT 't:'||c.relname||':'||t.tgname FROM pg_trigger t
        JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname='alloyium_runtime_config' AND NOT t.tgisinternal
    ) s`)
  return `functions=${functions[0]?.n} hash=${functions[0]?.digest} structures=${structures[0]?.digest}`
}

export type AuditChainReport = {
  events: number
  brokenLinks: number
  badHashes: number
  firstIsNull: boolean
  kinds: string
}

/** Recompute every audit hash and every chain link with the same expression the writer used. */
export async function auditChainReport(databaseUrl: string, deploymentId: string): Promise<AuditChainReport> {
  const rows = await dbQuery(databaseUrl, `SELECT
      count(*)::int AS events,
      count(*) FILTER (WHERE previous_event_sha256 IS NOT NULL AND previous_event_sha256 IS DISTINCT FROM (
        SELECT previous.event_sha256 FROM alloyium_runtime_config.audit_event previous
        WHERE previous.deployment_id = a.deployment_id AND previous.event_id < a.event_id
        ORDER BY previous.event_id DESC LIMIT 1))::int AS broken_links,
      count(*) FILTER (WHERE event_sha256 IS DISTINCT FROM encode(sha256(convert_to((jsonb_build_object(
        'event_id', event_id::text, 'deployment_id', deployment_id, 'revision', revision, 'event_kind', event_kind,
        'actor_id', actor_id, 'reason', reason, 'request_id', request_id::text,
        'occurred_at', alloyium_runtime_config.iso8601_utc(occurred_at), 'details', details,
        'before_sha256', before_sha256, 'after_sha256', after_sha256,
        'previous_event_sha256', previous_event_sha256))::text, 'UTF8')), 'hex'))::int AS bad_hashes
    FROM alloyium_runtime_config.audit_event a WHERE deployment_id = $1`, [deploymentId])
  const first = await dbQuery(databaseUrl, `SELECT previous_event_sha256 FROM alloyium_runtime_config.audit_event
    WHERE deployment_id = $1 ORDER BY event_id LIMIT 1`, [deploymentId])
  const kinds = await dbQuery(databaseUrl, `SELECT string_agg(kind, ',' ORDER BY kind) AS kinds FROM (
    SELECT DISTINCT event_kind AS kind FROM alloyium_runtime_config.audit_event WHERE deployment_id = $1) s`, [deploymentId])
  return {
    events: Number(rows[0]?.events ?? 0),
    brokenLinks: Number(rows[0]?.broken_links ?? -1),
    badHashes: Number(rows[0]?.bad_hashes ?? -1),
    firstIsNull: (first[0]?.previous_event_sha256 ?? null) === null,
    kinds: String(kinds[0]?.kinds ?? ''),
  }
}

export type DurabilityFingerprint = { maxRevision: number | null; snapshotSha256: string; auditEvents: number; chainHead: string }

export async function durabilityFingerprint(databaseUrl: string, deploymentId: string): Promise<DurabilityFingerprint> {
  const rows = await dbQuery(databaseUrl, `SELECT
      (SELECT max(revision)::int FROM alloyium_runtime_config.revision WHERE deployment_id = $1) AS max_revision,
      (SELECT snapshot_sha256 FROM alloyium_runtime_config.revision WHERE deployment_id = $1 ORDER BY revision DESC LIMIT 1) AS snapshot_sha256,
      (SELECT count(*)::int FROM alloyium_runtime_config.audit_event WHERE deployment_id = $1) AS audit_events,
      (SELECT event_sha256 FROM alloyium_runtime_config.audit_event WHERE deployment_id = $1 ORDER BY event_id DESC LIMIT 1) AS chain_head`, [deploymentId])
  return {
    maxRevision: rows[0]?.max_revision == null ? null : Number(rows[0].max_revision),
    snapshotSha256: String(rows[0]?.snapshot_sha256 ?? ''),
    auditEvents: Number(rows[0]?.audit_events ?? -1),
    chainHead: String(rows[0]?.chain_head ?? ''),
  }
}

export function renderTable(rows: CanaryRow[]): string {
  const width = Math.max(...rows.map((row) => row.item.length), 8)
  const lines = [`${'ITEM'.padEnd(width)}  STATUS  EVIDENCE`, `${'-'.repeat(width)}  ------  --------`]
  for (const row of rows) lines.push(`${row.item.padEnd(width)}  ${row.status.padEnd(6)}  ${row.evidence}`)
  const failed = rows.filter((row) => row.status === 'FAIL').length
  const skipped = rows.filter((row) => row.status === 'SKIP').length
  lines.push('', `TOTAL ${rows.length} rows, ${rows.length - failed - skipped} PASS, ${failed} FAIL, ${skipped} SKIP`)
  return lines.join('\n')
}

// ---------------------------------------------------------------------------------------------
// CLI entry point
// ---------------------------------------------------------------------------------------------

function parseFlags(argv: string[]): Map<string, string[]> {
  const flags = new Map<string, string[]>()
  for (let index = 0; index < argv.length; index++) {
    const token = argv[index]
    if (!token.startsWith('--')) throw new Error(`unexpected argument: ${token}`)
    const name = token.slice(2)
    const value = argv[index + 1]
    if (value === undefined || value.startsWith('--')) {
      flags.set(name, [...(flags.get(name) ?? []), ''])
      continue
    }
    flags.set(name, [...(flags.get(name) ?? []), value])
    index++
  }
  return flags
}

async function main(argv: string[]): Promise<number> {
  const flags = parseFlags(argv)
  const one = (name: string): string | undefined => flags.get(name)?.[0]
  const many = (name: string): string[] => flags.get(name) ?? []
  const repoRoot = join(import.meta.dir, '..')
  const databaseUrl = one('database-url') ?? process.env.RUNTIME_CONFIG_TEST_DATABASE_URL
  const redisUrl = one('redis-url') ?? process.env.RUNTIME_CONFIG_TEST_REDIS_URL
  const allowedHostPatterns = [
    ...many('allowed-host'),
    ...(process.env.RUNTIME_CONFIG_CANARY_ALLOWED_HOSTS?.split(',').map((value) => value.trim()).filter(Boolean) ?? []),
  ]
  const preflightOnly = flags.has('preflight-only')
  const runId = one('run-id') ?? process.env.RUNTIME_CONFIG_CANARY_RUN_ID ?? ''
  if (one('deployment') !== undefined) assertCanaryDeployment(one('deployment')!, runId)

  if (preflightOnly || !databaseUrl || !redisUrl) {
    // Preflight is pure: this path opens no socket, so it is safe to point it at a live host.
    assertPreflight({
      targets: [
        ...(databaseUrl ? [{ label: 'database' as const, url: databaseUrl }] : []),
        ...(redisUrl ? [{ label: 'redis' as const, url: redisUrl }] : []),
      ],
      allowedHostPatterns,
      liveDatabaseName: one('live-database-name'),
    })
    if (preflightOnly) {
      await Bun.write(Bun.stdout, `${JSON.stringify({ preflight: 'PASS', targets: (databaseUrl ? 1 : 0) + (redisUrl ? 1 : 0) })}\n`)
      return 0
    }
    throw new Error('database_url_and_redis_url_required')
  }

  const result = await runCanary({
    repoRoot,
    databaseUrl,
    redisUrl,
    allowedHostPatterns,
    workDir: one('work-dir') ?? process.env.RUNTIME_CONFIG_CANARY_WORK_DIR ?? join(repoRoot, '.runtime-config-canary'),
    deploymentId: one('deployment'),
    runId,
    pgContainer: one('pg-container') ?? process.env.RUNTIME_CONFIG_CANARY_PG_CONTAINER,
    redisContainer: one('redis-container') ?? process.env.RUNTIME_CONFIG_CANARY_REDIS_CONTAINER,
    pgDumpContainer: one('pg-dump-container') ?? process.env.RUNTIME_CONFIG_CANARY_PG_DUMP_CONTAINER,
  })
  // Await every write: a FAIL row must reach the log before the process ends.
  await Bun.write(Bun.stdout, `${renderTable(result.rows)}\n`)
  for (const note of result.notes) await Bun.write(Bun.stdout, `NOTE: ${note}\n`)
  await Bun.write(Bun.stdout, `${JSON.stringify({ deployment_id: result.deploymentId, revision_ids: result.revisionIds, work_dir: result.workDir })}\n`)
  return result.rows.some((row) => row.status === 'FAIL') ? 1 : 0
}

if (import.meta.main) {
  // Every write above is awaited, and the run owns no other resource by the time it resolves, so
  // the exit is explicit: a canary that outlives its verdict (a pending socket after a failed
  // durability query, measured on nodea) would hang the calling gate instead of failing it.
  main(process.argv.slice(2))
    .then((code) => { process.exit(code) })
    .catch(async (error) => {
      if (error instanceof CanaryRefusal) {
        await Bun.write(Bun.stderr, `REFUSED: ${redact(error.message)}\n`)
      } else {
        if (error instanceof CanaryFailure) await Bun.write(Bun.stdout, `${renderTable(error.rows)}\n`)
        await Bun.write(Bun.stderr, `CANARY ERROR: ${redact(String(error?.message ?? error))}\n`)
      }
      process.exit(1)
    })
}
