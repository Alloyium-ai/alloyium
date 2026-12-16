// Throwaway JetStream streams of the A2A integration suite (tickets 11929 and 13656).
//
// A killed run used to leak its streams. Each one reserved 1 GiB on the bus the run used. On
// 2026-09-26 and again on 2026-11-09 the leaked reservations on the shared dev bus exceeded the
// JetStream storage limit, so NATS could not reload TASKBOARD_EVENTS after a nodea reboot.
//
// This module gives the suite four controls:
// - every stream it creates is small and short-lived (bounded tunables below);
// - a bus that carries platform streams is refused unless the operator allows it;
// - SIGINT, SIGTERM and SIGHUP delete the run's streams before the process exits;
// - a sweep at start deletes the suite's streams that an earlier killed run left behind.
import { constants as osConstants } from 'node:os'
import { DEPLOYMENT_DEFINITIONS } from '../deployment_contract.ts'
import { TASKBOARD_EVENT_STREAM } from '../src/taskboard/taskboard_event_core.ts'

/** Name prefix of a throwaway stream of this suite. A name-grammar invariant, not a tunable. */
export const IT_STREAM_PREFIX = 'ALLOYIUM_A2A_IT_'
const IT_STREAM_NAME = new RegExp(`^${IT_STREAM_PREFIX}\\d+$`)

type Bound = { env: string; def: number; min: number; max: number }

/** Environment key, safe default and accepted bounds of each tunable of the suite. */
export const IT_STREAM_BOUNDS = {
  /** max_bytes of one stream. The floor is the A2AChannel floor (1 MiB). */
  maxBytes: { env: 'A2A_IT_STREAM_MAX_BYTES', def: 2 * 1024 * 1024, min: 1024 * 1024, max: 64 * 1024 * 1024 },
  /** max_age of one stream, in whole hours (A2AChannel streamMaxAgeH). */
  maxAgeH: { env: 'A2A_IT_STREAM_MAX_AGE_H', def: 1, min: 1, max: 24 },
  /** Age after which the start sweep deletes a stream of this suite. */
  sweepAfterMs: { env: 'A2A_IT_STREAM_SWEEP_AFTER_MS', def: 6 * 3_600_000, min: 600_000, max: 7 * 86_400_000 },
  /** Bound for the signal cleanup before the process exits anyway. */
  cleanupTimeoutMs: { env: 'A2A_IT_CLEANUP_TIMEOUT_MS', def: 10_000, min: 1_000, max: 120_000 },
} as const satisfies Record<string, Bound>

export type ItStreamPolicy = { [K in keyof typeof IT_STREAM_BOUNDS]: number }

/**
 * Environment key that names MORE streams which mark a shared platform bus (comma list). The list
 * only adds to the platform defaults; it never removes one. A2A_IT_ALLOW_SHARED_BUS=1 stays the
 * one way to accept a shared bus (review 8865 L1).
 */
export const SHARED_BUS_MARKERS_ENV = 'A2A_IT_SHARED_BUS_MARKER_STREAMS'
/** Environment key that allows the suite to run on a shared platform bus. */
export const ALLOW_SHARED_BUS_ENV = 'A2A_IT_ALLOW_SHARED_BUS'

/** Platform streams: the A2A inbox streams of both deployments, their sentinels, taskboard events. */
export const DEFAULT_SHARED_BUS_MARKERS: readonly string[] = Object.freeze([...new Set([
  ...Object.values(DEPLOYMENT_DEFINITIONS).flatMap((d) => [d.namespace.A2A_STREAM, d.natsSentinelStream]),
  TASKBOARD_EVENT_STREAM,
])])

type Env = Record<string, string | undefined>

function isBlank(raw: string | undefined): boolean {
  return raw === undefined || raw.trim() === ''
}

function boundedValue(raw: string | undefined, bound: Bound): number | undefined {
  if (isBlank(raw)) return undefined
  const n = Number(raw)
  return Number.isInteger(n) && n >= bound.min && n <= bound.max ? n : undefined
}

/**
 * Read the suite tunables. An absent value takes its default. An invalid or out-of-bounds value
 * takes its default and is reported, so a typo cannot bring back the 1 GiB stream.
 */
export function readItStreamPolicy(env: Env = process.env): { policy: ItStreamPolicy; rejected: string[] } {
  const policy = {} as ItStreamPolicy
  const rejected: string[] = []
  for (const [name, bound] of Object.entries(IT_STREAM_BOUNDS) as [keyof ItStreamPolicy, Bound][]) {
    const raw = env[bound.env]
    const value = boundedValue(raw, bound)
    if (value === undefined && !isBlank(raw)) rejected.push(bound.env)
    policy[name] = value ?? bound.def
  }
  return { policy, rejected }
}

/** The A2AChannel options that bound one throwaway stream. */
export function itStreamLimitOpts(policy: ItStreamPolicy): { streamMaxBytes: number; streamMaxAgeH: number } {
  return { streamMaxBytes: policy.maxBytes, streamMaxAgeH: policy.maxAgeH }
}

/** True for a stream name that this suite creates. */
export function isItStreamName(name: string): boolean {
  return IT_STREAM_NAME.test(name)
}

export type StreamListing = { name: string; created?: string }

/** Names of this suite's streams created more than `sweepAfterMs` ago. An unreadable age is kept. */
export function staleItStreams(listing: readonly StreamListing[], nowMs: number, sweepAfterMs: number): string[] {
  return listing
    .filter((s) => isItStreamName(s.name))
    .filter((s) => {
      const created = s.created ? Date.parse(s.created) : Number.NaN
      return Number.isFinite(created) && nowMs - created > sweepAfterMs
    })
    .map((s) => s.name)
}

/** The streams the suite needs from a JetStream manager (structural, so tests can fake it). */
export interface ItStreamAdmin {
  streams: {
    list(): AsyncIterable<{ config: { name: string }; created?: string }>
    delete(name: string): Promise<boolean>
  }
}

/** Every stream on the bus with its creation time. */
export async function listStreams(admin: ItStreamAdmin): Promise<StreamListing[]> {
  const out: StreamListing[] = []
  for await (const info of admin.streams.list()) out.push({ name: info.config.name, created: info.created })
  return out
}

function isNotFound(err: unknown): boolean {
  return /not\s*found|10059/i.test(err instanceof Error ? err.message : String(err))
}

/** Delete streams one by one. A stream that is already gone counts as deleted. */
export async function deleteStreams(admin: ItStreamAdmin, names: readonly string[]): Promise<{ deleted: string[]; failed: string[] }> {
  const deleted: string[] = []
  const failed: string[] = []
  for (const name of names) {
    try {
      await admin.streams.delete(name)
      deleted.push(name)
    } catch (err) {
      if (isNotFound(err)) deleted.push(name)
      else failed.push(name)
    }
  }
  return { deleted, failed }
}

/** Delete this suite's streams that an earlier, killed run left behind. */
export async function sweepStaleItStreams(admin: ItStreamAdmin, policy: ItStreamPolicy, nowMs: number): Promise<{ deleted: string[]; failed: string[] }> {
  return deleteStreams(admin, staleItStreams(await listStreams(admin), nowMs, policy.sweepAfterMs))
}

/** The streams of `names` that still exist on the bus (the leak check after cleanup). */
export async function leakedStreams(admin: ItStreamAdmin, names: readonly string[]): Promise<string[]> {
  const present = new Set((await listStreams(admin)).map((s) => s.name))
  return names.filter((name) => present.has(name))
}

/** The streams that mark a shared platform bus: the platform defaults plus the env list. */
export function sharedBusMarkers(env: Env = process.env): string[] {
  const extra = env[SHARED_BUS_MARKERS_ENV]?.split(',').map((s) => s.trim()).filter(Boolean) ?? []
  return [...new Set([...DEFAULT_SHARED_BUS_MARKERS, ...extra])]
}

/**
 * Why the suite must not run on this bus, or null. A bus that holds a platform stream is a shared
 * bus: the suite refuses it unless A2A_IT_ALLOW_SHARED_BUS=1, and then still bounds every stream.
 */
export function sharedBusRefusal(streamNames: readonly string[], env: Env = process.env): string | null {
  if (env[ALLOW_SHARED_BUS_ENV] === '1') return null
  const markers = new Set(sharedBusMarkers(env))
  const found = streamNames.filter((name) => markers.has(name))
  if (!found.length) return null
  return `refusing a shared bus (platform streams ${found.join(',')}); run against a throwaway NATS ` +
    `container, or set ${ALLOW_SHARED_BUS_ENV}=1 to accept the shared bus`
}

export type SignalTarget = {
  on(signal: NodeJS.Signals, handler: () => void): unknown
  off(signal: NodeJS.Signals, handler: () => void): unknown
}

/** Signals that end a run which can still clean up. SIGKILL cannot; the start sweep covers it. */
export const CLEANUP_SIGNALS: readonly NodeJS.Signals[] = Object.freeze(['SIGINT', 'SIGTERM', 'SIGHUP'])

/** Run `work`, but never wait longer than `timeoutMs`. Errors are swallowed: exit must follow. */
export async function runBounded(work: () => Promise<void>, timeoutMs: number): Promise<'done' | 'timeout'> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<'timeout'>((resolve) => { timer = setTimeout(() => resolve('timeout'), timeoutMs) })
  try {
    return await Promise.race([work().then(() => 'done' as const, () => 'done' as const), timeout])
  } finally {
    clearTimeout(timer)
  }
}

/**
 * On SIGINT, SIGTERM or SIGHUP: run `cleanup` once (bounded), then exit with 128 + the signal number.
 *
 * @returns A function that removes the handlers (call it from afterAll).
 */
export function installSignalCleanup(cleanup: () => Promise<void>, opts: {
  timeoutMs: number
  target?: SignalTarget
  exit?: (code: number) => void
  signals?: readonly NodeJS.Signals[]
}): () => void {
  const target = opts.target ?? process
  const exit = opts.exit ?? ((code: number) => process.exit(code))
  const handlers = new Map<NodeJS.Signals, () => void>()
  let running = false
  for (const signal of opts.signals ?? CLEANUP_SIGNALS) {
    const handler = (): void => {
      if (running) return
      running = true
      void runBounded(cleanup, opts.timeoutMs).then(() => exit(128 + osConstants.signals[signal]))
    }
    target.on(signal, handler)
    handlers.set(signal, handler)
  }
  return () => {
    for (const [signal, handler] of handlers) target.off(signal, handler)
    handlers.clear()
  }
}
