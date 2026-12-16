#!/usr/bin/env bun
/**
 * Forgejo event consumer: Forgejo PR events start the code review and the security audit.
 *
 * Purpose: read FORGEJO_EVENTS (NATS JetStream) with a durable pull consumer. For a PR of a
 * repository in scope whose base matches a served pattern (for example `release-*`), write ONE
 * job to the one-shot dispatcher intake (`<prefix>intake`, the contract of example-agent
 * `lib/oneshot-review-intake.mjs`): a code-reviewer job on `pr.opened`, `pr.reopened`,
 * `pr.synchronized` or `pr.draft_changed` (made ready); a security-auditor job on `review.approved`
 * by the configured code-reviewer login at the PR head. Each message must carry a signature of a
 * trusted bridge key and a subject that matches its body; the PR head and the review are read from
 * Forgejo before a job is queued. Ack after the intake write; a failed read or write is delivered
 * again. No LLM and no agent is in this path.
 *
 * Usage:
 *   FORGEJO_EVENT_CONSUMER_SETTINGS=/etc/forgejo-event-consumer/settings.json bun scripts/forgejo-event-consumer.ts
 *   bun scripts/forgejo-event-consumer.ts --help
 *
 * Inputs: the settings file named by FORGEJO_EVENT_CONSUMER_SETTINGS (forgejo_event_consumer_config.ts),
 * and the read-only Forgejo token file the settings name. The settings are re-read when their
 * directory changes or on SIGHUP (forgejo_event_consumer_reload.ts); a valid new revision applies
 * without a restart, a change of a restart field ends the process cleanly.
 *
 * Endpoints: GET /healthz (the process refreshed its health within health.stale_after_seconds:
 * before each round, after the fetch, per message and per backoff chunk) and GET /readyz
 * (the durable consumer is attached) on health.port.
 *
 * Exit codes: 0 clean stop (signal, or a change of a restart field in the settings), 1 runtime fault,
 * 2 settings rejected, 3 the durable consumer exists with a different identity.
 */
import { connect, type JsMsg, type NatsConnection } from 'nats'
import { createResilientRedis } from '../src/transport/redis_client.ts'
import { SettingsError, SettingsFile, type ConsumerSettings, type LogLevel } from '../src/forgejo/forgejo_event_consumer_config.ts'
import { handleEvent, makeCounter, type HandlerDeps, type HandlerSettings, type LogFn, type Outcome } from '../src/forgejo/forgejo_event_consumer_handler.ts'
import { ConsumerIdentityConflict, ensureConsumer } from '../src/forgejo/forgejo_event_consumer_jetstream.ts'
import { SettingsReloader, watchSettings } from '../src/forgejo/forgejo_event_consumer_reload.ts'
import { SignerCache } from '../src/forgejo/forgejo_event_trust.ts'
import { createForgejoReader } from '../src/forgejo/forgejo_review_state.ts'
import { ReviewIntake } from '../src/review/oneshot_review_intake.ts'
import { VERDICT_EVENT_TYPES } from '../src/forgejo/forgejo_review_trigger.ts'
import { handleVerdictEvent, type VerdictHandlerDeps, type VerdictHandlerSettings, type VerdictSender } from '../src/forgejo/forgejo_verdict_handler.ts'
import { VerdictBindings, VerdictIntents } from '../src/forgejo/forgejo_verdict_delivery.ts'
import { A2AChannel } from '../src/transport/a2a-channel.ts'

const SERVICE = 'forgejo-event-consumer'
/** Environment variable that points at the settings file (bootstrap only). */
const SETTINGS_ENV = 'FORGEJO_EVENT_CONSUMER_SETTINGS'
const LEVEL_RANK: Record<LogLevel, number> = { debug: 0, info: 1, warn: 2, error: 3 }
/** Milliseconds in one second: a unit conversion. */
const MS_PER_SECOND = 1_000
/** NATS client reconnect attempts: -1 is the protocol value for "no limit". */
const RECONNECT_FOREVER = -1
const USAGE = `usage: ${SETTINGS_ENV}=<settings.json> bun scripts/${SERVICE}.ts`

/**
 * A JSON-lines logger whose threshold is read on every call, so a level change applies at once.
 */
export function makeLog(sink: (line: string) => void, level: () => LogLevel, now: () => number = Date.now): LogFn {
  return (lvl, event, fields = {}) => {
    if (LEVEL_RANK[lvl] < LEVEL_RANK[level()]) return
    sink(JSON.stringify({ ts: new Date(now()).toISOString(), level: lvl, service: SERVICE, event, ...fields }))
  }
}

/** The handler settings of one settings revision. */
export function handlerSettings(settings: ConsumerSettings): HandlerSettings {
  return {
    scope: settings.scope,
    subjectPrefix: settings.nats.subjectPrefix,
    requester: settings.intake.requester,
    endpoint: settings.intake.endpoint,
    recordTtlDays: settings.intake.recordTtlDays,
    maxDeliver: settings.consumer.maxDeliver,
    retry: settings.retry,
  }
}

/**
 * The verdict handler settings of one settings revision, or null when verdict delivery is
 * disabled (ticket 14643). The verdict section is independent of the review dispatch path:
 * disabling it stops the directed notifications without touching the review consumer, and the
 * intents and receipts already written stay in Redis (the rollback loses no intent).
 */
export function verdictHandlerSettings(settings: ConsumerSettings): VerdictHandlerSettings | null {
  const verdict = settings.verdict
  if (verdict === undefined || !verdict.enabled) return null
  return {
    scope: settings.scope,
    repos: verdict.repos,
    subjectPrefix: settings.nats.subjectPrefix,
    environment: verdict.environment,
    forgejoUrl: settings.forgejo.url,
    recordTtlDays: verdict.recordTtlDays,
    maxDeliver: settings.consumer.maxDeliver,
    retry: settings.retry,
  }
}

/**
 * The verdict send seam over the verified directed A2A channel (ticket 14643): one short signed
 * `msg` to the bound owner's inbox through the same publish call site as every other message.
 * The stable intent identity pins the envelope id, so a retry carries the same transport message
 * identity and the receiver dedupes it. `start` runs once: the channel connects to the verdict
 * bus and claims its presence before the first send.
 */
export function createVerdictSender(channel: Pick<A2AChannel, 'start' | 'sendInformational'>): VerdictSender {
  let starting: Promise<void> | null = null
  return async (message) => {
    starting ??= channel.start().catch(error => {
      starting = null
      throw error
    })
    await starting
    const res = await channel.sendInformational({ to: message.to, body: message.body, msg_id: message.messageId })
    const text = res?.content?.[0]?.text
    if (typeof text !== 'string') return { ok: false, error: 'send_result_unreadable' }
    let parsed: { ok?: boolean, error?: string }
    try {
      parsed = JSON.parse(text)
    } catch {
      return { ok: false, error: 'send_result_unreadable' }
    }
    if (parsed.ok === true) return { ok: true }
    return { ok: false, error: typeof parsed.error === 'string' ? parsed.error : 'send_failed' }
  }
}

/** Tell JetStream the outcome of one message. */
export function applyOutcome(message: Pick<JsMsg, 'ack' | 'nak' | 'term'>, outcome: Outcome): void {
  if (outcome.action === 'ack') message.ack()
  else if (outcome.action === 'nak') message.nak(outcome.delayMs)
  else message.term(outcome.code)
}

/** Liveness and readiness state of the process. */
export type HealthState = { lastLoopAt: number, ready: boolean }

/** The HTTP status of a health path: 200 or 503, 404 for any other path. */
export function healthStatus(path: string, state: HealthState, now: number, staleAfterMs: number): number {
  if (path === '/healthz') return now - state.lastLoopAt <= staleAfterMs ? 200 : 503
  if (path === '/readyz') return state.ready ? 200 : 503
  return 404
}

/**
 * The seams of one fetch round; production passes the JetStream consumer. `signal` aborts an
 * in-flight fetch (review 10125): a fetch on a quiet stream waits the full `expiresMs` (schema max
 * 300000 ms), far beyond a termination grace period, so a stop signal must be able to cancel it.
 */
export type FetchRound = (batch: number, expiresMs: number, signal?: AbortSignal) => Promise<AsyncIterable<JsMsg>>

/**
 * One loop round: retry a settings revision whose reconcile failed, fetch one batch with the
 * settings in force and handle each message. The settings file is not read here: the reloader
 * reads it on a change event. When `stopped` resolves (a stop signal or a change of a restart
 * field) a round in progress ends at once: the fetch is aborted through its signal and the round
 * stops waiting for it, so a quiet round that would block for the full fetch.expires_ms cannot
 * delay the clean exit past the termination grace period.
 */
export async function runRound(deps: {
  settings: SettingsFile
  reloader: Pick<SettingsReloader, 'retryPending'>
  fetch: FetchRound
  handler: HandlerDeps
  /** The isolated verdict consumer (ticket 14643): null when verdict delivery is disabled. */
  verdict?: { fetch: FetchRound, handler: VerdictHandlerDeps } | null
  /** Refreshes the health timestamp so a round in progress never looks stale; called after the fetch and before each message. */
  touch?: () => void
  /** Resolves on stop: aborts the in-flight fetch and ends the round without waiting for it. */
  stopped?: Promise<void>
}): Promise<void> {
  await deps.reloader.retryPending()
  const current = deps.settings.current
  const controller = new AbortController()
  if (deps.stopped !== undefined) void deps.stopped.then(() => controller.abort()).catch(() => {})
  const fetching = deps.fetch(current.fetch.batch, current.fetch.expiresMs, controller.signal)
  // A fetch rejected after the stop won the race must not surface as an unhandled rejection.
  void fetching.catch(() => {})
  const messages = deps.stopped === undefined
    ? await fetching
    : await Promise.race([fetching, deps.stopped.then(() => STOPPED)])
  if (messages === STOPPED) return
  deps.touch?.()
  for await (const message of messages) {
    deps.touch?.()
    const outcome = await handleEvent(message, message.info.deliveryCount, handlerSettings(deps.settings.current), deps.handler)
    applyOutcome(message, outcome)
  }
  // The verdict round (ticket 14643) reads the same signed event feed through its own isolated
  // durable consumer: no second webhook, no change to the review consumer's identity or filters.
  // When verdict delivery is disabled in the settings in force, the round is skipped and the
  // intents and receipts already written stay untouched.
  if (deps.verdict && verdictHandlerSettings(deps.settings.current) !== null) {
    const verdictController = new AbortController()
    if (deps.stopped !== undefined) void deps.stopped.then(() => verdictController.abort()).catch(() => {})
    const verdictFetching = deps.verdict.fetch(current.fetch.batch, current.fetch.expiresMs, verdictController.signal)
    void verdictFetching.catch(() => {})
    const verdictMessages = deps.stopped === undefined
      ? await verdictFetching
      : await Promise.race([verdictFetching, deps.stopped.then(() => STOPPED)])
    if (verdictMessages !== STOPPED) {
      deps.touch?.()
      for await (const message of verdictMessages) {
        deps.touch?.()
        const verdictSettings = verdictHandlerSettings(deps.settings.current)
        if (verdictSettings === null) break
        const outcome = await handleVerdictEvent(message, message.info.deliveryCount, verdictSettings, deps.verdict.handler)
        applyOutcome(message, outcome)
      }
    }
  }
}

/** Health refresh cadence during a backoff sleep: well inside the smallest legal stale window (10 s). */
const BACKOFF_TOUCH_CHUNK_MS = 5_000
/** The race winner that says the stop promise resolved during a backoff chunk. */
const STOPPED = Symbol('stopped')

/**
 * Sleep for `ms` in chunks, refreshing `touch` after each chunk, so a live process waiting out the
 * backoff of a failed round never looks stale to /healthz. When `stopped` resolves (a stop signal
 * or a change of a restart field), the sleep ends at once and the caller can exit cleanly: the
 * backoff can be up to `retry.base_seconds` (schema max 3600 s), far beyond a termination grace
 * period, so waiting it out would get the process SIGKILLed instead of the documented exit 0.
 */
export async function backoffSleep(ms: number, touch: () => void, stopped?: Promise<void>, chunkMs: number = BACKOFF_TOUCH_CHUNK_MS): Promise<void> {
  for (let left = ms; left > 0; left -= chunkMs) {
    const chunk = Bun.sleep(Math.min(left, chunkMs))
    const result = stopped === undefined ? await chunk : await Promise.race([chunk, stopped.then(() => STOPPED)])
    touch()
    if (result === STOPPED) return
  }
}

/** The handler clients of the settings in force. */
export function handlerDeps(settings: SettingsFile, intake: ReviewIntake, log: LogFn, fetchFn: typeof fetch = fetch): HandlerDeps {
  const signers = new SignerCache()
  return {
    intake,
    forgejo: createForgejoReader({ settings: () => settings.current.forgejo, fetch: fetchFn }),
    signers: () => signers.get(settings.current.trust),
    log,
    count: makeCounter(),
  }
}

/** The change-notice handler (watch event, SIGHUP): one reload, a failure is logged, never thrown. */
export function reloadNotifier(reloader: Pick<SettingsReloader, 'notify'>, log: LogFn): () => void {
  return () => {
    reloader.notify().catch((err) => { log('error', 'settings_reload_failed', { error: String((err as Error)?.message ?? err) }) })
  }
}

/** The settings-watch failure handler: log, then stop cleanly so the restarted process watches again. */
export function watchFailed(log: LogFn, stop: () => void): (err: Error) => void {
  return (err) => {
    log('error', 'settings_watch_failed', { error: String(err?.message ?? err), detail: 'stopping; the restarted process watches again' })
    stop()
  }
}

/** Resources the process opened; `close` releases each one. */
type Opened = { nc: NatsConnection, redisClose: () => void, server: { stop: () => void }, verdictChannel: A2AChannel | null }

async function openAll(settings: SettingsFile, health: HealthState, log: LogFn): Promise<Opened & { fetch: FetchRound, handler: HandlerDeps, reconcile: (s: ConsumerSettings) => Promise<string>, verdict: { fetch: FetchRound, handler: VerdictHandlerDeps } | null }> {
  const s = settings.current
  const redis = createResilientRedis(s.redis.url, { label: SERVICE })
  const redisCall = (command: string, args: string[]): Promise<unknown> => redis.send(command, args)
  const intake = new ReviewIntake({ call: redisCall, prefix: s.intake.prefix })
  const server = Bun.serve({
    port: s.health.port,
    fetch: (req) => new Response(null, { status: healthStatus(new URL(req.url).pathname, health, Date.now(), settings.current.health.staleAfterSeconds * MS_PER_SECOND) }),
  })
  let nc: NatsConnection | null = null
  let verdictChannel: A2AChannel | null = null
  try {
    nc = await connect({ servers: s.nats.url, name: SERVICE, timeout: s.nats.connectTimeoutMs, maxReconnectAttempts: RECONNECT_FOREVER })
    const jsm = await nc.jetstreamManager()
    const reconcile = async (next: ConsumerSettings): Promise<string> => {
      const result = await ensureConsumer(jsm.consumers, next)
      // The verdict durable (ticket 14643) keeps its own identity when the section is enabled;
      // the review consumer's identity and filters are untouched.
      if (next.verdict !== undefined && next.verdict.enabled) await ensureConsumer(jsm.consumers, next, { durable: next.verdict.durable, eventTypes: VERDICT_EVENT_TYPES })
      return result
    }
    log('info', 'consumer_reconciled', { durable: s.nats.durable, result: await reconcile(s) })
    const consumer = await nc.jetstream().consumers.get(s.nats.stream, s.nats.durable)
    // One fetch factory: the JetStream client has no fetch-level AbortSignal, so closing the
    // fetch handle on abort is the supported equivalent (review 10125).
    const makeFetch = async (durable: string): Promise<FetchRound> => {
      const target = await nc!.jetstream().consumers.get(s.nats.stream, durable)
      return async (batch, expiresMs, signal) => {
        const messages = await target.fetch({ max_messages: batch, expires: expiresMs })
        if (signal) {
          const close = (): void => { void messages.close().catch(() => {}) }
          if (signal.aborted) close()
          else signal.addEventListener('abort', close, { once: true })
        }
        return messages
      }
    }
    const fetch: FetchRound = async (batch, expiresMs, signal) => {
      const messages = await consumer.fetch({ max_messages: batch, expires: expiresMs })
      if (signal) {
        const close = (): void => { void messages.close().catch(() => {}) }
        if (signal.aborted) close()
        else signal.addEventListener('abort', close, { once: true })
      }
      return messages
    }
    // The isolated verdict wiring (ticket 14643): only when the section is enabled. The channel
    // connects to the verdict bus with the section's requester identity and signing key; the
    // bindings and intents live in the queue Redis, namespaced by environment.
    let verdict: { fetch: FetchRound, handler: VerdictHandlerDeps } | null = null
    if (s.verdict !== undefined && s.verdict.enabled) {
      const verdictSettings = s.verdict
      verdictChannel = new A2AChannel(async () => {}, {
        enabled: true,
        toolOnly: true,
        agentId: verdictSettings.requester,
        signingKeyPath: verdictSettings.signingKeyFile,
        natsUrl: verdictSettings.busNatsUrl,
        redisUrl: verdictSettings.busRedisUrl,
        transportAuth: 'none',
      })
      const verdictSigners = new SignerCache()
      verdict = {
        fetch: await makeFetch(verdictSettings.durable),
        handler: {
          forgejo: createForgejoReader({ settings: () => settings.current.forgejo }),
          signers: () => verdictSigners.get(settings.current.trust),
          bindings: new VerdictBindings({ call: redisCall }),
          intents: new VerdictIntents({ call: redisCall }),
          sender: createVerdictSender(verdictChannel),
          log,
          count: makeCounter(),
        },
      }
      log('info', 'verdict_consumer_reconciled', { durable: verdictSettings.durable, environment: verdictSettings.environment, requester: verdictSettings.requester })
    }
    health.ready = true
    return { nc, redisClose: () => redis.close(), server, fetch, handler: handlerDeps(settings, intake, log), reconcile, verdict, verdictChannel }
  } catch (err) {
    // A start that fails part way releases what it opened, so the process can exit.
    server.stop()
    redis.close()
    await verdictChannel?.stop().catch(() => {})
    await nc?.close().catch(() => {})
    throw err
  }
}

async function closeAll(opened: Opened | null, log: LogFn): Promise<void> {
  if (!opened) return
  opened.server.stop()
  await opened.verdictChannel?.stop().catch((err) => log('warn', 'verdict_channel_stop_failed', { error: String(err) }))
  await opened.nc.drain().catch((err) => log('warn', 'nats_drain_failed', { error: String(err) }))
  opened.redisClose()
}

/**
 * Run until a signal or a change of a restart field.
 *
 * Args:
 *   env: Process environment (only FORGEJO_EVENT_CONSUMER_SETTINGS is read).
 *
 * Returns:
 *   The exit code.
 */
export async function main(argv: string[], env: Record<string, string | undefined>): Promise<number> {
  if (argv.includes('--help')) {
    process.stdout.write(`${USAGE}\n`)
    return 0
  }
  let settings: SettingsFile
  let path: string
  const bootLog = makeLog((line) => process.stderr.write(`${line}\n`), () => 'info')
  try {
    path = env[SETTINGS_ENV]?.trim() ?? ''
    if (!path) throw new SettingsError([`${SETTINGS_ENV} is not set`])
    settings = new SettingsFile(path)
  } catch (err) {
    bootLog('error', 'settings_rejected', { errors: err instanceof SettingsError ? err.errors : [String(err)] })
    return 2
  }
  const log = makeLog((line) => process.stderr.write(`${line}\n`), () => settings.current.logLevel)
  const health: HealthState = { lastLoopAt: Date.now(), ready: false }
  let running = true
  let notifyStopped!: () => void
  const stopped = new Promise<void>((resolve) => { notifyStopped = resolve })
  const stop = (): void => {
    if (!running) return
    running = false
    notifyStopped()
  }
  process.on('SIGTERM', stop)
  process.on('SIGINT', stop)
  let opened: Awaited<ReturnType<typeof openAll>> | null = null
  let watcher: { close: () => void } | null = null
  try {
    opened = await openAll(settings, health, log)
    const reloader = new SettingsReloader({ settings, reconcile: opened.reconcile, log, stop })
    const notify = reloadNotifier(reloader, log)
    watcher = watchSettings(path, notify, watchFailed(log, stop))
    process.on('SIGHUP', notify)
    log('info', 'consumer_started', { revision: settings.revision, durable: settings.current.nats.durable, requester: settings.current.intake.requester, verdict_enabled: settings.current.verdict?.enabled === true })
    const touch = (): void => { health.lastLoopAt = Date.now() }
    while (running) {
      // Refresh before the round starts: the startup connect may already have taken up to
      // nats.connect_timeout_ms, and the round bound in the schema starts from here.
      touch()
      try {
        await runRound({ settings, reloader, fetch: opened.fetch, handler: opened.handler, verdict: opened.verdict, touch, stopped })
      } catch (err) {
        log('warn', 'fetch_round_failed', { error: String((err as Error)?.message ?? err) })
        await backoffSleep(settings.current.retry.baseSeconds * MS_PER_SECOND, touch, stopped)
      }
    }
    log('info', 'consumer_stopped', {})
    return 0
  } catch (err) {
    if (err instanceof ConsumerIdentityConflict) {
      log('error', 'durable_consumer_conflict', { durable: settings.current.nats.durable, fields: err.fields })
      return 3
    }
    log('error', 'consumer_failed', { error: String((err as Error)?.message ?? err) })
    return 1
  } finally {
    watcher?.close()
    await closeAll(opened, log)
  }
}

if (import.meta.main) process.exit(await main(process.argv.slice(2), process.env))
