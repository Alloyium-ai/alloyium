#!/usr/bin/env bun
import { A2AChannel } from '../transport/a2a-channel.ts'
import {
  buildHeartbeatSendArgs,
  configFingerprint,
  loadHeartbeatConfigFile,
  reloadHeartbeatConfigFile,
  type HeartbeatConfig,
  type HeartbeatTarget,
} from './heartbeat_config.ts'

export type HeartbeatSender = {
  callTool(name: 'a2a_send', args: Record<string, any>): Promise<any>
}

export type SchedulerLogger = (level: 'info' | 'warn' | 'error', event: string, fields?: Record<string, unknown>) => void

export type SchedulerTimerApi = {
  setTimeout(callback: () => void, delayMs: number): ReturnType<typeof setTimeout>
  clearTimeout(handle: ReturnType<typeof setTimeout>): void
  setInterval(callback: () => void, delayMs: number): ReturnType<typeof setInterval>
  clearInterval(handle: ReturnType<typeof setInterval>): void
}

export type HeartbeatSchedulerOptions = {
  configPath: string
  sender: HeartbeatSender
  config: HeartbeatConfig
  reloadMs?: number
  now?: () => number
  random?: () => number
  logger?: SchedulerLogger
  timerApi?: SchedulerTimerApi
}

type TargetTimer = {
  target: HeartbeatTarget
  intervalTimer?: ReturnType<typeof setTimeout>
  dailyTimer?: ReturnType<typeof setTimeout>
}

type TargetSendState = {
  active?: {
    promise: Promise<boolean>
    startedAtMs: number
  }
  lastSuccessfulStartMs?: number
  lastDailyDate?: string
  lastObservedDate?: string
  pendingDaily?: DailyOccurrence
}

type DailyOccurrence = {
  date: string
  deadlineMs: number
  dailyAtUtc: string
}

const DAY_MS = 24 * 60 * 60_000

export class HeartbeatScheduler {
  private config: HeartbeatConfig
  private timers = new Map<string, TargetTimer>()
  private sendStates = new Map<string, TargetSendState>()
  private reloadTimer?: ReturnType<typeof setInterval>
  private running = false
  private readonly now: () => number
  private readonly random: () => number
  private readonly logger: SchedulerLogger
  private readonly timerApi: SchedulerTimerApi

  constructor(private opts: HeartbeatSchedulerOptions) {
    this.config = opts.config
    this.now = opts.now ?? Date.now
    this.random = opts.random ?? Math.random
    this.logger = opts.logger ?? log
    this.timerApi = opts.timerApi ?? {
      setTimeout: (callback, delayMs) => setTimeout(callback, delayMs),
      clearTimeout: (handle) => clearTimeout(handle),
      setInterval: (callback, delayMs) => setInterval(callback, delayMs),
      clearInterval: (handle) => clearInterval(handle),
    }
  }

  getConfig(): HeartbeatConfig {
    return this.config
  }

  async start(): Promise<void> {
    if (this.running) return
    this.running = true
    this.applyConfig(this.config)
    const reloadMs = Math.max(1000, this.opts.reloadMs ?? 30_000)
    this.reloadTimer = this.timerApi.setInterval(() => void this.reload(), reloadMs)
    this.logger('info', 'heartbeat_scheduler_started', { targets: this.config.targets.length, enabled: this.config.enabled, reload_ms: reloadMs })
  }

  stop(): void {
    this.running = false
    if (this.reloadTimer) this.timerApi.clearInterval(this.reloadTimer)
    this.reloadTimer = undefined
    for (const timer of this.timers.values()) this.clearTargetTimers(timer)
    this.timers.clear()
    this.sendStates.clear()
    this.logger('info', 'heartbeat_scheduler_stopped')
  }

  async runOnce(): Promise<void> {
    if (!this.config.enabled) {
      this.logger('info', 'heartbeat_config_disabled')
      return
    }
    for (const target of this.config.targets) await this.sendTarget(target)
  }

  async reload(): Promise<void> {
    const state = await reloadHeartbeatConfigFile(this.opts.configPath, this.config)
    if (!state.ok) {
      this.logger('warn', 'heartbeat_config_reload_failed', { error: state.error })
      return
    }
    if (!state.changed) return
    const previous = this.config
    this.config = state.config
    this.applyConfig(this.config, previous)
    this.logger('info', 'heartbeat_config_loaded', { targets: this.config.targets.length, config_hash: configFingerprint(this.config) })
  }

  async sendTarget(target: HeartbeatTarget): Promise<boolean> {
    const args = buildHeartbeatSendArgs(target)
    const attemptId = `${target.agentId}-${this.now()}`
    try {
      const res = await this.opts.sender.callTool('a2a_send', args)
      const parsed = parseToolResult(res)
      if (!parsed?.ok) {
        this.logger('warn', 'heartbeat_send_failed', { target: target.agentId, attempt_id: attemptId, error: parsed?.error ?? 'send_failed' })
        return false
      }
      this.logger('info', 'heartbeat_sent', { target: target.agentId, attempt_id: attemptId, envelope_id: parsed.id, type: args.type, ttl_ms: args.ttl_ms })
      return true
    } catch (e) {
      this.logger('warn', 'heartbeat_send_failed', { target: target.agentId, attempt_id: attemptId, error: e instanceof Error ? e.message : String(e) })
      return false
    }
  }

  private applyConfig(next: HeartbeatConfig, previous?: HeartbeatConfig): void {
    for (const [agentId, entry] of this.timers.entries()) {
      if (!next.enabled || !next.targets.some((target) => target.agentId === agentId)) {
        this.clearTargetTimers(entry)
        this.timers.delete(agentId)
        this.cancelPendingDaily(agentId)
        this.logger('info', 'heartbeat_target_disabled', { target: agentId })
      }
    }
    if (!next.enabled) return
    for (const target of next.targets) {
      const current = this.timers.get(target.agentId)
      const changed = !current || !previous || JSON.stringify(current.target) !== JSON.stringify(target)
      if (!changed) continue
      if (current) {
        this.clearTargetTimers(current)
        if (current.target.dailyAtUtc !== target.dailyAtUtc) this.cancelPendingDaily(target.agentId)
      }
      this.scheduleTarget(target)
    }
  }

  private cancelPendingDaily(agentId: string): void {
    const state = this.sendStates.get(agentId)
    if (state) state.pendingDaily = undefined
  }

  private scheduleTarget(target: HeartbeatTarget): void {
    if (!this.running) return
    const entry: TargetTimer = { target }
    this.timers.set(target.agentId, entry)
    const intervalNextMs = this.scheduleIntervalTarget(entry)
    const dailyNextMs = target.dailyAtUtc ? this.scheduleDailyTarget(entry) : undefined
    this.logger('info', 'heartbeat_target_scheduled', {
      target: target.agentId,
      interval_ms: target.intervalMs,
      jitter_ms: target.jitterMs,
      next_ms: intervalNextMs,
      daily_at_utc: target.dailyAtUtc,
      daily_next_ms: dailyNextMs,
    })
  }

  private scheduleIntervalTarget(entry: TargetTimer): number {
    const { target } = entry
    const delay = nextDelayMs(target, this.random)
    entry.intervalTimer = this.timerApi.setTimeout(() => {
      const dueAtMs = this.now()
      void this.handleIntervalTimer(entry, dueAtMs).finally(() => {
        if (this.isCurrentTimer(entry)) this.scheduleIntervalTarget(entry)
      })
    }, delay)
    return delay
  }

  private async handleIntervalTimer(entry: TargetTimer, dueAtMs: number): Promise<void> {
    if (!this.isCurrentTimer(entry)) return
    const state = this.sendState(entry.target.agentId)
    const active = state.active
    if (active) await active.promise.catch(() => false)
    if (!this.isCurrentTimer(entry)) return
    if (state.lastSuccessfulStartMs != null
      && Math.abs(state.lastSuccessfulStartMs - dueAtMs) <= this.config.scheduler.coalesceMs) {
      this.logger('info', 'heartbeat_send_coalesced', { target: entry.target.agentId, cadence: 'interval' })
      return
    }
    await this.startSend(entry.target)
  }

  private scheduleDailyTarget(entry: TargetTimer): number | undefined {
    const { target } = entry
    if (!target.dailyAtUtc) return undefined
    const occurrence = this.ensureDailyOccurrence(target)
    this.armDailyTarget(entry, occurrence)
    return Math.max(0, occurrence.deadlineMs - this.now())
  }

  private armDailyTarget(entry: TargetTimer, occurrence: DailyOccurrence, minimumDelayMs = 0): void {
    const remaining = Math.max(0, occurrence.deadlineMs - this.now())
    const delay = Math.max(minimumDelayMs, Math.min(this.config.scheduler.clockCheckMs, remaining))
    entry.dailyTimer = this.timerApi.setTimeout(() => {
      void this.handleDailyTimer(entry)
    }, delay)
  }

  private async handleDailyTimer(entry: TargetTimer): Promise<void> {
    if (!this.isCurrentTimer(entry) || !entry.target.dailyAtUtc) return
    const target = entry.target
    const state = this.sendState(target.agentId)
    let occurrence = this.ensureDailyOccurrence(target)
    if (this.now() < occurrence.deadlineMs) {
      this.armDailyTarget(entry, occurrence)
      return
    }

    const active = state.active
    if (active) await active.promise.catch(() => false)
    if (!this.isCurrentTimer(entry)) return

    occurrence = this.ensureDailyOccurrence(target)
    if (this.now() < occurrence.deadlineMs) {
      this.armDailyTarget(entry, occurrence)
      return
    }

    if (state.lastSuccessfulStartMs != null
      && Math.abs(state.lastSuccessfulStartMs - occurrence.deadlineMs) <= this.config.scheduler.coalesceMs) {
      this.satisfyDailyOccurrence(state, occurrence)
      this.logger('info', 'heartbeat_send_coalesced', {
        target: target.agentId,
        cadence: 'daily',
        occurrence: occurrence.date,
      })
      if (this.isCurrentTimer(entry)) this.scheduleDailyTarget(entry)
      return
    }

    const sendOccurrence = occurrence
    const result = await this.startSend(target)
    if (result.success) this.satisfyDailyOccurrence(state, sendOccurrence)
    if (!this.isCurrentTimer(entry)) return
    if (result.success) this.scheduleDailyTarget(entry)
    else this.armDailyTarget(entry, this.ensureDailyOccurrence(target), this.config.scheduler.clockCheckMs)
  }

  private ensureDailyOccurrence(target: HeartbeatTarget): DailyOccurrence {
    if (!target.dailyAtUtc) throw new Error('daily target is missing dailyAtUtc')
    const state = this.sendState(target.agentId)
    const nowMs = this.now()
    const occurrence = nextDailyOccurrence(
      target.dailyAtUtc,
      nowMs,
      this.config.scheduler.dueGraceMs,
      state.lastDailyDate,
      state.pendingDaily,
      state.lastObservedDate,
    )
    state.lastObservedDate = utcDate(nowMs)
    state.pendingDaily = occurrence
    return occurrence
  }

  private satisfyDailyOccurrence(state: TargetSendState, occurrence: DailyOccurrence): void {
    if (!state.lastDailyDate || occurrence.date > state.lastDailyDate) state.lastDailyDate = occurrence.date
    if (state.pendingDaily?.date === occurrence.date) state.pendingDaily = undefined
  }

  private async startSend(target: HeartbeatTarget): Promise<{ success: boolean; startedAtMs: number }> {
    const state = this.sendState(target.agentId)
    if (state.active) {
      const active = state.active
      return { success: await active.promise.catch(() => false), startedAtMs: active.startedAtMs }
    }
    const startedAtMs = this.now()
    const promise = this.sendTarget(target)
    state.active = { promise, startedAtMs }
    const success = await promise.catch(() => false)
    if (state.active?.promise === promise) state.active = undefined
    if (success) state.lastSuccessfulStartMs = startedAtMs
    return { success, startedAtMs }
  }

  private sendState(agentId: string): TargetSendState {
    let state = this.sendStates.get(agentId)
    if (!state) {
      state = {}
      this.sendStates.set(agentId, state)
    }
    return state
  }

  private isCurrentTimer(entry: TargetTimer): boolean {
    return this.running && this.timers.get(entry.target.agentId) === entry
  }

  private clearTargetTimers(entry: TargetTimer): void {
    if (entry.intervalTimer) this.timerApi.clearTimeout(entry.intervalTimer)
    if (entry.dailyTimer) this.timerApi.clearTimeout(entry.dailyTimer)
  }
}

export function nextDelayMs(target: HeartbeatTarget, random: () => number = Math.random): number {
  if (target.jitterMs <= 0) return target.intervalMs
  return target.intervalMs + Math.floor(random() * target.jitterMs)
}

export function nextDailyDelayMs(dailyAtUtc: string, nowMs: number = Date.now(), dueGraceMs = 60_000): number {
  return Math.max(0, nextDailyDeadlineMs(dailyAtUtc, nowMs, undefined, dueGraceMs) - nowMs)
}

export function nextDailyDeadlineMs(
  dailyAtUtc: string,
  nowMs: number,
  lastDailyDeadlineMs?: number,
  dueGraceMs = 60_000,
): number {
  const lastDailyDate = lastDailyDeadlineMs == null ? undefined : utcDate(lastDailyDeadlineMs)
  return nextDailyOccurrence(dailyAtUtc, nowMs, dueGraceMs, lastDailyDate).deadlineMs
}

export function nextDailyOccurrence(
  dailyAtUtc: string,
  nowMs: number,
  dueGraceMs: number,
  lastDailyDate?: string,
  pending?: DailyOccurrence,
  previousObservedDate?: string,
): DailyOccurrence {
  assertDailyAtUtc(dailyAtUtc)
  const today = utcDate(nowMs)

  if (pending?.dailyAtUtc === dailyAtUtc && (!lastDailyDate || pending.date > lastDailyDate)) {
    let date = pending.date
    if (today > date) date = lastDailyDate && today <= lastDailyDate ? addUtcDays(lastDailyDate, 1) : today
    else if (today < date && previousObservedDate && today < previousObservedDate) {
      date = lastDailyDate && today <= lastDailyDate ? addUtcDays(lastDailyDate, 1) : today
    }
    return dailyOccurrence(date, dailyAtUtc)
  }

  let date = today
  if (lastDailyDate && date <= lastDailyDate) date = addUtcDays(lastDailyDate, 1)
  let occurrence = dailyOccurrence(date, dailyAtUtc)
  if (date === today && nowMs > occurrence.deadlineMs + dueGraceMs) {
    occurrence = dailyOccurrence(addUtcDays(date, 1), dailyAtUtc)
  }
  return occurrence
}

function dailyOccurrence(date: string, dailyAtUtc: string): DailyOccurrence {
  const match = assertDailyAtUtc(dailyAtUtc)
  const [year, month, day] = date.split('-').map(Number)
  return {
    date,
    deadlineMs: Date.UTC(year, month - 1, day, Number(match[1]), Number(match[2])),
    dailyAtUtc,
  }
}

function assertDailyAtUtc(dailyAtUtc: string): RegExpMatchArray {
  const match = dailyAtUtc.match(/^((?:[01]\d|2[0-3])):([0-5]\d)Z$/)
  if (!match) throw new Error('dailyAtUtc must use HH:MMZ in UTC')
  return match
}

function utcDate(ms: number): string {
  return new Date(ms).toISOString().slice(0, 10)
}

function addUtcDays(date: string, days: number): string {
  const [year, month, day] = date.split('-').map(Number)
  return utcDate(Date.UTC(year, month - 1, day) + days * DAY_MS)
}

export function parseToolResult(res: any): any {
  try {
    return JSON.parse(res?.content?.[0]?.text ?? '')
  } catch {
    return null
  }
}

export async function createA2AHeartbeatSender(config: HeartbeatConfig): Promise<A2AChannel> {
  const transportAuth = config.sender.transportAuth
  const channel = new A2AChannel(async () => {}, {
    enabled: true,
    agentId: config.sender.agentId,
    // Heartbeats require authenticated envelopes: signing is a security
    // invariant, including when the audited policy allows anonymous transport.
    devNoAuth: false,
    sigAlg: 'ed25519',
    transportAuth,
    // Empty nonselected paths prevent the channel's legacy environment fallback
    // and NKey precedence from overriding the live revision's transport policy.
    credsPath: transportAuth === 'creds' ? process.env.A2A_CREDS ?? '' : '',
    nkeyPath: transportAuth === 'nkey' ? process.env.A2A_NKEY ?? '' : '',
    signingKeyPath: config.sender.signingKeyPath ?? process.env.A2A_SIGNING_KEY,
    natsUrl: process.env.NATS_URL,
    redisUrl: process.env.REDIS_URL,
    toolOnly: true,
  })
  try {
    await channel.start()
    if (!channel.isStarted()) throw new Error('a2a_channel_not_started')
    return channel
  } catch (error) {
    // Failed startup can retain a self-heal timer. The rejected sender must
    // never reconnect after its revision has failed activation.
    await channel.stop()
    throw error
  }
}

function log(level: 'info' | 'warn' | 'error', event: string, fields: Record<string, unknown> = {}): void {
  const kv = Object.entries(fields)
    .filter(([, value]) => value !== undefined)
    .map(([key, value]) => `${key}=${typeof value === 'string' ? JSON.stringify(value) : JSON.stringify(value)}`)
    .join(' ')
  console.error(`${new Date().toISOString()} ${level} [heartbeat-scheduler] ${event}${kv ? ' ' + kv : ''}`)
}

function usage(): never {
  console.error('usage: bun src/heartbeat/heartbeat_scheduler.ts --config <path> [--once] [--dry-run] [--reload-ms <ms>]')
  process.exit(2)
}

function parseArgs(argv: string[]): { configPath: string; once: boolean; dryRun: boolean; reloadMs?: number } {
  let configPath = process.env.A2A_HEARTBEAT_CONFIG ?? ''
  let once = false
  let dryRun = false
  let reloadMs: number | undefined
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--config') configPath = argv[++i] ?? ''
    else if (arg === '--once') once = true
    else if (arg === '--dry-run') dryRun = true
    else if (arg === '--reload-ms') reloadMs = Number(argv[++i])
    else usage()
  }
  if (!configPath) usage()
  if (reloadMs != null && (!Number.isInteger(reloadMs) || reloadMs < 1000)) usage()
  return { configPath, once, dryRun, ...(reloadMs != null ? { reloadMs } : {}) }
}

async function main(): Promise<void> {
  if (Bun.argv[2] === '--validate-live-policy') {
    if (Bun.argv.length !== 4) usage()
    const { validateLiveHeartbeatPolicy, LIVE_HEARTBEAT_KEY } = await import('./heartbeat_live.ts')
    const policy = validateLiveHeartbeatPolicy(await Bun.file(Bun.argv[3]).json())
    console.log(JSON.stringify({ ok: true, key: LIVE_HEARTBEAT_KEY, targets: policy.targets.map(target => target.agent_id) }))
    return
  }
  if (Bun.argv[2] === '--live') {
    const { runLiveHeartbeatMain } = await import('./heartbeat_live_main.ts')
    await runLiveHeartbeatMain(Bun.argv.slice(3))
    return
  }
  const args = parseArgs(Bun.argv.slice(2))
  const config = await loadHeartbeatConfigFile(args.configPath)
  log('info', 'heartbeat_config_loaded', { targets: config.targets.length, enabled: config.enabled, config_hash: configFingerprint(config) })

  if (args.dryRun) {
    for (const target of config.targets) log('info', 'heartbeat_dry_run_target', {
      target: target.agentId,
      interval_ms: target.intervalMs,
      daily_at_utc: target.dailyAtUtc,
      ttl_ms: target.ttlMs,
      thread: target.thread,
    })
    return
  }

  const sender = await createA2AHeartbeatSender(config)
  const scheduler = new HeartbeatScheduler({ configPath: args.configPath, config, sender, reloadMs: args.reloadMs })
  const stop = async () => {
    scheduler.stop()
    await sender.stop().catch(() => {})
    process.exit(0)
  }
  process.on('SIGTERM', () => void stop())
  process.on('SIGINT', () => void stop())
  process.on('SIGHUP', () => void scheduler.reload())

  if (args.once) {
    await scheduler.runOnce()
    await sender.stop().catch(() => {})
    return
  }
  await scheduler.start()
}

if (import.meta.main) {
  main().catch((e) => {
    log('error', 'heartbeat_scheduler_fatal', { error: e instanceof Error ? e.message : String(e) })
    process.exit(1)
  })
}
