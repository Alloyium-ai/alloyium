#!/usr/bin/env bun
import { randomUUID } from 'node:crypto'
import { mkdir, writeFile, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import type { RedisClient } from 'bun'
import { createResilientRedis } from '../transport/redis_client.ts'
import { A2AChannel } from '../transport/a2a-channel.ts'
import { WEDGE_ALERT_SCHEMA, type WedgeAlert } from './wedge_detector.ts'

/** Layer-2 recovery action schema. */
export const LAYER2_ACTION_SCHEMA = 'layer2.recovery.action.v1' as const

/** Per-agent operator opt-in policy. Missing policy means no action. */
export interface Layer2Policy {
  enabled: boolean
  signatures: string[]
  max_attempts?: number
  backoff_ms?: number
  resume_message?: string
  allow_single_detector?: boolean
  require_independent_corroboration?: boolean
}

/** Persisted attempt state for one target boot/session/signature. */
export interface Layer2AttemptState {
  attempts: number
  last_attempt_ms: number
  escalated_at_ms?: number
  last_escalation_ms?: number
  updated_ms: number
}

/** Runtime supervisor configuration. */
export interface Layer2Config {
  supervisorId: string
  alertTopic: string
  recoveryTopic: string
  redisUrl: string
  redisOpTimeoutMs: number
  presencePrefix: string
  policyPrefix: string
  attemptPrefix: string
  requestPrefix: string
  corroborationPrefix: string
  requestTtlS: number
  defaultMaxAttempts: number
  defaultBackoffMs: number
  escalationRepeatMs: number
  tmpDir: string
  tmuxTimeoutMs: number
  idlePromptRe: RegExp
  liveSpinnerRe: RegExp
  permissionPromptExtraRe?: RegExp
  engageMenuExtraRe?: RegExp
  promptDeclineSettleMs: number
  escalateTo: string
}

/**
 * Non-overridable BASE permission-prompt detector — the safety control. Env (L2_PERMISSION_PROMPT_RE)
 * can only EXTEND this, never replace/weaken it (a typo'd or empty override must not disable the gate).
 * Robust to the REAL boxed Claude Code UI: the numbered Yes/No option is matched with an optional box
 * border "│" and/or the "❯"/">" selector cursor before the number (a bare "❯" after "│ " was the P1-1
 * gap where `\s*❯` failed to match the box border); the "don't ask again" option allows the straight OR
 * curly apostrophe; and "Do you want to proceed?" / "Would you like to proceed?" (real v2.1.179
 * ExitPlanMode wording) and the "(esc)" decline hint are independent signals.
 * Fail-safe-broad: a false positive only triggers a harmless Escape/escalate; a false NEGATIVE could
 * execute. (RCA blocked-on-permission-backstop; hardened per the Opus 4.8 + GPT-5.5 fusion gate.)
 * PERF/SAFETY: the selector branch groups the optional cursor WITH its trailing whitespace as
 * `(?:[❯>][ \t]*)?` so there are NOT two adjacent unbounded `[ \t]*` straddling an optional — that
 * earlier shape backtracked O(N²) on a `│`+long-whitespace line (Opus gate measured │+64k spaces -> 3.4s).
 * It is now linear, AND detectPermissionPrompt must only be fed BOUNDED visible-pane input (see its
 * contract). Real claude v2.1.179 renders the options BARE (`❯ 1. Yes`, no box border); the boxed
 * `│ ❯` form is kept for older/other renderings (verified vs frozen real captures in the test suite).
 */
const PERMISSION_PROMPT_BASE = /((?:Do you want|Would you like) to proceed\?|(^|\n)[ \t]*(?:│[ \t]*(?:[❯>][ \t]*)?|[❯>][ \t]*)\d+\.[ \t]+(Yes|No)\b|don['’]?t ask again|tell Claude what to do|\(esc\))/im

// Boot self-test: assert EACH independent signal branch matches IN ISOLATION, so a regression that
// silently disables ANY ONE branch (not just the whole gate) fails LOUDLY at load. The prior single
// composite test could still pass via another branch if one regressed (Opus 4.8 + GPT-5.5 gate). Each
// string below isolates exactly one branch (no other signal present).
const PERMISSION_PROMPT_SELFTEST: ReadonlyArray<readonly [string, string]> = [
  ['proceed', 'Do you want to proceed?'],
  ['would-you-like proceed (real v2.1.179 ExitPlanMode)', 'Would you like to proceed?'],
  ['boxed cursor selector', '│ ❯ 1. Yes'],
  ['boxed no-cursor selector', '│   2. No'],
  ['bare selector (real v2.1.179)', '❯ 1. Yes'],
  ['ascii > selector', '> 1. Yes'],
  ["don't ask again", "2. Yes, and don't ask again this session"],
  ['curly don’t ask again', '2. Yes, and don’t ask again this session'],
  ['tell Claude what to do', 'No, and tell Claude what to do differently'],
  ['(esc) decline hint', '(esc)'],
]
for (const [label, shape] of PERMISSION_PROMPT_SELFTEST) {
  if (!PERMISSION_PROMPT_BASE.test(shape)) {
    throw new Error(`layer2: PERMISSION_PROMPT_BASE self-test FAILED for branch "${label}" — refusing to load a weakened prompt-safety detector`)
  }
}

/**
 * ENGAGE/decision-menu detector. A probe-only PM that later gets work PARKS at a
 * "How should I proceed? (Hold / Ack / Scope / Full engage)" decision menu — it looks hung but is
 * waiting for a SELECTION. PERMISSION_PROMPT_BASE trips on it (the "(esc)" hint), and an auto-Escape
 * there CANCELS the queued work (it nearly killed nodea-pm, the model lead). This detector lets the
 * recovery gate ESCALATE (never Escape) such menus so a human/agent makes the real selection.
 * Distinctive vs Yes/No permission prompts + rate-limit menus: the "How should I proceed?" prompt,
 * a "Full engage" option, or a numbered Hold/Ack/Scope/Full-engage option. Same bounded-input contract
 * + linear (no two adjacent unbounded [ \t]* straddling an optional) as PERMISSION_PROMPT_BASE.
 */
const ENGAGE_DECISION_MENU_BASE = /(How should I proceed\?|Full[ \t-]?engage\b|(^|\n)[ \t]*(?:│[ \t]*)?(?:[❯>][ \t]*)?\d+\.[ \t]+(?:Hold|Ack|Scope|Full[ \t-]?engage)\b)/im

// Self-test: MUST match engage-menu shapes; MUST NOT match a plain Yes/No permission prompt (else a
// real permission prompt would escalate instead of safely auto-declining). Fails LOUDLY at load.
const ENGAGE_MENU_SELFTEST_MATCH: ReadonlyArray<readonly [string, string]> = [
  ['how-should-i-proceed', 'How should I proceed?'],
  ['full engage option', '❯ 4. Full engage'],
  ['full-engage hyphen', 'choose Full-engage'],
  ['numbered hold (boxed cursor)', '│ ❯ 1. Hold'],
  ['numbered scope (ascii)', '> 3. Scope'],
]
for (const [label, shape] of ENGAGE_MENU_SELFTEST_MATCH) {
  if (!ENGAGE_DECISION_MENU_BASE.test(shape)) {
    throw new Error(`layer2: ENGAGE_DECISION_MENU_BASE self-test FAILED to match "${label}" — engage-menu protection (#10666) would regress to auto-Escape`)
  }
}
for (const [label, shape] of [['yes permission', '❯ 1. Yes'], ['proceed permission', 'Do you want to proceed?']] as ReadonlyArray<readonly [string, string]>) {
  if (ENGAGE_DECISION_MENU_BASE.test(shape)) {
    throw new Error(`layer2: ENGAGE_DECISION_MENU_BASE must NOT match permission prompt "${label}" — would mis-route a Yes/No prompt to escalate`)
  }
}

/** Load Layer-2 supervisor configuration from environment. */
export function loadLayer2Config(env = process.env): Layer2Config {
  const idleDefault = String.raw`(^\s*>\s*$|^\s*>\s+|Do you want to continue\?)`
  const liveDefault = String.raw`(esc to interrupt|ctrl-c|thinking|running|tool use|tokens/sec|interrupt)`
  // L2_PERMISSION_PROMPT_RE is ADDITIVE only — it EXTENDS PERMISSION_PROMPT_BASE (the non-overridable
  // safety control), never replaces it. Absent → base only.
  return {
    supervisorId: env.A2A_AGENT_ID || 'layer2-supervisor',
    alertTopic: env.WEDGE_ALERT_TOPIC || 'agent-wedge',
    recoveryTopic: env.L2_RECOVERY_TOPIC || 'agent-recovery',
    redisUrl: env.REDIS_URL || 'redis://127.0.0.1:6379',
    redisOpTimeoutMs: num(env.L2_REDIS_TIMEOUT_MS, 2500),
    presencePrefix: env.A2A_PRESENCE_KEY_PREFIX || 'alloyium:a2a:presence:',
    policyPrefix: env.L2_POLICY_PREFIX || 'alloyium:a2a:layer2-policy:',
    attemptPrefix: env.L2_ATTEMPT_PREFIX || 'alloyium:a2a:layer2-attempt:',
    requestPrefix: env.L2_REQUEST_PREFIX || 'alloyium:a2a:layer2-request:',
    corroborationPrefix: env.L2_CORROBORATION_PREFIX || 'alloyium:a2a:layer2-corroboration:',
    requestTtlS: num(env.L2_REQUEST_TTL_S, 24 * 3600),
    defaultMaxAttempts: num(env.L2_MAX_ATTEMPTS, 1),
    defaultBackoffMs: num(env.L2_BACKOFF_MS, 30 * 60_000),
    escalationRepeatMs: num(env.L2_ESCALATION_REPEAT_MS, 60 * 60_000),
    tmpDir: env.L2_TMP_DIR || '/tmp/alloyium-layer2',
    tmuxTimeoutMs: num(env.L2_TMUX_TIMEOUT_MS, 5000),
    idlePromptRe: safeRegExp(env.L2_IDLE_PROMPT_RE, idleDefault, 'im'),
    liveSpinnerRe: safeRegExp(env.L2_LIVE_SPINNER_RE, liveDefault, 'im'),
    permissionPromptExtraRe: env.L2_PERMISSION_PROMPT_RE ? safeRegExp(env.L2_PERMISSION_PROMPT_RE, env.L2_PERMISSION_PROMPT_RE, 'im') : undefined,
    engageMenuExtraRe: env.L2_ENGAGE_MENU_RE ? safeRegExp(env.L2_ENGAGE_MENU_RE, env.L2_ENGAGE_MENU_RE, 'im') : undefined,
    promptDeclineSettleMs: num(env.L2_PROMPT_DECLINE_SETTLE_MS, 750),
    escalateTo: env.L2_ESCALATE_TO || 'agent-1',
  }
}

/** Parse a detector alert. Non-wedge or malformed messages return null. */
export function parseWedgeAlert(body: string): WedgeAlert | null {
  let x: any
  try { x = JSON.parse(body) } catch { return null }
  if (x?.schema !== WEDGE_ALERT_SCHEMA) return null
  if (!String(x.class || '').startsWith('wedged:')) return null
  if (!/^[a-z0-9-]{1,64}$/.test(x.agent_id)) return null
  x.target_boot_id = cleanTargetToken(x.target_boot_id)
  x.target_session_id = cleanTargetToken(x.target_session_id)
  return x as WedgeAlert
}

/** Visible-pane safety check: last non-empty visible line must be an idle prompt. */
export function paneLooksRecoverable(capture: string, cfg: Layer2Config): { ok: true } | { ok: false; reason: string } {
  const normalized = capture.replace(/\r/g, '')
  if (cfg.liveSpinnerRe.test(normalized)) return { ok: false, reason: 'pane_looks_live' }
  const lines = normalized.split('\n').map((l) => l.trimEnd()).filter((l) => l.trim().length > 0)
  const last = lines.at(-1) ?? ''
  if (!last) return { ok: false, reason: 'empty_visible_pane' }
  if (!cfg.idlePromptRe.test(last)) return { ok: false, reason: 'last_line_is_not_idle_prompt' }
  return { ok: true }
}

/**
 * True if the captured pane shows a Claude Code PERMISSION/approval prompt. Layer-2 must NEVER blind
 * paste+Enter while this is true (Enter could select the default option and EXECUTE a dangerous
 * action). Fail-safe: scans the WHOLE capture (not just the last line) and errs toward detection.
 * CONTRACT: pass only BOUNDED visible-pane input (tmux capture-pane -S -0, ~pane-width lines) — never
 * full scrollback (-S -) or joined/unwrapped text, so the per-line regex scan stays bounded (see the
 * PERMISSION_PROMPT_BASE perf note). (RCA: blocked-on-permission-backstop wedge sub-class.)
 */
export function detectPermissionPrompt(capture: string, cfg: Layer2Config): boolean {
  const n = capture.replace(/\r/g, '')
  return PERMISSION_PROMPT_BASE.test(n) || (cfg.permissionPromptExtraRe ? cfg.permissionPromptExtraRe.test(n) : false)
}

/**
 * True if the pane shows an ENGAGE/decision menu (Hold/Ack/Scope/Full-engage) — a probe-only PM
 * parked waiting for a real SELECTION, NOT a permission prompt. The recovery gate ESCALATES (never
 * Escapes) these: Escape cancels the queued work. Same BOUNDED visible-pane input contract.
 */
export function detectEngageDecisionMenu(capture: string, cfg: Layer2Config): boolean {
  const n = capture.replace(/\r/g, '')
  return ENGAGE_DECISION_MENU_BASE.test(n) || (cfg.engageMenuExtraRe ? cfg.engageMenuExtraRe.test(n) : false)
}

/** Render the resume payload pasted into the target tmux pane. */
export function renderResumeMessage(alert: WedgeAlert, policy?: Layer2Policy): string {
  const boot = cleanTargetToken(alert.target_boot_id) || 'unknown'
  const session = cleanTargetToken(alert.target_session_id) || 'unknown'
  const tmpl = policy?.resume_message ||
    '/loop Layer-2 recovery resume for {agent_id}: detector reported {class} on boot {boot_id} session {session_id}. Drain the A2A inbox, continue valid in-flight work, emit agent.beat.v1 at turn end, and remain advisory-only. Do not touch capital/fire/order/trading.'
  return tmpl
    .replaceAll('{agent_id}', alert.agent_id)
    .replaceAll('{class}', alert.class)
    .replaceAll('{boot_id}', boot)
    .replaceAll('{session_id}', session)
}

/** Advisory, operator-gated Layer-2 input supervisor. */
export class Layer2Supervisor {
  private redis: RedisClient
  private a2a: A2AChannel
  private timers: ReturnType<typeof setInterval>[] = []

  constructor(private cfg = loadLayer2Config()) {
    // NB: initialize `redis` inside the ctor body — a class field initializer
    // (`= new RedisClient(this.cfg.redisUrl)`) runs BEFORE the `cfg` parameter
    // property is assigned, so `this.cfg` is undefined there → construction throws.
    this.redis = createResilientRedis(this.cfg.redisUrl, { label: 'layer2-supervisor' })
    this.a2a = new A2AChannel((content) => this.onInbound(content), {
      enabled: true,
      agentId: cfg.supervisorId,
      natsUrl: process.env.NATS_URL,
      redisUrl: cfg.redisUrl,
      transportAuth: (process.env.A2A_TRANSPORT_AUTH as any),
      signingKeyPath: process.env.A2A_SIGNING_KEY,
      sigAlg: (process.env.A2A_SIG_ALG as any) ?? 'ed25519',
      devNoAuth: process.env.A2A_DEV_NO_AUTH === '1' || process.env.A2A_DEV_NO_AUTH === 'true',
    })
  }

  /** Start the bus peer and subscribe to advisory wedge alerts. */
  async start(): Promise<void> {
    await this.a2a.start().catch((e) => log('supervisor_start_failed', { err: String(e) }))
    await this.joinAlertTopic()
    this.timers.push(setInterval(() => void this.joinAlertTopic(), 30_000))
  }

  /** Stop timers and resources best-effort. */
  async stop(): Promise<void> {
    for (const t of this.timers) clearInterval(t)
    await this.a2a.stop().catch(() => {})
    try { (this.redis as any).close?.() } catch {}
  }

  private async joinAlertTopic(): Promise<void> {
    if (!this.a2a.isStarted()) return
    await this.a2a.callTool('a2a_join_topic', { topic: this.cfg.alertTopic }).catch(() => {})
  }

  private async onInbound(content: string): Promise<void> {
    const alert = parseWedgeAlert(content)
    if (!alert) return
    await this.handleAlert(alert)
  }

  private async handleAlert(alert: WedgeAlert): Promise<void> {
    const policy = await this.loadPolicy(alert.agent_id)
    if (!policy?.enabled || !policy.signatures?.includes(alert.class)) {
      log('policy_not_enabled', { agent_id: alert.agent_id, class: alert.class })
      return
    }

    if (!(await this.claimRequest(alert.alert_id))) {
      log('duplicate_or_unclaimed_request', { alert_id: alert.alert_id })
      return
    }

    const attemptKey = this.attemptKey(alert)
    const st = await this.loadAttempt(attemptKey)
    const maxAttempts = policy.max_attempts ?? this.cfg.defaultMaxAttempts
    const backoffMs = policy.backoff_ms ?? this.cfg.defaultBackoffMs
    const now = Date.now()

    if (st.attempts >= maxAttempts) {
      if (!st.last_escalation_ms || now - st.last_escalation_ms >= this.cfg.escalationRepeatMs) {
        st.escalated_at_ms ??= now
        st.last_escalation_ms = now
        st.updated_ms = now
        await this.saveAttempt(attemptKey, st)
        await this.escalate(alert, 'max_attempts_reached')
      }
      return
    }
    if (st.last_attempt_ms && now - st.last_attempt_ms < backoffMs) {
      log('backoff_active', { agent_id: alert.agent_id, class: alert.class })
      return
    }

    const independent = await this.hasIndependentCorroboration(alert)
    if (!independent && policy.require_independent_corroboration !== false && policy.allow_single_detector !== true) {
      await this.emitAction(alert, 'skipped', 'independent_corroboration_missing')
      return
    }

    // Prompt-aware safety gate: capture the pane and decide. A pending Claude Code PERMISSION prompt
    // is SAFELY DECLINED (Escape, never Enter) and verified-cleared before any reinject; if it cannot
    // be cleared, escalate-for-manual with ZERO reinject (a blind paste+Enter could execute the default).
    const gate = await this.inspectPaneForRecovery(alert)
    if (gate.action === 'skip') {
      await this.emitAction(alert, 'skipped', gate.reason)
      return
    }
    if (gate.action === 'escalate') {
      // Count the attempt + THROTTLE the escalation (escalationRepeatMs): a prompt Escape can't clear,
      // or a false positive on static pane text, must NOT escalate every alert cycle (P2-3 circuit breaker).
      st.attempts += 1
      st.last_attempt_ms = now
      st.updated_ms = now
      const escThrottled = !!st.last_escalation_ms && now - st.last_escalation_ms < this.cfg.escalationRepeatMs
      if (!escThrottled) { st.last_escalation_ms = now; st.escalated_at_ms ??= now }
      await this.saveAttempt(attemptKey, st)
      await this.emitAction(alert, 'skipped', gate.reason)
      if (!escThrottled) await this.escalate(alert, gate.reason)
      else log('escalation_throttled', { agent_id: alert.agent_id, reason: gate.reason })
      return
    }

    st.attempts += 1
    st.last_attempt_ms = now
    st.updated_ms = now
    await this.saveAttempt(attemptKey, st)

    try {
      await this.performRecovery(alert, policy)
      const reason = gate.declinedPrompt
        ? 'declined_permission_prompt_then_reinjected'
        : independent
          ? 'tmux_input_reinjected_with_independent_corroboration'
          : 'tmux_input_reinjected_single_detector_opt_in'
      await this.emitAction(alert, 'performed', reason)
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e)
      await this.emitAction(alert, 'failed', msg)
      // A prompt that re-appeared at the reinject chokepoint must NOT be Entered through — escalate.
      if (msg.includes('permission_prompt')) await this.escalate(alert, 'permission_prompt_blocked_reinject')
    }
  }

  private async hasIndependentCorroboration(alert: WedgeAlert): Promise<boolean> {
    const raw = await this.redisGet(this.cfg.corroborationPrefix + alert.agent_id)
    if (!raw) return false
    try {
      const c = JSON.parse(raw)
      if (c.class && c.class !== alert.class) return false
      if (c.target_boot_id && cleanTargetToken(c.target_boot_id) !== alert.target_boot_id) return false
      if (c.target_session_id && cleanTargetToken(c.target_session_id) !== alert.target_session_id) return false
      if (c.expires_at && Date.parse(c.expires_at) < Date.now()) return false
      return true
    } catch {
      return false
    }
  }

  /**
   * Prompt-aware pane inspection (the pre-reinject safety gate). Returns one of:
   *  - skip: do nothing (live agent, restarted target, unreadable or unrecoverable pane).
   *  - escalate: a permission prompt is pending and could NOT be safely auto-declined → manual.
   *  - recover: safe to reinject (declinedPrompt=true if a prompt was Escape-declined + verified first).
   * NEVER returns 'recover' while a permission prompt is pending.
   */
  private async inspectPaneForRecovery(alert: WedgeAlert): Promise<{ action: 'recover'; declinedPrompt: boolean } | { action: 'skip' | 'escalate'; reason: string }> {
    const presence = await this.readPresence(alert.agent_id)
    if (!presence) return { action: 'skip', reason: 'presence_absent' }
    if (alert.presence_started_at && presence.started_at && alert.presence_started_at !== presence.started_at) {
      return { action: 'skip', reason: 'target_restarted_since_alert' }
    }

    const session = `a2a-${alert.agent_id}`
    const cap = await run(['tmux', 'capture-pane', '-p', '-t', session, '-S', '-0'], this.cfg.tmuxTimeoutMs)
    if (!cap.ok) return { action: 'skip', reason: 'capture_pane_failed' } // FAIL-SAFE: can't see the pane → never actuate
    const normalized = cap.stdout.replace(/\r/g, '')
    if (this.cfg.liveSpinnerRe.test(normalized)) return { action: 'skip', reason: 'pane_looks_live' }

    // an ENGAGE/decision menu (Hold/Ack/Scope/Full-engage) looks like a prompt but Escape
    // CANCELS the queued work — NEVER auto-act. Escalate for a real selection. Checked BEFORE the
    // permission-prompt branch (which would otherwise Escape it, tripping on the menu's "(esc)" hint).
    if (detectEngageDecisionMenu(normalized, this.cfg)) {
      log('blocked_on_engage_decision_menu', { agent_id: alert.agent_id })
      return { action: 'escalate', reason: 'engage_decision_menu_needs_selection' }
    }

    if (detectPermissionPrompt(normalized, this.cfg)) {
      // BLOCKED-ON-PROMPT sub-class. Decline with Escape (NEVER Enter), settle, then VERIFY cleared.
      log('blocked_on_permission_prompt', { agent_id: alert.agent_id })
      await run(['tmux', 'send-keys', '-t', session, 'Escape'], this.cfg.tmuxTimeoutMs)
      await Bun.sleep(this.cfg.promptDeclineSettleMs)
      const after = await run(['tmux', 'capture-pane', '-p', '-t', session, '-S', '-0'], this.cfg.tmuxTimeoutMs)
      if (!after.ok || detectPermissionPrompt(after.stdout, this.cfg)) {
        return { action: 'escalate', reason: 'blocked_on_permission_prompt_decline_failed' }
      }
      // Post-decline, re-run the FULL recoverability gate (not just prompt-cleared): the pane must be
      // idle and not live — else reinjecting would paste into a generating/non-idle pane (P2-2).
      const afterNorm = after.stdout.replace(/\r/g, '')
      if (this.cfg.liveSpinnerRe.test(afterNorm) || !paneLooksRecoverable(after.stdout, this.cfg).ok) {
        return { action: 'escalate', reason: 'post_decline_pane_not_recoverable' }
      }
      return { action: 'recover', declinedPrompt: true }
    }

    const rec = paneLooksRecoverable(cap.stdout, this.cfg)
    if (!rec.ok) return { action: 'skip', reason: rec.reason }
    return { action: 'recover', declinedPrompt: false }
  }

  private async performRecovery(alert: WedgeAlert, policy: Layer2Policy): Promise<void> {
    const session = `a2a-${alert.agent_id}`
    // FINAL chokepoint guard (TOCTOU belt): re-capture immediately before reinjecting and ABORT if a
    // permission prompt is pending — the paste+Enter below must NEVER land on a prompt (Enter could
    // select the default option and execute it). handleAlert escalates on this throw.
    const pre = await run(['tmux', 'capture-pane', '-p', '-t', session, '-S', '-0'], this.cfg.tmuxTimeoutMs)
    if (!pre.ok) throw new Error('capture_pane_failed_pre_reinject')
    if (detectPermissionPrompt(pre.stdout.replace(/\r/g, ''), this.cfg)) throw new Error('permission_prompt_pending_pre_reinject')
    await mkdir(this.cfg.tmpDir, { recursive: true })
    const file = join(this.cfg.tmpDir, `${safe(alert.alert_id || randomUUID())}.txt`)
    const buffer = `l2-${safe(alert.alert_id || randomUUID()).slice(0, 48)}`
    await writeFile(file, renderResumeMessage(alert, policy), 'utf8')

    try {
      await mustRun(['tmux', 'send-keys', '-t', session, 'C-t', 'Escape', 'C-u'], this.cfg.tmuxTimeoutMs)
      await mustRun(['tmux', 'load-buffer', '-b', buffer, file], this.cfg.tmuxTimeoutMs)
      await mustRun(['tmux', 'paste-buffer', '-d', '-b', buffer, '-t', session], this.cfg.tmuxTimeoutMs)
      await mustRun(['tmux', 'send-keys', '-t', session, 'Enter'], this.cfg.tmuxTimeoutMs)
      await mustRun(['tmux', 'send-keys', '-t', session, 'Enter'], this.cfg.tmuxTimeoutMs)
    } finally {
      await unlink(file).catch(() => {})
    }
  }

  private async emitAction(alert: WedgeAlert, status: 'performed' | 'skipped' | 'failed', reason: string): Promise<void> {
    const body = {
      schema: LAYER2_ACTION_SCHEMA,
      recovery_request_id: alert.alert_id,
      supervisor_id: this.cfg.supervisorId,
      agent_id: alert.agent_id,
      target_boot_id: alert.target_boot_id,
      target_session_id: alert.target_session_id,
      wedge_class: alert.class,
      status,
      reason,
      advisory_only: true,
      ts: new Date().toISOString(),
    }
    log('recovery_action', body)
    if (!this.a2a.isStarted()) return
    await this.a2a.callTool('a2a_send', {
      to: `topic:${this.cfg.recoveryTopic}`,
      body: JSON.stringify(body),
      attrs: { schema: LAYER2_ACTION_SCHEMA, agent_id: alert.agent_id, status },
    }).catch(() => {})
  }

  private async escalate(alert: WedgeAlert, reason: string): Promise<void> {
    const body = {
      schema: 'layer2.recovery.escalation.v1',
      recovery_request_id: alert.alert_id,
      supervisor_id: this.cfg.supervisorId,
      agent_id: alert.agent_id,
      wedge_class: alert.class,
      reason,
      advisory_only: true,
      ts: new Date().toISOString(),
    }
    log('recovery_escalation', body)
    if (!this.a2a.isStarted()) return
    await this.a2a.callTool('a2a_send', { to: this.cfg.escalateTo, body: JSON.stringify(body) }).catch(() => {})
  }

  private async loadPolicy(agentId: string): Promise<Layer2Policy | null> {
    const raw = await this.redisGet(this.cfg.policyPrefix + agentId)
    if (!raw) return null
    try { return JSON.parse(raw) as Layer2Policy } catch { return null }
  }

  private attemptKey(alert: WedgeAlert): string {
    return this.cfg.attemptPrefix + [alert.agent_id, alert.target_boot_id || 'unknown', alert.target_session_id || 'unknown', alert.class].map(safe).join(':')
  }

  private async loadAttempt(key: string): Promise<Layer2AttemptState> {
    const raw = await this.redisGet(key)
    if (!raw) return { attempts: 0, last_attempt_ms: 0, updated_ms: Date.now() }
    try { return JSON.parse(raw) as Layer2AttemptState } catch { return { attempts: 0, last_attempt_ms: 0, updated_ms: Date.now() } }
  }

  private async saveAttempt(key: string, st: Layer2AttemptState): Promise<void> {
    await withTimeout(this.redis.send('SET', [key, JSON.stringify(st), 'EX', String(7 * 24 * 3600)]), this.cfg.redisOpTimeoutMs, 'redis.attempt.set').catch(() => {})
  }

  private async claimRequest(id: string): Promise<boolean> {
    try {
      const r = await withTimeout(this.redis.send('SET', [this.cfg.requestPrefix + id, '1', 'NX', 'EX', String(this.cfg.requestTtlS)]), this.cfg.redisOpTimeoutMs, 'redis.request.set')
      return Boolean(r)
    } catch {
      return false
    }
  }

  private async readPresence(id: string): Promise<any | null> {
    const raw = await this.redisGet(this.cfg.presencePrefix + id)
    if (!raw) return null
    try { return JSON.parse(raw) } catch { return null }
  }

  private async redisGet(key: string): Promise<string | null> {
    try { return await withTimeout(this.redis.get(key), this.cfg.redisOpTimeoutMs, 'redis.get') } catch { return null }
  }
}

async function mustRun(args: string[], timeoutMs: number): Promise<void> {
  const r = await run(args, timeoutMs)
  if (!r.ok) throw new Error(`${args.join(' ')} failed: ${r.stderr || r.stdout}`)
}

async function run(args: string[], timeoutMs: number): Promise<{ ok: boolean; stdout: string; stderr: string }> {
  const proc = Bun.spawn(args, { stdout: 'pipe', stderr: 'pipe' })
  const stdoutP = new Response(proc.stdout).text().catch(() => '')
  const stderrP = new Response(proc.stderr).text().catch(() => '')
  const code = await Promise.race([
    proc.exited,
    Bun.sleep(timeoutMs).then(() => { try { proc.kill() } catch {}; return 124 }),
  ])
  const [stdout, stderr] = await Promise.all([stdoutP, stderrP])
  return { ok: code === 0, stdout, stderr }
}

function cleanTargetToken(v: unknown): string | undefined {
  return typeof v === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(v) ? v : undefined
}

function safe(s: string): string {
  return String(s).replace(/[^a-zA-Z0-9_.-]/g, '_').slice(0, 128)
}

function safeRegExp(raw: string | undefined, fallback: string, flags: string): RegExp {
  try { return new RegExp(raw || fallback, flags) }
  catch {
    try { return new RegExp(fallback, flags) }
    catch { return /$a/ }
  }
}

function num(v: string | undefined, d: number): number {
  const n = Number(v)
  return Number.isFinite(n) && n >= 0 ? n : d
}

function withTimeout<T>(p: Promise<T> | T, ms: number, label: string): Promise<T> {
  let t: ReturnType<typeof setTimeout>
  const timeout = new Promise<T>((_, rej) => { t = setTimeout(() => rej(new Error(`${label} timed out`)), ms) })
  return Promise.race([Promise.resolve(p).finally(() => clearTimeout(t)), timeout])
}

function log(event: string, fields: Record<string, unknown>): void {
  console.error(`${new Date().toISOString()} info [layer2-supervisor] ${event} ${JSON.stringify(fields)}`)
}

if (import.meta.main) {
  const svc = new Layer2Supervisor()
  await svc.start()
  for (const sig of ['SIGINT', 'SIGTERM'] as const) process.on(sig, async () => { await svc.stop(); process.exit(0) })
  await new Promise(() => {})
}
