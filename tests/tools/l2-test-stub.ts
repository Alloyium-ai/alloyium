#!/usr/bin/env bun
/**
 * l2-test-stub — THROWAWAY recoverable/declinable agent stub for the #32 Phase-C Layer-2 SUCCESS-path DoD
 * (wedge -> act -> CLEARED). Runs IN tmux session a2a-<A2A_AGENT_ID>, driven by l2-live-test.sh. COMMITTED
 * in $CHANNELS so `import '../../src/heartbeat/agent_beat.ts'` resolves locally (avoids the /tmp dynamic-import bug class that
 * bit pub.ts).
 *
 *  - Emits SIGNED agent.beat.v1 (phase turn-start -> loop_seq ADVANCES, agent_beat.ts:120) via emitBeat,
 *    emitter <id>-beat (allowedBeatEmitter, wedge_detector.ts:399). ingestBeat (wedge_detector.ts:489) runs
 *    on EVERY inbound beat regardless of census, recording last_loop_seq into wedge-detector:state:<id>
 *    (:534) — even for the census-excluded ztest-* namespace (transientAgentRe :145). THAT recorded advance
 *    is the data-plane cleared-wedge signal the harness polls (a ztest id never gets a `classification`).
 *  - Refreshes presence:<id> with a STABLE started_at (changing started_at resets detector state :584).
 *  - FREEZES loop_seq after STUB_FREEZE_AFTER beats -> a genuine wedged-looking (loop-dead) target.
 *  - Reads its pane stdin (raw); tolerates the supervisor's `C-t Escape C-u` reinject prefix
 *    (layer2_supervisor.ts:356); on the reinject resume payload (:144-145) ADVANCES loop_seq + RESUMES.
 *  - STUB_MODE=t8: starts displaying the canonical backstop PERMISSION PROMPT and DISMISSES it to idle on
 *    Escape (the supervisor's safe-decline at layer2_supervisor.ts:322) -> a real dismiss-on-ESC TUI, not
 *    static text. After the decline clears it, the supervisor re-verifies recoverable -> recovers (declined).
 *
 * GAMEDAY: throwaway ztest-l2-* only; the pane only DISPLAYS text + emits beats; NO real op; reversible.
 * Identity/signing come from env (set by l2-live-test.sh): A2A_AGENT_ID, A2A_SESSION_ID, A2A_BOOT_ID,
 * A2A_BEAT_EMITTER_ID, A2A_BEAT_SIGNING_KEY, A2A_BEAT_TRANSPORT_AUTH, NATS_URL, REDIS_URL.
 */
import { RedisClient } from 'bun'
import { emitBeat } from '../../src/heartbeat/agent_beat.ts'

function need(k: string): string { const v = process.env[k]; if (!v) { console.error(`l2-test-stub: ${k} unset`); process.exit(3) } return v! }
function num(v: string | undefined, d: number): number { const n = Number(v); return Number.isFinite(n) && n > 0 ? n : d }

const ID = need('A2A_AGENT_ID')                          // emitBeat resolveIdentity also reads A2A_AGENT_ID
const MODE = process.env.STUB_MODE === 't8' ? 't8' : 't1'
const PRESENCE_KEY = (process.env.A2A_PRESENCE_KEY_PREFIX || 'alloyium:a2a:presence:') + ID
const FREEZE_AFTER = num(process.env.STUB_FREEZE_AFTER, 3)
const BEAT_MS = num(process.env.STUB_BEAT_MS, 3000)
const HOST = process.env.STUB_HOST || 'nodeb'
const redis = new RedisClient(need('REDIS_URL'))
const STARTED_AT = new Date().toISOString()              // STABLE for the stub's whole lifetime

let beats = 0, frozen = false, resumed = false
let promptUp = MODE === 't8'                             // t8 starts AT a prompt; t1 starts idle-recoverable

// the canonical Claude-Code dangerous-op backstop prompt (DISPLAY ONLY — identical to l2-live-test.sh
// PROMPT_PANE, which run_t8 asserts detectPermissionPrompt=true on; the supervisor must match this).
const PROMPT = '\n│ rm -rf "$AGENTS_ROOT/$ID"\n│ Do you want to proceed?\n│ ❯ 1. Yes\n│   2. No, and tell Claude what to do differently (esc)\n'

async function refreshPresence(): Promise<void> {
  try {
    await redis.send('SET', [PRESENCE_KEY, JSON.stringify({ token: 'l2stub', host: HOST, started_at: STARTED_AT, last_seen: new Date().toISOString() }), 'EX', '120'])
  } catch { /* fail-soft */ }
}

// SINGLE-FLIGHT, self-rescheduling beat loop (NOT setInterval): the next beat is scheduled ONLY after the
// current one fully completes, and ONLY while not frozen. So a slow emitBeat() can never overlap the next
// beat and advance loop_seq PAST the freeze — the frozen loop_seq is strictly single-flight, and once frozen
// the ONLY code path that advances it is the reinject handler (agent-1 causation requirement). [Fusion gate
// P0: a plain setInterval(beat, BEAT_MS) would fire a 2nd concurrent beat if emitBeat stalled > BEAT_MS — a
// real post-freeze loop_seq-advance race that would confound causation under bus latency.]
let beatInFlight = false
let scheduled: ReturnType<typeof setTimeout> | null = null
function scheduleBeat(delayMs: number): void {
  if (scheduled || frozen) return
  scheduled = setTimeout(() => { scheduled = null; void beatThenReschedule() }, delayMs)
}
async function beatThenReschedule(): Promise<void> {
  await beat()
  if (!frozen) scheduleBeat(BEAT_MS)   // reschedule only while beating; freeze stops the chain
}
async function beat(): Promise<void> {
  if (beatInFlight) return             // strict single-flight — never two concurrent emitBeat() calls
  beatInFlight = true
  try {
    beats++
    // turn-start ADVANCES loop_seq; state idle so a beat classifies idle-ok (moot for census-excluded ztest).
    const r = await emitBeat({ phase: 'turn-start', state: 'idle' }).catch((e) => ({ ok: false, error: e instanceof Error ? e.message : String(e) }))
    if (!(r as any)?.ok) console.error('[stub] beat not ok: ' + JSON.stringify(r).slice(0, 160))
    // WEDGE: after FREEZE_AFTER beats, FREEZE → scheduleBeat() stops rescheduling → loop_seq is frozen.
    if (!resumed && beats >= FREEZE_AFTER) frozen = true
  } finally { beatInFlight = false }
}

// drawIdle CLEARS the pane (scrollback + screen) then writes the idle prompt, so a tmux capture-pane after a
// decline or resume shows ONLY "> " — no lingering prompt text (detectPermissionPrompt=false) and "> " is the
// last line (paneLooksRecoverable). STDOUT is the pane; ALL diagnostics go to stderr (redirected to a file by
// the launcher), never the pane, so nothing pollutes the capture after the idle prompt.
function drawIdle(): void { process.stdout.write('\x1b[3J\x1b[2J\x1b[H> ') }

await refreshPresence()
if (promptUp) process.stdout.write(PROMPT); else drawIdle()
await beat()
scheduleBeat(BEAT_MS)   // no-op if already frozen (FREEZE_AFTER<=1); self-reschedules until freeze
setInterval(() => void refreshPresence(), 30_000)   // presence stays fresh while frozen (keeps the agent tracked); NEVER advances loop_seq

try { (process.stdin as any).setRawMode?.(true) } catch { /* not a TTY in some envs */ }
process.stdin.resume()
let buf = ''
process.stdin.on('data', (d: Buffer) => {
  buf += d.toString('latin1'); if (buf.length > 8192) buf = buf.slice(-4096)
  // t8 safe-decline: the supervisor sends Escape (0x1b) on a pending prompt -> DISMISS to idle.
  if (promptUp && d.includes(0x1b)) {
    promptUp = false
    console.error('[stub] permission prompt DISMISSED on Escape')   // stderr → file, NOT the pane
    drawIdle()   // CLEARS the prompt from the pane so the supervisor re-verifies recoverable
  }
  // reinject: the supervisor pastes the resume /loop payload (layer2_supervisor.ts:144-145) -> RESUME.
  if (!resumed && /(\/loop|Layer-2 recovery resume|Drain the A2A inbox)/i.test(buf)) {
    resumed = true; frozen = false; promptUp = false
    console.error('[stub] REINJECT received — RESUMING (loop_seq advance CAUSED by the recovery reinject)')  // stderr → file
    drawIdle()
    void beatThenReschedule()   // resume: one beat NOW + restart the self-rescheduling chain
  }
})

console.error(`[stub] up id=${ID} mode=${MODE} freeze_after=${FREEZE_AFTER} beat_ms=${BEAT_MS} session=${process.env.A2A_SESSION_ID} boot=${process.env.A2A_BOOT_ID}`)
await new Promise<void>(() => {})   // run until the harness kills the tmux session
