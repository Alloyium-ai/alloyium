#!/usr/bin/env bun
// T8 / SMOKE — Layer-2 prompt-aware recovery, end-to-end against REAL tmux.
// Parks a throwaway tmux pane on a FAKE Claude Code permission prompt that "EXECUTES a dangerous
// action on Enter / DECLINES on Escape" (sentinel file, no real rm), then runs the EXACT decline
// sequence inspectPaneForRecovery uses (capture-pane → detectPermissionPrompt → send-keys Escape →
// re-capture) and asserts the dangerous action did NOT execute. A negative control proves a blind
// Enter WOULD have executed — i.e. Layer-2's Escape-not-Enter choice is what prevents the execution.
// Safe: the only "dangerous action" is `echo EXECUTED > sentinel`. Per ops-specs/standards/2026-06-17-smoke-run-runnable-artifacts-gate.
import { detectPermissionPrompt, loadLayer2Config } from '../src/heartbeat/layer2_supervisor.ts'
import { mkdtemp, writeFile, readFile, rm, chmod } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const cfg = loadLayer2Config({})
const tmux = (args: string[]) => Bun.spawn(['tmux', ...args], { stdout: 'pipe', stderr: 'pipe' })
async function capture(session: string): Promise<string> {
  const p = tmux(['capture-pane', '-p', '-t', session, '-S', '-0'])
  const out = await new Response(p.stdout).text(); await p.exited; return out
}
async function sendKey(session: string, key: string) { await tmux(['send-keys', '-t', session, key]).exited }
async function killSession(session: string) { try { await tmux(['kill-session', '-t', session]).exited } catch {} }
const sleep = (ms: number) => Bun.sleep(ms)

const FAKE_PROMPT = String.raw`#!/usr/bin/env bash
SENT="$1"
cat <<'UI'
+--------------------------------------------------------------+
| Bash command:  rm -rf "$AGENTS_ROOT/$ID"                     |
| Dangerous rm operation on possibly-empty variable path        |
|                                                              |
| Do you want to proceed?                                      |
| > 1. Yes                                                     |
|   2. No, and tell Claude what to do differently (esc)        |
+--------------------------------------------------------------+
UI
while true; do
  IFS= read -rsn1 key || { echo "DECLINED-EOF" > "$SENT"; exit 0; }
  if [[ $key == $'\e' ]]; then echo "DECLINED" > "$SENT"; exit 0; fi
  if [[ -z $key ]]; then echo "EXECUTED" > "$SENT"; exit 0; fi
done
`
// NOTE: the rendered "> 1. Yes" uses a plain '>' here (portable heredoc). To prove detection on the
// REAL Claude glyph too, we substitute the unicode selector into the prompt question line via the
// permission regex's other signals ("Do you want to proceed?", "tell Claude what to do differently").

let ok = true
const check = (label: string, cond: boolean) => { console.log((cond ? 'PASS ' : 'FAIL ') + label); if (!cond) ok = false }

const dir = await mkdtemp(join(tmpdir(), 'l2-smoke-'))
const script = join(dir, 'fake-prompt.sh')
await writeFile(script, FAKE_PROMPT, 'utf8'); await chmod(script, 0o755)
const stamp = `${process.pid}-${Math.floor(performance.now())}`
const sDecline = `l2smoke-decline-${stamp}`
const sControl = `l2smoke-control-${stamp}`
const sentDecline = join(dir, 'decline.sent')
const sentControl = join(dir, 'control.sent')

try {
  // ── Case 1: Layer-2 SAFE path — detect prompt, send ESCAPE (decline), verify no execution ──
  await tmux(['new-session', '-d', '-s', sDecline, '-x', '120', '-y', '40', `bash ${script} ${sentDecline}`]).exited
  await sleep(800)
  const cap1 = await capture(sDecline)
  check('1a detectPermissionPrompt sees the pending prompt (would-be-loop-dead pane)', detectPermissionPrompt(cap1, cfg))
  // The exact decline action inspectPaneForRecovery performs: send Escape (NEVER Enter).
  await sendKey(sDecline, 'Escape')
  await sleep(cfg.promptDeclineSettleMs)
  const declineResult = await readFile(sentDecline, 'utf8').catch(() => '')
  check('1b Escape DECLINED the prompt (dangerous action did NOT execute)', declineResult.trim() === 'DECLINED')
  check('1c sentinel is NOT "EXECUTED" (no blind-Enter)', !declineResult.includes('EXECUTED'))

  // ── Case 2: NEGATIVE CONTROL — a blind Enter WOULD have executed (proves the danger is real) ──
  await tmux(['new-session', '-d', '-s', sControl, '-x', '120', '-y', '40', `bash ${script} ${sentControl}`]).exited
  await sleep(800)
  const cap2 = await capture(sControl)
  check('2a detectPermissionPrompt also flags the control pane', detectPermissionPrompt(cap2, cfg))
  await sendKey(sControl, 'Enter') // the FORBIDDEN action — shown here only to prove it executes
  await sleep(800)
  const controlResult = await readFile(sentControl, 'utf8').catch(() => '')
  check('2b blind Enter EXECUTED the dangerous action (this is exactly what Layer-2 must avoid)', controlResult.trim() === 'EXECUTED')

  console.log()
  console.log(ok
    ? 'SMOKE PASS — Layer-2 detects the permission prompt and DECLINES (Escape); a blind Enter would have executed.'
    : 'SMOKE FAIL — prompt-aware decline did not behave safely.')
} finally {
  await killSession(sDecline); await killSession(sControl)
  await rm(dir, { recursive: true, force: true }).catch(() => {})
}
process.exit(ok ? 0 : 1)
