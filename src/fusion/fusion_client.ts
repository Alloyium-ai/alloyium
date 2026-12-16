// fusion_client.ts — call the standing Alloyium Panel bus service: dispatch a
// fusion.job.request.v1 and await the fused answer. For sessions without the
// a2a_send MCP tool (e.g. the agent-1 orchestrator).
//
//   A2A_AGENT_ID=fusion A2A_SIGNING_KEY=.../fusion.seed NATS_URL=... REDIS_URL=... \
//     bun src/fusion/fusion_client.ts <prompt-file> [input_file] [timeout_ms] [--panel]
import { A2AChannel } from '../transport/a2a-channel.ts'
import type { RedisClient } from 'bun'
import { createResilientRedis } from '../transport/redis_client.ts'
import { resolveRef, putBlob, sentOk, sendError } from '../transport/output_transport.ts'
import { fusionClientTimeoutMs, armSegmentedTimeout } from './fusion_orchestrator.ts'
import { formatClaimCheckFailure } from './fusion_client_safety.ts'

let _redis: RedisClient | null = null
const REDIS_URL = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379'
const redis = () => (_redis ??= createResilientRedis(REDIS_URL, { label: 'fusion-client' }))

// The caller must OUTLIVE the service, not merely match its per-leg floor. The service deadline is
// derived from (retries+1) x (panel + judge) plus input and slack — about 4.04 days with defaults —
// so a 24-hour client abandoned a job during the first panel timeout and orphaned every retry and the
// judge.
//
// This shares the FORMULA with the service, NOT the inputs: the client resolves from the CALLER's
// environment and the service from the COMPOSE environment, with no handshake. Configure the
// service differently and the two DO diverge. A shorter client can abandon a live job before the
// service deadline. Tracked as task 11107. Do not read this as a guarantee against drift.
const DEFAULT_TIMEOUT_MS = fusionClientTimeoutMs()

// Parse argv strictly and positionally. The previous parser scanned the whole argv for the first
// bare integer and treated any other non-flag as input_file. That silently mis-read two real cases:
// a malformed timeout (e.g. FUSION_ASK_TIMEOUT_MS=abc) became an input_file PATH, and a timeout
// whose value was literally `--panel` switched the client into panel-only mode. Both failed quietly.
// Prefer --timeout-ms=<n>; a trailing bare integer stays supported for existing callers.
const ARGV = process.argv.slice(2)
const die = (msg: string): never => { console.error(`fusion_client: ${msg}`); process.exit(2) }

let TIMEOUT_RAW: string | undefined
let PANEL_ONLY = false
const POSITIONAL: string[] = []
for (const a of ARGV) {
  if (a === '--panel') { PANEL_ONLY = true; continue }
  if (a.startsWith('--timeout-ms=')) { TIMEOUT_RAW = a.slice('--timeout-ms='.length); continue }
  if (a.startsWith('--')) die(`unknown flag ${a}`)
  POSITIONAL.push(a)
}

const PROMPT_FILE = POSITIONAL[0]
// Remaining positionals are, in order: [input_file] [timeout_ms]. A bare integer is the timeout.
let inputFile: string | undefined
for (const a of POSITIONAL.slice(1)) {
  if (/^\d+$/.test(a)) {
    if (TIMEOUT_RAW !== undefined) die(`timeout given twice (${TIMEOUT_RAW} and ${a})`)
    TIMEOUT_RAW = a
  } else if (inputFile === undefined) {
    inputFile = a
  } else die(`unexpected argument ${a}`)
}
const INPUT_FILE = inputFile

let TIMEOUT_MS = DEFAULT_TIMEOUT_MS
// A DEFINED value is validated, including an empty one. Skipping empty meant `--timeout-ms=`
// silently fell back to the derived default while the contract promised a loud failure.
if (TIMEOUT_RAW !== undefined) {
  // Fail loudly. A bad timeout must never fall back to a default or be read as a file path.
  if (!/^\d+$/.test(TIMEOUT_RAW)) die(`timeout_ms must be a positive integer, got "${TIMEOUT_RAW}"`)
  const n = Number(TIMEOUT_RAW)
  if (!Number.isFinite(n) || n <= 1000) die(`timeout_ms must be greater than 1000, got "${TIMEOUT_RAW}"`)
  TIMEOUT_MS = n
}
// #36: the compose deployment brands the fusion service via ALLOYIUM_CORTEX_AGENT_ID (default
// `alloyium-cortex`), so fall back to it before the canonical `fusion-svc` — a default `fusion-ask`
// then reaches the compose-started service. Bare/unbranded runs stay `fusion-svc`.
const TARGET = process.env.FUSION_SVC_ID ?? process.env.ALLOYIUM_CORTEX_AGENT_ID ?? 'fusion-svc'
if (!PROMPT_FILE) { console.error('usage: bun src/fusion/fusion_client.ts <prompt-file> [input_file] [timeout_ms] [--panel]'); process.exit(2) }

const prompt = (await Bun.file(PROMPT_FILE).text()).trim()
const job_id = `freq-${Date.now().toString(36)}-${Math.floor(Math.random() * 1e6).toString(36)}`
let resolveDone: (s: any) => void
const done = new Promise<any>((r) => { resolveDone = r })

function onInbound(content: string, attrs: any) {
  if (attrs?.feed !== 'a2a') return
  let m: any = null; try { m = JSON.parse(content) } catch { return }
  if (m?.job_id !== job_id) return
  if (m.schema === 'fusion.job.completed.v1' || m.schema === 'fusion.job.failed.v1') resolveDone(m)
}

const a2a = new A2AChannel(onInbound as any, { enabled: true, agentId: process.env.A2A_AGENT_ID || 'fusion' })
await a2a.start()
if (!a2a.isStarted()) { console.error('[client] FATAL: bus join failed'); process.exit(1) }
console.error(`[client] dispatching Alloyium Panel job ${job_id} → ${TARGET}`)
// REMOTE-SAFE input: claim-check the input file into a Redis blob (fusion-svc on nodeb
// reads the blob from shared Redis — NEVER the caller's local filesystem) and pass a tiny
// `input_ref`, instead of a local path nodeb cannot open. Works identically local/remote;
// the question (prompt) stays inline (small). REDIS_URL must point at the bus's Redis.
let input_ref: { result_ref: string; sha256: string; len: number } | undefined
if (INPUT_FILE) {
  let data: string
  try { data = await Bun.file(INPUT_FILE).text() }
  catch (e) { console.error(`[client] FATAL: cannot read input file '${INPUT_FILE}': ${e}`); process.exit(2) }
  try { const ref = await putBlob(redis(), { text: data }); input_ref = { result_ref: ref.result_ref, sha256: ref.sha256, len: ref.len } }
  catch (e) { console.error(formatClaimCheckFailure(REDIS_URL, e)); process.exit(1) }
  console.error(`[client] input claim-checked → ${input_ref.result_ref} (${input_ref.len}B)`)
}
const dispatch = await a2a.callTool('a2a_send', { to: TARGET, type: 'request', body: JSON.stringify({ schema: 'fusion.job.request.v1', job_id, prompt, input_ref, panel_only: PANEL_ONLY }) })
if (!sentOk(dispatch)) { console.error(`[client] FATAL dispatch rejected: ${sendError(dispatch)} — the bare question exceeds the send cap? (the input file rides a claim-check blob, so only the question is inline.)`); process.exit(1) }

// Arm through the SHARED segmenting helper. A delay above MAX_TIMER_DELAY_MS is clamped to 1 ms by
// the runtime, so the multi-week horizon would fire almost immediately — the client would abandon
// the job it just widened its window to wait for. Same implementation as the service, so the two
// cannot diverge.
const timeout = new Promise<any>((r) => { armSegmentedTimeout(() => r({ schema: '__TIMEOUT__' }), TIMEOUT_MS) })
const res = await Promise.race([done, timeout])
if (res.schema === 'fusion.job.completed.v1') {
  const panel = res.panel ?? {}; const refs = res.panel_refs ?? {}
  // resolve a claim-checked panel entry (large outputs ride a blob+ref)
  const resolvePanel = (k: string) => resolveRef(redis(), { result_ref: refs[k]?.result_ref, sha256: refs[k]?.sha256, len: refs[k]?.len, output: panel[k] }, (reason) => console.error(`[client] panel ${k} blob ${reason}`))
  if (res.fused != null || res.result_ref) {
    console.log(await resolveRef(redis(), { result_ref: res.result_ref, sha256: res.sha256, len: res.len, output: res.fused }, (reason) => console.error(`[client] blob ${reason}`)))
  } else {
    // panel-only: resolve EVERY panel entry before printing — not the raw marked previews
    const resolved: Record<string, string> = {}
    for (const k of Object.keys(panel)) resolved[k] = await resolvePanel(k)
    console.log(JSON.stringify(resolved, null, 2))
  }
  if (process.env.FUSION_SHOW_PANEL) for (const k of Object.keys(panel)) console.error(`\n===== ALLOYIUM PANEL: ${k} =====\n` + await resolvePanel(k))
  process.exit(0)
} else { console.error('[client] ' + (res.schema || 'no-reply') + (res.error ? ': ' + res.error : '')); process.exit(1) }
