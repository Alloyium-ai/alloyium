#!/usr/bin/env bun
// Codex app-server connectivity probe — the groundwork for the codex-gateway.
// Spawns `codex app-server` (stdio JSON-RPC), runs the real handshake + a streaming
// turn, and reads account rate-limits. Proves the persistent-server integration
// before we spec/build the gateway on top of it.
//
//   bun evals/codex_appserver_probe.ts
//
// Protocol (from `codex app-server generate-ts`): initialize -> thread/start ->
// turn/start, streaming notifications (turn/started, item/*/delta, turn/completed).

const t0 = Date.now()
const proc = Bun.spawn(['codex', 'app-server'], { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe' })

const pending = new Map<number, { resolve: (v: any) => void; reject: (e: any) => void }>()
let idc = 0
let agentText = ''
let turnDone = false
let lastError: any = null
const notes: string[] = []

function send(obj: any) { proc.stdin.write(JSON.stringify(obj) + '\n'); proc.stdin.flush() }
function req(method: string, params?: any): Promise<any> {
  const id = idc++
  send({ id, method, params })
  return new Promise((resolve, reject) => pending.set(id, { resolve, reject }))
}
function notify(method: string, params?: any) { send({ method, params }) }

function handle(msg: any) {
  if (msg.id !== undefined && (msg.result !== undefined || msg.error !== undefined)) {
    const p = pending.get(msg.id)
    if (p) { pending.delete(msg.id); msg.error ? p.reject(msg.error) : p.resolve(msg.result) }
    return
  }
  const m: string = msg.method ?? ''
  if (m.includes('agentMessage')) {
    const d = msg.params?.delta ?? msg.params?.text ?? msg.params?.item?.text
    if (typeof d === 'string') { agentText += d; process.stderr.write(d) }
  } else if (m === 'turn/completed') {
    turnDone = true; notes.push(`turn/completed status=${JSON.stringify(msg.params?.status ?? msg.params?.turn?.status ?? 'n/a')}`)
  } else if (m === 'turn/started' || m === 'thread/started' || m === 'item/started' || m === 'item/completed') {
    notes.push(m)
  } else if (m.includes('requestApproval')) {
    notes.push(`APPROVAL REQUESTED: ${m} (auto-declining)`)
    if (msg.id !== undefined) send({ id: msg.id, result: { decision: 'decline' } })
  }
}

;(async () => {
  const decoder = new TextDecoder()
  let buf = ''
  for await (const chunk of proc.stdout) {
    buf += decoder.decode(chunk)
    let nl: number
    while ((nl = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1)
      if (!line) continue
      try { handle(JSON.parse(line)) } catch { notes.push(`non-json: ${line.slice(0, 80)}`) }
    }
  }
})().catch((e) => { lastError = e })

async function waitFor(fn: () => boolean, ms: number) {
  const s = Date.now()
  while (Date.now() - s < ms) { if (fn()) return true; await Bun.sleep(40) }
  return fn()
}

try {
  const init = await req('initialize', {
    clientInfo: { name: 'a2a-codex-probe', title: 'A2A Codex Probe', version: '0.1.0' },
    capabilities: { experimentalApi: true, requestAttestation: false },
  })
  console.log(`\n[1] initialize OK → ${JSON.stringify(init).slice(0, 160)}`)
  notify('initialized')

  const th = await req('thread/start', { approvalPolicy: 'never', sandbox: 'read-only', cwd: '/tmp' })
  const threadId = th.threadId ?? th.thread?.id ?? th.id
  console.log(`[2] thread/start OK → threadId=${threadId}`)

  console.log(`[3] turn/start → streaming agent reply:\n----`)
  await req('turn/start', {
    threadId,
    input: [{ type: 'text', text: 'Reply with ONE short sentence confirming you are codex reachable over the app-server. Do not run any commands or edit files.', text_elements: [] }],
  })
  await waitFor(() => turnDone, 90000)
  console.log(`\n----\n[3] turn complete. agent text (${agentText.length} chars): "${agentText.trim().slice(0, 200)}"`)

  try {
    const rl = await req('account/rateLimits/read')
    console.log(`[4] account/rateLimits/read OK → ${JSON.stringify(rl).slice(0, 240)}`)
  } catch (e) { console.log(`[4] account/rateLimits/read err → ${JSON.stringify(e).slice(0, 160)}`) }

  console.log(`\nnotifications seen: ${notes.join(' | ')}`)
  console.log(`PROBE RESULT: ${agentText.trim().length > 0 && turnDone ? '✅ PASS — app-server streamed a real turn' : '✗ FAIL'}  (${Date.now() - t0}ms)`)
} catch (e) {
  console.log(`\n✗ PROBE ERROR: ${JSON.stringify(e)}`)
} finally {
  try { proc.kill() } catch {}
}
