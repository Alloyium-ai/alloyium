import { spawn, type ChildProcess } from 'node:child_process'
import { chmodSync, lstatSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import type { ServerWebSocket } from 'bun'
import { CodexTuiDelivery } from '../src/codex/codex_tui_delivery.ts'
import { readCodexTuiLimits } from '../src/codex/codex_tui_limits.ts'

const [codex, shim, cwd, agentId, signingKey, coreSocket, subsKey, ...options] = process.argv.slice(2)
const split = options.indexOf('--')
if (split < 0) throw new Error('missing TUI argument separator')
const config = options.slice(0, split)
const args = options.slice(split + 1)
const limits = readCodexTuiLimits()
const runtime = process.env.XDG_RUNTIME_DIR || join(homedir(), '.run')
mkdirSync(runtime, { mode: 0o700, recursive: true })
const parent = lstatSync(runtime)
if (!parent.isDirectory() || parent.uid !== process.getuid!() || (parent.mode & 0o022) !== 0) {
  throw new Error('insecure Codex TUI runtime directory')
}
const dir = mkdtempSync(join(runtime, 'codex-a2a-'))
const socket = join(dir, 'tui.sock')
const children = new Set<ChildProcess>()
let finished = false
let listener: ReturnType<typeof Bun.serve> | undefined
let tui: ChildProcess | undefined
let client: ServerWebSocket<unknown> | undefined

function finish(code: number) {
  if (finished) return
  finished = true
  listener?.stop(true)
  for (const child of children) child.kill()
  rmSync(dir, { recursive: true, force: true })
  process.exitCode = code
  // A stopped or unresponsive child must not retain terminal ownership or peer presence.
  const timer = setTimeout(() => { for (const child of children) child.kill('SIGKILL') }, limits.shutdownGraceMs)
  timer.unref()
}

function track(child: ChildProcess) {
  children.add(child)
  child.on('exit', () => children.delete(child))
  child.on('error', () => { console.error('Codex A2A child process failed'); finish(1) })
  return child
}

for (const [signal, code] of [['SIGHUP', 129], ['SIGTERM', 143], ['SIGINT', 130]] as const) {
  process.on(signal, () => finish(code))
}
process.on('exit', () => rmSync(dir, { recursive: true, force: true }))

async function run() {
  // Only the receiver shim claims the durable peer. Codex may start several tool-only MCP clients.
  const peer = track(spawn(shim, [], { cwd, stdio: ['pipe', 'pipe', 'inherit'], env: {
    HOME: process.env.HOME, PATH: process.env.PATH, ALLOYIUM_DEPLOYMENT_ID: process.env.ALLOYIUM_DEPLOYMENT_ID,
    ALLOYIUM_BUS_ID: process.env.ALLOYIUM_BUS_ID, ALLOYIUM_HOST_ID: process.env.ALLOYIUM_HOST_ID,
    A2A_ENABLED: '1', A2A_AGENT_ID: agentId, A2A_SIGNING_KEY: signingKey,
    A2A_CORE_SOCK: coreSocket, SUBS_KEY: subsKey, A2A_SIG_ALG: 'ed25519', A2A_TRANSPORT_AUTH: 'none',
    ALLOYIUM_CONTRACT_REQUIRED: '1', A2A_TOOL_ONLY: '0', A2A_SHIM_TOOL_ONLY: '0',
  } }))
  const backend = track(spawn(codex, [...config, 'app-server', '--listen', 'stdio://'], {
    cwd, stdio: ['pipe', 'pipe', 'inherit'],
  }))
  const delivery = new CodexTuiDelivery(agentId,
    frame => backend.stdin!.write(JSON.stringify(frame) + '\n'),
    event => { if (!['turn_started', 'turn_steered', 'connection_closed'].includes(event)) console.error('Codex A2A:', event) },
    limits, process.env.CODEX_TUI_OPERATOR_PORTAL)
  backend.once('exit', () => { if (!finished) { console.error('Codex app-server exited'); finish(1) } })
  for (const child of [backend, peer]) child.stdin!.on('error', () => {
    if (!finished) { console.error('Codex A2A child pipe closed'); finish(1) }
  })

  const init = new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('A2A receiver initialization timed out')), limits.peerInitTimeoutMs)
    const lines = createInterface({ input: peer.stdout! })
    lines.on('line', line => {
      try {
        const frame = JSON.parse(line)
        if (frame.id === 'initialize' && !frame.method) {
          clearTimeout(timeout)
          if (!frame.result?.capabilities || frame.error) { reject(new Error('A2A receiver initialization refused')); return }
          peer.stdin!.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n')
          resolve()
        } else delivery.channel(frame)
      } catch { console.error('Invalid A2A receiver frame'); finish(1) }
    })
    peer.once('exit', () => {
      clearTimeout(timeout)
      reject(new Error('A2A receiver exited during initialization'))
      if (tui && !finished) { delivery.close(); console.error('A2A push disconnected. Use the durable inbox.') }
    })
  })
  peer.stdin!.write(JSON.stringify({ jsonrpc: '2.0', id: 'initialize', method: 'initialize', params: {
    protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'codex-tui-a2a', version: '1' },
  } }) + '\n')
  await init
  if (finished) return

  let accepted = false
  listener = Bun.serve({
    unix: socket,
    fetch(req, server) {
      if (!accepted && server.upgrade(req)) { accepted = true; return }
      return new Response(null, { status: 403 })
    },
    websocket: {
      maxPayloadLength: limits.wsMaxPayloadBytes, backpressureLimit: limits.wsBackpressureBytes,
      closeOnBackpressureLimit: true, idleTimeout: 0,
      open(ws) { client = ws },
      message(ws, value) {
        try { delivery.tui(JSON.parse(value.toString())) }
        catch { ws.close(1002, 'invalid app-server request') }
      },
      close() { client = undefined; delivery.close() },
    },
  })
  chmodSync(socket, 0o600)
  const lines = createInterface({ input: backend.stdout! })
  lines.on('line', line => {
    try {
      if (delivery.server(JSON.parse(line)) && client && client.sendText(line) === 0) {
        client.close(1011, 'app-server write failed')
      }
    } catch { console.error('Invalid Codex app-server frame'); finish(1) }
  })
  tui = track(spawn(codex, ['--remote', 'unix://' + socket, '-C', cwd,
    ...config, ...args], { stdio: 'inherit' }))
  tui.once('exit', code => finish(code ?? 1))
}

run().catch(error => { console.error('Codex A2A startup failed:', error.message); finish(1) })
