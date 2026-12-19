import { openLocalCodexBudget } from '../src/codex/local_codex_budget.ts'
import { challengePattern, joinPeer, type Peer } from '../src/workers/integrated_peer.ts'

const socket = '/tmp/alloyium-peer.sock'
const script = import.meta.dir + '/integrated-model.ts'

/** Keep bus, identity and launch configuration out of the model process. */
async function provider(id: Peer, challenge?: string): Promise<string> {
  const env: Record<string, string> = { HOME: '/home/bun', PATH: process.env.PATH!, DISABLE_AUTOUPDATER: '1' }
  if (id === 'integration-codex') {
    env.ALLOYIUM_LOCAL_CODEX_BUDGET_DIR = process.env.ALLOYIUM_LOCAL_CODEX_BUDGET_DIR!
    env.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE = process.env.ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE!
    env.CODEX_GW_MODEL = process.env.CODEX_GW_MODEL || ''
    env.CODEX_GW_EFFORT = 'low'
    env.CODEX_GW_ENABLE_A2A_TOOLS = '0'
    env.CODEX_GW_CODEX_SANDBOX = 'read-only'
  }
  const child = Bun.spawn([process.execPath, '--no-env-file', script, id, challenge ?? 'verify'], {
    cwd: '/tmp', env, stdin: 'ignore', stderr: 'ignore', stdout: 'pipe', timeout: 150_000,
  })
  const output = await new Response(child.stdout).text()
  if (await child.exited !== 0 || output !== (challenge?.toUpperCase() ?? 'ready')) {
    throw new Error('provider_unavailable')
  }
  return output
}

async function serve(id: Peer) {
  process.umask(0o077)
  const budget = openLocalCodexBudget()
  if (id === 'integration-codex' && !budget) throw new Error('signed_budget_required')
  budget?.()
  const peer = await joinPeer(id, async token => {
    budget?.()
    return provider(id, token)
  }, '/var/lib/alloyium', 'redis://redis:6379', 'nats://nats:4222')
  const server = Bun.serve({
    unix: socket, idleTimeout: 0,
    async fetch(req) {
      const command = new URL(req.url).pathname
      try {
        budget?.()
        await peer.health()
        if (req.method === 'POST') switch (command) {
          case '/health': return new Response('ready')
          case '/check': return Response.json(await peer.probe())
          case '/verify': await provider(id); return new Response(id + ' provider preflight passed')
          case '/arm': return new Response(peer.arm())
          case '/exercise': return Response.json(await peer.probe(await req.text()))
        }
      } catch { /* Only fixed diagnostics leave the container. */ }
      return new Response('peer operation failed', { status: 503 })
    },
  })
  for (const signal of ['SIGINT', 'SIGTERM'] as const) process.once(signal, async () => {
    await server.stop(true)
    await peer.stop()
    process.exit(0)
  })
}

if (import.meta.main) {
  const [, , command, challenge] = Bun.argv
  const id = process.env.A2A_AGENT_ID
  try {
    if (id !== 'integration-claude' && id !== 'integration-codex') throw new Error('bad_id')
    if (command === 'serve') await serve(id)
    else {
      if (!['check', 'verify', 'arm', 'exercise', 'health'].includes(command)) throw new Error('bad_command')
      if (command === 'exercise' && !challengePattern.test(challenge || '')) throw new Error('bad_challenge')
      const result = await fetch('http://localhost/' + command, {
        unix: socket, method: 'POST', body: challenge, timeout: false, signal: AbortSignal.timeout(190_000),
      })
      if (!result.ok) throw new Error('probe_failed')
      console.log(await result.text())
    }
  } catch {
    console.error('Integrated peer failed. Check project identity, signed budget, bus health and provider sign-in.')
    process.exit(1)
  }
}
