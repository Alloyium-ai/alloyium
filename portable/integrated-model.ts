// A single verification or constrained inference. No inbound text is a tool
// selection, argument, model name or instruction. Never log provider output.
import { challengePattern } from '../src/workers/integrated_peer.ts'
import { openLocalCodexBudget } from '../src/codex/local_codex_budget.ts'

async function loggedIn(command: string[]) {
  const status = Bun.spawn(command, { stdin: 'ignore', stdout: 'ignore', stderr: 'ignore', timeout: 15_000 })
  if (await status.exited !== 0) throw new Error('provider_login_required')
}

async function claude(prompt?: string) {
  await loggedIn(['claude', 'auth', 'status'])
  if (!prompt) return 'ready'
  const child = Bun.spawn(['claude', '-p', '--tools', '', '--strict-mcp-config', '--no-session-persistence',
    '--max-turns', '1', '--model', 'sonnet', '--effort', 'low', '--output-format', 'json'], {
    stdin: new Blob([prompt]), stdout: 'pipe', stderr: 'ignore', timeout: 120_000,
  })
  const result = await new Response(child.stdout).json()
  if (await child.exited !== 0 || result.is_error || result.subtype !== 'success') throw new Error('claude_failed')
  return result.result.trim()
}

async function codex(prompt?: string) {
  const budget = openLocalCodexBudget()
  if (!budget || process.env.CODEX_GW_ENABLE_A2A_TOOLS !== '0') throw new Error('peer_policy_required')
  budget()
  await loggedIn(['codex', 'login', 'status'])
  const { CodexAppServer, codexBudgetAdmission } = await import('../codex_gateway.ts')
  const server = new CodexAppServer({ researchOnly: true })
  try {
    await server.init()
    const admit = async () => {
      const limit = await server.primaryRateLimit()
      const admission = codexBudgetAdmission(limit, budget(), { strict: true, allowCredits: false, minCreditBalance: 0 })
      if (!limit || !admission.admit) throw new Error('codex_quota_denied')
    }
    await admit()
    if (!prompt) return 'ready'
    const result = await server.runTurn(prompt, {
      cwd: '/tmp', approvalPolicy: 'never', sandbox: 'read-only', timeoutMs: 120_000, beforeStart: admit,
    })
    if (result.status !== 'completed' || result.timedOut) throw new Error('codex_failed')
    return result.text.trim()
  } finally { server.stop() }
}

if (import.meta.main) {
  const [, , id, challenge] = Bun.argv
  if (id !== 'integration-claude' && id !== 'integration-codex') process.exit(1)
  if (challenge !== 'verify' && !challengePattern.test(challenge)) process.exit(1)
  const prompt = challenge === 'verify' ? undefined :
    'Return only these hexadecimal characters in uppercase, without quotes or formatting: ' + challenge
  const result = await (id === 'integration-claude' ? claude(prompt) : codex(prompt)).catch(() => process.exit(1))
  if (result !== (prompt ? challenge.toUpperCase() : 'ready')) process.exit(1)
  process.stdout.write(result)
}
