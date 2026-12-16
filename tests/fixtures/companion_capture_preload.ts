import { appendFileSync, readdirSync } from 'node:fs'
import { hostname } from 'node:os'
import { A2AChannel } from '../../src/transport/a2a-channel.ts'
import { TunnelGuard } from '../../src/companion/tunnel_guard.ts'
import { FIXTURE_CAPTURE_WRITE_ERROR } from './companion_rpc_evidence.ts'

// This module runs only through the isolated startup fixture's explicit preload argument.
if (hostname() !== 'nodeb' || process.getuid?.() !== 1000
  || process.env.COMPANION_SOURCE_SHA !== 'a'.repeat(40)
  || JSON.stringify(readdirSync('/sys/class/net').sort()) !== '["lo"]') {
  throw new Error('fixture_capture_isolation_required')
}

function record(name: string, value: unknown): void {
  try { appendFileSync(`/fixture-output/${name}.jsonl`, `${JSON.stringify(value)}\n`, { mode: 0o600 }) }
  catch { console.error(FIXTURE_CAPTURE_WRITE_ERROR) }
}

const dispatch = A2AChannel.prototype.callTool
A2AChannel.prototype.callTool = function (name, ...args) {
  record('dispatch-observed', { tool: name })
  if (name === 'a2a_send' && args[0]?.body?.endsWith('Fixture cancellation check.')) {
    const runtime = this as any, sign = runtime.externalSign
    runtime.externalSign = async (...signArgs: any[]) => {
      const signature = await sign(...signArgs)
      record('cancellation-observed', { state: 'signed-and-held' })
      const deadline = Date.now() + 5000
      while (!await Bun.file('/fixture-output/release-signer').exists()) {
        if (Date.now() >= deadline) throw new Error('fixture_signer_release_timeout')
        await Bun.sleep(5)
      }
      runtime.externalSign = sign
      return signature
    }
  }
  return dispatch.call(this, name, ...args)
}

const call = TunnelGuard.prototype.call
TunnelGuard.prototype.call = async function (...args) {
  const cancellation = args[0] === 'a2a_send' && (args[1] as any)?.message === 'Fixture cancellation check.'
  if (cancellation) args[4]?.addEventListener('abort', () => record('cancellation-observed', { state: 'sdk-aborted' }), { once: true })
  const result = await call.apply(this, args)
  if (cancellation) record('cancellation-observed', { state: 'guard-settled', is_error: result.isError === true })
  return result
}

const policy = TunnelGuard.prototype.policy
const wrapped = new WeakSet<object>()
TunnelGuard.prototype.policy = function (...args) {
  const guard = this as any
  if (!wrapped.has(guard) && guard.validatePolicy) {
    const validate = guard.validatePolicy
    guard.validatePolicy = (current: any) => {
      const evidence = { revision: current.revision, snapshot_sha256: current.sha256,
        tools: current.value.tools.map((tool: any) => tool.name) }
      try {
        const result = validate.call(guard, current)
        record('policy-observed', { ...evidence, outcome: 'accepted' })
        return result
      } catch (error) {
        record('policy-observed', { ...evidence, outcome: 'refused',
          error: error instanceof Error && /^[a-z_]{1,128}$/.test(error.message) ? error.message : 'non_code_error' })
        throw error
      }
    }
    wrapped.add(guard)
  }
  return policy.apply(this, args)
}
