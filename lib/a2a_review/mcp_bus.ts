import { Client } from '@modelcontextprotocol/client'
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio'
import type { ReviewBus } from './transport.ts'

/** Attach a tool-only shared-core session; never compete with an active peer consumer. */
export async function connectReviewBus(opts: {
  requester: string; shimBin: string; signingKeyFile: string; coreSock: string
}): Promise<ReviewBus & { close(): Promise<void> }> {
  const client = new Client({ name: 'a2a-review', version: '1.0.0' })
  // Do not inherit review tokens or arbitrary process environment into the shim child.
  const env: Record<string, string> = {}
  for (const key of ['PATH', 'HOME', 'SUBS_KEY', 'ALLOYIUM_DEPLOYMENT_ID', 'ALLOYIUM_BUS_ID', 'ALLOYIUM_HOST_ID', 'ALLOYIUM_CONTRACT_REQUIRED', 'A2A_INBOX_DB']) {
    if (process.env[key]) env[key] = process.env[key]!
  }
  Object.assign(env, { A2A_AGENT_ID: opts.requester, A2A_SIGNING_KEY: opts.signingKeyFile, A2A_CORE_SOCK: opts.coreSock, A2A_SIG_ALG: 'ed25519', A2A_TOOL_ONLY: '1' })
  const transport = new StdioClientTransport({ command: opts.shimBin, args: [], env, stderr: 'ignore' })
  try { await client.connect(transport, { timeout: 10000 }) }
  catch { await transport.close(); throw new Error('shared-core shim connection failed') }
  return {
    async call(name, args, timeoutMs) {
      // Bun/Node timer delays must fit a positive signed 32-bit millisecond value.
      // This is a timer representation invariant, not a configurable request ceiling.
      if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2 ** 31 - 1) {
        throw new RangeError('invalid shared-core request deadline')
      }
      const res = await client.callTool({ name, arguments: args }, { timeout: timeoutMs })
      const content = res.content as { type: string; text?: string }[]
      const item = content?.find(c => c.type === 'text')
      let value: any
      try { value = JSON.parse(item?.text ?? '') } catch { throw new Error('invalid shared-core tool response') }
      if (res.isError || value?.ok !== true) throw new Error('shared-core tool refused request')
      return value
    },
    async close() { await client.close() },
  }
}
