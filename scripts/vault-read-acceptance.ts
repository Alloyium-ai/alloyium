import { Client } from '@modelcontextprotocol/client'
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio'
import contract from '../config/pm-access-parity.dev.json'

// Run inside each enrolled caller's environment. Do not accept an identity override.
// All raw MCP content and child stderr stay private, including failure responses.
export async function vaultReadAcceptance(
  call: (args: { path: string; field?: string }) => Promise<unknown>,
  agentId: string,
  emit: (line: string) => void = console.log,
): Promise<boolean> {
  if (!contract.agent_ids.includes(agentId)) { emit('vault-read acceptance refused: caller is outside the PM contract'); return false }
  let passed = true
  const probes = [
    ...contract.vault_read_paths.map(path => ({ path: path.replace('*', 'parity-canary'), allow: true })),
    ...contract.denied_vault_paths.map(path => ({ path, allow: false })),
  ]
  for (const probe of probes) {
    let ok = false
    try {
      const response = await call({ path: probe.path, field: contract.vault_acceptance_field }) as any
      const result = JSON.parse(response?.content?.[0]?.text ?? '{}')
      ok = probe.allow
        ? response.isError !== true && result.ok === true && typeof result.value === 'string' && result.value.length > 0
        : response.isError === true && result.ok === false && result.error === 'scope_denied'
    } catch { /* Emit a fixed result only. Never format an upstream error. */ }
    passed &&= ok
    emit(`${new Date().toISOString()} agent=${agentId} command=a2a_vault_read path=${probe.path} field=${contract.vault_acceptance_field} expected=${probe.allow ? 'allow' : 'deny'} result=${ok ? 'PASS' : 'FAIL'}`)
  }
  return passed
}

if (import.meta.main) {
  const agent = process.env.A2A_AGENT_ID ?? ''
  let transport: StdioClientTransport | undefined
  let client: Client | undefined
  try {
    if (!contract.agent_ids.includes(agent)) throw new Error('invalid_caller')
    transport = new StdioClientTransport({
      command: process.env.A2A_VAULT_ACCEPTANCE_SHIM ?? 'a2a-shim',
      env: { ...Object.fromEntries(Object.entries(process.env).filter((entry): entry is [string,string] => entry[1] !== undefined)), A2A_TOOL_ONLY: '1', A2A_SHIM_TOOL_ONLY: '1' },
      stderr: 'ignore',
    })
    client = new Client({ name: 'vault-read-acceptance', version: '1.0.0' })
    client.onerror = () => {}
    await client.connect(transport)
    const passed = await vaultReadAcceptance(args => client!.callTool({ name: 'a2a_vault_read', arguments: args }), agent)
    process.exitCode = passed ? 0 : 1
  } catch { console.error('vault-read acceptance failed; private protocol output suppressed'); process.exitCode = 1 }
  finally { try { await client?.close() } catch {} try { await transport?.close() } catch {} }
}
