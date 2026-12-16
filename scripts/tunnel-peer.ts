#!/usr/bin/env bun
import { hostname } from 'node:os'
import { randomUUID } from 'node:crypto'
import { openTunnelBootstrap } from '../src/companion/tunnel_bootstrap.ts'
import { mintTunnelPeer, VaultTunnelSeedStore } from '../src/companion/tunnel_mint.ts'
import { readTunnelSecretFile } from '../src/companion/tunnel_secret_file.ts'
import { authenticateRuntimeConfigAdmin } from '../src/runtime/runtime_config_admin_auth.ts'
import { canonicalAlloyiumHostId } from '../deployment_contract.ts'

function flag(args: string[], name: string): string {
  const index = args.indexOf(name)
  const value = index < 0 ? undefined : args[index + 1]
  if (!value || value.startsWith('--')) throw new Error('tunnel_cli_argument_required')
  return value
}

/** Registry-installed provisioning entrypoint; never generates an env file or resolves a checkout. */
export async function tunnelPeerMain(args: string[]): Promise<void> {
  if (args.length === 1 && args[0] === '--help') {
    process.stdout.write('tunnel-peer --mint --bootstrap <secret-file> --admin-file <secret-file> --vault-access-file <secret-file> --reason-file <secret-file> [--create-consumer]\n')
    return
  }
  const switches = new Set(['--mint', '--create-consumer'])
  const valued = new Set(['--bootstrap', '--admin-file', '--vault-access-file', '--reason-file'])
  const seen = new Set<string>()
  for (let index = 0; index < args.length; index++) {
    if (seen.has(args[index]!)) throw new Error('tunnel_cli_argument_duplicate')
    seen.add(args[index]!)
    if (switches.has(args[index]!)) continue
    if (!valued.has(args[index]!)) throw new Error('tunnel_cli_argument_invalid')
    index++
  }
  if (!args.includes('--mint')) throw new Error('tunnel_cli_argument_invalid')
  const context = await openTunnelBootstrap(flag(args, '--bootstrap'))
  try {
    const principal = await authenticateRuntimeConfigAdmin(JSON.parse(await readTunnelSecretFile(flag(args, '--admin-file'))), context.adminVerifier)
    const result = await mintTunnelPeer({
      ...context, peerId: context.subject, physicalHost: canonicalAlloyiumHostId(hostname()),
      secrets: new VaultTunnelSeedStore(flag(args, '--vault-access-file')),
      admin: { principal, reason: await readTunnelSecretFile(flag(args, '--reason-file')), request_id: randomUUID() },
      createConsumer: args.includes('--create-consumer'),
    })
    process.stdout.write(`${JSON.stringify(result)}\n`)
  } finally { context.redis.close() }
}

if (import.meta.main) tunnelPeerMain(process.argv.slice(2)).catch(error => {
  const code = error instanceof Error && /^(?:tunnel|runtime_config_admin)_[a-z_]+$/.test(error.message) ? error.message : 'tunnel_mint_failed'
  process.stderr.write(`${JSON.stringify({ ok: false, error: code })}\n`)
  process.exitCode = 1
})
