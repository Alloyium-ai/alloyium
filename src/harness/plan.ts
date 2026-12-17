import { resolve } from 'node:path'
import { readSource, repoRoot, resolveProfile, sha, type Provider } from './registry.ts'

// Scope this digest to the material the host launcher actually controls. External layers
// (operator memory, active model and server grants) require separate trial evidence.
export function harnessPlan(provider: Provider, profile: string, mode: string, root = repoRoot) {
  if (mode !== 'shim' && mode !== 'webhook') throw new Error('Invalid transport')
  const block = resolveProfile(profile, provider, root)
  const files = ['portable/launch.ts', 'src/harness/registry.ts', 'src/harness/plan.ts',
    'runtime_paths.ts', 'bun.lock']
  if (provider === 'codex') files.push('codex_gateway.ts', 'src/codex/codex_agent_tools.ts',
    'src/codex/codex_native_instructions.ts', 'src/agents/agent_profile.ts')
  if (mode === 'webhook') files.push('webhook.ts')
  const inputs = files.map(file => ({ file, digest: sha(readSource(resolve(root, file), 4194304)) }))
  const controls = { schema: 'alloyium.launch-controls.v1', provider, mode, inputs,
    delivery: provider === 'codex' ? 'developer_instructions' : 'append-system-prompt-file' }
  const controls_digest = sha(JSON.stringify(controls))
  const harness_digest = sha(JSON.stringify({ schema: 'alloyium.launch-plan.v1',
    controls_digest, block_digest: block.digest }))
  return {
    plan: { ...controls, profile: block.id, block_digest: block.digest, controls_digest, harness_digest,
      scope: 'launch-plan', unknown: ['operator-layer', 'model-revision', 'tool-grants', 'hooks', 'memory',
        'role', 'message-template', 'broker-guidance', 'tools-enabled', 'mcp-runtime', 'provider-cli'] },
    text: block.text,
  }
}

export function diffPlans(provider: Provider, base: string, candidate: string, mode: string) {
  const a = harnessPlan(provider, base, mode).plan
  const b = harnessPlan(provider, candidate, mode).plan
  return { baseline: a, candidate: b, controls_match: a.controls_digest === b.controls_digest,
    block_changed: a.block_digest !== b.block_digest }
}

// Recheck the plan immediately before a generated launch script starts its provider.
// A stale or edited script must be regenerated after any pinned input changes.
if (import.meta.main) {
  try {
    const [provider, profile, mode, expected, file, mcp, mcpDigest] = Bun.argv.slice(2)
    const { plan } = harnessPlan(provider as Provider, profile, mode)
    if (plan.harness_digest !== expected ||
        (provider === 'claude' && (sha(readSource(file)) !== plan.block_digest || sha(readSource(mcp)) !== mcpDigest)))
      throw new Error('Launch plan mismatch')
  } catch {
    console.error('Learning launch inputs changed. Prepare the peer again from a reviewed checkout.')
    process.exitCode = 1
  }
}
