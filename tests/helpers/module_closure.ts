import { readFileSync } from 'node:fs'
import { dirname, join, normalize } from 'node:path'

export const RUNTIME_CONFIG_RELEASE_ENTRIES: readonly string[] = [
  'src/runtime/runtime_config_consumer.ts',
  'src/runtime/runtime_config_plane.ts',
  'src/runtime/runtime_config_projection.ts',
  'src/runtime/runtime_config_trust.ts',
  'codex_gateway_boot.ts',
]

/** Return sorted, root-relative modules reachable through relative TypeScript imports or exports. */
export function moduleClosure(root: string, entries: readonly string[]): string[] {
  const pending = entries.map((entry) => normalize(entry))
  const visited = new Set<string>()
  // Match named, namespace and default bindings, including multiline and type-only declarations.
  const declaration = /^[\t ]*(?:import|export)\s+(?:type\s+)?(?:\{[^}]*\}|\*(?:\s+as\s+[\w$]+)?|[\w$]+(?:\s*,\s*(?:\{[^}]*\}|\*\s+as\s+[\w$]+))?)\s+from\s*(['"])(\.\.?\/[^'"\r\n]+\.ts)\1/gm
  while (pending.length > 0) {
    const module = pending.pop()!
    if (visited.has(module)) continue
    visited.add(module)
    const source = readFileSync(join(root, module), 'utf8')
    for (const match of source.matchAll(declaration)) {
      pending.push(join(dirname(module), match[2]))
    }
  }
  return [...visited].sort()
}
