import { expect, test } from 'bun:test'
import { existsSync, readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'

const root = resolve(import.meta.dir, '..')
const files = (pattern: string) => [...new Bun.Glob(pattern).scanSync({ cwd: root, onlyFiles: true })]

test('top-level TypeScript is reserved for the public launch and deployment commands', () => {
  expect(files('*.ts').sort()).toEqual([
    'a2a_core.ts', 'a2a_fleet_orchestrator.ts', 'a2a_launcher.ts', 'a2a_portal.ts',
    'claude_gateway.ts', 'codex_gateway.ts', 'codex_gateway_boot.ts',
    'deployment_contract.ts', 'onboard.ts', 'runtime_paths.ts', 'webhook.ts',
  ])
})

test('relative runtime imports resolve from their declaring files', () => {
  // Inspect the source without starting a gateway or running an operator command.
  const scanner = new Bun.Transpiler({ loader: 'ts' })
  const missing: string[] = []
  const patterns = ['*.ts', 'src/**/*.ts', 'scripts/**/*.ts', 'portable/**/*.ts',
    'tests/**/*.ts', 'pi-agent-a2a/tests/integration/*.ts', 'experimental/kernel-enforcer/runtime-config/*.ts']
  for (const file of patterns.flatMap(files)) {
    const source = readFileSync(join(root, file), 'utf8').replace(/^#!.*/, '')
    for (const { path } of scanner.scanImports(source)) {
      if (!path.startsWith('./') && !path.startsWith('../')) continue
      if (!existsSync(resolve(root, dirname(file), path))) missing.push(`${file} -> ${path}`)
    }
  }
  expect(missing).toEqual([])
})
