import { describe, test, expect } from 'bun:test'
import { join } from 'node:path'
import { runContainerClient } from '../src/companion/companion_container.ts'

test('a failed client remains a failure and does not report success', async () => {
  const error = new Error('fixture failure')
  let exits = 0
  await expect(runContainerClient('test', async () => { throw error }, () => {
    exits++
    throw new Error('unexpected exit')
  })).rejects.toThrow('fixture failure')
  expect(exits).toBe(0)
})

describe('Client process end', () => {
  // A drained client should exit even when a handle would keep its event loop alive.
  test('the client process ends with status 0 after its work returns, also with an open handle', async () => {
    const entry = JSON.stringify(join(import.meta.dir, '../src/companion/companion_container.ts'))
    const child = Bun.spawn([process.execPath, '-e',
      `import { runContainerClient } from ${entry}\nawait runContainerClient('/synthetic-bootstrap', async () => { setInterval(() => {}, 60_000) })`],
      { stdin: 'ignore', stdout: 'ignore', stderr: 'pipe' })
    // The bound covers the module import on a loaded runner. A process that stays alive fails at the bound.
    const ended = await Promise.race([child.exited, Bun.sleep(60_000).then(() => 'alive' as const)])
    if (ended === 'alive') child.kill('SIGKILL')
    expect(ended, await new Response(child.stderr).text()).toBe(0)
  }, 90_000)
})
