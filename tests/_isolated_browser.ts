// Chromium's subprocess transport is unreliable after unrelated suites share
// Bun's process. Discover every browser file normally, then execute that entire
// file in a fresh Bun process. Never filter cases, retry failures or permit skips.
import { expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { basename, join } from 'node:path'
import { fileURLToPath } from 'node:url'

/** Register the parent gate, or let the isolated child register its real cases. */
export function registerIsolatedBrowserSuite(meta: ImportMeta): boolean {
  const file = fileURLToPath(meta.url)
  const worker = process.env.A2A_PORTAL_BROWSER_WORKER
  if (worker === file) return true
  if (worker) throw new Error('Browser worker loaded the wrong test file: ' + file)

  test('isolated browser suite: ' + basename(file), async () => {
    const scratch = mkdtempSync(join(tmpdir(), 'browser-suite-'))
    const stdout = join(scratch, 'stdout')
    const stderr = join(scratch, 'stderr')
    try {
      const status = await new Promise<number>((resolve, reject) => {
        Bun.spawn([
          'timeout', '-k', '1', '120s', 'bash', '-c',
          'umask 077; exec "$1" test --timeout 20000 "$2" >"$3" 2>"$4"',
          'browser-suite', process.execPath, file, stdout, stderr,
        ], {
          env: { ...process.env, A2A_PORTAL_BROWSER_WORKER: file },
          stdout: 'ignore', stderr: 'ignore',
          onExit(_child, exitCode, signal, error) {
            if (error) reject(error)
            else if (signal) reject(new Error('Browser suite killed: ' + signal))
            else resolve(exitCode)
          },
        })
      })
      const output = readFileSync(stdout, 'utf8') + readFileSync(stderr, 'utf8')
      const count = (kind: string) => [...output.matchAll(new RegExp('^ +([0-9]+) ' + kind + '$', 'gm'))]
        .reduce((sum, match) => sum + Number(match[1]), 0)
      // Prefix nested output so the parent Bun summary remains unambiguous.
      for (const line of output.trimEnd().split('\n')) console.log('[' + basename(file) + '] ' + line)
      console.log('[browser-suite] ' + basename(file) + ': ' + count('pass') + ' pass, '
        + count('skip') + ' skip, ' + count('fail') + ' fail')
      expect(status).toBe(0)
      expect(count('pass')).toBeGreaterThan(0)
      expect(count('skip')).toBe(0)
      expect(count('fail')).toBe(0)
    } finally {
      rmSync(scratch, { recursive: true, force: true })
    }
  }, 180_000)
  return false
}
